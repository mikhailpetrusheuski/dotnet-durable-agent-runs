using DurableAgentRuns;
using Microsoft.Extensions.AI;
using Temporalio.Client;
using Temporalio.Exceptions;
using Temporalio.Testing;
using Temporalio.Worker;

namespace DurableAgentRuns.Tests;

public sealed class TemporalServer : IAsyncLifetime
{
    public WorkflowEnvironment Env { get; private set; } = null!;

    public async Task InitializeAsync() => Env = await WorkflowEnvironment.StartLocalAsync();

    public async Task DisposeAsync() => await Env.ShutdownAsync();
}

public sealed class DurableAgentTests(TemporalServer server) : IClassFixture<TemporalServer>
{
    private static readonly ModelCallLimits FastLimits =
        new(TimeSpan.FromSeconds(3), TimeSpan.FromSeconds(60), MaxAttempts: 4);

    private TemporalWorker NewWorker(string queue, ScriptedChatClient chat, IChangeLog log) =>
        new(server.Env.Client, new TemporalWorkerOptions(queue)
            .AddAllActivities(new AgentActivities(chat, log))
            .AddWorkflow<RepositoryAgentWorkflow>());

    private static AgentJob NewJob() =>
        new("contoso/orders", "Fix the failing test.", $"op-{Guid.NewGuid():N}", FastLimits);

    private Task<WorkflowHandle<RepositoryAgentWorkflow, string>> StartAsync(AgentJob job, string queue) =>
        server.Env.Client.StartWorkflowAsync(
            (RepositoryAgentWorkflow wf) => wf.RunAsync(job),
            new(id: job.OperationId, taskQueue: queue));

    [Fact]
    public async Task Completed_model_call_is_not_repeated_after_worker_restart()
    {
        string queue = $"q-{Guid.NewGuid():N}";
        var chat = new ScriptedChatClient(_ => Task.FromResult("plan"));
        var log = new InMemoryChangeLog();
        var job = NewJob();

        WorkflowHandle<RepositoryAgentWorkflow, string> handle;
        using (var first = NewWorker(queue, chat, log))
        {
            using var stop = new CancellationTokenSource();
            Task run = first.ExecuteAsync(stop.Token);
            handle = await StartAsync(job, queue);
            await WaitUntilAsync(() => chat.Calls == 1);
            await Task.Delay(1000);
            stop.Cancel();
            try { await run; } catch (OperationCanceledException) { }
        }

        // A new worker picks up the same workflow and replays its history.
        using var second = NewWorker(queue, chat, log);
        using var stop2 = new CancellationTokenSource();
        Task run2 = second.ExecuteAsync(stop2.Token);
        await handle.SignalAsync(wf => wf.ApproveAsync());
        string result = await handle.GetResultAsync();
        stop2.Cancel();
        try { await run2; } catch (OperationCanceledException) { }

        Assert.Equal($"applied:{job.OperationId}", result);
        Assert.Equal(1, chat.Calls);
    }

    [Fact]
    public async Task In_flight_model_call_runs_again_after_worker_shutdown()
    {
        string queue = $"q-{Guid.NewGuid():N}";
        var chat = new ScriptedChatClient(async attempt =>
        {
            if (attempt == 1) await Task.Delay(TimeSpan.FromMinutes(5));
            return "plan";
        });
        var log = new InMemoryChangeLog();
        var job = NewJob();

        WorkflowHandle<RepositoryAgentWorkflow, string> handle;
        using (var first = NewWorker(queue, chat, log))
        {
            using var stop = new CancellationTokenSource();
            Task run = first.ExecuteAsync(stop.Token);
            handle = await StartAsync(job, queue);
            await WaitUntilAsync(() => chat.Calls == 1);
            stop.Cancel();
            try { await run; } catch (OperationCanceledException) { }
        }

        using var second = NewWorker(queue, chat, log);
        using var stop2 = new CancellationTokenSource();
        Task run2 = second.ExecuteAsync(stop2.Token);
        await WaitUntilAsync(() => chat.Calls == 2, TimeSpan.FromSeconds(30));
        await handle.SignalAsync(wf => wf.ApproveAsync());
        await handle.GetResultAsync();
        stop2.Cancel();
        try { await run2; } catch (OperationCanceledException) { }

        Assert.Equal(2, chat.Calls);
    }

    [Fact]
    public async Task Rejected_prompt_is_not_retried()
    {
        string queue = $"q-{Guid.NewGuid():N}";
        var chat = new ScriptedChatClient(_ => throw new PromptRejectedException("rejected"));
        using var worker = NewWorker(queue, chat, new InMemoryChangeLog());
        using var stop = new CancellationTokenSource();
        Task run = worker.ExecuteAsync(stop.Token);

        var handle = await StartAsync(NewJob(), queue);
        await Assert.ThrowsAsync<WorkflowFailedException>(() => handle.GetResultAsync());
        stop.Cancel();
        try { await run; } catch (OperationCanceledException) { }

        Assert.Equal(1, chat.Calls);
    }

    [Fact]
    public async Task Transient_failure_is_retried()
    {
        string queue = $"q-{Guid.NewGuid():N}";
        var chat = new ScriptedChatClient(attempt =>
            attempt < 3 ? throw new HttpRequestException("503") : Task.FromResult("plan"));
        using var worker = NewWorker(queue, chat, new InMemoryChangeLog());
        using var stop = new CancellationTokenSource();
        Task run = worker.ExecuteAsync(stop.Token);

        var handle = await StartAsync(NewJob(), queue);
        await WaitUntilAsync(() => chat.Calls == 3, TimeSpan.FromSeconds(30));
        await handle.SignalAsync(wf => wf.ApproveAsync());
        await handle.GetResultAsync();
        stop.Cancel();
        try { await run; } catch (OperationCanceledException) { }

        Assert.Equal(3, chat.Calls);
    }

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan? timeout = null)
    {
        DateTime deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(20));
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("Condition not met in time.");
            await Task.Delay(100);
        }
    }
}

/// <summary>A chat client whose answer depends on the attempt number, and which counts calls.</summary>
public sealed class ScriptedChatClient(Func<int, Task<string>> answer) : IChatClient
{
    private int _calls;

    public int Calls => Volatile.Read(ref _calls);

    public async Task<ChatResponse> GetResponseAsync(
        IEnumerable<ChatMessage> messages, ChatOptions? options = null, CancellationToken cancellationToken = default)
    {
        int attempt = Interlocked.Increment(ref _calls);
        string text = await answer(attempt).WaitAsync(cancellationToken);
        return new ChatResponse(new ChatMessage(ChatRole.Assistant, text));
    }

    public IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(
        IEnumerable<ChatMessage> messages, ChatOptions? options = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException();

    public object? GetService(Type serviceType, object? serviceKey = null) => null;

    public void Dispose() { }
}
