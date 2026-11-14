using DurableAgentRuns;
using Microsoft.Extensions.AI;
using Temporalio.Client;
using Temporalio.Worker;

// Connects to a local Temporal dev server: `temporal server start-dev`.
TemporalClient client = await TemporalClient.ConnectAsync(new("localhost:7233"));

// Replace DemoChatClient with any Microsoft.Extensions.AI IChatClient.
var activities = new AgentActivities(new DemoChatClient(), new InMemoryChangeLog());

using var worker = new TemporalWorker(
    client,
    new TemporalWorkerOptions("repository-agent")
        .AddAllActivities(activities)
        .AddWorkflow<RepositoryAgentWorkflow>());

using var shutdown = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; shutdown.Cancel(); };

Task running = worker.ExecuteAsync(shutdown.Token);

var job = new AgentJob(
    "contoso/orders",
    "Propose the smallest safe fix for the failing order validation test.",
    OperationId: $"op-{Guid.NewGuid():N}",
    ModelCallLimits.Default);

WorkflowHandle<RepositoryAgentWorkflow, string> handle = await client.StartWorkflowAsync(
    (RepositoryAgentWorkflow wf) => wf.RunAsync(job),
    new(id: job.OperationId, taskQueue: "repository-agent"));

Console.WriteLine($"Started {handle.Id}. Approving...");
await handle.SignalAsync(wf => wf.ApproveAsync());
Console.WriteLine(await handle.GetResultAsync());

shutdown.Cancel();
try { await running; } catch (OperationCanceledException) { }

sealed class DemoChatClient : IChatClient
{
    public Task<ChatResponse> GetResponseAsync(
        IEnumerable<ChatMessage> messages, ChatOptions? options = null, CancellationToken cancellationToken = default) =>
        Task.FromResult(new ChatResponse(new ChatMessage(ChatRole.Assistant, "Tighten the null check in OrderValidator.")));

    public IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(
        IEnumerable<ChatMessage> messages, ChatOptions? options = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException();

    public object? GetService(Type serviceType, object? serviceKey = null) => null;

    public void Dispose() { }
}
