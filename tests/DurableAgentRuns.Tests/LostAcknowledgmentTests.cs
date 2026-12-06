using DurableAgentRuns;
using Temporalio.Activities;
using Temporalio.Client;
using Temporalio.Worker;

namespace DurableAgentRuns.Tests;

public sealed class LostAcknowledgmentTests(TemporalServer server) : IClassFixture<TemporalServer>
{
    [Theory]
    [InlineData(true, 1)]  // keyed by operation ID
    [InlineData(false, 2)] // control: no protection, so the test must be able to see two effects
    public async Task Retry_after_commit_without_acknowledgment(bool idempotent, int expectedEffects)
    {
        string directory = Directory.CreateTempSubdirectory("change-log-").FullName;
        string queue = $"q-{Guid.NewGuid():N}";
        var attempts = new List<int>();
        var release = new TaskCompletionSource();
        var job = new AgentJob(
            "contoso/orders", "Fix the failing test.", $"op-{Guid.NewGuid():N}",
            new ModelCallLimits(TimeSpan.FromSeconds(3), TimeSpan.FromSeconds(60), MaxAttempts: 4),
            ApplyTimeout: TimeSpan.FromSeconds(3));

        // Each worker gets its own store object. Only the files on disk are shared.
        TemporalWorker NewWorker() => new(server.Env.Client, new TemporalWorkerOptions(queue)
            .AddAllActivities(new AgentActivities(
                new ScriptedChatClient(_ => Task.FromResult("plan")),
                new HoldFirstAcknowledgment(new FileChangeLog(directory, idempotent), attempts, release.Task)))
            .AddWorkflow<RepositoryAgentWorkflow>());

        using var first = NewWorker();
        using var stop = new CancellationTokenSource();
        Task run = first.ExecuteAsync(stop.Token);
        var handle = await server.Env.Client.StartWorkflowAsync(
            (RepositoryAgentWorkflow wf) => wf.RunAsync(job),
            new(id: job.OperationId, taskQueue: queue));
        await handle.SignalAsync(wf => wf.ApproveAsync());

        // The write is committed, but the activity has not returned.
        DateTime deadline = DateTime.UtcNow + TimeSpan.FromSeconds(20);
        while (FileChangeLog.CountEffects(directory) == 0)
        {
            Assert.True(DateTime.UtcNow < deadline, "The first write never happened.");
            await Task.Delay(50);
        }

        // The first worker stops taking work. Its activity stays stuck, so nothing is reported.
        stop.Cancel();

        using var second = NewWorker();
        using var stop2 = new CancellationTokenSource();
        Task run2 = second.ExecuteAsync(stop2.Token);
        string result = await handle.GetResultAsync();
        stop2.Cancel();
        try { await run2; } catch (OperationCanceledException) { }

        // The retry happened because the attempt timed out, not because a failure was reported.
        var history = await handle.FetchHistoryAsync();
        var retry = history.Events
            .Select(e => e.ActivityTaskStartedEventAttributes)
            .Single(started => started is { Attempt: 2 })!;
        Assert.NotNull(retry.LastFailure.TimeoutFailureInfo);

        Assert.Equal($"applied:{job.OperationId}", result);
        Assert.Equal([1, 2], attempts);
        Assert.Equal(expectedEffects, FileChangeLog.CountEffects(directory));

        release.SetResult(); // let the stuck attempt end so the first worker can shut down
        try { await run; } catch (OperationCanceledException) { }
        Directory.Delete(directory, recursive: true);
    }

    /// <summary>Lets the write commit, then keeps attempt 1 from ever returning a result.</summary>
    private sealed class HoldFirstAcknowledgment(IChangeLog inner, List<int> attempts, Task release) : IChangeLog
    {
        public async Task<string> ApplyOnceAsync(string operationId, string plan)
        {
            int attempt = ActivityExecutionContext.Current.Info.Attempt;
            lock (attempts) attempts.Add(attempt);

            string receipt = await inner.ApplyOnceAsync(operationId, plan);

            if (attempt == 1)
                await release; // ignores cancellation on purpose

            return receipt;
        }
    }

    /// <summary>
    /// A file-backed stand-in for a durable destination. The claim and the write are separate steps,
    /// so it is not crash-safe: see eval/LostAckEval for what a kill between them does.
    /// </summary>
    private sealed class FileChangeLog(string directory, bool idempotent) : IChangeLog
    {
        public Task<string> ApplyOnceAsync(string operationId, string plan)
        {
            if (!idempotent || TryClaim(operationId))
                File.AppendAllText(Path.Combine(directory, "effects.log"), operationId + "\n");

            return Task.FromResult($"applied:{operationId}");
        }

        public static int CountEffects(string directory)
        {
            string path = Path.Combine(directory, "effects.log");
            return File.Exists(path) ? File.ReadAllLines(path).Length : 0;
        }

        // CreateNew fails if the file exists, so only one attempt can claim an operation.
        private bool TryClaim(string operationId)
        {
            string claim = Path.Combine(directory, operationId + ".claim");
            try
            {
                using var _ = new FileStream(claim, FileMode.CreateNew);
                return true;
            }
            catch (IOException) when (File.Exists(claim))
            {
                return false;
            }
        }
    }
}
