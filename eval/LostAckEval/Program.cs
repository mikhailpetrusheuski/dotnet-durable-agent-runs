using System.Diagnostics;
using DurableAgentRuns;
using LostAckEval;
using Microsoft.Extensions.AI;
using Temporalio.Activities;
using Temporalio.Client;
using Temporalio.Testing;
using Temporalio.Worker;

// The same executable is the harness and, with "worker" as the first argument, the first worker.
if (args is ["worker", var host, var queue0, var kind0, var fault0, var directory0])
{
    await FirstWorker(host, queue0, kind0, fault0, directory0);
    return;
}

int runs = args.Length > 0 ? int.Parse(args[0]) : 10;
string[] destinations = ["no-key", "claim-then-write", "one-transaction"];
string[] faults = ["shutdown-after-commit", "silent-after-commit", "kill-after-commit", "kill-mid-write"];

await using var env = await WorkflowEnvironment.StartLocalAsync();
using var slots = new SemaphoreSlim(4);
var cells = from d in destinations from f in faults from i in Enumerable.Range(0, runs) select (d, f);
var results = await Task.WhenAll(cells.Select(async cell =>
{
    await slots.WaitAsync();
    try { return await RunOnce(cell.d, cell.f); }
    finally { slots.Release(); }
}));

Console.WriteLine("| Destination | Failure | Runs | Attempts | Effects | Retry cause | Workflow |");
Console.WriteLine("| --- | --- | --- | --- | --- | --- | --- |");
foreach (var row in results.GroupBy(r => (r.Destination, r.Fault)))
{
    string All(Func<Result, string> pick) => string.Join(" / ", row.Select(pick).Distinct().Order());
    Console.WriteLine($"| {row.Key.Destination} | {row.Key.Fault} | {row.Count()} | {All(r => r.Attempts.ToString())} " +
        $"| {All(r => r.Effects.ToString())} | {All(r => r.Cause)} | {All(r => r.Status)} |");
}

async Task<Result> RunOnce(string destination, string fault)
{
    string directory = Directory.CreateTempSubdirectory("lost-ack-").FullName;
    string queue = $"q-{Guid.NewGuid():N}";
    var job = new AgentJob("contoso/orders", "Fix the failing test.", $"op-{Guid.NewGuid():N}",
        new ModelCallLimits(TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(120), MaxAttempts: 4),
        ApplyTimeout: TimeSpan.FromSeconds(5));

    var handle = await env.Client.StartWorkflowAsync(
        (RepositoryAgentWorkflow wf) => wf.RunAsync(job), new(id: job.OperationId, taskQueue: queue));
    await handle.SignalAsync(wf => wf.ApproveAsync());

    var start = new ProcessStartInfo("dotnet") { UseShellExecute = false };
    foreach (string argument in new[] { typeof(Program).Assembly.Location, "worker",
        env.Client.Connection.Options.TargetHost!, queue, destination, fault, directory })
        start.ArgumentList.Add(argument);
    using var first = Process.Start(start)!;

    // Wait until the first worker has reached its fault.
    var clock = Stopwatch.StartNew();
    while (!File.Exists(Path.Combine(directory, "fault-reached")))
    {
        if (clock.Elapsed > TimeSpan.FromSeconds(60)) throw new TimeoutException($"{destination} {fault}");
        await Task.Delay(50);
    }
    if (fault != "silent-after-commit") await first.WaitForExitAsync();

    var store = Destination.Create(destination, directory, () => { });
    using var second = new TemporalWorker(env.Client, WorkerOptions(queue, new Recording(store, directory)));
    using var stop = new CancellationTokenSource();
    Task run = second.ExecuteAsync(stop.Token);

    string status = "completed";
    try { await handle.GetResultAsync(); }
    catch (Temporalio.Exceptions.WorkflowFailedException) { status = "failed"; }
    stop.Cancel();
    try { await run; } catch (OperationCanceledException) { }

    var history = await handle.FetchHistoryAsync();
    var retry = history.Events.Select(e => e.ActivityTaskStartedEventAttributes)
        .FirstOrDefault(s => s is { Attempt: > 1 });
    string cause = retry?.LastFailure is null ? "none"
        : retry.LastFailure.TimeoutFailureInfo is not null ? "timeout" : "reported failure";

    if (!first.HasExited) { first.Kill(); await first.WaitForExitAsync(); }
    var result = new Result(destination, fault,
        File.ReadAllLines(Path.Combine(directory, "attempts.log")).Length, store.CountEffects(), cause, status);
    Directory.Delete(directory, recursive: true);
    return result;
}

static TemporalWorkerOptions WorkerOptions(string queue, IChangeLog log) =>
    new TemporalWorkerOptions(queue)
        .AddAllActivities(new AgentActivities(new PlanClient(), log))
        .AddWorkflow<RepositoryAgentWorkflow>();

static async Task FirstWorker(string host, string queue, string kind, string fault, string directory)
{
    var client = await TemporalClient.ConnectAsync(new(host));
    using var stop = new CancellationTokenSource();

    void Reached() => File.WriteAllText(Path.Combine(directory, "fault-reached"), "");
    void Die() { Reached(); Process.GetCurrentProcess().Kill(); Thread.Sleep(Timeout.Infinite); }

    var store = Destination.Create(kind, directory, fault == "kill-mid-write" ? Die : () => { });
    var log = new Recording(store, directory, async () =>
    {
        // Runs after the destination has committed and before the activity returns.
        if (fault == "kill-after-commit") Die();
        Reached();
        stop.Cancel();
        if (fault == "shutdown-after-commit")
            await Task.Delay(Timeout.Infinite, ActivityExecutionContext.Current.CancellationToken);
        else
            await Task.Delay(Timeout.Infinite); // silent: ignores cancellation until killed
    });

    using var worker = new TemporalWorker(client, WorkerOptions(queue, log));
    try { await worker.ExecuteAsync(stop.Token); } catch (OperationCanceledException) { }
}

public sealed record Result(string Destination, string Fault, int Attempts, int Effects, string Cause, string Status);

public sealed class Recording(IChangeLog inner, string directory, Func<Task>? afterCommit = null) : IChangeLog
{
    public async Task<string> ApplyOnceAsync(string operationId, string plan)
    {
        File.AppendAllText(Path.Combine(directory, "attempts.log"),
            ActivityExecutionContext.Current.Info.Attempt + "\n");
        string receipt = await inner.ApplyOnceAsync(operationId, plan);
        if (afterCommit is not null) await afterCommit();
        return receipt;
    }
}

public sealed class PlanClient : IChatClient
{
    public Task<ChatResponse> GetResponseAsync(IEnumerable<ChatMessage> messages, ChatOptions? options = null,
        CancellationToken cancellationToken = default) =>
        Task.FromResult(new ChatResponse(new ChatMessage(ChatRole.Assistant, "plan")));

    public IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(IEnumerable<ChatMessage> messages,
        ChatOptions? options = null, CancellationToken cancellationToken = default) => throw new NotSupportedException();

    public object? GetService(Type serviceType, object? serviceKey = null) => null;

    public void Dispose() { }
}
