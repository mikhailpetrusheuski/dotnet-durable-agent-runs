using System.Collections.Concurrent;
using Microsoft.Extensions.AI;
using Temporalio.Activities;

namespace DurableAgentRuns;

public sealed class PromptRejectedException(string message) : Exception(message);

public interface IChangeLog
{
    Task<string> ApplyOnceAsync(string operationId, string plan);
}

public sealed class InMemoryChangeLog : IChangeLog
{
    private readonly ConcurrentDictionary<string, string> _applied = new();

    // Keyed by operation ID, so a retried activity can't apply the same change twice.
    public Task<string> ApplyOnceAsync(string operationId, string plan) =>
        Task.FromResult(_applied.GetOrAdd(operationId, _ => $"applied:{operationId}"));
}

public sealed class AgentActivities(IChatClient chatClient, IChangeLog changeLog)
{
    [Activity]
    public async Task<string> ProposeChangeAsync(AgentJob job)
    {
        ChatResponse response = await chatClient.GetResponseAsync(
            $"Repository: {job.Repository}\n\n{job.Prompt}",
            cancellationToken: ActivityExecutionContext.Current.CancellationToken);

        return response.Text;
    }

    [Activity]
    public Task<string> ApplyChangeAsync(string operationId, string plan) =>
        changeLog.ApplyOnceAsync(operationId, plan);
}
