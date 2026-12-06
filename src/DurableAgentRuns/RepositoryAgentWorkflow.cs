using Temporalio.Common;
using Temporalio.Workflows;

namespace DurableAgentRuns;

public sealed record ModelCallLimits(
    TimeSpan AttemptTimeout,
    TimeSpan TotalTimeout,
    int MaxAttempts)
{
    public static ModelCallLimits Default { get; } =
        new(TimeSpan.FromMinutes(2), TimeSpan.FromMinutes(8), MaxAttempts: 4);
}

public sealed record AgentJob(
    string Repository,
    string Prompt,
    string OperationId,
    ModelCallLimits Limits,
    TimeSpan? ApplyTimeout = null);

[Workflow]
public sealed class RepositoryAgentWorkflow
{
    private bool _approved;

    [WorkflowRun]
    public async Task<string> RunAsync(AgentJob job)
    {
        // A model call is fallible and non-deterministic, so it runs as an activity.
        string plan = await Workflow.ExecuteActivityAsync(
            (AgentActivities activities) => activities.ProposeChangeAsync(job),
            new ActivityOptions
            {
                StartToCloseTimeout = job.Limits.AttemptTimeout,
                ScheduleToCloseTimeout = job.Limits.TotalTimeout,
                RetryPolicy = new RetryPolicy
                {
                    InitialInterval = TimeSpan.FromSeconds(2),
                    BackoffCoefficient = 2,
                    MaximumInterval = TimeSpan.FromSeconds(30),
                    MaximumAttempts = job.Limits.MaxAttempts,
                    NonRetryableErrorTypes = ["PromptRejectedException"]
                }
            });

        // The workflow can wait here for days; its state lives on the Temporal server.
        await Workflow.WaitConditionAsync(() => _approved);

        return await Workflow.ExecuteActivityAsync(
            (AgentActivities activities) => activities.ApplyChangeAsync(job.OperationId, plan),
            new ActivityOptions { StartToCloseTimeout = job.ApplyTimeout ?? TimeSpan.FromMinutes(1) });
    }

    [WorkflowSignal]
    public Task ApproveAsync()
    {
        _approved = true;
        return Task.CompletedTask;
    }
}
