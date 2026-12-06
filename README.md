# .NET Durable Agent Runs

A small .NET 10 sample that runs an LLM call as a Temporal activity inside a durable workflow, so an agent run survives a worker restart, waits for approval, and applies its change only once.

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![.NET 10](https://img.shields.io/badge/.NET-10-512BD4)](https://dotnet.microsoft.com/)
[![Stars](https://img.shields.io/github/stars/mikhailpetrusheuski/dotnet-durable-agent-runs?style=social)](https://github.com/mikhailpetrusheuski/dotnet-durable-agent-runs/stargazers)

Read the write-up: [Temporal Makes .NET Agent Runs Survive Process Restarts](https://medium.com/@mikhail.petrusheuski/temporal-makes-net-agent-runs-survive-process-restarts-880fa1acdb64).

Follow-up with the evaluation: [The Workflow Completed. The Write Happened Twice, Once, or Never](https://medium.com/techflows/the-workflow-completed-the-write-happened-twice-once-or-never-c5d74ec8020f).

## What the tests check

The tests run against a local Temporal server, which the SDK downloads on first use, with a scripted `IChatClient` that counts calls.

| Test | Result |
| --- | --- |
| Completed model call, then worker restart | The model is called once; the workflow continues from history |
| Worker shuts down during a model call | The worker reports the failure and the call is retried: two calls, so two charges on a real provider |
| Prompt rejected | `NonRetryableErrorTypes` matches the class name `PromptRejectedException`; one call |
| Two transient failures | Retried; three calls, then success |
| Write commits, no result is ever reported, store keyed by operation ID | The attempt times out and runs again: two attempts, one effect |
| Same, with the key removed (control) | Two attempts, two effects |

The last two use a file-backed change log, so each worker has its own store object over the same files. It stands in for a durable destination and is not a database. The first worker stops polling while its activity stays stuck; no process is killed.

## Evaluation: twice, once, or never

```bash
dotnet run --project eval/LostAckEval -c Release -- 20
```

Three destinations: `no-key` (control, writes on every call), `claim-then-write` (records the operation ID, then writes, as two steps) and `one-transaction` (ID and effect in one SQLite transaction). Four failures of the first worker, which runs as a separate process: graceful shutdown after the write, a silent hang after the write, `Process.Kill` after the write, and `Process.Kill` between recording the ID and writing. A replacement worker finishes each run.

20 runs per combination (240 in total), Temporalio 1.22.0, .NET 10, Temporal CLI 1.10.1 (Server 1.32.2), Windows. Every run made two attempts and the workflow completed.

```text
destination       failure                effects  retry cause
no-key            shutdown-after-commit  2        reported failure
no-key            silent-after-commit    2        timeout
no-key            kill-after-commit      2        timeout
no-key            kill-mid-write         1        timeout

claim-then-write  shutdown-after-commit  1        reported failure
claim-then-write  silent-after-commit    1        timeout
claim-then-write  kill-after-commit      1        timeout
claim-then-write  kill-mid-write         0        timeout

one-transaction   shutdown-after-commit  1        reported failure
one-transaction   silent-after-commit    1        timeout
one-transaction   kill-after-commit      1        timeout
one-transaction   kill-mid-write         1        timeout
```

The fault points are deterministic. The repeats show the harness is stable, not how often these faults happen. The `Retry_after_commit_without_acknowledgment` test uses the claim-then-write pattern and does not cover a crash between its two steps.

## Files

| File | Purpose |
| --- | --- |
| `src/DurableAgentRuns/RepositoryAgentWorkflow.cs` | The workflow, its retry and timeout policy, and the approval signal |
| `src/DurableAgentRuns/AgentActivities.cs` | The model call and an apply step keyed by operation ID |
| `src/DurableAgentRuns/Program.cs` | A runnable demo with a stand-in chat client |
| `tests/DurableAgentRuns.Tests` | The six behavior tests |
| `eval/LostAckEval` | The failure matrix with a separate, killable worker process |

## Requirements

- .NET 10 SDK
- For `Program.cs`: the Temporal CLI (`temporal server start-dev`)

## Run

```bash
dotnet test
```

To run the demo, start `temporal server start-dev` in another terminal, then:

```bash
dotnet run --project src/DurableAgentRuns
```

Replace `DemoChatClient` in `Program.cs` with any Microsoft.Extensions.AI `IChatClient`. If your model client retries on its own, turn that off so Temporal's limits are the only ones.

## License

[MIT](LICENSE)
