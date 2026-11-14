# .NET Durable Agent Runs

A small .NET 10 sample that runs an LLM call as a Temporal activity inside a durable workflow, so an agent run survives a worker restart, waits for approval, and applies its change only once.

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![.NET 10](https://img.shields.io/badge/.NET-10-512BD4)](https://dotnet.microsoft.com/)
[![Stars](https://img.shields.io/github/stars/mikhailpetrusheuski/dotnet-durable-agent-runs?style=social)](https://github.com/mikhailpetrusheuski/dotnet-durable-agent-runs/stargazers)

Read the write-up: [Temporal Makes .NET Agent Runs Survive Process Restarts](https://medium.com/@mikhail.petrusheuski/temporal-makes-net-agent-runs-survive-process-restarts-880fa1acdb64).

## What the tests check

The tests run against a local Temporal server, which the SDK downloads on first use, with a scripted `IChatClient` that counts calls.

| Test | Result |
| --- | --- |
| Completed model call, then worker restart | The model is called once; the workflow continues from history |
| Worker stops during a model call | The call runs again after the attempt timeout: two calls, so two charges on a real provider |
| Prompt rejected | `NonRetryableErrorTypes` matches the class name `PromptRejectedException`; one call |
| Two transient failures | Retried; three calls, then success |

## Files

| File | Purpose |
| --- | --- |
| `src/DurableAgentRuns/RepositoryAgentWorkflow.cs` | The workflow, its retry and timeout policy, and the approval signal |
| `src/DurableAgentRuns/AgentActivities.cs` | The model call and an apply step keyed by operation ID |
| `src/DurableAgentRuns/Program.cs` | A runnable demo with a stand-in chat client |
| `tests/DurableAgentRuns.Tests` | The four behavior tests |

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
