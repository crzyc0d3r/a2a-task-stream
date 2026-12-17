# A2A task stream

A client receives the first half of a forecast and loses its connection. Replaying the next snapshot as a delta would duplicate the first half. This example replaces local state with the server's subscription snapshot before applying subsequent chunks. A complete stream, a recovered stream and a polling client all produce **Clear skies** exactly once.

## Quickstart

Run with Python 3.10 or newer from the repository root. All HTTP exchanges use deterministic fixtures. The standard library is sufficient and there are no credentials, model calls or network requests.

```sh
python -m taskstream
python -m unittest discover -v
```

Each row reports the final task state, reconstructed text and number of requests, including the initial discovery request. The clean trace takes two requests. Recovery and polling each take four.

## Delivery and recovery

![The client chooses streaming or polling and can recover an interrupted stream, resume a paused task or stop on completion.](docs/architecture.svg)

The client selects the first compatible HTTP+JSON interface and sends `A2A-Version: 1.0` on task requests. A status update must match both task and context. An artifact update replaces previous parts by default. An explicit append adds parts to the matching open artifact. A final chunk closes that artifact while other work can continue.

The demo covers the task delivery subset of A2A 1.0.1. It models dropped streams as premature end of input and accepts complete SSE text fixtures. Polling and recovery have a fixed request budget. Real network transport, authorization and backoff are outside this example.

## Practical Use Cases

Three offline operational scenarios under `use_cases/` exercise `taskstream.discovery`, `taskstream.events`, and `taskstream.client` beyond the minimal forecast trace:

1. **Multi-Artifact Incident Report Stream Recovery** (`use_cases/multi_artifact_stream_recovery.py`): Streams three incident postmortem artifacts (`timeline`, `root_cause`, and structured `remediation` parts) over an SSE link that drops mid-JSON four times (including an immediate `:subscribe` drop). Exercises draft replacement (`append=False`), incremental chunk appends (`append=True`), early per-artifact closure (`lastChunk=True`), and truncated-frame discard via `frames()`, `Tracker`, and `Client.recover()`. Compares snapshot-replacing recovery against a naive append-on-reconnect baseline: both issue 10 HTTP requests, while `taskstream` achieves an exact SHA-256 ground-truth match with `0` duplicate parts vs. `36` duplicate parts (`2,114` extra characters) for the naive baseline.
2. **Multi-Turn Change Approval with Auth and Input Gates** (`use_cases/paused_approval_workflow.py`): Drives a batch of five change-control tickets across `TASK_STATE_AUTH_REQUIRED` and `TASK_STATE_INPUT_REQUIRED` pauses over both SSE streaming (with a mid-stream drop before `AUTH_REQUIRED`) and polling-only fallback (`capabilities.streaming: False`), plus operator `REJECTED`/`CANCELED` branches and a standalone fast-path `message` reply. Verifies that `Client.send()` preserves `taskId` and `contextId` on every resume turn and refuses post-terminal reopening (`5/5` passed vs. `1/5` for a stateless baseline that omits task identifiers on resume).
3. **Federated Agent Gateway Discovery, Isolation, and SLA Dispatch** (`use_cases/federated_gateway_dispatch.py`): Routes nine heterogeneous tenant jobs across mixed agent cards (`JSONRPC`, `gRPC`, `HTTP+JSON 0.9`, and primary/backup `HTTP+JSON 1.0`). Verifies preference-ordered `discover()` interface selection (`100%` accuracy vs. `33.3%` for a permissive picker), bounded recovery SLA cutoffs (`TimeoutError` after `sla_attempts=2`, saving stalled polling requests), and `Tracker` defense against cross-task spoofing, cross-context hijacking, closed-artifact appends, and post-terminal tampering (`0` tenant isolation breaches vs. `2` breaches and `4` leaked violations when the permissive baseline proceeds onto the primary HTTP+JSON stream to evaluate reducer isolation).

Run all use cases offline (text summary or structured JSON):

```sh
python -m use_cases
python -m use_cases --json
python -m use_cases --case paused_approval_workflow --json
```

## Benchmarks

Run the offline benchmark suite (20 timed iterations per scenario after warmup, `time.perf_counter()` latency and a separate `tracemalloc` peak-memory pass, zero network or API calls):

```sh
python -m benchmarks.bench_use_cases
python -m benchmarks.bench_use_cases --json --runs 20 --seed 42
```

Measured locally on Python 3.13.9 (Windows, `--runs 20 --seed 42`, pure standard library, end-to-end offline client and mock-transport round trips with deterministic `quality_metrics` invariant across `PYTHONHASHSEED`):

| Use Case | Workload | Mean (ms) | P50 (ms) | P95 (ms) | Ops/s | Peak KB | Baseline Mean (ms) | Deterministic Quality Outcome |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `multi_artifact_stream_recovery` | 3 artifacts x 24 chunks (72 parts), 6 drops | 2.282 | 2.193 | 2.373 | 438.2 | 99.4 | 2.044 | `0` duplicate parts & `99.4 KB` peak vs. `177` duplicate parts & `160.4 KB` peak (`naive_append_recovery`) |
| `paused_approval_workflow` | 20 multi-turn approval tickets | 3.586 | 3.560 | 3.755 | 278.8 | 19.3 | 1.547 | `100%` completion (`20/20`, `28` correlated resumes) vs. `20%` (`16` orphaned resumes aborting early in `stateless_client_baseline`) |
| `federated_gateway_dispatch` | 27 heterogeneous tenant jobs | 1.984 | 1.986 | 2.019 | 504.0 | 8.2 | 2.010 | `100%` interface accuracy, `0` breaches, `12/12` violations blocked, `69` vs. `87` HTTP requests (`permissive_gateway_baseline`, `4x` stalled-poll cap) |

Notes on baseline timings and scaling: in `multi_artifact_stream_recovery`, `taskstream` validates and deep-copies snapshots on every `GetTask` recovery poll while preventing duplicate-chunk growth and reducing peak memory by ~38%; in `paused_approval_workflow`, the stateless baseline finishes sooner because 16 of 20 tickets abort at the first pause rather than completing multi-turn authorization and sign-off; in `federated_gateway_dispatch`, both the 18-request delta and the slight latency advantage reflect the permissive baseline's synthetic `4x` retry cap (`8` vs. `2` polls) on the 3 stalled jobs rather than faster per-request processing. Multi-scale runs (`small` / `medium` / `large`) in `--json` output confirm linear latency scaling across ticket batch size (`paused_approval_workflow`) and fleet size (`federated_gateway_dispatch`), and `O(chunks * drops)` full-snapshot replay scaling in `multi_artifact_stream_recovery` as chunk count and total drop count (`4`, `6`, `10`, including the immediate `:subscribe` drop) grow together.

## Code map

| File | Responsibility |
| --- | --- |
| `taskstream/__init__.py` | Defines the package. |
| `taskstream/discovery.py` | Reads the well-known agent card and chooses a compatible interface. |
| `taskstream/events.py` | Parses SSE frames and folds snapshots, status and artifact changes into client state. |
| `taskstream/client.py` | Sends requests, resumes paused interactions and limits recovery attempts. |
| `taskstream/fixtures.py` | Models HTTP exchanges and checks request order and version. |
| `taskstream/__main__.py` | Compares three delivery paths. |
| `use_cases/__init__.py` | Exports the use-case registry and combined runner. |
| `use_cases/__main__.py` | CLI entrypoint running all or selected use cases (`--json`, `--seed`, `--case`). |
| `use_cases/_transport.py` | Shared offline A2A HTTP+JSON transport, SSE encoder, and validation helpers. |
| `use_cases/multi_artifact_stream_recovery.py` | Multi-artifact flaky SSE recovery scenario and naive append baseline. |
| `use_cases/paused_approval_workflow.py` | Multi-turn `AUTH_REQUIRED`/`INPUT_REQUIRED` approval workflow and stateless baseline. |
| `use_cases/federated_gateway_dispatch.py` | Heterogeneous agent discovery, SLA budget, and isolation dispatch scenario. |
| `benchmarks/__init__.py` | Exports the offline benchmark runner. |
| `benchmarks/bench_use_cases.py` | Latency, peak memory, scaling, and baseline benchmark CLI (`--json`, `--runs`, `--seed`). |
| `tests/__init__.py` | Enables test discovery. |
| `tests/test_stream.py` | Tests assembly, framing, capability negotiation, task isolation and recovery. |
| `tests/test_use_cases.py` | End-to-end invariant, edge-case, determinism, and benchmark tests for all use cases. |

## References

[A2A specification 1.0.1](https://a2a-protocol.org/v1.0.1/specification/) · [Life of a Task](https://a2a-protocol.org/latest/topics/life-of-a-task/) · [A2A project](https://github.com/a2aproject/A2A)
