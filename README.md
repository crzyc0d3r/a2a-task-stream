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

```mermaid
flowchart TD
    A[Read agent card] --> B{Streaming enabled?}
    B -->|Yes| C[Read SSE frames]
    B -->|No| D[Send message and poll task]
    C --> E{Result state}
    D --> E
    E -->|Interrupted connection| F[Get current task]
    F -->|Still active| G[Subscribe and replace snapshot]
    G --> C
    F -->|Paused or terminal| E
    E -->|Input or authorization needed| H[Resume with original identifiers]
    H --> B
    E -->|Message or terminal task| I[Stop]
    E -->|Polling still active| J[Get next task snapshot]
    J --> E
```

The client selects the first compatible HTTP+JSON interface and sends `A2A-Version: 1.0` on task requests. A status update must match both task and context. An artifact update replaces previous parts by default. An explicit append adds parts to the matching open artifact. A final chunk closes that artifact while other work can continue.

The demo covers the task delivery subset of A2A 1.0.1. It models dropped streams as premature end of input and accepts complete SSE text fixtures. Polling and recovery have a fixed request budget. Real network transport, authorization and backoff are outside this example.

## Code map

| File | Responsibility |
| --- | --- |
| `taskstream/__init__.py` | Defines the package. |
| `taskstream/discovery.py` | Reads the well-known agent card and chooses a compatible interface. |
| `taskstream/events.py` | Parses SSE frames and folds snapshots, status and artifact changes into client state. |
| `taskstream/client.py` | Sends requests, resumes paused interactions and limits recovery attempts. |
| `taskstream/fixtures.py` | Models HTTP exchanges and checks request order and version. |
| `taskstream/__main__.py` | Compares three delivery paths. |
| `tests/__init__.py` | Enables test discovery. |
| `tests/test_stream.py` | Tests assembly, framing, capability negotiation, task isolation and recovery. |

## References

[A2A specification 1.0.1](https://a2a-protocol.org/v1.0.1/specification/) · [Life of a Task](https://a2a-protocol.org/latest/topics/life-of-a-task/) · [A2A project](https://github.com/a2aproject/A2A)
