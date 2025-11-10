# Conduit

Type-safe sequential and streaming pipelines with built-in retry, timeout, and rollback capabilities.

## Features

- **Two Pipeline Types**: Sequential for batch processing, streaming for concurrent chunk processing.
- **Type-Safe Composition**: Chain stages together with compile-time type checking.
- **Automatic Retry Logic**: Configurable retry attempts with exponential or fixed backoff.
- **Timeout Enforcement**: Per-stage/chunk timeout protection with abort signal propagation.
- **Rollback Support**: Automatic rollback of completed stages on pipeline failure (sequential only).
- **Concurrent Processing**: Stream data through stages with automatic backpressure handling.
- **Shared Context**: Inter-stage communication through a persistent key-value store.
- **Graceful Cancellation**: Integrated abort signal handling throughout the pipeline.

## License

MIT
