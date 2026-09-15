# updog_tauri_client

Rust/Tauri client for [Updog](https://wuzupdog.com) error, metric, and deployment reporting.

## Install

Add to your `Cargo.toml`:

```toml
[dependencies]
updog_tauri_client = { git = "https://github.com/wuzupdog/updog_tauri_client", tag = "v0.3.1" }
```

## Basic usage

```rust
use std::time::Duration;
use updog_tauri_client::{Deployment, ErrorNotice, Metric, UpdogClient};

let client = UpdogClient::new(std::env::var("UPDOG_API_KEY")?)
    .with_endpoint("https://wuzupdog.com")
    .with_environment("production")
    .with_service("launcher")
    .with_hostname("launcher-01");

client.notify(ErrorNotice::new("LaunchError", "game binary missing"))?;
client.report_metric(Metric::gauge("launcher.queue_depth", 12.0))?;

client.notify_deployment(Deployment {
    environment: Some("production".into()),
    service: Some("launcher".into()),
    version: None,
    sha: Some("abc123".into()),
    deployed_at: None,
})?;

client.flush(Duration::from_secs(5))?;
```

## Notes

- `notify`, `report_metric`, and `notify_deployment` only enqueue, so application threads never wait for HTTP
- A single worker bulk-sends errors to `/api/v1/notices/bulk`; deployments use `/api/v1/deployments`
- Metrics are bulk-sent to `/api/v1/metrics` and are lower priority than errors or deployments when the bounded queue is full
- For deployments, if `version` is omitted and `sha` is set, `version` falls back to `sha`.
- `with_hostname(...)` overrides the host identity attached to errors and metrics; otherwise the client falls back to `HOSTNAME` or `COMPUTERNAME`.

The default in-memory queue is bounded to 2,048 records, 8 MiB total, and 64 KiB per record. It flushes every five seconds in batches of up to 512 records or 512 KiB. Errors and deployments can evict lower-priority metrics; errors can also evict deployment markers. Otherwise, full queues drop new telemetry instead of blocking or growing without limit. No disk spool is enabled by default.

The built-in transport retries network failures, `408`, `429`, and `5xx` three times with full-jitter exponential backoff. It honors `Retry-After`, preserves a stable request ID across retries, splits a batch after `413`, and does not retry permanent client errors.

Use `flush(Duration)` for short-lived processes, `delivery_stats()` for queue/delivery counters, and `shutdown(Duration)` for an explicit bounded shutdown. Dropping the last client handle also attempts a five-second shutdown.
