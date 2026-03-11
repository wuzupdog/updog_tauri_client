# updog_tauri_client

Rust/Tauri client for [Updog](https://wuzupdog.com) error and deployment reporting.

## Install

Add to your `Cargo.toml`:

```toml
[dependencies]
updog_tauri_client = { git = "https://github.com/wuzupdog/updog_tauri_client" }
```

## Basic usage

```rust
use updog_tauri_client::{UpdogClient, ErrorNotice, Deployment};

let client = UpdogClient::new(std::env::var("UPDOG_API_KEY")?)
    .with_endpoint("https://wuzupdog.com")
    .with_environment("production")
    .with_service("launcher");

client.notify(ErrorNotice::new("LaunchError", "game binary missing"))?;

client.notify_deployment(Deployment {
    environment: Some("production".into()),
    service: Some("launcher".into()),
    version: None,
    sha: Some("abc123".into()),
    deployed_at: None,
})?;
```

## Notes

- `notify` sends error notices to `/api/v1/notices`
- `notify_deployment` sends deployment markers to `/api/v1/deployments`
- For deployments, if `version` is omitted and `sha` is set, `version` falls back to `sha`.
