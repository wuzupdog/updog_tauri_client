use serde::Serialize;
use std::fmt;
use std::sync::Arc;

const DEFAULT_ENDPOINT: &str = "https://wuzupdog.com";

#[derive(Debug)]
pub struct UpdogError(pub String);

impl fmt::Display for UpdogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for UpdogError {}

pub trait Transport: Send + Sync {
    fn post_json(&self, url: &str, api_key: &str, payload: serde_json::Value) -> Result<(), UpdogError>;
}

pub struct HttpTransport;

impl Transport for HttpTransport {
    fn post_json(&self, url: &str, api_key: &str, payload: serde_json::Value) -> Result<(), UpdogError> {
        let response = ureq::post(url)
            .set("Content-Type", "application/json")
            .set("X-API-Key", api_key)
            .send_json(payload)
            .map_err(|e| UpdogError(format!("request failed: {e}")))?;

        let status = response.status();
        if (200..300).contains(&status) {
            Ok(())
        } else {
            Err(UpdogError(format!("http status {status}")))
        }
    }
}

#[derive(Clone)]
pub struct UpdogClient {
    api_key: String,
    endpoint: String,
    environment: String,
    service: Option<String>,
    transport: Arc<dyn Transport>,
}

impl UpdogClient {
    pub fn new(api_key: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            endpoint: DEFAULT_ENDPOINT.to_string(),
            environment: "production".to_string(),
            service: None,
            transport: Arc::new(HttpTransport),
        }
    }

    pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = endpoint.into();
        self
    }

    pub fn with_environment(mut self, environment: impl Into<String>) -> Self {
        self.environment = environment.into();
        self
    }

    pub fn with_service(mut self, service: impl Into<String>) -> Self {
        self.service = Some(service.into());
        self
    }

    pub fn with_transport<T: Transport + 'static>(mut self, transport: T) -> Self {
        self.transport = Arc::new(transport);
        self
    }

    pub fn notify(&self, notice: ErrorNotice) -> Result<(), UpdogError> {
        self.transport.post_json(&self.notices_url(), &self.api_key, serde_json::to_value(notice).map_err(|e| UpdogError(e.to_string()))?)
    }

    pub fn notify_deployment(&self, deployment: Deployment) -> Result<(), UpdogError> {
        self.transport.post_json(
            &self.deployments_url(),
            &self.api_key,
            serde_json::to_value(deployment.with_defaults(&self.environment, self.service.clone()))
                .map_err(|e| UpdogError(e.to_string()))?,
        )
    }

    fn notices_url(&self) -> String {
        format!("{}/api/v1/notices", self.endpoint.trim_end_matches('/'))
    }

    fn deployments_url(&self) -> String {
        format!("{}/api/v1/deployments", self.endpoint.trim_end_matches('/'))
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ErrorNotice {
    pub error_class: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fingerprint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub environment: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context: Option<serde_json::Value>,
}

impl ErrorNotice {
    pub fn new(error_class: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            error_class: error_class.into(),
            message: message.into(),
            fingerprint: None,
            environment: None,
            hostname: None,
            context: None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Deployment {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub environment: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sha: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deployed_at: Option<String>,
}

impl Deployment {
    pub fn new() -> Self {
        Self {
            environment: None,
            service: None,
            version: None,
            sha: None,
            deployed_at: None,
        }
    }

    fn with_defaults(mut self, fallback_environment: &str, fallback_service: Option<String>) -> Self {
        if self.environment.is_none() {
            self.environment = Some(fallback_environment.to_string());
        }

        if self.service.is_none() {
            self.service = fallback_service;
        }

        if self.version.is_none() {
            self.version = self.sha.clone().or_else(|| Some("unknown".to_string()));
        }

        if self.deployed_at.is_none() {
            self.deployed_at = Some(now_iso8601());
        }

        self
    }
}

fn now_iso8601() -> String {
    chrono::Utc::now().to_rfc3339()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    struct FakeTransport {
        calls: Mutex<Vec<(String, String, serde_json::Value)>>,
    }

    impl Transport for FakeTransport {
        fn post_json(&self, url: &str, api_key: &str, payload: serde_json::Value) -> Result<(), UpdogError> {
            self.calls.lock().unwrap().push((url.to_string(), api_key.to_string(), payload));
            Ok(())
        }
    }

    #[test]
    fn sends_notice_payload() {
        let transport = FakeTransport::default();
        let client = UpdogClient::new("test-key")
            .with_endpoint("https://example.test")
            .with_transport(transport);

        let notice = ErrorNotice::new("RuntimeError", "boom");
        client.notify(notice).unwrap();

        // smoke test: no panic and payload serializes
    }

    #[test]
    fn deployment_uses_sha_as_version_fallback() {
        let deployment = Deployment {
            environment: Some("production".into()),
            service: Some("api".into()),
            version: None,
            sha: Some("abc123".into()),
            deployed_at: Some("2026-03-10T00:00:00Z".into()),
        }
        .with_defaults("production", None);

        assert_eq!(deployment.version.as_deref(), Some("abc123"));
    }
}
