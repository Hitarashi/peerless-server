use std::{
    future::Future,
    time::{Duration, Instant},
};

#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    #[error("fetch failed after {elapsed_ms}ms: {source}")]
    Fetch {
        elapsed_ms: u64,
        source: reqwest::Error,
    },
    #[error("HTTP {status}")]
    Status { status: u16 },
}

pub trait Transport: Send + Sync {
    fn get_with_headers(
        &self,
        url: &str,
        headers: &[(&str, &str)],
        timeout: Duration,
    ) -> impl Future<Output = Result<String, TransportError>> + Send;
}

#[derive(Clone, Default)]
pub struct ReqwestTransport {
    client: reqwest::Client,
}

impl ReqwestTransport {
    pub fn new() -> Self {
        Self {
            client: reqwest::Client::new(),
        }
    }
}

impl Transport for ReqwestTransport {
    async fn get_with_headers(
        &self,
        url: &str,
        headers: &[(&str, &str)],
        timeout: Duration,
    ) -> Result<String, TransportError> {
        let start = Instant::now();
        let mut request = self.client.get(url).timeout(timeout);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let resp = request
            .send()
            .await
            .map_err(|source| TransportError::Fetch {
                elapsed_ms: start.elapsed().as_millis() as u64,
                source,
            })?;
        let status = resp.status();
        if !status.is_success() {
            return Err(TransportError::Status {
                status: status.as_u16(),
            });
        }
        resp.text().await.map_err(|source| TransportError::Fetch {
            elapsed_ms: start.elapsed().as_millis() as u64,
            source,
        })
    }
}
