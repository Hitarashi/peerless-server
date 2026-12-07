use std::{
    future::Future,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

use regex::Regex;
use tokio::sync::Mutex;

pub const APPLE_MUSIC_BROWSE_URL: &str = "https://music.apple.com/us/browse";
pub const APPLE_MUSIC_ORIGIN: &str = "https://music.apple.com";
pub const APPLE_MUSIC_REFERER: &str = "https://music.apple.com/";
pub const APPLE_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36";

const TOKEN_CACHE_TTL: Duration = Duration::from_secs(24 * 60 * 60);
pub const TOKEN_SCRAPE_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone, Debug)]
struct CachedToken {
    value: String,
    expires_at: Instant,
}

#[derive(Clone, Debug, Default)]
pub struct AppleMusicAuth {
    state: Arc<Mutex<Option<CachedToken>>>,
}

impl AppleMusicAuth {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn with_static_token(token: impl Into<String>) -> Self {
        let auth = Self::new();
        let mut guard = auth.state.lock().await;
        *guard = Some(CachedToken {
            value: token.into(),
            expires_at: Instant::now() + TOKEN_CACHE_TTL,
        });
        drop(guard);
        auth
    }

    pub async fn token<F, Fut, E>(&self, fetch_text: F) -> Result<String, E>
    where
        F: Fn(String) -> Fut,
        Fut: Future<Output = Result<String, E>>,
        E: From<TokenScrapeError>,
    {
        self.get_or_refresh(None, fetch_text).await
    }

    pub async fn refresh_after_unauthorized<F, Fut, E>(
        &self,
        rejected_token: &str,
        fetch_text: F,
    ) -> Result<String, E>
    where
        F: Fn(String) -> Fut,
        Fut: Future<Output = Result<String, E>>,
        E: From<TokenScrapeError>,
    {
        self.get_or_refresh(Some(rejected_token), fetch_text).await
    }

    async fn get_or_refresh<F, Fut, E>(
        &self,
        rejected_token: Option<&str>,
        fetch_text: F,
    ) -> Result<String, E>
    where
        F: Fn(String) -> Fut,
        Fut: Future<Output = Result<String, E>>,
        E: From<TokenScrapeError>,
    {
        let mut guard = self.state.lock().await;
        let now = Instant::now();
        if let Some(cached) = guard.as_ref()
            && now < cached.expires_at
            && rejected_token != Some(cached.value.as_str())
        {
            return Ok(cached.value.clone());
        }

        let scraped = scrape_developer_token(&fetch_text).await?;
        *guard = Some(CachedToken {
            value: scraped.clone(),
            expires_at: Instant::now() + TOKEN_CACHE_TTL,
        });
        Ok(scraped)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum TokenScrapeError {
    #[error("No Apple Music index JS asset found on browse page")]
    MissingAssetPath,
    #[error("No Apple Music developer JWT found in asset bundle")]
    MissingDeveloperToken,
}

async fn scrape_developer_token<F, Fut, E>(fetch_text: &F) -> Result<String, E>
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<String, E>>,
    E: From<TokenScrapeError>,
{
    let browse_html = fetch_text(APPLE_MUSIC_BROWSE_URL.to_owned()).await?;
    let asset_path = find_asset_path(&browse_html).ok_or(TokenScrapeError::MissingAssetPath)?;
    let asset_url = resolve_asset_url(asset_path);
    let js_bundle = fetch_text(asset_url).await?;
    extract_token_from_bundle(&js_bundle)
        .ok_or(TokenScrapeError::MissingDeveloperToken)
        .map_err(Into::into)
}

pub fn resolve_asset_url(asset_path: &str) -> String {
    if asset_path
        .get(..4)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("http"))
    {
        asset_path.to_owned()
    } else if asset_path.starts_with('/') {
        format!("{APPLE_MUSIC_ORIGIN}{asset_path}")
    } else {
        format!("{APPLE_MUSIC_ORIGIN}/{asset_path}")
    }
}

pub fn find_asset_path(html: &str) -> Option<&str> {
    static ASSET_PATH_RE: OnceLock<Regex> = OnceLock::new();
    let re = ASSET_PATH_RE
        .get_or_init(|| Regex::new(r"(?i)/assets/index[~._-][\da-z_-]+\.js").expect("valid regex"));
    re.find(html).map(|m| m.as_str())
}

pub fn extract_token_from_bundle(js: &str) -> Option<String> {
    if let Some(variable) = find_developer_token_variable(js)
        && let Some(token) = find_variable_assignment(js, variable)
    {
        return Some(token);
    }

    static DIRECT_JWT_RE: OnceLock<Regex> = OnceLock::new();
    let re = DIRECT_JWT_RE.get_or_init(|| {
        Regex::new(r"eyJh[\da-zA-Z_-]*\.[\da-zA-Z_-]+\.[\da-zA-Z_-]+").expect("valid regex")
    });
    re.find(js).map(|m| m.as_str().to_owned())
}

fn find_developer_token_variable(js: &str) -> Option<&str> {
    static DEV_TOKEN_VAR_RE: OnceLock<Regex> = OnceLock::new();
    let marker = "developerToken:";
    let idx = js.find(marker)?;
    let tail_start = idx + marker.len();
    let mut tail_end = (tail_start + 64).min(js.len());
    while !js.is_char_boundary(tail_end) {
        tail_end -= 1;
    }
    let tail = &js[tail_start..tail_end];
    let re =
        DEV_TOKEN_VAR_RE.get_or_init(|| Regex::new(r"(?i)^\s*([\da-z_$]+)").expect("valid regex"));
    re.captures(tail)
        .and_then(|caps| caps.get(1))
        .map(|m| m.as_str())
}

fn find_variable_assignment(js: &str, variable: &str) -> Option<String> {
    let bytes = js.as_bytes();
    let mut search_from = 0usize;
    while let Some(rel) = js[search_from..].find(variable) {
        let start = search_from + rel;
        let mut cursor = start + variable.len();
        while cursor < bytes.len() && bytes[cursor].is_ascii_whitespace() {
            cursor += 1;
        }
        if cursor < bytes.len() && bytes[cursor] == b'=' {
            cursor += 1;
            while cursor < bytes.len() && bytes[cursor].is_ascii_whitespace() {
                cursor += 1;
            }
            if cursor < bytes.len() && (bytes[cursor] == b'"' || bytes[cursor] == b'\'') {
                let quote = bytes[cursor];
                let value_start = cursor + 1;
                if let Some(rel_end) = js[value_start..].find(quote as char) {
                    let token = &js[value_start..value_start + rel_end];
                    if token.starts_with("eyJ") {
                        return Some(token.to_owned());
                    }
                }
            }
        }
        search_from = start + 1;
    }
    None
}

pub fn apple_api_headers(token: &str) -> Vec<(&'static str, String)> {
    vec![
        ("Accept", "application/json".to_owned()),
        ("Authorization", format!("Bearer {token}")),
        ("Origin", APPLE_MUSIC_ORIGIN.to_owned()),
        ("Referer", APPLE_MUSIC_REFERER.to_owned()),
        ("User-Agent", APPLE_USER_AGENT.to_owned()),
    ]
}

pub fn apple_scrape_headers() -> [(&'static str, &'static str); 2] {
    [
        ("Accept", "text/html,application/javascript"),
        ("User-Agent", APPLE_USER_AGENT),
    ]
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn finds_asset_path_and_extracts_variable_or_direct_jwt() {
        let html = r#"<script type="module" crossorigin src="/assets/index~abc123_z.js"></script>"#;
        let path = find_asset_path(html).expect("asset path");
        assert_eq!(path, "/assets/index~abc123_z.js");
        assert_eq!(
            resolve_asset_url(path),
            "https://music.apple.com/assets/index~abc123_z.js"
        );

        let js_var = r#"const tok="eyJhbGciOiJFUzI1NiJ9.eyJpc3MiOiJ0ZXN0In0.sig_var";const cfg={developerToken:tok,app:"music"};"#;
        assert_eq!(
            extract_token_from_bundle(js_var).as_deref(),
            Some("eyJhbGciOiJFUzI1NiJ9.eyJpc3MiOiJ0ZXN0In0.sig_var")
        );

        let js_direct = r#"window.token="eyJhbGciOiJFUzI1NiJ9.eyJpc3MiOiJkaXJlY3QifQ.sig_dir";"#;
        assert_eq!(
            extract_token_from_bundle(js_direct).as_deref(),
            Some("eyJhbGciOiJFUzI1NiJ9.eyJpc3MiOiJkaXJlY3QifQ.sig_dir")
        );
    }

    #[tokio::test]
    async fn caches_and_coalesces_refresh_on_unauthorized() {
        let auth = AppleMusicAuth::new();
        let browse_calls = AtomicUsize::new(0);
        let fetcher = |url: String| {
            let call_idx = if url.ends_with("/us/browse") {
                browse_calls.fetch_add(1, Ordering::SeqCst) + 1
            } else {
                browse_calls.load(Ordering::SeqCst)
            };
            async move {
                if url.ends_with("/us/browse") {
                    Ok::<_, TokenScrapeError>(
                        r#"<script src="/assets/index-v1.js"></script>"#.to_owned(),
                    )
                } else {
                    Ok(format!(
                        r#"var t="eyJhbGciOiJFUzI1NiJ9.eyJ2Ijoi{call_idx}In0.sig{call_idx}";developerToken:t"#
                    ))
                }
            }
        };

        let first = auth.token(fetcher).await.unwrap();
        let second = auth.token(fetcher).await.unwrap();
        assert_eq!(first, second);
        assert_eq!(browse_calls.load(Ordering::SeqCst), 1);

        let refreshed = auth
            .refresh_after_unauthorized(&first, fetcher)
            .await
            .unwrap();
        assert_ne!(refreshed, first);
        assert_eq!(browse_calls.load(Ordering::SeqCst), 2);

        // A concurrent caller reporting the stale `first` token gets `refreshed` without re-scraping.
        let deduplicated = auth
            .refresh_after_unauthorized(&first, fetcher)
            .await
            .unwrap();
        assert_eq!(deduplicated, refreshed);
        assert_eq!(browse_calls.load(Ordering::SeqCst), 2);
    }
}
