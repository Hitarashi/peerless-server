use std::{
    collections::HashMap,
    future::Future,
    time::{Duration, Instant},
};

use music::{PlaylistData, PlaylistTrack, url::urlencode};
use serde_json::Value;

use crate::catalog::auth::{
    AppleMusicAuth, TOKEN_SCRAPE_TIMEOUT, TokenScrapeError, apple_api_headers, apple_scrape_headers,
};

const AMP_API_BASE: &str = "https://amp-api.music.apple.com";
const SONGS_BATCH_LIMIT: usize = 300;

#[derive(Debug, thiserror::Error)]
pub enum PlaylistError {
    #[error("Apple Music playlist lookup timed out after {elapsed_ms}ms: {message}")]
    TimedOut { elapsed_ms: u64, message: String },
    #[error("Playlist {playlist_id} not found on storefront '{storefront}'")]
    NotFound {
        playlist_id: String,
        storefront: String,
    },
    #[error("Apple Music API returned HTTP {status}")]
    Http { status: u16 },
    #[error("No playlist found matching ID {playlist_id}")]
    NoData { playlist_id: String },
    #[error("Apple Music developer token error: {0}")]
    Token(#[from] TokenScrapeError),
    #[error("{0}")]
    Other(String),
}

pub type Header = (String, String);

pub trait PlaylistHttp: Send + Sync {
    fn get(
        &self,
        url: &str,
        headers: &[Header],
        timeout: Duration,
    ) -> impl Future<Output = Result<String, PlaylistHttpError>> + Send;
}

#[derive(Debug, thiserror::Error)]
pub enum PlaylistHttpError {
    #[error("request failed: {0}")]
    Network(String),
    #[error("HTTP {0}")]
    Status(u16),
}

#[derive(Clone, Default)]
pub struct ReqwestPlaylistHttp {
    client: reqwest::Client,
}

impl ReqwestPlaylistHttp {
    pub fn new() -> Self {
        Self {
            client: reqwest::Client::new(),
        }
    }
}

impl PlaylistHttp for ReqwestPlaylistHttp {
    async fn get(
        &self,
        url: &str,
        headers: &[Header],
        timeout: Duration,
    ) -> Result<String, PlaylistHttpError> {
        let mut request = self.client.get(url).timeout(timeout);
        for (name, value) in headers {
            request = request.header(name, value);
        }
        let response = request
            .send()
            .await
            .map_err(|error| PlaylistHttpError::Network(error.to_string()))?;
        let status = response.status().as_u16();
        if !(200..300).contains(&status) {
            return Err(PlaylistHttpError::Status(status));
        }
        response
            .text()
            .await
            .map_err(|error| PlaylistHttpError::Network(error.to_string()))
    }
}

#[derive(Debug)]
pub struct PlaylistClient<H: PlaylistHttp> {
    http: H,
    auth: AppleMusicAuth,
}

impl<H: PlaylistHttp> PlaylistClient<H> {
    pub fn new(http: H) -> Self {
        Self::with_auth(http, AppleMusicAuth::new())
    }

    pub fn with_auth(http: H, auth: AppleMusicAuth) -> Self {
        Self { http, auth }
    }

    pub async fn fetch_playlist_tracks(
        &self,
        playlist_id: &str,
        storefront: &str,
    ) -> Result<PlaylistData, PlaylistError> {
        let storefront = normalize_storefront(storefront);
        match self.fetch_playlist_internal(playlist_id, &storefront).await {
            Ok(data) => Ok(data),
            Err(error) if storefront != "us" => {
                tracing::debug!(
                    playlist_id,
                    "Retrying Apple Music playlist lookup on US storefront"
                );
                self.fetch_playlist_internal(playlist_id, "us")
                    .await
                    .or(Err(error))
            }
            Err(error) => Err(error),
        }
    }

    async fn fetch_playlist_internal(
        &self,
        playlist_id: &str,
        storefront: &str,
    ) -> Result<PlaylistData, PlaylistError> {
        let detail_url = format!(
            "{AMP_API_BASE}/v1/catalog/{}/playlists/{}?include=tracks",
            urlencode(storefront),
            urlencode(playlist_id),
        );
        let response = self
            .get_json(
                &detail_url,
                Duration::from_secs(20),
                playlist_id,
                storefront,
            )
            .await?;
        let playlist = first_data_resource(&response).ok_or_else(|| PlaylistError::NoData {
            playlist_id: playlist_id.to_owned(),
        })?;
        let attrs = playlist.get("attributes").unwrap_or(playlist);
        let title = attrs
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .unwrap_or("Untitled Playlist")
            .to_owned();
        let curator_name = attrs
            .get("curatorName")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        let description = attrs
            .pointer("/description/standard")
            .or_else(|| attrs.pointer("/description/short"))
            .or_else(|| attrs.get("description"))
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);

        let mut tracks = Vec::new();
        if let Some(items) = playlist
            .pointer("/relationships/tracks/data")
            .and_then(Value::as_array)
        {
            tracks.extend(items.iter().filter_map(map_track));
        }

        let mut page_url = detail_url;
        let mut next = playlist
            .pointer("/relationships/tracks/next")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);

        for _ in 0..101 {
            let Some(next_path) = next.take() else {
                break;
            };
            let next_url = next_url_from(&page_url, &next_path);
            let page = match self
                .get_json(&next_url, Duration::from_secs(15), playlist_id, storefront)
                .await
            {
                Ok(page) => page,
                Err(error) => {
                    tracing::warn!(playlist_id, error = %error, "Could not fetch next playlist page");
                    break;
                }
            };
            append_page_tracks(&page, &mut tracks);
            page_url = next_url;
            next = page
                .get("next")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned);
        }

        tracing::info!(
            playlist_id,
            curator = curator_name.as_deref().unwrap_or_default(),
            track_count = tracks.len(),
            title = %title,
            "Apple Music playlist resolved"
        );
        Ok(PlaylistData {
            id: playlist_id.to_owned(),
            title,
            curator_name,
            description,
            tracks,
        })
    }

    pub async fn fetch_songs_isrc(
        &self,
        song_ids: &[String],
        storefront: &str,
    ) -> Result<HashMap<String, String>, PlaylistError> {
        let storefront = normalize_storefront(storefront);
        let mut out = HashMap::new();
        let cleaned: Vec<String> = song_ids
            .iter()
            .map(|id| id.trim().to_owned())
            .filter(|id| !id.is_empty())
            .collect();
        if cleaned.is_empty() {
            return Ok(out);
        }

        for chunk in cleaned.chunks(SONGS_BATCH_LIMIT) {
            self.fetch_songs_isrc_chunk(chunk, &storefront, &mut out)
                .await?;
        }
        if out.len() < cleaned.len() && storefront != "us" {
            let missing: Vec<String> = cleaned
                .into_iter()
                .filter(|id| !out.contains_key(id))
                .collect();
            for chunk in missing.chunks(SONGS_BATCH_LIMIT) {
                let _ = self.fetch_songs_isrc_chunk(chunk, "us", &mut out).await;
            }
        }
        Ok(out)
    }

    async fn fetch_songs_isrc_chunk(
        &self,
        ids: &[String],
        storefront: &str,
        out: &mut HashMap<String, String>,
    ) -> Result<(), PlaylistError> {
        let url = format!(
            "{AMP_API_BASE}/v1/catalog/{}?ids[songs]={}",
            urlencode(storefront),
            urlencode(&ids.join(",")),
        );
        let response = match self
            .get_json(&url, Duration::from_secs(20), "batch-isrc", storefront)
            .await
        {
            Ok(val) => val,
            Err(PlaylistError::NotFound { .. }) => return Ok(()),
            Err(error) => return Err(error),
        };
        if let Some(items) = response.get("data").and_then(Value::as_array) {
            for item in items {
                let Some(id) = item
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };
                if let Some(isrc) = item
                    .get("attributes")
                    .unwrap_or(item)
                    .get("isrc")
                    .and_then(Value::as_str)
                    .filter(|isrc| !isrc.is_empty())
                {
                    out.insert(id.to_owned(), isrc.to_owned());
                }
            }
        }
        Ok(())
    }

    pub async fn fetch_song_isrc(
        &self,
        song_id: &str,
        storefront: &str,
    ) -> Result<Option<String>, PlaylistError> {
        let storefront = normalize_storefront(storefront);
        let url = format!(
            "{AMP_API_BASE}/v1/catalog/{}/songs/{}",
            urlencode(&storefront),
            urlencode(song_id),
        );
        let response = self
            .get_json(&url, Duration::from_secs(20), song_id, &storefront)
            .await?;
        let Some(track) = first_data_resource(&response) else {
            return Ok(None);
        };
        Ok(track
            .get("attributes")
            .unwrap_or(track)
            .get("isrc")
            .and_then(Value::as_str)
            .filter(|isrc| !isrc.is_empty())
            .map(ToOwned::to_owned))
    }

    pub async fn fetch_song_meta(
        &self,
        song_id: &str,
        storefront: &str,
    ) -> Result<Option<PlaylistTrack>, PlaylistError> {
        let storefront = normalize_storefront(storefront);
        let url = format!(
            "{AMP_API_BASE}/v1/catalog/{}/songs/{}",
            urlencode(&storefront),
            urlencode(song_id),
        );
        let response = match self
            .get_json(&url, Duration::from_secs(20), song_id, &storefront)
            .await
        {
            Ok(val) => val,
            Err(PlaylistError::NotFound { .. }) if storefront != "us" => {
                let us_url = format!("{AMP_API_BASE}/v1/catalog/us/songs/{}", urlencode(song_id),);
                self.get_json(&us_url, Duration::from_secs(20), song_id, "us")
                    .await?
            }
            Err(error) => return Err(error),
        };
        Ok(first_data_resource(&response).and_then(map_track))
    }

    pub async fn search_catalog(
        &self,
        term: &str,
        limit: i64,
        storefront: &str,
    ) -> Result<Vec<PlaylistTrack>, PlaylistError> {
        let storefront = normalize_storefront(storefront);
        let limit = limit.clamp(1, 25);
        let url = format!(
            "{AMP_API_BASE}/v1/catalog/{}/search?term={}&types=songs&limit={limit}",
            urlencode(&storefront),
            urlencode(term),
        );
        let response = self
            .get_json(&url, Duration::from_secs(15), term, &storefront)
            .await?;
        let items = response
            .pointer("/results/songs/data")
            .and_then(Value::as_array);
        let Some(items) = items else {
            return Ok(Vec::new());
        };
        Ok(items.iter().filter_map(map_track).collect())
    }

    async fn fetch_scrape_text(&self, url: String) -> Result<String, PlaylistError> {
        let started_at = Instant::now();
        let headers: Vec<Header> = apple_scrape_headers()
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect();
        self.http
            .get(&url, &headers, TOKEN_SCRAPE_TIMEOUT)
            .await
            .map_err(|error| map_http_error(error, started_at, "token-scrape", "us"))
    }

    async fn get(
        &self,
        url: &str,
        timeout: Duration,
        started_at: Instant,
        resource_id: &str,
        storefront: &str,
    ) -> Result<String, PlaylistError> {
        let mut token = self
            .auth
            .token(|scrape_url| self.fetch_scrape_text(scrape_url))
            .await?;
        let headers: Vec<Header> = apple_api_headers(&token)
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v))
            .collect();
        match self.http.get(url, &headers, timeout).await {
            Err(PlaylistHttpError::Status(401 | 403)) => {
                token = self
                    .auth
                    .refresh_after_unauthorized(&token, |scrape_url| {
                        self.fetch_scrape_text(scrape_url)
                    })
                    .await?;
                let retry_headers: Vec<Header> = apple_api_headers(&token)
                    .into_iter()
                    .map(|(k, v)| (k.to_owned(), v))
                    .collect();
                self.http
                    .get(url, &retry_headers, timeout)
                    .await
                    .map_err(|error| map_http_error(error, started_at, resource_id, storefront))
            }
            other => {
                other.map_err(|error| map_http_error(error, started_at, resource_id, storefront))
            }
        }
    }

    async fn get_json(
        &self,
        url: &str,
        timeout: Duration,
        resource_id: &str,
        storefront: &str,
    ) -> Result<Value, PlaylistError> {
        let started_at = Instant::now();
        let body = self
            .get(url, timeout, started_at, resource_id, storefront)
            .await?;
        serde_json::from_str(&body).map_err(|error| PlaylistError::Other(error.to_string()))
    }
}

fn normalize_storefront(storefront: &str) -> String {
    let storefront = storefront.trim().to_ascii_lowercase();
    if storefront.is_empty() {
        "us".to_owned()
    } else {
        storefront
    }
}

fn map_http_error(
    error: PlaylistHttpError,
    started_at: Instant,
    playlist_id: &str,
    storefront: &str,
) -> PlaylistError {
    match error {
        PlaylistHttpError::Network(message) => PlaylistError::TimedOut {
            elapsed_ms: started_at.elapsed().as_millis() as u64,
            message,
        },
        PlaylistHttpError::Status(404) => PlaylistError::NotFound {
            playlist_id: playlist_id.to_owned(),
            storefront: storefront.to_owned(),
        },
        PlaylistHttpError::Status(status) => PlaylistError::Http { status },
    }
}

fn first_data_resource(response: &Value) -> Option<&Value> {
    match response.get("data") {
        Some(Value::Array(items)) => items.first(),
        Some(obj @ Value::Object(_)) => Some(obj),
        _ => None,
    }
}

fn append_page_tracks(page: &Value, tracks: &mut Vec<PlaylistTrack>) {
    if let Some(items) = page.get("data").and_then(Value::as_array) {
        tracks.extend(items.iter().filter_map(map_track));
    }
}

fn map_track(item: &Value) -> Option<PlaylistTrack> {
    let id = item.get("id")?.as_str()?.to_owned();
    if id.is_empty() {
        return None;
    }
    let attrs = item.get("attributes").unwrap_or(item);
    let title = attrs
        .get("name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .unwrap_or("Untitled Track")
        .to_owned();
    let artist = attrs
        .get("artistName")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .unwrap_or("Unknown Artist")
        .to_owned();
    let duration = attrs
        .get("durationInMillis")
        .or_else(|| attrs.get("durationMs"))
        .and_then(Value::as_u64)
        .or_else(|| {
            attrs
                .get("durationInMillis")
                .or_else(|| attrs.get("durationMs"))
                .and_then(Value::as_f64)
                .map(|duration| duration.max(0.0) as u64)
        });
    Some(PlaylistTrack {
        id,
        title,
        artist,
        duration,
    })
}

fn next_url_from(current_url: &str, next: &str) -> String {
    if next.starts_with("http://") || next.starts_with("https://") {
        next.to_owned()
    } else if next.starts_with('/') {
        reqwest::Url::parse(current_url)
            .map(|url| format!("{}{next}", url.origin().ascii_serialization()))
            .unwrap_or_else(|_| format!("{AMP_API_BASE}{next}"))
    } else if next.starts_with('?') {
        format!(
            "{}{next}",
            current_url.split('?').next().unwrap_or(current_url)
        )
    } else {
        format!("{AMP_API_BASE}/{next}")
    }
}
