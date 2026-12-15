pub mod auth;
mod cache;
mod transport;

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use auth::{
    AppleMusicAuth, TOKEN_SCRAPE_TIMEOUT, TokenScrapeError, apple_api_headers, apple_scrape_headers,
};
use cache::Cache;
use music::{AlbumTracks, ArtistTracks, TrackMeta, url::urlencode};
use serde_json::Value;
use tracing::{debug, info, warn};
pub use transport::{ReqwestTransport, Transport, TransportError};

const AMP_API_BASE: &str = "https://amp-api.music.apple.com";
const TRACK_TIMEOUT: Duration = Duration::from_secs(15);
const COLLECTION_TIMEOUT: Duration = Duration::from_secs(30);
const SEARCH_TIMEOUT: Duration = Duration::from_secs(15);
const COLLECTION_PAGE_SIZE: usize = 100;

pub const REGIONAL_STOREFRONTS: [&str; 7] = ["jp", "gb", "in", "ca", "de", "fr", "au"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogArtist {
    pub id: String,
    pub name: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("{0}")]
    Message(String),
    #[error("transport error: {0}")]
    Transport(#[from] TransportError),
    #[error("Apple Music developer token error: {0}")]
    Token(#[from] TokenScrapeError),
    #[error("bad JSON: {0}")]
    Json(#[from] serde_json::Error),
}

pub fn artwork_url_at_size(url: &str, size: u16) -> String {
    format_artwork_url(url, size)
}

fn format_artwork_url(url: &str, size: u16) -> String {
    let size = size.to_string();
    url.replace("{w}x{h}bb.{f}", &format!("{size}x{size}bb.jpg"))
        .replace("{w}", &size)
        .replace("{h}", &size)
        .replace("{f}", "jpg")
        .replace("100x100bb", &format!("{size}x{size}bb"))
}

fn normalize_storefront(storefront: &str) -> String {
    let storefront = storefront.trim().to_ascii_lowercase();
    if storefront.is_empty() {
        "us".to_owned()
    } else {
        storefront
    }
}

fn storefront_fallbacks(storefront: &str) -> Vec<String> {
    let mut storefronts = vec![storefront.to_owned()];
    if storefront != "us" {
        storefronts.push("us".to_owned());
    }
    storefronts.extend(
        REGIONAL_STOREFRONTS
            .into_iter()
            .filter(|region| *region != storefront && *region != "us")
            .map(str::to_owned),
    );
    storefronts
}

#[derive(Clone)]
enum CacheValue {
    Track(TrackMeta),
    Album(AlbumTracks),
    Artist(ArtistTracks),
    ArtistAlbumIds(Vec<String>),
    SimilarArtists(Vec<CatalogArtist>),
    Search(Vec<TrackMeta>),
}

trait CachedValue: Clone {
    fn from_value(value: &CacheValue) -> Option<Self>;
    fn into_value(self) -> CacheValue;
}

impl CachedValue for TrackMeta {
    fn from_value(value: &CacheValue) -> Option<Self> {
        if let CacheValue::Track(value) = value {
            Some(value.clone())
        } else {
            None
        }
    }

    fn into_value(self) -> CacheValue {
        CacheValue::Track(self)
    }
}

impl CachedValue for AlbumTracks {
    fn from_value(value: &CacheValue) -> Option<Self> {
        if let CacheValue::Album(value) = value {
            Some(value.clone())
        } else {
            None
        }
    }

    fn into_value(self) -> CacheValue {
        CacheValue::Album(self)
    }
}

impl CachedValue for ArtistTracks {
    fn from_value(value: &CacheValue) -> Option<Self> {
        if let CacheValue::Artist(value) = value {
            Some(value.clone())
        } else {
            None
        }
    }

    fn into_value(self) -> CacheValue {
        CacheValue::Artist(self)
    }
}

impl CachedValue for Vec<String> {
    fn from_value(value: &CacheValue) -> Option<Self> {
        if let CacheValue::ArtistAlbumIds(value) = value {
            Some(value.clone())
        } else {
            None
        }
    }

    fn into_value(self) -> CacheValue {
        CacheValue::ArtistAlbumIds(self)
    }
}

struct TrackContext {
    album_id: Option<String>,
    artist_id: Option<String>,
    album_name: Option<String>,
    album_artist: Option<String>,
    track_count: Option<i64>,
    artwork_url: Option<String>,
    record_label: Option<String>,
    copyright: Option<String>,
    upc: Option<String>,
}

pub struct Catalog<T: Transport> {
    transport: T,
    auth: AppleMusicAuth,
    cache: Mutex<Cache<CacheValue>>,
    max_cache: usize,
}

impl<T: Transport> Catalog<T> {
    pub fn new(transport: T) -> Self {
        Self::with_auth(transport, AppleMusicAuth::new())
    }

    pub fn with_auth(transport: T, auth: AppleMusicAuth) -> Self {
        Self::with_limits_and_auth(transport, 500, Duration::from_secs(10 * 60), auth)
    }

    pub fn with_limits(transport: T, max_cache: usize, ttl: Duration) -> Self {
        Self::with_limits_and_auth(transport, max_cache, ttl, AppleMusicAuth::new())
    }

    pub fn with_limits_and_auth(
        transport: T,
        max_cache: usize,
        ttl: Duration,
        auth: AppleMusicAuth,
    ) -> Self {
        Self {
            transport,
            auth,
            cache: Mutex::new(Cache::new(max_cache, ttl)),
            max_cache,
        }
    }

    pub fn capacity(&self) -> usize {
        self.max_cache
    }

    pub fn clear_cache(&self) {
        self.cache.lock().expect("cache mutex poisoned").clear();
    }

    pub fn transport(&self) -> &T {
        &self.transport
    }

    fn get_cached(&self, key: &str) -> Option<CacheValue> {
        self.cache
            .lock()
            .expect("cache mutex poisoned")
            .get(key, Instant::now())
    }

    fn set_cached(&self, key: &str, value: CacheValue) {
        self.cache
            .lock()
            .expect("cache mutex poisoned")
            .set(key, value, Instant::now());
    }

    async fn fetch_scrape_text(&self, url: String) -> Result<String, CatalogError> {
        let headers = apple_scrape_headers();
        self.transport
            .get_with_headers(&url, &headers, TOKEN_SCRAPE_TIMEOUT)
            .await
            .map_err(CatalogError::Transport)
    }

    async fn get_authorized_raw(
        &self,
        url: &str,
        timeout: Duration,
        context: &str,
    ) -> Result<String, CatalogError> {
        let mut token = self
            .auth
            .token(|scrape_url| self.fetch_scrape_text(scrape_url))
            .await?;

        let response = {
            let owned = apple_api_headers(&token);
            let headers: Vec<(&str, &str)> = owned.iter().map(|(k, v)| (*k, v.as_str())).collect();
            self.transport
                .get_with_headers(url, &headers, timeout)
                .await
        };

        let result = match response {
            Err(TransportError::Status { status: 401 | 403 }) => {
                token = self
                    .auth
                    .refresh_after_unauthorized(&token, |scrape_url| {
                        self.fetch_scrape_text(scrape_url)
                    })
                    .await?;
                let owned = apple_api_headers(&token);
                let headers: Vec<(&str, &str)> =
                    owned.iter().map(|(k, v)| (*k, v.as_str())).collect();
                self.transport
                    .get_with_headers(url, &headers, timeout)
                    .await
            }
            other => other,
        };

        result.map_err(|error| map_transport_error(error, context))
    }

    async fn get_json(
        &self,
        url: &str,
        timeout: Duration,
        context: &str,
    ) -> Result<Value, CatalogError> {
        let body = self.get_authorized_raw(url, timeout, context).await?;
        Ok(serde_json::from_str(&body)?)
    }

    async fn do_fetch_track_meta(
        &self,
        track_id: &str,
        storefront: &str,
    ) -> Result<TrackMeta, CatalogError> {
        let song_url = format!(
            "{AMP_API_BASE}/v1/catalog/{}/songs/{}?include=albums,artists",
            urlencode(storefront),
            urlencode(track_id),
        );
        let response = match self
            .get_json(&song_url, TRACK_TIMEOUT, "track metadata")
            .await
        {
            Ok(val) => val,
            Err(CatalogError::Message(msg)) if msg.contains("was not found") => {
                let mv_url = format!(
                    "{AMP_API_BASE}/v1/catalog/{}/music-videos/{}?include=albums,artists",
                    urlencode(storefront),
                    urlencode(track_id),
                );
                self.get_json(&mv_url, TRACK_TIMEOUT, "track metadata")
                    .await?
            }
            Err(error) => return Err(error),
        };

        let included = index_included(&response);
        let track = first_data_resource(&response).ok_or_else(|| {
            CatalogError::Message(format!(
                "Apple Music returned no metadata for track {track_id}"
            ))
        })?;
        let mut meta = map_resource_track(track, &included, None, None);
        if meta.id.is_empty() {
            meta.id = track_id.to_owned();
        }
        Ok(meta)
    }

    async fn do_fetch_album_tracks(
        &self,
        album_id: &str,
        storefront: &str,
    ) -> Result<AlbumTracks, CatalogError> {
        let album_url = format!(
            "{AMP_API_BASE}/v1/catalog/{}/albums/{}?include=artists,tracks",
            urlencode(storefront),
            urlencode(album_id),
        );
        let album_response = self
            .get_json(&album_url, COLLECTION_TIMEOUT, "album metadata")
            .await?;
        let album = first_data_resource(&album_response).ok_or_else(|| {
            CatalogError::Message(format!("Apple Music found no album matching ID {album_id}"))
        })?;
        let included = index_included(&album_response);

        let mut raw_items: Vec<Value> = album
            .pointer("/relationships/tracks/data")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut next = album
            .pointer("/relationships/tracks/next")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let mut page_url = album_url;

        for _ in 0..100 {
            let Some(next_path) = next.take() else {
                break;
            };
            let next_url = collection_next_url(&page_url, &next_path);
            let page = self
                .get_json(&next_url, COLLECTION_TIMEOUT, "album tracks page")
                .await?;
            if let Some(data) = page.get("data").and_then(Value::as_array) {
                raw_items.extend(data.iter().cloned());
            }
            page_url = next_url;
            next = page
                .get("next")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned);
        }

        if raw_items.is_empty() {
            return Err(CatalogError::Message(format!(
                "Apple Music found no tracks for album {album_id}"
            )));
        }

        let attrs = resource_attrs(album);
        let track_count = integer(attrs, "trackCount").unwrap_or(raw_items.len() as i64);
        let context = TrackContext {
            album_id: Some(album_id.to_owned()),
            artist_id: album_artist_id(album, &included),
            album_name: string(attrs, "name").map(ToOwned::to_owned),
            album_artist: string(attrs, "artistName").map(ToOwned::to_owned),
            track_count: Some(track_count),
            artwork_url: artwork_url(attrs, 1000),
            record_label: string(attrs, "recordLabel").map(ToOwned::to_owned),
            copyright: string(attrs, "copyright").map(ToOwned::to_owned),
            upc: string(attrs, "upc").map(ToOwned::to_owned),
        };
        let mut tracks: Vec<TrackMeta> = raw_items
            .iter()
            .enumerate()
            .map(|(index, item)| {
                map_resource_track(item, &included, Some(&context), Some((index + 1) as i64))
            })
            .collect();
        let album_meta = map_album(album, album_id, &tracks, Some(track_count), &included);
        if let Some(max_disc) = album_meta.disc_count {
            for track in &mut tracks {
                if track.disc_count.is_none() {
                    track.disc_count = Some(max_disc);
                }
            }
        }
        info!(
            album_id,
            album = %album_meta.album,
            tracks = tracks.len(),
            "Apple Music album resolved"
        );
        Ok(AlbumTracks {
            album: album_meta,
            tracks,
        })
    }

    async fn do_fetch_artist_album_ids(
        &self,
        artist_id: &str,
        storefront: &str,
    ) -> Result<Vec<String>, CatalogError> {
        let mut url = format!(
            "{AMP_API_BASE}/v1/catalog/{}/artists/{}/albums?limit={COLLECTION_PAGE_SIZE}",
            urlencode(storefront),
            urlencode(artist_id),
        );
        let mut items = Vec::new();
        for _ in 0..101 {
            let body = self
                .get_json(&url, COLLECTION_TIMEOUT, "artist albums")
                .await?;
            if let Some(page_items) = body.get("data").and_then(Value::as_array) {
                items.extend(page_items.iter().cloned());
            }
            let Some(next) = body
                .get("next")
                .and_then(Value::as_str)
                .filter(|next| !next.is_empty())
            else {
                break;
            };
            url = collection_next_url(&url, next);
        }
        Ok(unique_ids(&items))
    }

    async fn do_fetch_artist_tracks(
        &self,
        artist_id: &str,
        storefront: &str,
    ) -> Result<ArtistTracks, CatalogError> {
        let artist_url = format!(
            "{AMP_API_BASE}/v1/catalog/{}/artists/{}",
            urlencode(storefront),
            urlencode(artist_id),
        );
        let artist_response = self
            .get_json(&artist_url, TRACK_TIMEOUT, "artist metadata")
            .await?;
        let artist = first_data_resource(&artist_response).ok_or_else(|| {
            CatalogError::Message(format!(
                "Apple Music found no artist matching ID {artist_id}"
            ))
        })?;
        let artist_attrs = resource_attrs(artist);
        let artist_name = string(artist_attrs, "name")
            .unwrap_or("Unknown Artist")
            .to_owned();
        let album_ids = self
            .do_fetch_artist_album_ids(artist_id, storefront)
            .await?;
        let mut seen = HashSet::new();
        let mut tracks = Vec::new();

        for album_id in album_ids {
            match self.do_fetch_album_tracks(&album_id, storefront).await {
                Ok(album) => {
                    for track in album.tracks {
                        if !track.id.is_empty() && seen.insert(track.id.clone()) {
                            tracks.push(track);
                        }
                    }
                }
                Err(error) => {
                    warn!(
                        artist_id,
                        album_id = %album_id,
                        error = %error,
                        "Skipping artist album during track expansion"
                    );
                }
            }
        }

        if tracks.is_empty() {
            return Err(CatalogError::Message(format!(
                "Apple Music found no tracks for artist {artist_id}"
            )));
        }

        info!(
            artist_id,
            artist = %artist_name,
            tracks = tracks.len(),
            "Apple Music artist resolved"
        );
        Ok(ArtistTracks {
            artist_id: artist_id.to_owned(),
            artist_name,
            tracks,
        })
    }

    async fn fetch_cached_with_fallback<V, F, Fut>(
        &self,
        key_prefix: &str,
        id: &str,
        storefront: &str,
        missing_label: &str,
        fetcher: F,
    ) -> Result<V, CatalogError>
    where
        V: CachedValue,
        F: Fn(String) -> Fut,
        Fut: std::future::Future<Output = Result<V, CatalogError>>,
    {
        let storefront = normalize_storefront(storefront);
        let key = format!("{key_prefix}:{storefront}:{id}");
        if let Some(cached) = self.get_cached(&key).as_ref().and_then(V::from_value) {
            return Ok(cached);
        }

        let mut last_error = None;
        for region in storefront_fallbacks(&storefront) {
            match fetcher(region.clone()).await {
                Ok(value) => {
                    self.set_cached(&key, value.clone().into_value());
                    return Ok(value);
                }
                Err(error) => {
                    debug!(
                        id,
                        storefront = %region,
                        "Apple Music {missing_label} lookup missed storefront"
                    );
                    if last_error.is_none() {
                        last_error = Some(error);
                    }
                }
            }
        }

        if let Some(error) = last_error {
            debug!(
                id,
                storefront = %storefront,
                error = %error,
                "Apple Music {missing_label} lookup failed for all storefronts"
            );
            return Err(error);
        }

        Err(CatalogError::Message(format!(
            "Apple Music found no {missing_label} matching ID {id}"
        )))
    }

    pub async fn fetch_track_meta(
        &self,
        track_id: &str,
        storefront: &str,
    ) -> Result<TrackMeta, CatalogError> {
        self.fetch_cached_with_fallback(
            "track",
            track_id,
            storefront,
            "song",
            |region| async move { self.do_fetch_track_meta(track_id, &region).await },
        )
        .await
    }

    pub async fn fetch_album_tracks(
        &self,
        album_id: &str,
        storefront: &str,
    ) -> Result<AlbumTracks, CatalogError> {
        self.fetch_cached_with_fallback(
            "album",
            album_id,
            storefront,
            "album",
            |region| async move { self.do_fetch_album_tracks(album_id, &region).await },
        )
        .await
    }

    pub async fn fetch_artist_tracks(
        &self,
        artist_id: &str,
        storefront: &str,
    ) -> Result<ArtistTracks, CatalogError> {
        self.fetch_cached_with_fallback(
            "artist",
            artist_id,
            storefront,
            "artist",
            |region| async move { self.do_fetch_artist_tracks(artist_id, &region).await },
        )
        .await
    }

    pub async fn fetch_artist_album_ids(
        &self,
        artist_id: &str,
        storefront: &str,
    ) -> Result<Vec<String>, CatalogError> {
        let storefront = normalize_storefront(storefront);
        let key = format!("artist_albums:{storefront}:{artist_id}");
        if let Some(CacheValue::ArtistAlbumIds(ids)) = self.get_cached(&key) {
            return Ok(ids);
        }

        let mut last_error = None;
        for region in storefront_fallbacks(&storefront) {
            match self.do_fetch_artist_album_ids(artist_id, &region).await {
                Ok(ids) if !ids.is_empty() => {
                    self.set_cached(&key, CacheValue::ArtistAlbumIds(ids.clone()));
                    return Ok(ids);
                }
                Ok(_) => {
                    last_error.get_or_insert_with(|| {
                        CatalogError::Message(format!(
                            "Apple Music found no albums for artist {artist_id}"
                        ))
                    });
                }
                Err(error) => {
                    last_error.get_or_insert(error);
                }
            }
        }
        Err(last_error.unwrap_or_else(|| {
            CatalogError::Message(format!(
                "Apple Music found no albums for artist {artist_id}"
            ))
        }))
    }

    async fn do_search_catalog(
        &self,
        term: &str,
        limit: usize,
        storefront: &str,
    ) -> Result<Vec<TrackMeta>, CatalogError> {
        let limit = limit.clamp(1, 25);
        let url = format!(
            "{AMP_API_BASE}/v1/catalog/{}/search?term={}&types=songs&limit={limit}&include=albums,artists",
            urlencode(storefront),
            urlencode(term),
        );
        let response = match self.get_json(&url, SEARCH_TIMEOUT, "catalog search").await {
            Ok(body) => body,
            Err(error) => {
                warn!(term, storefront, error = %error, "Apple Music catalog search failed");
                return Ok(Vec::new());
            }
        };
        let included = index_included(&response);
        let Some(items) = response
            .pointer("/results/songs/data")
            .and_then(Value::as_array)
        else {
            return Ok(Vec::new());
        };
        Ok(items
            .iter()
            .map(|item| map_resource_track(item, &included, None, None))
            .collect())
    }

    pub async fn search_catalog(
        &self,
        term: &str,
        limit: usize,
        storefront: &str,
    ) -> Result<Vec<TrackMeta>, CatalogError> {
        let storefront = normalize_storefront(storefront);
        let clean_term = term.trim().to_lowercase();
        let key = format!("search:{storefront}:{limit}:{clean_term}");
        if let Some(CacheValue::Search(tracks)) = self.get_cached(&key) {
            return Ok(tracks);
        }
        let mut results = Vec::new();
        for region in storefront_fallbacks(&storefront) {
            results = self.do_search_catalog(term, limit, &region).await?;
            if !results.is_empty() {
                break;
            }
        }
        self.set_cached(&key, CacheValue::Search(results.clone()));
        Ok(results)
    }

    pub async fn discover_chart_artists(
        &self,
        storefront: &str,
    ) -> Result<Vec<CatalogArtist>, CatalogError> {
        let storefront = normalize_storefront(storefront);
        let url = format!(
            "{AMP_API_BASE}/v1/catalog/{}/charts?types=albums,songs&limit=50&include=artists",
            urlencode(&storefront),
        );
        let response = self
            .get_json(&url, COLLECTION_TIMEOUT, "catalog charts")
            .await?;
        let included = index_included(&response);
        let mut artists = Vec::new();
        let mut seen = HashSet::new();
        let mut unresolved_names = Vec::new();
        let mut seen_names = HashSet::new();

        for (key, res) in &included {
            if key.0 == "artists" && is_valid_artist_id(&key.1) && seen.insert(key.1.clone()) {
                artists.push(CatalogArtist {
                    id: key.1.clone(),
                    name: string(resource_attrs(res), "name").map(ToOwned::to_owned),
                });
            }
        }

        for section in ["albums", "songs"] {
            let Some(charts) = response
                .pointer(&format!("/results/{section}"))
                .and_then(Value::as_array)
            else {
                continue;
            };
            for chart in charts {
                let Some(items) = chart.get("data").and_then(Value::as_array) else {
                    continue;
                };
                for item in items {
                    let attrs = resource_attrs(item);
                    let fallback_name = string(attrs, "artistName").map(ToOwned::to_owned);
                    let mut found_rel = false;
                    if let Some(rel_items) = item
                        .pointer("/relationships/artists/data")
                        .and_then(Value::as_array)
                    {
                        for rel in rel_items {
                            if let Some(id) = string(rel, "id").filter(|id| is_valid_artist_id(id))
                            {
                                found_rel = true;
                                if seen.insert(id.to_owned()) {
                                    let name = rel
                                        .get("attributes")
                                        .and_then(|a| string(a, "name"))
                                        .or_else(|| {
                                            included
                                                .get(&("artists".to_owned(), id.to_owned()))
                                                .and_then(|r| string(resource_attrs(r), "name"))
                                        })
                                        .map(ToOwned::to_owned)
                                        .or_else(|| fallback_name.clone());
                                    artists.push(CatalogArtist {
                                        id: id.to_owned(),
                                        name,
                                    });
                                }
                            }
                        }
                    }
                    if !found_rel
                        && let Some(id) =
                            string(attrs, "artistId").filter(|id| is_valid_artist_id(id))
                    {
                        found_rel = true;
                        if seen.insert(id.to_owned()) {
                            artists.push(CatalogArtist {
                                id: id.to_owned(),
                                name: fallback_name.clone(),
                            });
                        }
                    }
                    if !found_rel
                        && let Some(name) = fallback_name
                        && seen_names.insert(name.to_ascii_lowercase())
                    {
                        unresolved_names.push(name);
                    }
                }
            }
        }

        // If the charts payload omitted artist relationships/IDs, resolve top chart artist names.
        if artists.is_empty() {
            for name in unresolved_names.into_iter().take(20) {
                if let Ok(found) = self.search_artists(&name, 1, &storefront).await {
                    for artist in found {
                        if seen.insert(artist.id.clone()) {
                            artists.push(artist);
                        }
                    }
                }
            }
        }

        Ok(artists)
    }

    pub async fn search_artists(
        &self,
        term: &str,
        limit: usize,
        storefront: &str,
    ) -> Result<Vec<CatalogArtist>, CatalogError> {
        let storefront = normalize_storefront(storefront);
        let limit = limit.clamp(1, 25);
        let url = format!(
            "{AMP_API_BASE}/v1/catalog/{}/search?term={}&types=artists&limit={limit}",
            urlencode(&storefront),
            urlencode(term),
        );
        let response = match self.get_json(&url, SEARCH_TIMEOUT, "artist search").await {
            Ok(body) => body,
            Err(error) => {
                warn!(term, storefront, error = %error, "Apple Music artist search failed");
                return Ok(Vec::new());
            }
        };
        let Some(items) = response
            .pointer("/results/artists/data")
            .and_then(Value::as_array)
        else {
            return Ok(Vec::new());
        };
        Ok(parse_artist_resources(items))
    }

    pub async fn fetch_similar_artists(
        &self,
        artist_id: &str,
        storefront: &str,
    ) -> Result<Vec<CatalogArtist>, CatalogError> {
        let storefront = normalize_storefront(storefront);
        let key = format!("similar_artists:{storefront}:{artist_id}");
        if let Some(CacheValue::SimilarArtists(artists)) = self.get_cached(&key) {
            return Ok(artists);
        }

        for region in storefront_fallbacks(&storefront) {
            let url = format!(
                "{AMP_API_BASE}/v1/catalog/{}/artists/{}?views=similar-artists",
                urlencode(&region),
                urlencode(artist_id),
            );
            let response = match self.get_json(&url, SEARCH_TIMEOUT, "similar artists").await {
                Ok(body) => body,
                Err(error) => {
                    debug!(
                        artist_id,
                        storefront = %region,
                        error = %error,
                        "Apple Music similar artists lookup failed on storefront"
                    );
                    continue;
                }
            };
            let items = response
                .pointer("/data/0/views/similar-artists/data")
                .or_else(|| response.get("data"))
                .and_then(Value::as_array);
            if let Some(items) = items {
                let artists: Vec<CatalogArtist> = parse_artist_resources(items)
                    .into_iter()
                    .filter(|a| a.id != artist_id)
                    .collect();
                if !artists.is_empty() {
                    self.set_cached(&key, CacheValue::SimilarArtists(artists.clone()));
                    return Ok(artists);
                }
            }
        }

        self.set_cached(&key, CacheValue::SimilarArtists(Vec::new()));
        Ok(Vec::new())
    }
}

fn parse_artist_resources(items: &[Value]) -> Vec<CatalogArtist> {
    let mut seen = HashSet::new();
    let mut artists = Vec::new();
    for item in items {
        if let Some(id) = string(item, "id").filter(|id| is_valid_artist_id(id))
            && seen.insert(id.to_owned())
        {
            artists.push(CatalogArtist {
                id: id.to_owned(),
                name: string(resource_attrs(item), "name").map(ToOwned::to_owned),
            });
        }
    }
    artists
}

fn is_valid_artist_id(id: &str) -> bool {
    !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit())
}

fn map_transport_error(error: TransportError, context: &str) -> CatalogError {
    match error {
        TransportError::Fetch { elapsed_ms, source } => CatalogError::Message(format!(
            "Apple Music {context} request failed after {elapsed_ms}ms: {source}"
        )),
        TransportError::Status { status: 404 } => {
            CatalogError::Message(format!("Apple Music {context} was not found"))
        }
        TransportError::Status { status } => CatalogError::Message(format!(
            "Apple Music {context} request failed (HTTP {status})"
        )),
    }
}

fn collection_next_url(current_url: &str, next: &str) -> String {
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

fn first_data_resource(response: &Value) -> Option<&Value> {
    match response.get("data") {
        Some(Value::Array(items)) => items.first(),
        Some(obj @ Value::Object(_)) => Some(obj),
        _ => None,
    }
}

fn resource_attrs(resource: &Value) -> &Value {
    resource.get("attributes").unwrap_or(resource)
}

fn index_included(response: &Value) -> HashMap<(String, String), Value> {
    let mut map = HashMap::new();
    if let Some(items) = response.get("included").and_then(Value::as_array) {
        for item in items {
            if let (Some(kind), Some(id)) = (string(item, "type"), string(item, "id")) {
                map.insert((kind.to_owned(), id.to_owned()), item.clone());
            }
        }
    }
    map
}

fn unique_ids(items: &[Value]) -> Vec<String> {
    let mut seen = HashSet::new();
    items
        .iter()
        .filter_map(|item| string(item, "id"))
        .filter(|id| seen.insert((*id).to_owned()))
        .map(ToOwned::to_owned)
        .collect()
}

fn string<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

fn integer(value: &Value, key: &str) -> Option<i64> {
    let number = value.get(key)?;
    number
        .as_i64()
        .or_else(|| number.as_u64().and_then(|n| i64::try_from(n).ok()))
        .or_else(|| number.as_f64().map(|n| n.round() as i64))
}

fn artwork_url(attrs: &Value, size: u16) -> Option<String> {
    attrs
        .pointer("/artwork/url")
        .and_then(Value::as_str)
        .filter(|url| !url.is_empty())
        .map(|url| format_artwork_url(url, size))
}

fn first_genre(attrs: &Value) -> Option<String> {
    attrs
        .get("genreNames")
        .or_else(|| attrs.get("genres"))
        .and_then(Value::as_array)
        .and_then(|genres| genres.first())
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

fn id_from_url(url: Option<&str>) -> Option<String> {
    let id = url?.trim_end_matches('/').rsplit('/').next()?;
    id.chars()
        .all(|c| c.is_ascii_digit())
        .then(|| id.to_owned())
}

fn related_resource<'a>(
    item: &'a Value,
    rel_name: &str,
    kind: &str,
    included: &'a HashMap<(String, String), Value>,
) -> (Option<String>, Option<&'a Value>) {
    let Some(rel_item) = item.pointer(&format!("/relationships/{rel_name}/data/0")) else {
        return (None, None);
    };
    let id = string(rel_item, "id").map(ToOwned::to_owned);
    let attrs = rel_item.get("attributes").or_else(|| {
        id.as_deref()
            .and_then(|id_val| included.get(&(kind.to_owned(), id_val.to_owned())))
            .and_then(|res| res.get("attributes"))
    });
    (id, attrs)
}

fn album_artist_id(album: &Value, included: &HashMap<(String, String), Value>) -> Option<String> {
    related_resource(album, "artists", "artists", included)
        .0
        .or_else(|| id_from_url(string(resource_attrs(album), "url")))
}

fn map_resource_track(
    item: &Value,
    included: &HashMap<(String, String), Value>,
    context: Option<&TrackContext>,
    position: Option<i64>,
) -> TrackMeta {
    let id = string(item, "id").unwrap_or_default().to_owned();
    let attrs = resource_attrs(item);

    let (rel_album_id, rel_album_attrs) = related_resource(item, "albums", "albums", included);
    let (rel_artist_id, _) = related_resource(item, "artists", "artists", included);

    let artist = string(attrs, "artistName")
        .or_else(|| string(attrs, "artist"))
        .unwrap_or("Unknown Artist")
        .to_owned();
    let album = string(attrs, "albumName")
        .or_else(|| rel_album_attrs.and_then(|a| string(a, "name")))
        .or_else(|| context.and_then(|ctx| ctx.album_name.as_deref()))
        .unwrap_or_default()
        .to_owned();
    let album_artist = string(attrs, "albumArtistName")
        .or_else(|| rel_album_attrs.and_then(|a| string(a, "artistName")))
        .or_else(|| context.and_then(|ctx| ctx.album_artist.as_deref()))
        .unwrap_or(&artist)
        .to_owned();
    let artwork = artwork_url(attrs, 1000)
        .or_else(|| rel_album_attrs.and_then(|a| artwork_url(a, 1000)))
        .or_else(|| context.and_then(|ctx| ctx.artwork_url.clone()));
    let content_advisory = string(attrs, "contentRating").map(ToOwned::to_owned);
    let artist_id = rel_artist_id
        .or_else(|| string(attrs, "artistId").map(ToOwned::to_owned))
        .or_else(|| context.and_then(|ctx| ctx.artist_id.clone()));
    let album_id = rel_album_id
        .or_else(|| string(attrs, "albumId").map(ToOwned::to_owned))
        .or_else(|| context.and_then(|ctx| ctx.album_id.clone()));

    let duration_secs = integer(attrs, "durationInMillis")
        .or_else(|| integer(attrs, "durationMs"))
        .map(|duration| (duration as f64 / 1000.0).round() as i64)
        .unwrap_or(0);
    let release_date = string(attrs, "releaseDate")
        .unwrap_or_default()
        .chars()
        .take(10)
        .collect();

    let is_streamable = attrs
        .get("isStreamable")
        .and_then(Value::as_bool)
        .or_else(|| {
            attrs.get("name").map(|_| {
                attrs
                    .get("playParams")
                    .is_some_and(|params| !params.is_null())
            })
        });

    TrackMeta {
        id,
        title: string(attrs, "name")
            .or_else(|| string(attrs, "title"))
            .unwrap_or_default()
            .to_owned(),
        artist,
        album,
        album_artist,
        genre: first_genre(attrs),
        release_date,
        composer: string(attrs, "composerName")
            .or_else(|| string(attrs, "composer"))
            .map(ToOwned::to_owned),
        track_number: integer(attrs, "trackNumber").or(position),
        track_count: integer(attrs, "trackCount")
            .or_else(|| rel_album_attrs.and_then(|a| integer(a, "trackCount")))
            .or_else(|| context.and_then(|ctx| ctx.track_count)),
        disc_number: integer(attrs, "discNumber"),
        disc_count: integer(attrs, "discCount"),
        duration_secs,
        explicit: content_advisory
            .as_deref()
            .is_some_and(|rating| rating.eq_ignore_ascii_case("explicit")),
        content_advisory,
        artwork_url: artwork.unwrap_or_default(),
        album_id,
        artist_id,
        isrc: string(attrs, "isrc").map(ToOwned::to_owned),
        record_label: rel_album_attrs
            .and_then(|a| string(a, "recordLabel"))
            .or_else(|| string(attrs, "recordLabel"))
            .or_else(|| context.and_then(|ctx| ctx.record_label.as_deref()))
            .map(ToOwned::to_owned),
        copyright: rel_album_attrs
            .and_then(|a| string(a, "copyright"))
            .or_else(|| string(attrs, "copyright"))
            .or_else(|| context.and_then(|ctx| ctx.copyright.as_deref()))
            .map(ToOwned::to_owned),
        upc: rel_album_attrs
            .and_then(|a| string(a, "upc"))
            .or_else(|| string(attrs, "upc"))
            .or_else(|| context.and_then(|ctx| ctx.upc.as_deref()))
            .map(ToOwned::to_owned),
        is_streamable,
    }
}

fn map_album(
    album: &Value,
    album_id: &str,
    tracks: &[TrackMeta],
    track_count: Option<i64>,
    included: &HashMap<(String, String), Value>,
) -> TrackMeta {
    let attrs = resource_attrs(album);
    let name = string(attrs, "name").unwrap_or_default().to_owned();
    let artist = string(attrs, "artistName")
        .unwrap_or_else(|| {
            tracks
                .first()
                .map_or("Unknown Artist", |track| &track.artist)
        })
        .to_owned();
    let rating = string(attrs, "contentRating").map(ToOwned::to_owned);
    TrackMeta {
        id: album_id.to_owned(),
        title: name.clone(),
        artist: artist.clone(),
        album: name,
        album_artist: artist,
        genre: first_genre(attrs),
        release_date: string(attrs, "releaseDate")
            .unwrap_or_default()
            .chars()
            .take(10)
            .collect(),
        composer: None,
        track_number: None,
        track_count,
        disc_number: None,
        disc_count: tracks.iter().filter_map(|track| track.disc_number).max(),
        duration_secs: 0,
        explicit: rating
            .as_deref()
            .is_some_and(|value| value.eq_ignore_ascii_case("explicit")),
        content_advisory: rating,
        artwork_url: artwork_url(attrs, 1000).unwrap_or_default(),
        album_id: Some(album_id.to_owned()),
        artist_id: album_artist_id(album, included),
        isrc: None,
        record_label: string(attrs, "recordLabel").map(ToOwned::to_owned),
        copyright: string(attrs, "copyright").map(ToOwned::to_owned),
        upc: string(attrs, "upc").map(ToOwned::to_owned),
        is_streamable: None,
    }
}

pub type SharedCatalog = Arc<Catalog<ReqwestTransport>>;
