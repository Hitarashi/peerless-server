use std::{sync::Mutex, time::Duration};

use apple::{
    PlaylistClient, PlaylistHttp, PlaylistHttpError,
    catalog::{Catalog, CatalogError, Transport, TransportError, auth::AppleMusicAuth},
};

struct FakeTransport {
    routes: Vec<(String, Route)>,
    served: Mutex<Vec<String>>,
    auth_headers: Mutex<Vec<Option<String>>>,
}

enum Route {
    Json(String),
    Status(u16),
    RotateOnceThenOk {
        first_status: u16,
        second_json: String,
    },
}

impl FakeTransport {
    fn new() -> Self {
        Self {
            routes: Vec::new(),
            served: Mutex::new(Vec::new()),
            auth_headers: Mutex::new(Vec::new()),
        }
    }

    fn on(&mut self, needle: &str, json: &str) -> &mut Self {
        self.routes
            .push((needle.to_owned(), Route::Json(json.to_owned())));
        self
    }

    fn fail_with(&mut self, needle: &str, status: u16) -> &mut Self {
        self.routes.push((needle.to_owned(), Route::Status(status)));
        self
    }

    fn fail_once_then(&mut self, needle: &str, first_status: u16, json: &str) -> &mut Self {
        self.routes.push((
            needle.to_owned(),
            Route::RotateOnceThenOk {
                first_status,
                second_json: json.to_owned(),
            },
        ));
        self
    }

    fn with_scrape_routes(&mut self) -> &mut Self {
        self.on(
            "music.apple.com/us/browse",
            r#"<html><script src="/assets/index~abc123.js"></script></html>"#,
        );
        self.on(
            "/assets/index~abc123.js",
            r#"var t="eyJhbGciOiJFUzI1NiJ9.eyJpc3MiOiJzY3JhcGVkIn0.sig1";const x={developerToken:t};"#,
        );
        self
    }

    fn served(&self) -> Vec<String> {
        self.served.lock().unwrap().clone()
    }

    fn auth_headers(&self) -> Vec<Option<String>> {
        self.auth_headers.lock().unwrap().clone()
    }
}

async fn configured_catalog(transport: FakeTransport) -> Catalog<FakeTransport> {
    Catalog::with_auth(
        transport,
        AppleMusicAuth::with_static_token("test-dev-token").await,
    )
}

impl Transport for FakeTransport {
    async fn get_with_headers(
        &self,
        url: &str,
        headers: &[(&str, &str)],
        timeout: Duration,
    ) -> Result<String, TransportError> {
        let _ = timeout;
        let call_count = {
            let mut served = self.served.lock().unwrap();
            let count = served.iter().filter(|u| u.as_str() == url).count();
            served.push(url.to_owned());
            count
        };
        let auth = headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("authorization"))
            .map(|(_, v)| (*v).to_owned());
        self.auth_headers.lock().unwrap().push(auth);

        for (needle, route) in &self.routes {
            if url.contains(needle.as_str()) {
                return match route {
                    Route::Json(body) => Ok(body.clone()),
                    Route::Status(status) => Err(TransportError::Status { status: *status }),
                    Route::RotateOnceThenOk {
                        first_status,
                        second_json,
                    } => {
                        if call_count == 0 {
                            Err(TransportError::Status {
                                status: *first_status,
                            })
                        } else {
                            Ok(second_json.clone())
                        }
                    }
                };
            }
        }
        Err(TransportError::Status { status: 404 })
    }
}

impl PlaylistHttp for FakeTransport {
    async fn get(
        &self,
        url: &str,
        headers: &[(String, String)],
        timeout: Duration,
    ) -> Result<String, PlaylistHttpError> {
        let borrowed: Vec<(&str, &str)> = headers
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        self.get_with_headers(url, &borrowed, timeout)
            .await
            .map_err(|error| match error {
                TransportError::Status { status } => PlaylistHttpError::Status(status),
                TransportError::Fetch { source, .. } => {
                    PlaylistHttpError::Network(source.to_string())
                }
            })
    }
}

fn track_json() -> String {
    serde_json::json!({
        "data": [{
            "id": "1440841730",
            "type": "songs",
            "attributes": {
                "name": "The Hills",
                "albumName": "Beauty Behind the Madness",
                "artistName": "The Weeknd",
                "composerName": "Abel Tesfaye",
                "genreNames": ["R&B/Soul"],
                "releaseDate": "2015-05-27",
                "trackNumber": 7,
                "discNumber": 1,
                "discCount": 1,
                "durationInMillis": 241758,
                "contentRating": "explicit",
                "isrc": "USUG11500631",
                "playParams": { "id": "1440841730", "kind": "song" },
                "artwork": {
                    "url": "https://is1-ssl.mzstatic.com/image/thumb/Music/v4/99/9b/abc/xyz/{w}x{h}bb.{f}"
                }
            },
            "relationships": {
                "albums": {
                    "data": [{
                        "id": "1440841723",
                        "type": "albums",
                        "attributes": {
                            "name": "Beauty Behind the Madness",
                            "artistName": "The Weeknd",
                            "trackCount": 14,
                            "recordLabel": "Republic Records",
                            "copyright": "2015 The Weeknd XO, Inc.",
                            "upc": "602547151602"
                        }
                    }]
                },
                "artists": {
                    "data": [{
                        "id": "12345",
                        "type": "artists"
                    }]
                }
            }
        }]
    })
    .to_string()
}

#[tokio::test]
async fn track_mapping_matches_expected_fields() {
    let mut fake = FakeTransport::new();
    fake.on("/v1/catalog/us/songs/1440841730?", &track_json());
    let catalog = configured_catalog(fake).await;
    let meta = catalog
        .fetch_track_meta("1440841730", "us")
        .await
        .expect("track fetch");
    assert_eq!(meta.id, "1440841730");
    assert_eq!(meta.title, "The Hills");
    assert_eq!(meta.artist, "The Weeknd");
    assert_eq!(meta.album, "Beauty Behind the Madness");
    assert_eq!(meta.album_artist, "The Weeknd");
    assert_eq!(meta.genre.as_deref(), Some("R&B/Soul"));
    assert_eq!(meta.release_date, "2015-05-27");
    assert_eq!(meta.composer.as_deref(), Some("Abel Tesfaye"));
    assert_eq!(meta.album_id.as_deref(), Some("1440841723"));
    assert_eq!(meta.artist_id.as_deref(), Some("12345"));
    assert_eq!(meta.isrc.as_deref(), Some("USUG11500631"));
    assert_eq!(meta.record_label.as_deref(), Some("Republic Records"));
    assert_eq!(meta.copyright.as_deref(), Some("2015 The Weeknd XO, Inc."));
    assert_eq!(meta.upc.as_deref(), Some("602547151602"));
    assert_eq!(meta.track_number, Some(7));
    assert_eq!(meta.track_count, Some(14));
    assert_eq!(meta.disc_number, Some(1));
    assert_eq!(meta.disc_count, Some(1));
    assert_eq!(meta.duration_secs, 242);
    assert!(meta.explicit);
    assert_eq!(meta.content_advisory.as_deref(), Some("explicit"));
    assert_eq!(meta.is_streamable, Some(true));
    assert_eq!(
        meta.artwork_url,
        "https://is1-ssl.mzstatic.com/image/thumb/Music/v4/99/9b/abc/xyz/1000x1000bb.jpg"
    );
}

#[tokio::test]
async fn track_missing_play_params_marks_unstreamable() {
    let mut fake = FakeTransport::new();
    fake.on(
        "/v1/catalog/us/songs/1?",
        r#"{"data":[{"id":"1","type":"songs","attributes":{"name":"Unavailable","durationInMillis":999}}]}"#,
    );
    let catalog = configured_catalog(fake).await;
    let meta = catalog.fetch_track_meta("1", "us").await.expect("track");
    assert_eq!(meta.title, "Unavailable");
    assert_eq!(meta.duration_secs, 1);
    assert_eq!(meta.artwork_url, "");
    assert!(!meta.explicit);
    assert_eq!(meta.is_streamable, Some(false));
}

#[tokio::test]
async fn scrapes_token_and_retries_on_401() {
    let mut fake = FakeTransport::new();
    fake.with_scrape_routes();
    fake.fail_once_then("/v1/catalog/us/songs/1440841730?", 401, &track_json());
    let catalog = Catalog::with_auth(
        fake,
        AppleMusicAuth::with_static_token("expired-token").await,
    );
    let meta = catalog
        .fetch_track_meta("1440841730", "us")
        .await
        .expect("401 should trigger token scrape + retry");
    assert_eq!(meta.title, "The Hills");
    assert_eq!(
        catalog.transport().auth_headers(),
        vec![
            Some("Bearer expired-token".to_owned()),
            None,
            None,
            Some("Bearer eyJhbGciOiJFUzI1NiJ9.eyJpc3MiOiJzY3JhcGVkIn0.sig1".to_owned()),
        ]
    );
}

#[tokio::test]
async fn track_not_found_returns_expected_message() {
    let mut fake = FakeTransport::new();
    fake.fail_with("/songs/999?", 404);
    fake.fail_with("/music-videos/999?", 404);
    let catalog = configured_catalog(fake).await;
    let err = catalog
        .fetch_track_meta("999", "us")
        .await
        .expect_err("should fail");
    match err {
        CatalogError::Message(msg) => {
            assert_eq!(msg, "Apple Music track metadata was not found")
        }
        other => panic!("expected Message, got {other:?}"),
    }
}

#[tokio::test]
async fn track_http_error_uses_expected_message() {
    let mut fake = FakeTransport::new();
    fake.fail_with("/v1/catalog/us/songs/1?", 503);
    let catalog = configured_catalog(fake).await;
    let err = catalog
        .fetch_track_meta("1", "us")
        .await
        .expect_err("should fail");
    match err {
        CatalogError::Message(msg) => {
            assert_eq!(msg, "Apple Music track metadata request failed (HTTP 503)")
        }
        other => panic!("expected Message, got {other:?}"),
    }
}

#[tokio::test]
async fn cache_hit_serves_one_network_call() {
    let mut fake = FakeTransport::new();
    fake.on("/v1/catalog/us/songs/1440841730?", &track_json());
    let catalog = configured_catalog(fake).await;
    let first = catalog
        .fetch_track_meta("1440841730", "us")
        .await
        .expect("first");
    let second = catalog
        .fetch_track_meta("1440841730", "us")
        .await
        .expect("second (cached)");
    assert_eq!(first, second);
    assert_eq!(
        catalog.transport().served().len(),
        1,
        "second call must be a cache hit"
    );
}

#[tokio::test]
async fn us_fallback_caches_under_original_key() {
    let mut fake = FakeTransport::new();
    fake.fail_with("/v1/catalog/jp/", 404);
    fake.on("/v1/catalog/us/songs/1440841730?", &track_json());
    let catalog = configured_catalog(fake).await;
    let meta = catalog
        .fetch_track_meta("1440841730", "jp")
        .await
        .expect("us fallback should succeed");
    assert_eq!(meta.id, "1440841730");

    let again = catalog
        .fetch_track_meta("1440841730", "jp")
        .await
        .expect("cached");
    assert_eq!(again, meta);
    let us_served = catalog
        .transport()
        .served()
        .into_iter()
        .filter(|u| u.contains("/v1/catalog/us/songs/"))
        .count();
    assert_eq!(us_served, 1, "second call must hit the jp cache key");
}

#[tokio::test]
async fn regional_chain_order() {
    let mut fake = FakeTransport::new();
    fake.fail_with("/v1/catalog/jp/", 404);
    fake.fail_with("/v1/catalog/us/", 404);
    fake.on("/v1/catalog/gb/songs/1440841730?", &track_json());
    let catalog = configured_catalog(fake).await;
    let meta = catalog
        .fetch_track_meta("1440841730", "jp")
        .await
        .expect("gb fallback should succeed");
    assert_eq!(meta.id, "1440841730");

    let served = catalog.transport().served();
    let order: Vec<&str> = served
        .iter()
        .map(|u| {
            u.split("/v1/catalog/")
                .nth(1)
                .and_then(|rest| rest.split('/').next())
                .unwrap_or("?")
        })
        .collect();
    assert_eq!(order, vec!["jp", "jp", "us", "us", "gb"]);
}

#[tokio::test]
async fn all_fail_rethrows_original_error() {
    let mut fake = FakeTransport::new();
    fake.fail_with("/v1/catalog/jp/", 404);
    fake.fail_with("/v1/catalog/us/", 503);
    for sf in ["gb", "in", "ca", "de", "fr", "au"] {
        fake.fail_with(&format!("/v1/catalog/{sf}/"), 404);
    }
    let catalog = configured_catalog(fake).await;
    let err = catalog
        .fetch_track_meta("1440841730", "jp")
        .await
        .expect_err("all storefronts fail");

    match err {
        CatalogError::Message(msg) => {
            assert_eq!(msg, "Apple Music track metadata was not found")
        }
        other => panic!("expected Message, got {other:?}"),
    }

    // 7 storefronts try songs + music-videos on 404 (14 calls), us fails on 503 immediately (1 call)
    assert_eq!(catalog.transport().served().len(), 15);
}

#[tokio::test]
async fn album_mapping_and_meta_from_collection() {
    let album = serde_json::json!({
        "data": [{
            "id": "1440841723",
            "type": "albums",
            "attributes": {
                "name": "Beauty Behind the Madness",
                "artistName": "The Weeknd",
                "url": "https://music.apple.com/us/album/beauty-behind-the-madness/1440841723",
                "contentRating": "explicit",
                "releaseDate": "2015-08-28",
                "trackCount": 2,
                "recordLabel": "Republic Records",
                "copyright": "2015 XO",
                "upc": "602547151602",
                "artwork": {"url": "https://x/{w}x{h}bb.{f}"}
            },
            "relationships": {
                "artists": { "data": [{ "id": "12345", "type": "artists" }] },
                "tracks": {
                    "data": [
                        {"id":"1","type":"songs","attributes":{"name":"T1","artistName":"The Weeknd","durationInMillis":100000,"discNumber":1,"playParams":{"id":"1","kind":"song"}}},
                        {"id":"2","type":"songs","attributes":{"name":"T2","artistName":"The Weeknd","durationInMillis":200000,"discNumber":1,"playParams":{"id":"2","kind":"song"}}}
                    ]
                }
            }
        }]
    })
    .to_string();
    let mut fake = FakeTransport::new();
    fake.on("/v1/catalog/us/albums/1440841723?", &album);
    let catalog = configured_catalog(fake).await;
    let res = catalog
        .fetch_album_tracks("1440841723", "us")
        .await
        .expect("album");
    assert_eq!(res.album.id, "1440841723");
    assert_eq!(res.album.album, "Beauty Behind the Madness");
    assert_eq!(res.album.release_date, "2015-08-28");
    assert_eq!(res.album.duration_secs, 0);
    assert!(res.album.explicit);
    assert_eq!(res.album.artwork_url, "https://x/1000x1000bb.jpg");
    assert_eq!(res.album.artist_id.as_deref(), Some("12345"));
    assert_eq!(res.album.record_label.as_deref(), Some("Republic Records"));
    assert_eq!(res.tracks.len(), 2);
    assert_eq!(res.tracks[0].title, "T1");
    assert_eq!(res.tracks[0].track_count, Some(2));
    assert_eq!(res.tracks[0].album, "Beauty Behind the Madness");
}

#[tokio::test]
async fn album_without_tracks_is_not_found() {
    let mut fake = FakeTransport::new();
    fake.on(
        "/v1/catalog/us/albums/55?",
        r#"{"data":[{"id":"55","type":"albums","attributes":{"name":"Empty"},"relationships":{"tracks":{"data":[]}}}]}"#,
    );
    let catalog = configured_catalog(fake).await;
    let err = catalog
        .fetch_album_tracks("55", "us")
        .await
        .expect_err("no tracks");
    match err {
        CatalogError::Message(msg) => {
            assert_eq!(msg, "Apple Music found no tracks for album 55")
        }
        other => panic!("expected Message, got {other:?}"),
    }
}

#[tokio::test]
async fn artist_album_tracks_deduplicate_and_map_name() {
    let mut fake = FakeTransport::new();
    fake.on(
        "/v1/catalog/us/artists/4797563/albums",
        r#"{"data":[{"id":"1000","type":"albums"},{"id":"1001","type":"albums"}]}"#,
    );
    fake.on(
        "/v1/catalog/us/artists/4797563",
        r#"{"data":[{"id":"4797563","type":"artists","attributes":{"name":"The Weeknd"}}]}"#,
    );
    fake.on(
        "/v1/catalog/us/albums/1000?",
        r#"{"data":[{"id":"1000","type":"albums","attributes":{"name":"Album 1","artistName":"The Weeknd"},"relationships":{"tracks":{"data":[{"id":"999","type":"songs","attributes":{"name":"Song 1","artistName":"The Weeknd","durationInMillis":60000}}]}}}]}"#,
    );
    fake.on(
        "/v1/catalog/us/albums/1001?",
        r#"{"data":[{"id":"1001","type":"albums","attributes":{"name":"Album 2","artistName":"The Weeknd"},"relationships":{"tracks":{"data":[{"id":"999","type":"songs","attributes":{"name":"Song 2","artistName":"The Weeknd","durationInMillis":60000}}]}}}]}"#,
    );
    let catalog = configured_catalog(fake).await;

    let res = catalog
        .fetch_artist_tracks("4797563", "us")
        .await
        .expect("artist");
    assert_eq!(res.artist_name, "The Weeknd");
    assert_eq!(res.tracks.len(), 1, "duplicate track IDs are removed");
    assert_eq!(res.tracks[0].id, "999");
    assert_eq!(res.tracks[0].title, "Song 1");
}

#[tokio::test]
async fn artist_without_albums_returns_not_found() {
    let mut fake = FakeTransport::new();
    fake.on("/v1/catalog/us/artists/123/albums", r#"{"data":[]}"#);
    fake.on(
        "/v1/catalog/us/artists/123",
        r#"{"data":[{"id":"123","type":"artists","attributes":{"name":"No Albums"}}]}"#,
    );
    let catalog = configured_catalog(fake).await;
    let err = catalog
        .fetch_artist_tracks("123", "us")
        .await
        .expect_err("empty artist");
    assert!(err.to_string().contains("no tracks for artist 123"));
}

#[tokio::test]
async fn artist_skips_an_unavailable_album_when_another_has_tracks() {
    let mut fake = FakeTransport::new();
    fake.on(
        "/v1/catalog/us/artists/7/albums",
        r#"{"data":[{"id":"bad","type":"albums"},{"id":"good","type":"albums"}]}"#,
    );
    fake.on(
        "/v1/catalog/us/artists/7",
        r#"{"data":[{"id":"7","type":"artists","attributes":{"name":"Solo"}}]}"#,
    );
    fake.fail_with("/v1/catalog/us/albums/bad?", 503);
    fake.on(
        "/v1/catalog/us/albums/good?",
        r#"{"data":[{"id":"good","type":"albums","attributes":{"name":"Available","artistName":"Solo"},"relationships":{"tracks":{"data":[{"id":"77","type":"songs","attributes":{"name":"Only Song","artistName":"Solo","durationInMillis":1000}}]}}}]}"#,
    );
    let catalog = configured_catalog(fake).await;
    let res = catalog
        .fetch_artist_tracks("7", "us")
        .await
        .expect("artist with one available album");
    assert_eq!(res.artist_name, "Solo");
    assert_eq!(res.tracks.len(), 1);
    assert_eq!(res.tracks[0].title, "Only Song");
}

#[tokio::test]
async fn search_never_errors_and_falls_back() {
    let mut fake = FakeTransport::new();
    fake.fail_with("/v1/catalog/jp/search", 500);
    fake.on(
        "/v1/catalog/us/search",
        r#"{"results":{"songs":{"data":[]}}}"#,
    );
    fake.on(
        "/v1/catalog/gb/search",
        r#"{"results":{"songs":{"data":[{"id":"5","type":"songs","attributes":{"name":"Found","artistName":"A","durationInMillis":1000}}]}}}"#,
    );
    let catalog = configured_catalog(fake).await;
    let results = catalog
        .search_catalog("query", 5, "jp")
        .await
        .expect("search never errors");
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].title, "Found");

    let served_before = catalog.transport().served().len();
    let again = catalog.search_catalog("query", 5, "jp").await.unwrap();
    assert_eq!(again, results);
    assert_eq!(catalog.transport().served().len(), served_before);
}

#[tokio::test]
async fn search_empty_results_fall_through_to_regional() {
    let mut fake = FakeTransport::new();
    fake.on(
        "/v1/catalog/us/search",
        r#"{"results":{"songs":{"data":[]}}}"#,
    );
    fake.on(
        "/v1/catalog/de/search",
        r#"{"results":{"songs":{"data":[{"id":"9","type":"songs","attributes":{"name":"De Hit","artistName":"B","durationInMillis":1000}}]}}}"#,
    );
    let catalog = configured_catalog(fake).await;
    let results = catalog
        .search_catalog("term", 5, "us")
        .await
        .expect("search");
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].title, "De Hit");
}

#[tokio::test]
async fn cache_ttl_expiry_refetches() {
    let mut fake = FakeTransport::new();
    fake.on("/v1/catalog/us/songs/1440841730?", &track_json());
    let catalog = Catalog::with_limits_and_auth(
        fake,
        10,
        Duration::from_millis(50),
        AppleMusicAuth::with_static_token("test-dev-token").await,
    );
    let _ = catalog
        .fetch_track_meta("1440841730", "us")
        .await
        .expect("first");
    assert_eq!(catalog.transport().served().len(), 1);
    tokio::time::sleep(Duration::from_millis(120)).await;
    let _ = catalog
        .fetch_track_meta("1440841730", "us")
        .await
        .expect("refetch after expiry");
    assert_eq!(
        catalog.transport().served().len(),
        2,
        "expired entry must refetch"
    );
}

#[tokio::test]
async fn clear_cache_forces_refetch() {
    let mut fake = FakeTransport::new();
    fake.on("/v1/catalog/us/songs/1440841730?", &track_json());
    let catalog = configured_catalog(fake).await;
    let _ = catalog
        .fetch_track_meta("1440841730", "us")
        .await
        .expect("first");
    catalog.clear_cache();
    let _ = catalog
        .fetch_track_meta("1440841730", "us")
        .await
        .expect("refetch after clear");
    assert_eq!(catalog.transport().served().len(), 2);
}

#[tokio::test]
async fn album_includes_music_videos_as_tracks() {
    let album = r#"{"data":[{"id":"1753101056","type":"albums","attributes":{"name":"Four Me (Apple Music Edition) - EP","artistName":"Karan Aujla"},"relationships":{"tracks":{"data":[{"id":"1753101068","type":"songs","attributes":{"name":"IDK HOW","artistName":"Karan Aujla","durationInMillis":180000}},{"id":"1753101549","type":"music-videos","attributes":{"name":"Up Next: Karan Aujla (Exclusive)","artistName":"Karan Aujla","durationInMillis":289000}}]}}}]}"#;
    let mut fake = FakeTransport::new();
    fake.on("/v1/catalog/us/albums/1753101056?", album);
    let catalog = configured_catalog(fake).await;
    let res = catalog
        .fetch_album_tracks("1753101056", "us")
        .await
        .expect("album tracks");
    assert_eq!(res.tracks.len(), 2, "both song and music-video included");
    assert_eq!(res.tracks[0].id, "1753101068");
    assert_eq!(res.tracks[0].title, "IDK HOW");
    assert_eq!(res.tracks[1].id, "1753101549");
    assert_eq!(res.tracks[1].title, "Up Next: Karan Aujla (Exclusive)");
}

#[tokio::test]
async fn fetch_track_supports_music_videos() {
    let json = r#"{"data":[{"id":"1753101549","type":"music-videos","attributes":{"name":"Up Next: Karan Aujla (Exclusive)","artistName":"Karan Aujla","durationInMillis":289000}}]}"#;
    let mut fake = FakeTransport::new();
    fake.on("/v1/catalog/us/music-videos/1753101549?", json);
    let catalog = configured_catalog(fake).await;
    let meta = catalog
        .fetch_track_meta("1753101549", "us")
        .await
        .expect("music video should be supported as track");
    assert_eq!(meta.id, "1753101549");
    assert_eq!(meta.title, "Up Next: Karan Aujla (Exclusive)");
}

#[tokio::test]
async fn fetch_track_rejects_response_without_track_data() {
    let mut fake = FakeTransport::new();
    fake.on("/v1/catalog/us/songs/999999999?", r#"{"data":[]}"#);
    let catalog = configured_catalog(fake).await;
    let err = catalog
        .fetch_track_meta("999999999", "us")
        .await
        .expect_err("response without a track should be rejected");
    match err {
        CatalogError::Message(msg) => {
            assert_eq!(msg, "Apple Music returned no metadata for track 999999999");
        }
        other => panic!("expected CatalogError::Message, got {other:?}"),
    }
}

#[tokio::test]
async fn playlist_client_batches_isrc_and_paginates_tracks() {
    let mut fake = FakeTransport::new();
    fake.with_scrape_routes();
    fake.on(
        "/v1/catalog/us/playlists/pl.123?include=tracks",
        r#"{
            "data": [{
                "id": "pl.123",
                "type": "playlists",
                "attributes": {
                    "name": "Top Hits",
                    "curatorName": "Apple Music",
                    "description": { "standard": "Weekly hits" }
                },
                "relationships": {
                    "tracks": {
                        "data": [
                            { "id": "10", "type": "songs", "attributes": { "name": "Track A", "artistName": "Artist A", "durationInMillis": 180000 } }
                        ],
                        "next": "/v1/catalog/us/playlists/pl.123/tracks?offset=100"
                    }
                }
            }]
        }"#,
    );
    fake.on(
        "/v1/catalog/us/playlists/pl.123/tracks?offset=100",
        r#"{
            "data": [
                { "id": "11", "type": "songs", "attributes": { "name": "Track B", "artistName": "Artist B", "durationInMillis": 210000 } }
            ]
        }"#,
    );
    fake.on(
        "/v1/catalog/us?ids[songs]=10%2C11",
        r#"{
            "data": [
                { "id": "10", "type": "songs", "attributes": { "isrc": "US10" } },
                { "id": "11", "type": "songs", "attributes": { "isrc": "US11" } }
            ]
        }"#,
    );

    let client = PlaylistClient::new(fake);
    let playlist = client
        .fetch_playlist_tracks("pl.123", "us")
        .await
        .expect("playlist");
    assert_eq!(playlist.title, "Top Hits");
    assert_eq!(playlist.curator_name.as_deref(), Some("Apple Music"));
    assert_eq!(playlist.description.as_deref(), Some("Weekly hits"));
    assert_eq!(playlist.tracks.len(), 2);
    assert_eq!(playlist.tracks[1].title, "Track B");

    let isrcs = client
        .fetch_songs_isrc(&["10".into(), "11".into()], "us")
        .await
        .expect("batch isrc");
    assert_eq!(isrcs.get("10").map(String::as_str), Some("US10"));
    assert_eq!(isrcs.get("11").map(String::as_str), Some("US11"));
}

#[tokio::test]
async fn discover_chart_artists_extracts_unique_numeric_ids_and_names() {
    let mut fake = FakeTransport::new();
    fake.on(
        "/v1/catalog/us/charts?types=albums,songs&limit=50&include=artists",
        r#"{
            "results": {
                "albums": [{
                    "data": [
                        {
                            "id": "alb1",
                            "type": "albums",
                            "attributes": {"artistName": "Artist One"},
                            "relationships": {"artists": {"data": [{"id": "111", "type": "artists"}]}}
                        },
                        {
                            "id": "alb2",
                            "type": "albums",
                            "attributes": {"artistName": "Artist Two"},
                            "relationships": {"artists": {"data": [{"id": "222", "type": "artists", "attributes": {"name": "Artist Two"}}]}}
                        }
                    ]
                }],
                "songs": [{
                    "data": [{
                        "id": "song1",
                        "type": "songs",
                        "attributes": {"artistName": "Artist One", "artistId": "111"}
                    }]
                }]
            },
            "included": [
                {"id": "111", "type": "artists", "attributes": {"name": "Artist One"}}
            ]
        }"#,
    );
    let catalog = configured_catalog(fake).await;
    let artists = catalog
        .discover_chart_artists("us")
        .await
        .expect("chart artists");
    assert_eq!(artists.len(), 2);
    assert!(
        artists
            .iter()
            .any(|a| a.id == "111" && a.name.as_deref() == Some("Artist One"))
    );
    assert!(
        artists
            .iter()
            .any(|a| a.id == "222" && a.name.as_deref() == Some("Artist Two"))
    );
}

#[tokio::test]
async fn search_artists_returns_unique_numeric_artist_ids() {
    let mut fake = FakeTransport::new();
    fake.on(
        "/v1/catalog/in/search?term=arijit&types=artists&limit=5",
        r#"{
            "results": {
                "artists": {
                    "data": [
                        {"id": "489660575", "type": "artists", "attributes": {"name": "Arijit Singh"}},
                        {"id": "489660575", "type": "artists", "attributes": {"name": "Arijit Singh"}},
                        {"id": "bad-id", "type": "artists", "attributes": {"name": "Invalid"}},
                        {"id": "999000", "type": "artists", "attributes": {"name": "Second Artist"}}
                    ]
                }
            }
        }"#,
    );
    let catalog = configured_catalog(fake).await;
    let artists = catalog
        .search_artists("arijit", 5, "in")
        .await
        .expect("artist search");
    assert_eq!(artists.len(), 2);
    assert_eq!(artists[0].id, "489660575");
    assert_eq!(artists[0].name.as_deref(), Some("Arijit Singh"));
    assert_eq!(artists[1].id, "999000");
}

#[tokio::test]
async fn fetch_similar_artists_extracts_views_and_falls_back_storefront() {
    let mut fake = FakeTransport::new();
    fake.on(
        "/v1/catalog/in/artists/100?views=similar-artists",
        r#"{"data":[{"id":"100","type":"artists","views":{"similar-artists":{"data":[]}}}]}"#,
    );
    fake.on(
        "/v1/catalog/us/artists/100?views=similar-artists",
        r#"{
            "data": [{
                "id": "100",
                "type": "artists",
                "views": {
                    "similar-artists": {
                        "data": [
                            {"id": "100", "type": "artists", "attributes": {"name": "Self"}},
                            {"id": "201", "type": "artists", "attributes": {"name": "Similar A"}},
                            {"id": "202", "type": "artists", "attributes": {"name": "Similar B"}}
                        ]
                    }
                }
            }]
        }"#,
    );
    let catalog = configured_catalog(fake).await;
    let similar = catalog
        .fetch_similar_artists("100", "in")
        .await
        .expect("similar artists");
    assert_eq!(similar.len(), 2);
    assert_eq!(similar[0].id, "201");
    assert_eq!(similar[0].name.as_deref(), Some("Similar A"));
    assert_eq!(similar[1].id, "202");
}
