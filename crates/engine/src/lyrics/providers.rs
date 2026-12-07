use std::{collections::HashSet, future::Future, sync::OnceLock, time::Duration};

use base64::Engine as _;
use music::url::urlencode;
use regex::Regex;
use serde::Deserialize;
use serde_json::Value;

use crate::lyrics::ttml::{format_lrc_timestamp, looks_like_ttml};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LyricsProviderId {
    BetterLyrics,
    YouLyPlus,
    Binimum,
    LrcRed,
    LrcLib,
    KuGou,
    Unison,
    BetterLyricsQq,
}

impl LyricsProviderId {
    pub const fn default_priority_order() -> [Self; 8] {
        [
            Self::BetterLyrics,
            Self::YouLyPlus,
            Self::Binimum,
            Self::LrcRed,
            Self::LrcLib,
            Self::KuGou,
            Self::Unison,
            Self::BetterLyricsQq,
        ]
    }

    pub const fn display_name(self) -> &'static str {
        match self {
            Self::BetterLyrics => "BetterLyrics",
            Self::YouLyPlus => "YouLyPlus",
            Self::Binimum => "Binimum Lyrics",
            Self::LrcRed => "lrc.red",
            Self::LrcLib => "LRCLIB",
            Self::KuGou => "KuGou",
            Self::Unison => "Unison",
            Self::BetterLyricsQq => "BetterLyrics (QQ)",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LyricsTimingTier {
    None = 0,
    Plain = 1,
    LineSynced = 2,
    WordSynced = 3,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LyricsTrackQuery {
    pub title: String,
    pub artist: String,
    pub album: Option<String>,
    pub duration_secs: i64,
    pub isrc: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RemoteLyricsCandidate {
    pub provider_id: LyricsProviderId,
    pub raw_lyrics: String,
    pub timing_hint: LyricsTimingTier,
    pub match_score: i32,
}

#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub status: u16,
    pub body: String,
}

impl HttpResponse {
    pub fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum LyricsHttpError {
    #[error("network error: {0}")]
    Network(String),
}

pub trait LyricsHttp: Send + Sync {
    fn get(
        &self,
        url: &str,
        headers: &[(&str, &str)],
        timeout: Duration,
    ) -> impl Future<Output = Result<HttpResponse, LyricsHttpError>> + Send;
}

#[derive(Clone, Default)]
pub struct ReqwestLyricsHttp {
    client: reqwest::Client,
}

impl ReqwestLyricsHttp {
    pub fn new(client: reqwest::Client) -> Self {
        Self { client }
    }
}

impl LyricsHttp for ReqwestLyricsHttp {
    async fn get(
        &self,
        url: &str,
        headers: &[(&str, &str)],
        timeout: Duration,
    ) -> Result<HttpResponse, LyricsHttpError> {
        let mut request = self.client.get(url).timeout(timeout);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let response = request
            .send()
            .await
            .map_err(|err| LyricsHttpError::Network(err.to_string()))?;
        let status = response.status().as_u16();
        let body = response
            .text()
            .await
            .map_err(|err| LyricsHttpError::Network(err.to_string()))?;
        Ok(HttpResponse { status, body })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ProviderFetchError {
    #[error("{0}")]
    Transient(String),
}

const BETTER_LYRICS_BASE: &str = "https://lyrics-api.boidu.dev/";
const BINIMUM_LOOKUP_URL: &str = "https://lyrics-api.binimum.org/";
const LRC_RED_BASE: &str = "https://lrc.red/";
const LRCLIB_BASE: &str = "https://lrclib.net/";
const KUGOU_SEARCH_BASE: &str = "https://mobileservice.kugou.com/";
const KUGOU_LYRICS_BASE: &str = "https://lyrics.kugou.com/";
const UNISON_BASE: &str = "https://unison.betterlyrics.org/";
const YOULY_PLUS_MIRRORS: [&str; 5] = [
    "https://lyricsplus.binimum.org/",
    "https://lyricsplus.prjktla.my.id/",
    "https://lyricsplus.prjktla.workers.dev/",
    "https://lyricsplus.atomix.one/",
    "https://lyricsplus-seven.vercel.app/",
];

const USER_AGENT: &str = "peerless-server/1.0";

pub async fn fetch_provider_candidates<H: LyricsHttp>(
    http: &H,
    provider_id: LyricsProviderId,
    query: &LyricsTrackQuery,
    timeout: Duration,
    limit: usize,
) -> Result<Vec<RemoteLyricsCandidate>, ProviderFetchError> {
    match provider_id {
        LyricsProviderId::BetterLyrics => {
            fetch_better_lyrics(
                http,
                provider_id,
                BETTER_LYRICS_BASE,
                &["getLyrics", "kugou/getLyrics"],
                query,
                timeout,
                limit,
            )
            .await
        }
        LyricsProviderId::BetterLyricsQq => {
            fetch_better_lyrics(
                http,
                provider_id,
                BETTER_LYRICS_BASE,
                &["qq/getLyrics"],
                query,
                timeout,
                limit,
            )
            .await
        }
        LyricsProviderId::YouLyPlus => {
            fetch_youly_plus(http, &YOULY_PLUS_MIRRORS, query, timeout).await
        }
        LyricsProviderId::Binimum => {
            fetch_binimum(http, BINIMUM_LOOKUP_URL, query, timeout, limit, false).await
        }
        LyricsProviderId::LrcRed => fetch_lrc_red(http, LRC_RED_BASE, query, timeout, limit).await,
        LyricsProviderId::LrcLib => fetch_lrclib(http, LRCLIB_BASE, query, timeout, limit).await,
        LyricsProviderId::KuGou => {
            fetch_kugou(
                http,
                KUGOU_SEARCH_BASE,
                KUGOU_LYRICS_BASE,
                query,
                timeout,
                limit,
            )
            .await
        }
        LyricsProviderId::Unison => fetch_unison(http, UNISON_BASE, query, timeout, limit).await,
    }
}

pub async fn fetch_better_lyrics<H: LyricsHttp>(
    http: &H,
    provider_id: LyricsProviderId,
    base_url: &str,
    endpoints: &[&str],
    query: &LyricsTrackQuery,
    timeout: Duration,
    limit: usize,
) -> Result<Vec<RemoteLyricsCandidate>, ProviderFetchError> {
    let clean_title = query.title.trim();
    let clean_artist = query.artist.trim();
    if clean_title.is_empty() || clean_artist.is_empty() {
        return Ok(Vec::new());
    }
    let clean_album = query.album.as_deref().map(str::trim).unwrap_or("");
    let base = ensure_trailing_slash(base_url);

    let mut candidates = Vec::new();
    let mut last_error: Option<ProviderFetchError> = None;

    for endpoint in endpoints {
        if candidates.len() >= limit {
            break;
        }
        let mut url = format!(
            "{base}{endpoint}?s={}&a={}",
            urlencode(clean_title),
            urlencode(clean_artist)
        );
        if !clean_album.is_empty() {
            url.push_str("&al=");
            url.push_str(&urlencode(clean_album));
        }
        if query.duration_secs > 0 {
            url.push_str("&d=");
            url.push_str(&query.duration_secs.to_string());
        }

        let res = match http.get(&url, &[("User-Agent", USER_AGENT)], timeout).await {
            Ok(res) => res,
            Err(err) => {
                last_error = Some(ProviderFetchError::Transient(err.to_string()));
                continue;
            }
        };
        if res.status == 404 || res.status == 204 {
            continue;
        }
        if !res.is_success() {
            if is_retryable_status(res.status) {
                last_error = Some(ProviderFetchError::Transient(format!(
                    "BetterLyrics HTTP {} on {endpoint}",
                    res.status
                )));
            }
            continue;
        }

        let Some((content, score)) = decode_better_lyrics(&res.body) else {
            continue;
        };
        let trimmed = content.trim();
        if trimmed.is_empty() {
            continue;
        }
        let tier = if looks_like_ttml(trimmed) {
            LyricsTimingTier::WordSynced
        } else {
            LyricsTimingTier::LineSynced
        };
        candidates.push(RemoteLyricsCandidate {
            provider_id,
            raw_lyrics: trimmed.to_owned(),
            timing_hint: tier,
            match_score: (score.unwrap_or(0.9) * 100.0) as i32,
        });
        if !candidates.is_empty() {
            break;
        }
    }

    if candidates.is_empty()
        && let Some(err) = last_error
    {
        return Err(err);
    }
    Ok(candidates)
}

fn decode_better_lyrics(body: &str) -> Option<(String, Option<f64>)> {
    let raw = body.trim_start_matches('\u{FEFF}');
    if raw.trim_start().starts_with('<') && looks_like_ttml(raw) {
        return Some((raw.trim().to_owned(), None));
    }
    let root: Value = serde_json::from_str(body).ok()?;
    let top_score = root.get("score").and_then(Value::as_f64);
    if let Some(ttml) = root.get("ttml").and_then(Value::as_str)
        && looks_like_ttml(ttml)
    {
        return Some((ttml.trim().to_owned(), top_score));
    }
    let (content, nested_score) = unwrap_better_lyrics_value(&root, 0)?;
    Some((content, top_score.or(nested_score)))
}

fn unwrap_better_lyrics_value(val: &Value, depth: usize) -> Option<(String, Option<f64>)> {
    if depth > 2 {
        return None;
    }
    match val {
        Value::Object(map) => {
            let score = map.get("score").and_then(Value::as_f64);
            for key in ["ttml", "lyrics", "data", "result", "response"] {
                if let Some(child) = map.get(key)
                    && let Some((content, inner_score)) =
                        unwrap_better_lyrics_value(child, depth + 1)
                {
                    return Some((content, score.or(inner_score)));
                }
            }
            None
        }
        Value::String(text) => {
            if looks_like_ttml(text) {
                Some((text.trim().to_owned(), None))
            } else if depth < 2
                && let Ok(nested) = serde_json::from_str::<Value>(text)
            {
                unwrap_better_lyrics_value(&nested, depth + 1)
            } else {
                None
            }
        }
        _ => None,
    }
}

pub async fn fetch_youly_plus<H: LyricsHttp>(
    http: &H,
    mirrors: &[&str],
    query: &LyricsTrackQuery,
    timeout: Duration,
) -> Result<Vec<RemoteLyricsCandidate>, ProviderFetchError> {
    let clean_title = query.title.trim();
    let clean_artist = query.artist.trim();
    if clean_title.is_empty() || clean_artist.is_empty() {
        return Ok(Vec::new());
    }
    let clean_album = query.album.as_deref().map(str::trim).unwrap_or("");
    let clean_isrc = query
        .isrc
        .as_deref()
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| !s.is_empty());

    let ttml_hit = query_youly_mirrors(
        http,
        mirrors,
        "v1/ttml/get",
        clean_title,
        clean_artist,
        clean_album,
        query.duration_secs,
        clean_isrc.as_deref(),
        timeout,
        |body| {
            let trimmed = body.trim();
            let candidate = if trimmed.starts_with('<') {
                Some(trimmed.to_owned())
            } else {
                serde_json::from_str::<YouLyTtmlResponse>(body)
                    .ok()
                    .and_then(|r| r.ttml)
                    .map(|s| s.trim().to_owned())
            };
            candidate
                .filter(|s| !s.is_empty() && looks_like_ttml(s))
                .map(|raw| (raw, LyricsTimingTier::WordSynced))
        },
    )
    .await?;

    if let Some((raw, tier)) = ttml_hit {
        return Ok(vec![RemoteLyricsCandidate {
            provider_id: LyricsProviderId::YouLyPlus,
            raw_lyrics: raw,
            timing_hint: tier,
            match_score: 0,
        }]);
    }

    let lrc_hit = query_youly_mirrors(
        http,
        mirrors,
        "v2/lyrics/get",
        clean_title,
        clean_artist,
        clean_album,
        query.duration_secs,
        clean_isrc.as_deref(),
        timeout,
        |body| {
            let decoded: YouLyLyricsResponse = serde_json::from_str(body).ok()?;
            let text = decoded.to_lyrics_text()?;
            let tier = if decoded
                .kind
                .as_deref()
                .is_some_and(|k| k.eq_ignore_ascii_case("Word"))
                && decoded.has_syllables()
            {
                LyricsTimingTier::WordSynced
            } else if decoded.lyrics.iter().any(|l| l.time.is_some()) {
                LyricsTimingTier::LineSynced
            } else {
                LyricsTimingTier::Plain
            };
            Some((text, tier))
        },
    )
    .await?;

    Ok(lrc_hit
        .map(|(raw, tier)| {
            vec![RemoteLyricsCandidate {
                provider_id: LyricsProviderId::YouLyPlus,
                raw_lyrics: raw,
                timing_hint: tier,
                match_score: 0,
            }]
        })
        .unwrap_or_default())
}

#[allow(clippy::too_many_arguments)]
async fn query_youly_mirrors<H, F>(
    http: &H,
    mirrors: &[&str],
    path: &str,
    title: &str,
    artist: &str,
    album: &str,
    duration_secs: i64,
    isrc: Option<&str>,
    timeout: Duration,
    decode: F,
) -> Result<Option<(String, LyricsTimingTier)>, ProviderFetchError>
where
    H: LyricsHttp,
    F: Fn(&str) -> Option<(String, LyricsTimingTier)>,
{
    let mut last_error: Option<ProviderFetchError> = None;
    let mut any_non_error_miss = false;

    for mirror in mirrors {
        let base = ensure_trailing_slash(mirror);
        let mut url = format!(
            "{base}{path}?title={}&artist={}",
            urlencode(title),
            urlencode(artist)
        );
        if !album.is_empty() {
            url.push_str("&album=");
            url.push_str(&urlencode(album));
        }
        if duration_secs > 0 {
            url.push_str("&duration=");
            url.push_str(&duration_secs.to_string());
        }
        if let Some(isrc) = isrc {
            url.push_str("&isrc=");
            url.push_str(&urlencode(isrc));
        }

        let res = match http
            .get(
                &url,
                &[("Accept", "application/json"), ("User-Agent", USER_AGENT)],
                timeout,
            )
            .await
        {
            Ok(res) => res,
            Err(err) => {
                last_error = Some(ProviderFetchError::Transient(err.to_string()));
                continue;
            }
        };
        if res.status == 404 || res.status == 204 {
            any_non_error_miss = true;
            continue;
        }
        if !res.is_success() {
            if is_retryable_status(res.status) {
                last_error = Some(ProviderFetchError::Transient(format!(
                    "YouLyPlus HTTP {} on {base}",
                    res.status
                )));
            } else {
                any_non_error_miss = true;
            }
            continue;
        }
        if let Some(hit) = decode(&res.body) {
            return Ok(Some(hit));
        }
        any_non_error_miss = true;
    }

    if !any_non_error_miss && let Some(err) = last_error {
        return Err(err);
    }
    Ok(None)
}

#[derive(Deserialize)]
struct YouLyTtmlResponse {
    ttml: Option<String>,
}

#[derive(Deserialize)]
struct YouLyLyricsResponse {
    #[serde(rename = "type")]
    kind: Option<String>,
    #[serde(default)]
    lyrics: Vec<YouLyLine>,
}

#[derive(Deserialize)]
struct YouLyLine {
    time: Option<i64>,
    text: Option<String>,
    syllabus: Option<Vec<YouLySyllable>>,
}

#[derive(Deserialize)]
struct YouLySyllable {
    time: Option<i64>,
    text: Option<String>,
}

impl YouLyLyricsResponse {
    fn has_syllables(&self) -> bool {
        self.lyrics.iter().any(|line| {
            line.syllabus.as_deref().unwrap_or(&[]).iter().any(|s| {
                s.time.is_some() && s.text.as_deref().is_some_and(|t| !t.trim().is_empty())
            })
        })
    }

    fn to_lyrics_text(&self) -> Option<String> {
        if self.lyrics.is_empty() {
            return None;
        }
        let is_word = self
            .kind
            .as_deref()
            .is_some_and(|k| k.eq_ignore_ascii_case("Word"));
        let timed: Vec<&YouLyLine> = self.lyrics.iter().filter(|l| l.time.is_some()).collect();
        if !timed.is_empty() {
            let joined = timed
                .into_iter()
                .map(|line| {
                    let mut row = format!("[{}]", format_lrc_timestamp(line.time.unwrap_or(0)));
                    let syllables: Vec<&YouLySyllable> = line
                        .syllabus
                        .as_deref()
                        .unwrap_or(&[])
                        .iter()
                        .filter(|s| {
                            s.time.is_some()
                                && s.text.as_deref().is_some_and(|t| !t.trim().is_empty())
                        })
                        .collect();
                    if is_word && !syllables.is_empty() {
                        for syl in syllables {
                            row.push('<');
                            row.push_str(&format_lrc_timestamp(syl.time.unwrap_or(0)));
                            row.push('>');
                            row.push_str(syl.text.as_deref().unwrap_or(""));
                        }
                    } else {
                        row.push_str(line.text.as_deref().unwrap_or(""));
                    }
                    row
                })
                .collect::<Vec<_>>()
                .join("\n");
            return (!joined.trim().is_empty()).then_some(joined);
        }
        let plain = self
            .lyrics
            .iter()
            .filter_map(|l| l.text.as_deref().map(str::trim))
            .filter(|t| !t.is_empty())
            .collect::<Vec<_>>()
            .join("\n");
        (!plain.trim().is_empty()).then_some(plain)
    }
}

pub async fn fetch_binimum<H: LyricsHttp>(
    http: &H,
    lookup_url: &str,
    query: &LyricsTrackQuery,
    timeout: Duration,
    limit: usize,
    allow_http_in_tests: bool,
) -> Result<Vec<RemoteLyricsCandidate>, ProviderFetchError> {
    let clean_title = query.title.trim();
    let clean_artist = query.artist.trim();
    if clean_title.is_empty() || clean_artist.is_empty() {
        return Ok(Vec::new());
    }
    let clean_album = query.album.as_deref().map(str::trim).unwrap_or("");
    let mut url = format!(
        "{lookup_url}?track={}&artist={}",
        urlencode(clean_title),
        urlencode(clean_artist)
    );
    if !clean_album.is_empty() {
        url.push_str("&album=");
        url.push_str(&urlencode(clean_album));
    }
    if query.duration_secs > 0 {
        url.push_str("&duration=");
        url.push_str(&query.duration_secs.to_string());
    }

    let res = http
        .get(
            &url,
            &[("Accept", "application/json"), ("User-Agent", USER_AGENT)],
            timeout,
        )
        .await
        .map_err(|err| ProviderFetchError::Transient(err.to_string()))?;
    if res.status == 404 || res.status == 204 {
        return Ok(Vec::new());
    }
    if !res.is_success() {
        if is_retryable_status(res.status) {
            return Err(ProviderFetchError::Transient(format!(
                "Binimum HTTP {}",
                res.status
            )));
        }
        return Ok(Vec::new());
    }

    let mut matches = serde_json::from_str::<BinimumLookupResponse>(&res.body)
        .map(|r| r.results)
        .unwrap_or_default();
    matches.sort_by(|a, b| {
        let a_word = a.timing_type.as_deref() == Some("word");
        let b_word = b.timing_type.as_deref() == Some("word");
        b_word.cmp(&a_word).then_with(|| {
            let da = duration_delta_f64(query.duration_secs, a.duration);
            let db = duration_delta_f64(query.duration_secs, b.duration);
            da.total_cmp(&db)
        })
    });

    let mut seen_urls = HashSet::new();
    let mut candidates = Vec::new();
    for item in matches {
        if candidates.len() >= limit.max(1) {
            break;
        }
        if !seen_urls.insert(item.lyrics_url.clone()) {
            continue;
        }
        let Ok(parsed) = reqwest::Url::parse(&item.lyrics_url) else {
            continue;
        };
        let valid_scheme =
            parsed.scheme() == "https" || (allow_http_in_tests && parsed.scheme() == "http");
        if !valid_scheme || parsed.host_str().unwrap_or("").is_empty() {
            continue;
        }
        let Ok(ttml_res) = http
            .get(
                &item.lyrics_url,
                &[
                    ("Accept", "application/ttml+xml, application/xml, text/xml"),
                    ("User-Agent", USER_AGENT),
                ],
                timeout,
            )
            .await
        else {
            continue;
        };
        if !ttml_res.is_success() {
            continue;
        }
        let ttml = ttml_res.body.trim();
        if ttml.is_empty() {
            continue;
        }
        let tier = if item
            .timing_type
            .as_deref()
            .is_some_and(|t| t.eq_ignore_ascii_case("word"))
            || looks_like_ttml(ttml)
        {
            LyricsTimingTier::WordSynced
        } else {
            LyricsTimingTier::LineSynced
        };
        candidates.push(RemoteLyricsCandidate {
            provider_id: LyricsProviderId::Binimum,
            raw_lyrics: ttml.to_owned(),
            timing_hint: tier,
            match_score: 0,
        });
    }
    Ok(candidates)
}

#[derive(Deserialize)]
struct BinimumLookupResponse {
    #[serde(default)]
    results: Vec<BinimumTrackMatch>,
}

#[derive(Deserialize)]
struct BinimumTrackMatch {
    #[serde(rename = "lyricsUrl")]
    lyrics_url: String,
    timing_type: Option<String>,
    duration: Option<f64>,
}

pub async fn fetch_lrc_red<H: LyricsHttp>(
    http: &H,
    base_url: &str,
    query: &LyricsTrackQuery,
    timeout: Duration,
    limit: usize,
) -> Result<Vec<RemoteLyricsCandidate>, ProviderFetchError> {
    let clean_title = query.title.trim();
    let clean_artist = query.artist.trim();
    if clean_title.is_empty() || clean_artist.is_empty() {
        return Ok(Vec::new());
    }
    let base = ensure_trailing_slash(base_url);

    if let Some(isrc) = query
        .isrc
        .as_deref()
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| is_valid_isrc(s))
        && let Some(ttml) = fetch_lrc_red_ttml(http, &base, &isrc, timeout).await
    {
        return Ok(vec![RemoteLyricsCandidate {
            provider_id: LyricsProviderId::LrcRed,
            raw_lyrics: ttml,
            timing_hint: LyricsTimingTier::WordSynced,
            match_score: 110,
        }]);
    }

    let cleaned_title = clean_title_brackets(clean_title);
    let primary = primary_artist(clean_artist);
    let q = format!("{cleaned_title} {primary}").trim().to_owned();
    let search_url = format!("{base}search.json?q={}", urlencode(&q));

    let search_res = http
        .get(
            &search_url,
            &[("Accept", "application/json"), ("User-Agent", USER_AGENT)],
            timeout,
        )
        .await
        .map_err(|err| ProviderFetchError::Transient(err.to_string()))?;
    if search_res.status == 404 || search_res.status == 204 {
        return Ok(Vec::new());
    }
    if !search_res.is_success() {
        if is_retryable_status(search_res.status) {
            return Err(ProviderFetchError::Transient(format!(
                "lrc.red HTTP {}",
                search_res.status
            )));
        }
        return Ok(Vec::new());
    }

    let hits = serde_json::from_str::<LrcRedSearchResponse>(&search_res.body)
        .map(|r| r.hits)
        .unwrap_or_default();
    let wanted_title = normalize_match_key(&cleaned_title);
    let wanted_artists = split_artists(clean_artist);
    if wanted_title.is_empty() || wanted_artists.is_empty() {
        return Ok(Vec::new());
    }

    let mut ranked: Vec<(i32, bool, f64, LrcRedHit)> = hits
        .into_iter()
        .filter(|hit| is_valid_isrc(&hit.isrc))
        .filter_map(|hit| {
            let candidate_title = normalize_match_key(&clean_title_brackets(&hit.title));
            let t_score = simple_title_score(&wanted_title, &candidate_title);
            if t_score == 0 || !artist_overlaps(&wanted_artists, &hit.artist) {
                return None;
            }
            let delta = duration_delta_f64(query.duration_secs, hit.duration);
            if query.duration_secs > 0 && hit.duration.is_some() && delta > 3.0 {
                return None;
            }
            let by_model = hit.by_model;
            Some((t_score, by_model, delta, hit))
        })
        .collect();

    ranked.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.2.total_cmp(&b.2))
    });

    let mut seen_isrc = HashSet::new();
    let mut candidates = Vec::new();
    for (_, by_model, _, hit) in ranked {
        if candidates.len() >= limit.clamp(1, 3) {
            break;
        }
        if !seen_isrc.insert(hit.isrc.clone()) {
            continue;
        }
        let Some(ttml) = fetch_lrc_red_ttml(http, &base, &hit.isrc, timeout).await else {
            continue;
        };
        candidates.push(RemoteLyricsCandidate {
            provider_id: LyricsProviderId::LrcRed,
            raw_lyrics: ttml,
            timing_hint: LyricsTimingTier::WordSynced,
            match_score: 90 + if !by_model { 10 } else { 0 },
        });
    }
    Ok(candidates)
}

async fn fetch_lrc_red_ttml<H: LyricsHttp>(
    http: &H,
    base: &str,
    isrc: &str,
    timeout: Duration,
) -> Option<String> {
    let url = format!("{base}s/{isrc}.ttml");
    let res = http
        .get(
            &url,
            &[
                ("Accept", "application/ttml+xml, application/xml, text/xml"),
                ("User-Agent", USER_AGENT),
            ],
            timeout,
        )
        .await
        .ok()?;
    if !res.is_success() {
        return None;
    }
    let trimmed = res.body.trim();
    looks_like_ttml(trimmed).then(|| trimmed.to_owned())
}

#[derive(Deserialize)]
struct LrcRedSearchResponse {
    #[serde(default)]
    hits: Vec<LrcRedHit>,
}

#[derive(Deserialize)]
struct LrcRedHit {
    isrc: String,
    title: String,
    artist: String,
    duration: Option<f64>,
    #[serde(default, rename = "byModel")]
    by_model: bool,
}

pub async fn fetch_lrclib<H: LyricsHttp>(
    http: &H,
    base_url: &str,
    query: &LyricsTrackQuery,
    timeout: Duration,
    limit: usize,
) -> Result<Vec<RemoteLyricsCandidate>, ProviderFetchError> {
    let clean_artist = strip_bracket_qualifiers(query.artist.trim());
    let clean_title = strip_bracket_qualifiers(query.title.trim());
    if clean_title.is_empty() {
        return Ok(Vec::new());
    }
    let base = ensure_trailing_slash(base_url);

    let simplified_artist = split_first_feat(&clean_artist);
    let simplified_title = split_first_feat(&clean_title);

    let mut urls = Vec::new();
    if !clean_artist.is_empty() {
        urls.push(format!(
            "{base}api/search?track_name={}&artist_name={}",
            urlencode(&clean_title),
            urlencode(&clean_artist)
        ));
        urls.push(format!(
            "{base}api/search?q={}",
            urlencode(&format!("{clean_artist} {clean_title}"))
        ));
        if simplified_artist != clean_artist || simplified_title != clean_title {
            urls.push(format!(
                "{base}api/search?track_name={}&artist_name={}",
                urlencode(&simplified_title),
                urlencode(&simplified_artist)
            ));
        }
    } else {
        urls.push(format!(
            "{base}api/search?track_name={}",
            urlencode(&clean_title)
        ));
        urls.push(format!("{base}api/search?q={}", urlencode(&clean_title)));
    }

    let mut responses = Vec::new();
    let mut all_failed = true;
    for url in &urls {
        match lrclib_search_request(http, url, timeout).await {
            Ok(batch) => {
                all_failed = false;
                if !batch.is_empty() {
                    responses = batch;
                    break;
                }
            }
            Err(_) => continue,
        }
    }

    if responses.is_empty() && all_failed {
        return Err(ProviderFetchError::Transient(
            "LRCLIB search failed".to_owned(),
        ));
    }

    if responses.is_empty()
        && query.duration_secs > 0
        && !clean_artist.is_empty()
        && let Ok(Some(exact)) = lrclib_get_exact(
            http,
            &base,
            &clean_title,
            &clean_artist,
            query.album.as_deref().unwrap_or(""),
            query.duration_secs,
            timeout,
        )
        .await
    {
        responses.push(exact);
    }

    if responses.is_empty() {
        return Ok(Vec::new());
    }

    let strict_mode = limit <= 1;
    let mut ranked: Vec<(i32, bool, f64, LrcLibRecord)> = responses
        .into_iter()
        .filter_map(|rec| {
            let score = lrclib_match_score(query, &rec, strict_mode)?;
            let synced = rec.has_synced_content();
            let delta = if query.duration_secs > 0 {
                (rec.duration - query.duration_secs as f64).abs()
            } else {
                0.0
            };
            Some((score, synced, delta, rec))
        })
        .collect();

    ranked.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.2.total_cmp(&b.2))
    });

    Ok(ranked
        .into_iter()
        .take(limit.max(1))
        .filter_map(|(score, _, _, rec)| {
            let has_word = rec
                .lyricsfile
                .as_deref()
                .is_some_and(|lf| parse_lyricsfile_v1(lf).is_some());
            let raw = rec.preferred_lyrics_content()?;
            let tier = if has_word {
                LyricsTimingTier::WordSynced
            } else if rec.has_synced_content() {
                LyricsTimingTier::LineSynced
            } else {
                LyricsTimingTier::Plain
            };
            Some(RemoteLyricsCandidate {
                provider_id: LyricsProviderId::LrcLib,
                raw_lyrics: raw,
                timing_hint: tier,
                match_score: score,
            })
        })
        .collect())
}

async fn lrclib_search_request<H: LyricsHttp>(
    http: &H,
    url: &str,
    timeout: Duration,
) -> Result<Vec<LrcLibRecord>, ProviderFetchError> {
    let res = http
        .get(
            url,
            &[("Accept", "application/json"), ("User-Agent", USER_AGENT)],
            timeout,
        )
        .await
        .map_err(|e| ProviderFetchError::Transient(e.to_string()))?;
    if !res.is_success() {
        if is_retryable_status(res.status) {
            return Err(ProviderFetchError::Transient(format!(
                "LRCLIB HTTP {}",
                res.status
            )));
        }
        return Ok(Vec::new());
    }
    Ok(serde_json::from_str::<Vec<LrcLibRecord>>(&res.body).unwrap_or_default())
}

async fn lrclib_get_exact<H: LyricsHttp>(
    http: &H,
    base: &str,
    track_name: &str,
    artist_name: &str,
    album_name: &str,
    duration: i64,
    timeout: Duration,
) -> Result<Option<LrcLibRecord>, ProviderFetchError> {
    let url = format!(
        "{base}api/get?track_name={}&artist_name={}&album_name={}&duration={duration}",
        urlencode(track_name),
        urlencode(artist_name),
        urlencode(album_name)
    );
    let res = http
        .get(
            &url,
            &[("Accept", "application/json"), ("User-Agent", USER_AGENT)],
            timeout,
        )
        .await
        .map_err(|e| ProviderFetchError::Transient(e.to_string()))?;
    if !res.is_success() {
        return Ok(None);
    }
    Ok(serde_json::from_str::<LrcLibRecord>(&res.body).ok())
}

#[derive(Deserialize)]
struct LrcLibRecord {
    #[serde(default)]
    name: String,
    #[serde(default, rename = "artistName")]
    artist_name: String,
    #[serde(default)]
    duration: f64,
    #[serde(rename = "plainLyrics")]
    plain_lyrics: Option<String>,
    #[serde(rename = "syncedLyrics")]
    synced_lyrics: Option<String>,
    lyricsfile: Option<String>,
}

impl LrcLibRecord {
    fn has_synced_content(&self) -> bool {
        self.lyricsfile
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
            || self
                .synced_lyrics
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
    }

    fn preferred_lyrics_content(&self) -> Option<String> {
        self.lyricsfile
            .as_deref()
            .and_then(parse_lyricsfile_v1)
            .or_else(|| {
                self.synced_lyrics
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
            })
            .or_else(|| {
                self.plain_lyrics
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
            })
    }
}

fn lrclib_match_score(query: &LyricsTrackQuery, rec: &LrcLibRecord, strict: bool) -> Option<i32> {
    if rec
        .plain_lyrics
        .as_deref()
        .is_none_or(|s| s.trim().is_empty())
        && !rec.has_synced_content()
    {
        return None;
    }
    let has_synced = rec.has_synced_content();
    let mut score = 0i32;
    if query.duration_secs > 0 && rec.duration > 0.0 {
        let dur = query.duration_secs as f64;
        let tolerance = if !strict {
            15.0
        } else if has_synced {
            (dur * 0.02).clamp(5.0, 8.0)
        } else {
            (dur * 0.04).clamp(8.0, 15.0)
        };
        let diff = (rec.duration - dur).abs();
        if diff > tolerance {
            return None;
        }
        score += (tolerance - diff).max(0.0) as i32;
    }

    let wanted_title = normalize_match_key(&clean_title_brackets(&query.title));
    let cand_title = normalize_match_key(&clean_title_brackets(&rec.name));
    if wanted_title.is_empty() || cand_title.is_empty() {
        return None;
    }
    if wanted_title == cand_title {
        score += 70;
    } else if wanted_title.contains(&cand_title) || cand_title.contains(&wanted_title) {
        score += 45;
    } else {
        return None;
    }

    if !query.artist.trim().is_empty() {
        let wanted_artists = split_artists(&query.artist);
        if !wanted_artists.is_empty() && !artist_overlaps(&wanted_artists, &rec.artist_name) {
            return None;
        }
        score += 30;
    }
    if has_synced {
        score += 10;
    }
    Some(score)
}

/// Parses draft Lyricsfile v1.0 YAML subset returned by LRCLIB into Enhanced LRC.
fn parse_lyricsfile_v1(raw: &str) -> Option<String> {
    let mut version_ok = false;
    let mut in_lines = false;
    let mut lines_out: Vec<String> = Vec::new();
    let mut cur_text: Option<String> = None;
    let mut cur_start: Option<i64> = None;
    let mut cur_words: Vec<(String, i64)> = Vec::new();
    let mut pending_word_text: Option<String> = None;

    let flush_line = |text: Option<String>,
                      start: Option<i64>,
                      words: Vec<(String, i64)>,
                      out: &mut Vec<String>| {
        let line_start = start.or_else(|| words.first().map(|(_, ms)| *ms));
        let Some(ms) = line_start else { return };
        let content = if !words.is_empty() {
            words
                .iter()
                .map(|(w, wms)| format!("<{}>{w}", format_lrc_timestamp(*wms)))
                .collect::<String>()
        } else {
            text.unwrap_or_default()
        };
        if !content.trim().is_empty() {
            out.push(format!("[{}]{content}", format_lrc_timestamp(ms)));
        }
    };

    for raw_line in raw.lines().take(20_000) {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if !in_lines {
            if let Some(ver) = trimmed.strip_prefix("version:") {
                let v = unquote_yaml(ver.trim());
                if v != "1.0" {
                    return None;
                }
                version_ok = true;
            } else if trimmed == "lines:" {
                in_lines = true;
            }
            continue;
        }
        let indent = raw_line.len() - raw_line.trim_start().len();
        if indent <= 2 && trimmed.starts_with("- ") {
            flush_line(
                cur_text.take(),
                cur_start.take(),
                std::mem::take(&mut cur_words),
                &mut lines_out,
            );
            pending_word_text = None;
            let rest = trimmed[2..].trim();
            if let Some((k, v)) = rest.split_once(':') {
                apply_line_kv(k.trim(), v.trim(), &mut cur_text, &mut cur_start);
            }
        } else if let Some(stripped) = trimmed.strip_prefix("- ") {
            if let Some(wtext) = pending_word_text.take()
                && let Some(wms) = cur_start
            {
                let _ = (wtext, wms);
            }
            let rest = stripped.trim();
            if let Some((k, v)) = rest.split_once(':') {
                match k.trim() {
                    "text" => pending_word_text = Some(unquote_yaml(v.trim())),
                    "start_ms" => {
                        if let (Some(wtext), Some(ms)) =
                            (pending_word_text.take(), v.trim().parse::<i64>().ok())
                        {
                            cur_words.push((wtext, ms));
                        }
                    }
                    _ => {}
                }
            }
        } else if let Some((k, v)) = trimmed.split_once(':') {
            let key = k.trim();
            let val = v.trim();
            if indent >= 6 {
                match key {
                    "text" => pending_word_text = Some(unquote_yaml(val)),
                    "start_ms" => {
                        if let (Some(wtext), Some(ms)) =
                            (pending_word_text.take(), val.parse::<i64>().ok())
                        {
                            cur_words.push((wtext, ms));
                        }
                    }
                    _ => {}
                }
            } else {
                apply_line_kv(key, val, &mut cur_text, &mut cur_start);
            }
        }
    }
    flush_line(cur_text, cur_start, cur_words, &mut lines_out);
    if !version_ok || lines_out.is_empty() {
        return None;
    }
    Some(lines_out.join("\n"))
}

fn apply_line_kv(key: &str, val: &str, text: &mut Option<String>, start: &mut Option<i64>) {
    match key {
        "text" => *text = Some(unquote_yaml(val)),
        "start_ms" => *start = val.parse::<i64>().ok(),
        _ => {}
    }
}

fn unquote_yaml(val: &str) -> String {
    let trimmed = val.trim();
    if trimmed.len() >= 2
        && ((trimmed.starts_with('"') && trimmed.ends_with('"'))
            || (trimmed.starts_with('\'') && trimmed.ends_with('\'')))
    {
        trimmed[1..trimmed.len() - 1]
            .replace("\\\"", "\"")
            .replace("\\n", " ")
    } else {
        trimmed.to_owned()
    }
}

pub async fn fetch_kugou<H: LyricsHttp>(
    http: &H,
    song_search_base: &str,
    lyrics_base: &str,
    query: &LyricsTrackQuery,
    timeout: Duration,
    limit: usize,
) -> Result<Vec<RemoteLyricsCandidate>, ProviderFetchError> {
    let clean_title = clean_kugou_title(query.title.trim());
    let clean_artist = clean_kugou_artist(query.artist.trim());
    if clean_title.is_empty() {
        return Ok(Vec::new());
    }
    let keyword = if clean_artist.is_empty() {
        clean_title
    } else {
        format!("{clean_title} - {clean_artist}")
    };

    let search_url = format!(
        "{}api/v3/search/song?version=9108&plat=0&pagesize=8&showtype=0&keyword={}",
        ensure_trailing_slash(song_search_base),
        urlencode(&keyword)
    );
    let song_res = http
        .get(&search_url, &[("User-Agent", USER_AGENT)], timeout)
        .await
        .map_err(|e| ProviderFetchError::Transient(e.to_string()))?;
    if !song_res.is_success() {
        if is_retryable_status(song_res.status) {
            return Err(ProviderFetchError::Transient(format!(
                "KuGou search HTTP {}",
                song_res.status
            )));
        }
        return Ok(Vec::new());
    }
    let songs = serde_json::from_str::<KuGouSongResponse>(&song_res.body)
        .map(|r| r.data.info)
        .unwrap_or_default();

    let l_base = ensure_trailing_slash(lyrics_base);
    let mut candidates = Vec::new();
    let mut seen_ids = HashSet::new();

    for song in songs {
        if candidates.len() >= limit {
            break;
        }
        if query.duration_secs > 0 && (song.duration - query.duration_secs).abs() > 8 {
            continue;
        }
        let lyric_list =
            kugou_search_lyrics(http, &l_base, Some(&song.hash), None, -1, timeout).await;
        let Some(first) = lyric_list.into_iter().next() else {
            continue;
        };
        if !seen_ids.insert(first.id) {
            continue;
        }
        let Some(content) =
            kugou_download_lyrics(http, &l_base, first.id, &first.accesskey, timeout).await
        else {
            continue;
        };
        candidates.push(RemoteLyricsCandidate {
            provider_id: LyricsProviderId::KuGou,
            raw_lyrics: content,
            timing_hint: LyricsTimingTier::LineSynced,
            match_score: 0,
        });
    }

    if candidates.len() < limit {
        let fallback = kugou_search_lyrics(
            http,
            &l_base,
            None,
            Some(&keyword),
            query.duration_secs,
            timeout,
        )
        .await;
        for entry in fallback {
            if candidates.len() >= limit {
                break;
            }
            if !seen_ids.insert(entry.id) {
                continue;
            }
            let Some(content) =
                kugou_download_lyrics(http, &l_base, entry.id, &entry.accesskey, timeout).await
            else {
                continue;
            };
            candidates.push(RemoteLyricsCandidate {
                provider_id: LyricsProviderId::KuGou,
                raw_lyrics: content,
                timing_hint: LyricsTimingTier::LineSynced,
                match_score: 0,
            });
        }
    }

    Ok(candidates)
}

async fn kugou_search_lyrics<H: LyricsHttp>(
    http: &H,
    lyrics_base: &str,
    hash: Option<&str>,
    keyword: Option<&str>,
    duration_secs: i64,
    timeout: Duration,
) -> Vec<KuGouLyricCandidate> {
    let mut url = format!("{lyrics_base}search?ver=1&man=yes&client=pc");
    if let Some(h) = hash.filter(|s| !s.is_empty()) {
        url.push_str("&hash=");
        url.push_str(&urlencode(h));
    }
    if let Some(kw) = keyword.filter(|s| !s.is_empty()) {
        url.push_str("&keyword=");
        url.push_str(&urlencode(kw));
    }
    if duration_secs > 0 {
        url.push_str("&duration=");
        url.push_str(&(duration_secs * 1000).to_string());
    }
    let Ok(res) = http.get(&url, &[("User-Agent", USER_AGENT)], timeout).await else {
        return Vec::new();
    };
    if !res.is_success() {
        return Vec::new();
    }
    serde_json::from_str::<KuGouLyricsSearchResponse>(&res.body)
        .map(|r| r.candidates)
        .unwrap_or_default()
}

async fn kugou_download_lyrics<H: LyricsHttp>(
    http: &H,
    lyrics_base: &str,
    id: i64,
    access_key: &str,
    timeout: Duration,
) -> Option<String> {
    let url = format!(
        "{lyrics_base}download?fmt=lrc&charset=utf8&client=pc&ver=1&id={id}&accesskey={}",
        urlencode(access_key)
    );
    let res = http
        .get(&url, &[("User-Agent", USER_AGENT)], timeout)
        .await
        .ok()?;
    if !res.is_success() {
        return None;
    }
    let encoded = serde_json::from_str::<KuGouDownloadResponse>(&res.body)
        .ok()?
        .content;
    if encoded.trim().is_empty() {
        return None;
    }
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(encoded.trim())
        .ok()?;
    let text = String::from_utf8(decoded).ok()?;
    let normalized = normalize_kugou_lrc(&text);
    (!normalized.trim().is_empty()).then_some(normalized)
}

fn normalize_kugou_lrc(raw: &str) -> String {
    static ACCEPTED_RE: OnceLock<Regex> = OnceLock::new();
    static BANNED_RE: OnceLock<Regex> = OnceLock::new();
    let accepted =
        ACCEPTED_RE.get_or_init(|| Regex::new(r"^\[\d\d:\d\d\.\d{2,3}\].*$").expect("valid regex"));
    let banned = BANNED_RE.get_or_init(|| Regex::new(r"^.+].+[:：].+$").expect("valid regex"));

    let lines: Vec<String> = raw
        .replace("&apos;", "'")
        .lines()
        .filter(|line| accepted.is_match(line.trim()))
        .map(|s| s.trim().to_owned())
        .collect();
    if lines.is_empty() {
        return String::new();
    }
    let head_scan_end = (lines.len() / 2).min(30);
    let mut head_cut = 0usize;
    for i in (0..head_scan_end).rev() {
        if banned.is_match(&lines[i]) {
            head_cut = i + 1;
            break;
        }
    }
    let remaining = lines.len().saturating_sub(head_cut);
    let tail_scan_start = (head_cut + remaining.div_ceil(2)).max(lines.len().saturating_sub(30));
    let mut tail_start = lines.len();
    for (i, line) in lines.iter().enumerate().skip(tail_scan_start) {
        if banned.is_match(line) {
            tail_start = i;
            break;
        }
    }
    if tail_start <= head_cut {
        return String::new();
    }
    lines[head_cut..tail_start].join("\n")
}

#[derive(Deserialize)]
struct KuGouSongResponse {
    #[serde(default)]
    data: KuGouSongData,
}

#[derive(Default, Deserialize)]
struct KuGouSongData {
    #[serde(default)]
    info: Vec<KuGouSongInfo>,
}

#[derive(Deserialize)]
struct KuGouSongInfo {
    #[serde(default)]
    duration: i64,
    #[serde(default)]
    hash: String,
}

#[derive(Deserialize)]
struct KuGouLyricsSearchResponse {
    #[serde(default)]
    candidates: Vec<KuGouLyricCandidate>,
}

#[derive(Deserialize)]
struct KuGouLyricCandidate {
    id: i64,
    #[serde(default)]
    accesskey: String,
}

#[derive(Deserialize)]
struct KuGouDownloadResponse {
    #[serde(default)]
    content: String,
}

pub async fn fetch_unison<H: LyricsHttp>(
    http: &H,
    base_url: &str,
    query: &LyricsTrackQuery,
    timeout: Duration,
    limit: usize,
) -> Result<Vec<RemoteLyricsCandidate>, ProviderFetchError> {
    let clean_title = query.title.trim();
    let clean_artist = query.artist.trim();
    if clean_title.is_empty() || clean_artist.is_empty() {
        return Ok(Vec::new());
    }
    let base = ensure_trailing_slash(base_url);
    let mut results = Vec::new();
    let mut seen_ids = HashSet::new();

    if let Some(entry) = unison_fetch_single(
        http,
        &base,
        clean_title,
        clean_artist,
        query.album.as_deref(),
        query.duration_secs,
        timeout,
    )
    .await?
        && seen_ids.insert(entry.id)
        && let Some(cand) = entry.into_candidate()
    {
        results.push(cand);
    }

    if results.len() < limit {
        let searched = unison_fetch_search(
            http,
            &base,
            clean_title,
            clean_artist,
            query.album.as_deref(),
            query.duration_secs,
            limit.clamp(1, 5),
            timeout,
        )
        .await;
        for entry in searched {
            if results.len() >= limit {
                break;
            }
            if seen_ids.insert(entry.id)
                && let Some(cand) = entry.into_candidate()
            {
                results.push(cand);
            }
        }
    }
    Ok(results)
}

async fn unison_fetch_single<H: LyricsHttp>(
    http: &H,
    base: &str,
    title: &str,
    artist: &str,
    album: Option<&str>,
    duration_secs: i64,
    timeout: Duration,
) -> Result<Option<UnisonEntry>, ProviderFetchError> {
    let mut url = format!(
        "{base}lyrics?song={}&artist={}",
        urlencode(title),
        urlencode(artist)
    );
    if let Some(al) = album.map(str::trim).filter(|s| !s.is_empty()) {
        url.push_str("&album=");
        url.push_str(&urlencode(al));
    }
    if duration_secs > 0 {
        url.push_str("&duration=");
        url.push_str(&duration_secs.to_string());
    }
    let res = http
        .get(&url, &[("User-Agent", USER_AGENT)], timeout)
        .await
        .map_err(|e| ProviderFetchError::Transient(e.to_string()))?;
    if res.status == 404 || res.status == 204 {
        return Ok(None);
    }
    if !res.is_success() {
        if is_retryable_status(res.status) {
            return Err(ProviderFetchError::Transient(format!(
                "Unison HTTP {}",
                res.status
            )));
        }
        return Ok(None);
    }
    let parsed: UnisonResponse = match serde_json::from_str(&res.body) {
        Ok(p) => p,
        Err(_) => return Ok(None),
    };
    Ok(if parsed.success { parsed.data } else { None })
}

#[allow(clippy::too_many_arguments)]
async fn unison_fetch_search<H: LyricsHttp>(
    http: &H,
    base: &str,
    title: &str,
    artist: &str,
    album: Option<&str>,
    duration_secs: i64,
    limit: usize,
    timeout: Duration,
) -> Vec<UnisonEntry> {
    let mut url = format!(
        "{base}lyrics/search?song={}&artist={}&limit={limit}",
        urlencode(title),
        urlencode(artist)
    );
    if let Some(al) = album.map(str::trim).filter(|s| !s.is_empty()) {
        url.push_str("&album=");
        url.push_str(&urlencode(al));
    }
    if duration_secs > 0 {
        url.push_str("&duration=");
        url.push_str(&duration_secs.to_string());
    }
    let Ok(res) = http.get(&url, &[("User-Agent", USER_AGENT)], timeout).await else {
        return Vec::new();
    };
    if !res.is_success() {
        return Vec::new();
    }
    serde_json::from_str::<UnisonListResponse>(&res.body)
        .ok()
        .filter(|r| r.success)
        .and_then(|r| r.data)
        .unwrap_or_default()
}

#[derive(Deserialize)]
struct UnisonEntry {
    id: i64,
    lyrics: Option<String>,
    format: Option<String>,
    #[serde(rename = "syncType")]
    sync_type: Option<String>,
    #[serde(default)]
    hidden: bool,
}

impl UnisonEntry {
    fn into_candidate(self) -> Option<RemoteLyricsCandidate> {
        if self.hidden {
            return None;
        }
        let body = self.lyrics?.trim().to_owned();
        if body.is_empty() {
            return None;
        }
        let sync = self.sync_type.as_deref().unwrap_or("");
        let tier = if sync.eq_ignore_ascii_case("WORD")
            || sync.eq_ignore_ascii_case("syllable")
            || looks_like_ttml(&body)
        {
            LyricsTimingTier::WordSynced
        } else if sync.eq_ignore_ascii_case("LINE")
            || self
                .format
                .as_deref()
                .is_some_and(|f| f.eq_ignore_ascii_case("lrc"))
        {
            LyricsTimingTier::LineSynced
        } else {
            LyricsTimingTier::Plain
        };
        Some(RemoteLyricsCandidate {
            provider_id: LyricsProviderId::Unison,
            raw_lyrics: body,
            timing_hint: tier,
            match_score: 0,
        })
    }
}

#[derive(Deserialize)]
struct UnisonResponse {
    #[serde(default)]
    success: bool,
    data: Option<UnisonEntry>,
}

#[derive(Deserialize)]
struct UnisonListResponse {
    #[serde(default)]
    success: bool,
    data: Option<Vec<UnisonEntry>>,
}

fn ensure_trailing_slash(url: &str) -> String {
    if url.ends_with('/') {
        url.to_owned()
    } else {
        format!("{url}/")
    }
}

fn is_retryable_status(status: u16) -> bool {
    status >= 500 || status == 429
}

fn is_valid_isrc(isrc: &str) -> bool {
    isrc.len() == 12
        && isrc
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

fn duration_delta_f64(query_secs: i64, cand_secs: Option<f64>) -> f64 {
    if query_secs > 0
        && let Some(d) = cand_secs
    {
        (d - query_secs as f64).abs()
    } else {
        f64::MAX
    }
}

fn clean_title_brackets(title: &str) -> String {
    static BRACKET_RE: OnceLock<Regex> = OnceLock::new();
    static FEAT_RE: OnceLock<Regex> = OnceLock::new();
    let bracket_re =
        BRACKET_RE.get_or_init(|| Regex::new(r"\s*[(\[【][^)\]】]*[)\]】]").expect("valid regex"));
    let feat_re = FEAT_RE.get_or_init(|| {
        Regex::new(r"(?i)\s+(?:feat\.?|ft\.?|featuring)\s+.*$").expect("valid regex")
    });
    let no_brackets = bracket_re.replace_all(title, "");
    let no_feat = feat_re.replace_all(&no_brackets, "");
    let base = no_feat
        .split_once(" - ")
        .map_or(no_feat.as_ref(), |(head, _)| head)
        .trim();
    if base.is_empty() {
        title.trim().to_owned()
    } else {
        base.to_owned()
    }
}

fn strip_bracket_qualifiers(value: &str) -> String {
    static QUAL_RE: OnceLock<Regex> = OnceLock::new();
    let re = QUAL_RE.get_or_init(|| Regex::new(r"\s*[(\[][^)\]]*[)\]]").expect("valid regex"));
    re.replace_all(value, "").trim().to_owned()
}

fn split_first_feat(value: &str) -> String {
    let lower = value.to_ascii_lowercase();
    let markers = [" feat.", " ft.", " featuring", " & ", " , ", " ("];
    let earliest = markers
        .iter()
        .filter_map(|m| lower.find(m))
        .min()
        .unwrap_or(value.len());
    value[..earliest].trim().to_owned()
}

fn primary_artist(artist: &str) -> String {
    split_artist_raw(artist)
        .into_iter()
        .next()
        .unwrap_or_else(|| artist.to_owned())
}

fn split_artists(artist: &str) -> Vec<String> {
    let mut seen = HashSet::new();
    split_artist_raw(artist)
        .into_iter()
        .map(|part| normalize_match_key(&part))
        .filter(|norm| !norm.is_empty() && seen.insert(norm.clone()))
        .collect()
}

fn split_artist_raw(artist: &str) -> Vec<String> {
    static SEP_RE: OnceLock<Regex> = OnceLock::new();
    let re = SEP_RE.get_or_init(|| {
        Regex::new(r"(?i)\s*(?:,|&|/|\band\b|\bx\b|\bwith\b|\bfeat\.?|\bft\.?)\s*")
            .expect("valid regex")
    });
    re.split(artist)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

fn normalize_match_key(value: &str) -> String {
    value
        .chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

fn simple_title_score(wanted: &str, candidate: &str) -> i32 {
    if candidate.is_empty() {
        0
    } else if candidate == wanted {
        2
    } else if candidate.contains(wanted) || wanted.contains(candidate) {
        1
    } else {
        0
    }
}

fn artist_overlaps(wanted_artists: &[String], candidate_artist: &str) -> bool {
    let candidates = split_artists(candidate_artist);
    let joined = normalize_match_key(candidate_artist);
    wanted_artists.iter().any(|wanted| {
        joined.contains(wanted)
            || candidates
                .iter()
                .any(|cand| cand.contains(wanted) || wanted.contains(cand))
    })
}

fn clean_kugou_title(title: &str) -> String {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r"(\([^)]*\)|（[^）]*）|「[^」]*」|『[^』]*』|<[^>]*>|《[^》]*》|〈[^〉]*〉|＜[^＞]*＞)")
            .expect("valid regex")
    });
    re.replace_all(title, "").trim().to_owned()
}

fn clean_kugou_artist(artist: &str) -> String {
    let replaced = artist
        .replace(", ", "、")
        .replace(" & ", "、")
        .replace('.', "")
        .replace('和', "、");
    clean_kugou_title(&replaced)
}
