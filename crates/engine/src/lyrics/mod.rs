pub mod providers;
pub mod ttml;

use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use providers::{
    LyricsHttp, LyricsProviderId, LyricsTimingTier, LyricsTrackQuery, RemoteLyricsCandidate,
    ReqwestLyricsHttp, fetch_provider_candidates,
};
use regex::Regex;
use tokio::sync::{Semaphore, mpsc};
use tokio::time::{Instant, timeout};
use ttml::{looks_like_ttml, parse_to_enhanced_lrc};

pub const DEFAULT_PROVIDER_TIMEOUT: Duration = Duration::from_millis(7_000);
pub const DEFAULT_OVERALL_TIMEOUT: Duration = Duration::from_millis(12_000);
pub const DEFAULT_QUALITY_GRACE: Duration = Duration::from_millis(1_500);
pub const DEFAULT_PRIORITY_GRACE: Duration = Duration::from_millis(350);
pub const DEFAULT_MAX_CONCURRENCY: usize = 5;

#[derive(Debug, Clone)]
pub struct RaceConfig {
    pub per_provider_timeout: Duration,
    pub overall_timeout: Duration,
    pub quality_grace: Duration,
    pub priority_grace: Duration,
    pub max_concurrency: usize,
}

impl Default for RaceConfig {
    fn default() -> Self {
        Self {
            per_provider_timeout: DEFAULT_PROVIDER_TIMEOUT,
            overall_timeout: DEFAULT_OVERALL_TIMEOUT,
            quality_grace: DEFAULT_QUALITY_GRACE,
            priority_grace: DEFAULT_PRIORITY_GRACE,
            max_concurrency: DEFAULT_MAX_CONCURRENCY,
        }
    }
}

#[derive(Debug, Clone)]
pub struct EvaluatedLyricsCandidate {
    pub provider_id: LyricsProviderId,
    pub rendered_lyrics: String,
    pub tier: LyricsTimingTier,
    pub provider_priority_index: usize,
    pub match_score: i32,
}

/// Fetches the best available lyrics (word-synced eLRC > line-synced LRC > plain text)
/// by racing MultiBox's 8 remote lyrics providers concurrently.
pub async fn fetch_best_lyrics(
    client: reqwest::Client,
    query: &LyricsTrackQuery,
    overall_timeout: Duration,
) -> Option<String> {
    let http = Arc::new(ReqwestLyricsHttp::new(client));
    let mut config = RaceConfig::default();
    if !overall_timeout.is_zero() {
        config.overall_timeout = overall_timeout;
        config.per_provider_timeout = config.per_provider_timeout.min(overall_timeout);
    }
    race_best_lyrics_with_http(
        http,
        query,
        &LyricsProviderId::default_priority_order(),
        &config,
    )
    .await
    .map(|cand| {
        tracing::debug!(
            provider = cand.provider_id.display_name(),
            tier = ?cand.tier,
            "Selected remote lyrics candidate"
        );
        cand.rendered_lyrics
    })
}

pub async fn race_best_lyrics_with_http<H: LyricsHttp + 'static>(
    http: Arc<H>,
    query: &LyricsTrackQuery,
    providers: &[LyricsProviderId],
    config: &RaceConfig,
) -> Option<EvaluatedLyricsCandidate> {
    if providers.is_empty() || query.title.trim().is_empty() {
        return None;
    }

    let permits = Arc::new(Semaphore::new(config.max_concurrency.max(1)));
    let (tx, mut rx) = mpsc::channel::<(usize, Option<EvaluatedLyricsCandidate>)>(providers.len());

    let mut handles = Vec::with_capacity(providers.len());
    for (index, &provider_id) in providers.iter().enumerate() {
        let http = Arc::clone(&http);
        let permits = Arc::clone(&permits);
        let query = query.clone();
        let tx = tx.clone();
        let per_provider_timeout = config.per_provider_timeout;

        handles.push(tokio::spawn(async move {
            let Ok(_permit) = permits.acquire_owned().await else {
                let _ = tx.send((index, None)).await;
                return;
            };
            let fetched = timeout(
                per_provider_timeout,
                fetch_provider_candidates(
                    http.as_ref(),
                    provider_id,
                    &query,
                    per_provider_timeout,
                    1,
                ),
            )
            .await;

            let evaluated = match fetched {
                Ok(Ok(candidates)) => candidates
                    .into_iter()
                    .next()
                    .and_then(|cand| evaluate_candidate(cand, index)),
                _ => None,
            };
            let _ = tx.send((index, evaluated)).await;
        }));
    }
    drop(tx);

    let mut completed = vec![false; providers.len()];
    let mut best: Option<EvaluatedLyricsCandidate> = None;
    let mut deadline = Instant::now() + config.overall_timeout;
    let mut remaining_providers = providers.len();

    while remaining_providers > 0 {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let Ok(received) = timeout(deadline.saturating_duration_since(now), rx.recv()).await else {
            break;
        };
        let Some((index, candidate)) = received else {
            break;
        };
        if index < completed.len() && !completed[index] {
            completed[index] = true;
            remaining_providers -= 1;
        }

        if let Some(cand) = candidate
            && is_better_candidate(&cand, best.as_ref())
        {
            let grace = if cand.tier == LyricsTimingTier::WordSynced {
                config.priority_grace
            } else {
                config.quality_grace
            };
            best = Some(cand);
            deadline = deadline.min(Instant::now() + grace);
        }

        if let Some(current_best) = best.as_ref()
            && current_best.tier == LyricsTimingTier::WordSynced
        {
            let higher_pending = (0..current_best.provider_priority_index).any(|i| !completed[i]);
            if !higher_pending {
                break;
            }
        }
    }

    for handle in handles {
        handle.abort();
    }

    best
}

fn evaluate_candidate(
    candidate: RemoteLyricsCandidate,
    priority_index: usize,
) -> Option<EvaluatedLyricsCandidate> {
    let raw = candidate.raw_lyrics.trim();
    if raw.is_empty() {
        return None;
    }

    let rendered = if looks_like_ttml(raw) {
        parse_to_enhanced_lrc(raw)?
    } else {
        raw.to_owned()
    };

    if rendered.trim().is_empty() {
        return None;
    }

    let tier = detect_timing_tier(&rendered).max(candidate.timing_hint);
    Some(EvaluatedLyricsCandidate {
        provider_id: candidate.provider_id,
        rendered_lyrics: rendered,
        tier,
        provider_priority_index: priority_index,
        match_score: candidate.match_score,
    })
}

fn detect_timing_tier(rendered: &str) -> LyricsTimingTier {
    static WORD_TAG_RE: OnceLock<Regex> = OnceLock::new();
    static LINE_TAG_RE: OnceLock<Regex> = OnceLock::new();
    let word_re =
        WORD_TAG_RE.get_or_init(|| Regex::new(r"<\d{2}:\d{2}\.\d{2,3}>").expect("valid regex"));
    let line_re = LINE_TAG_RE
        .get_or_init(|| Regex::new(r"(?m)^\[\d{2}:\d{2}\.\d{2,3}\]").expect("valid regex"));

    if word_re.is_match(rendered) {
        LyricsTimingTier::WordSynced
    } else if line_re.is_match(rendered) {
        LyricsTimingTier::LineSynced
    } else {
        LyricsTimingTier::Plain
    }
}

fn is_better_candidate(
    candidate: &EvaluatedLyricsCandidate,
    current_best: Option<&EvaluatedLyricsCandidate>,
) -> bool {
    let Some(best) = current_best else {
        return candidate.tier != LyricsTimingTier::None;
    };

    if candidate.tier != best.tier {
        return candidate.tier > best.tier;
    }
    if candidate.provider_priority_index != best.provider_priority_index {
        return candidate.provider_priority_index < best.provider_priority_index;
    }
    candidate.match_score > best.match_score
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use base64::Engine as _;

    use super::*;
    use crate::lyrics::providers::{HttpResponse, LyricsHttpError};

    struct FakeLyricsHttp {
        routes: HashMap<String, (u16, String, u64)>,
    }

    impl FakeLyricsHttp {
        fn new() -> Self {
            Self {
                routes: HashMap::new(),
            }
        }

        fn on(&mut self, needle: &str, status: u16, body: &str, delay_ms: u64) {
            self.routes
                .insert(needle.to_owned(), (status, body.to_owned(), delay_ms));
        }
    }

    impl LyricsHttp for FakeLyricsHttp {
        async fn get(
            &self,
            url: &str,
            _headers: &[(&str, &str)],
            _timeout: Duration,
        ) -> Result<HttpResponse, LyricsHttpError> {
            for (needle, (status, body, delay_ms)) in &self.routes {
                if url.contains(needle) {
                    if *delay_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(*delay_ms)).await;
                    }
                    return Ok(HttpResponse {
                        status: *status,
                        body: body.clone(),
                    });
                }
            }
            Ok(HttpResponse {
                status: 404,
                body: String::new(),
            })
        }
    }

    #[tokio::test]
    async fn word_synced_ttml_beats_earlier_line_synced_lrc() {
        let mut fake = FakeLyricsHttp::new();
        fake.on(
            "lyrics-api.boidu.dev/getLyrics",
            200,
            r#"{"ttml":"<tt><body><p begin=\"00:01.00\"><span begin=\"00:01.00\" end=\"00:02.00\">Hi</span></p></body></tt>"}"#,
            120,
        );
        fake.on(
            "lrclib.net/api/search",
            200,
            r#"[{"name":"Track","artistName":"Artist","duration":180,"syncedLyrics":"[00:01.00]Hi"}]"#,
            10,
        );

        let query = LyricsTrackQuery {
            title: "Track".into(),
            artist: "Artist".into(),
            album: Some("Album".into()),
            duration_secs: 180,
            isrc: None,
        };
        let best = race_best_lyrics_with_http(
            Arc::new(fake),
            &query,
            &[LyricsProviderId::BetterLyrics, LyricsProviderId::LrcLib],
            &RaceConfig::default(),
        )
        .await
        .expect("winner");

        assert_eq!(best.provider_id, LyricsProviderId::BetterLyrics);
        assert_eq!(best.tier, LyricsTimingTier::WordSynced);
        assert_eq!(best.rendered_lyrics, "[00:01.00]<00:01.00>Hi<00:02.00>");
    }

    #[tokio::test]
    async fn kugou_decodes_base64_and_strips_metadata_lines() {
        let mut fake = FakeLyricsHttp::new();
        fake.on(
            "mobileservice.kugou.com/api/v3/search/song",
            200,
            r#"{"data":{"info":[{"duration":200,"hash":"abc"}]}}"#,
            0,
        );
        fake.on(
            "lyrics.kugou.com/search",
            200,
            r#"{"candidates":[{"id":9,"accesskey":"key1"}]}"#,
            0,
        );
        let lrc_raw =
            "[00:00.00]作词：Someone\n[00:12.34]Real lyric&apos;s line\n[03:10.00]制作：Studio";
        let encoded = base64::engine::general_purpose::STANDARD.encode(lrc_raw.as_bytes());
        fake.on(
            "lyrics.kugou.com/download",
            200,
            &format!(r#"{{"content":"{encoded}"}}"#),
            0,
        );

        let query = LyricsTrackQuery {
            title: "Song".into(),
            artist: "Singer".into(),
            album: None,
            duration_secs: 200,
            isrc: None,
        };
        let best = race_best_lyrics_with_http(
            Arc::new(fake),
            &query,
            &[LyricsProviderId::KuGou],
            &RaceConfig::default(),
        )
        .await
        .expect("kugou hit");

        assert_eq!(best.provider_id, LyricsProviderId::KuGou);
        assert_eq!(best.tier, LyricsTimingTier::LineSynced);
        assert_eq!(best.rendered_lyrics, "[00:12.34]Real lyric's line");
    }

    #[tokio::test]
    async fn lrc_red_uses_isrc_shortcut() {
        let mut fake = FakeLyricsHttp::new();
        fake.on(
            "lrc.red/s/US1234567890.ttml",
            200,
            r#"<tt><body><p begin="00:05.00"><span begin="00:05.00" end="00:06.00">ISRC</span></p></body></tt>"#,
            0,
        );
        let query = LyricsTrackQuery {
            title: "Song".into(),
            artist: "Artist".into(),
            album: None,
            duration_secs: 180,
            isrc: Some("us1234567890".into()),
        };
        let best = race_best_lyrics_with_http(
            Arc::new(fake),
            &query,
            &[LyricsProviderId::LrcRed],
            &RaceConfig::default(),
        )
        .await
        .expect("lrc.red isrc hit");
        assert_eq!(best.provider_id, LyricsProviderId::LrcRed);
        assert_eq!(best.rendered_lyrics, "[00:05.00]<00:05.00>ISRC<00:06.00>");
    }
}
