use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use chrono::{DateTime, Days, Utc};
use db::ArtistsRepository;
use engine::{
    orchestrator::{JobOrigin, RequestSource, deps::CollectionResolver, types::RenditionPolicy},
    types::{ParsedTargetItem, TargetKind},
};
use ferogram::{InputMessage, PeerRef};
use rand::seq::SliceRandom;
use tokio::task::JoinSet;

use crate::{BotState, html::escape, presentation::readable_time_compact};

const DB_CANDIDATE_BATCH: i64 = 50;
const MAX_CANDIDATE_PROBES_PER_RUN: usize = 500;
const RETRY_AFTER_FAILURE_DELAY: Duration = Duration::from_secs(300);

static SCHEDULER_RUNNING: AtomicBool = AtomicBool::new(false);

const FALLBACK_SEARCH_TERMS: &[&str] = &[
    "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p", "q", "r", "s",
    "t", "u", "v", "w", "x", "y", "z", "the", "dj", "lil", "mc", "los", "la",
];

#[derive(Debug, Default)]
struct RunStats {
    artists_dumped: usize,
    albums_queued: usize,
    albums_succeeded: usize,
    albums_failed: usize,
    tracks_ripped: usize,
    tracks_cached: usize,
    tracks_failed: usize,
    skipped_recent: usize,
    similar_discovered: usize,
    artist_names: Vec<String>,
    aborted_disabled: bool,
}

pub fn next_utc_midnight_after(now: DateTime<Utc>) -> DateTime<Utc> {
    let next_day = now
        .date_naive()
        .checked_add_days(Days::new(1))
        .expect("date overflow computing next UTC midnight");
    next_day
        .and_hms_opt(0, 0, 0)
        .expect("valid UTC midnight time")
        .and_utc()
}

pub fn duration_until_next_utc_midnight(now: DateTime<Utc>) -> Duration {
    (next_utc_midnight_after(now) - now)
        .to_std()
        .unwrap_or_else(|_| Duration::from_secs(1))
        .max(Duration::from_secs(1))
}

pub fn should_run_now(last_run_at: Option<DateTime<Utc>>, now: DateTime<Utc>) -> bool {
    match last_run_at {
        None => true,
        Some(last) => last.date_naive() < now.date_naive(),
    }
}

pub fn start(state: Arc<BotState>) {
    tokio::spawn(async move {
        run_loop(state).await;
    });
}

async fn run_loop(state: Arc<BotState>) {
    let notify = state.rip_deps.settings().changed_notify();
    let repo = ArtistsRepository::new(state.db_client.clone());

    loop {
        let settings = state.rip_deps.settings_snapshot();
        if !settings.scheduler_enabled {
            notify.notified().await;
            continue;
        }

        if state.music_dump_channel_id().await.is_none() {
            tracing::warn!(
                "Daily artist scheduler is enabled, but no music dump channel is configured; waiting"
            );
            tokio::select! {
                _ = tokio::time::sleep(RETRY_AFTER_FAILURE_DELAY) => {},
                _ = notify.notified() => {},
            }
            continue;
        }

        let last_run_at = match repo.get_scheduler_state().await {
            Ok(row) => row.last_run_at,
            Err(error) => {
                tracing::warn!(%error, "Failed to load scheduler_state; retrying later");
                tokio::select! {
                    _ = tokio::time::sleep(RETRY_AFTER_FAILURE_DELAY) => {},
                    _ = notify.notified() => {},
                }
                continue;
            }
        };

        let now = Utc::now();
        if should_run_now(last_run_at, now) {
            if SCHEDULER_RUNNING
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                let executed = execute_daily_run(&state, &repo).await;
                SCHEDULER_RUNNING.store(false, Ordering::Release);
                if !executed {
                    tokio::select! {
                        _ = tokio::time::sleep(RETRY_AFTER_FAILURE_DELAY) => {},
                        _ = notify.notified() => {},
                    }
                    continue;
                }
            }
            continue;
        }

        let wait = duration_until_next_utc_midnight(now);
        tracing::info!(
            wait_secs = wait.as_secs(),
            "Daily artist scheduler sleeping until next 00:00 UTC"
        );
        tokio::select! {
            _ = tokio::time::sleep(wait) => {},
            _ = notify.notified() => {},
        }
    }
}

async fn execute_daily_run(state: &BotState, repo: &ArtistsRepository) -> bool {
    let started = Instant::now();
    tracing::info!("Starting scheduled daily artist album dump");

    let mut stats = RunStats::default();
    let mut tried_ids = HashSet::<String>::new();
    let mut expanded_similar_for = HashSet::<String>::new();
    let mut discovery_round = 0usize;
    let mut empty_discovery_rounds = 0usize;
    let mut album_limit =
        engine::settings::resolve_scheduler_album_limit(&state.rip_deps.settings_snapshot());

    while stats.albums_queued < album_limit && tried_ids.len() < MAX_CANDIDATE_PROBES_PER_RUN {
        let settings = state.rip_deps.settings_snapshot();
        if !settings.scheduler_enabled {
            stats.aborted_disabled = true;
            break;
        }
        album_limit = engine::settings::resolve_scheduler_album_limit(&settings);
        let default_storefront = engine::settings::resolve_default_storefront(&settings).to_owned();

        let candidates = gather_candidates(
            state,
            repo,
            &default_storefront,
            &tried_ids,
            &mut expanded_similar_for,
            &mut discovery_round,
            &mut stats.skipped_recent,
            &mut stats.similar_discovered,
        )
        .await;

        if candidates.is_empty() {
            empty_discovery_rounds += 1;
            if empty_discovery_rounds >= 3 {
                tracing::warn!("No eligible Apple Music artists discovered after multiple rounds");
                break;
            }
            continue;
        }
        empty_discovery_rounds = 0;

        for (apple_id, mut artist_name) in candidates {
            let live_settings = state.rip_deps.settings_snapshot();
            if !live_settings.scheduler_enabled {
                stats.aborted_disabled = true;
                break;
            }
            album_limit = engine::settings::resolve_scheduler_album_limit(&live_settings);
            if stats.albums_queued >= album_limit || tried_ids.len() >= MAX_CANDIDATE_PROBES_PER_RUN
            {
                break;
            }
            if !tried_ids.insert(apple_id.clone()) {
                continue;
            }

            let now = Utc::now();
            match repo.is_eligible(&apple_id, now).await {
                Ok(true) => {}
                Ok(false) => {
                    stats.skipped_recent += 1;
                    continue;
                }
                Err(error) => {
                    tracing::warn!(artist_id = %apple_id, %error, "Failed checking artist cooldown");
                    continue;
                }
            }

            let album_ids = match state
                .rip_deps
                .fetch_artist_album_ids(&apple_id, default_storefront.as_str().into())
                .await
            {
                Ok(ids) if !ids.is_empty() => ids,
                Ok(_) => {
                    tracing::debug!(artist_id = %apple_id, "Artist has 0 albums; skipping");
                    continue;
                }
                Err(error) => {
                    tracing::warn!(
                        artist_id = %apple_id,
                        %error,
                        "Failed fetching album IDs for scheduled artist; skipping"
                    );
                    continue;
                }
            };

            if artist_name.is_none()
                && let Ok(first_album) = state
                    .rip_deps
                    .fetch_album_tracks(&album_ids[0], default_storefront.as_str().into())
                    .await
            {
                artist_name = Some(first_album.album.artist);
            }

            // Expand artist discovery graph via similar artists for future picks.
            if expanded_similar_for.insert(apple_id.clone()) {
                stats.similar_discovered +=
                    discover_and_save_similar(state, repo, &apple_id, &default_storefront).await;
            }

            let artist_album_count = album_ids.len();
            stats.albums_queued += artist_album_count;
            tracing::info!(
                artist_id = %apple_id,
                artist_name = ?artist_name,
                artist_albums = artist_album_count,
                cumulative_albums = stats.albums_queued,
                album_limit,
                "Queueing scheduled artist albums for dump"
            );

            let (succeeded, failed, ripped, cached, failed_tracks) =
                dump_artist_albums(state, &album_ids, &default_storefront).await;
            stats.albums_succeeded += succeeded;
            stats.albums_failed += failed;
            stats.tracks_ripped += ripped;
            stats.tracks_cached += cached;
            stats.tracks_failed += failed_tracks;

            if succeeded > 0 {
                if let Err(error) = repo
                    .mark_run(&apple_id, artist_name.as_deref(), Utc::now())
                    .await
                {
                    tracing::warn!(artist_id = %apple_id, %error, "Failed saving artist last_run_at");
                }
                stats.artists_dumped += 1;
                stats
                    .artist_names
                    .push(artist_name.unwrap_or_else(|| format!("Artist {apple_id}")));
            }
        }
    }

    if stats.artists_dumped == 0 && !stats.aborted_disabled {
        tracing::warn!("Scheduled run completed without dumping any artist; will retry later");
        return false;
    }

    let status = if stats.aborted_disabled {
        "cancelled"
    } else if stats.albums_failed > 0 {
        "partial"
    } else {
        "completed"
    };
    let artists_i32 = i32::try_from(stats.artists_dumped).unwrap_or(i32::MAX);
    let albums_i32 = i32::try_from(stats.albums_queued).unwrap_or(i32::MAX);
    if let Err(error) = repo
        .record_scheduler_run(Utc::now(), status, artists_i32, albums_i32)
        .await
    {
        tracing::warn!(%error, "Failed persisting scheduler_state after run");
    }

    send_admin_summary(state, &stats, album_limit, started.elapsed().as_secs()).await;
    true
}

async fn discover_and_save_similar(
    state: &BotState,
    repo: &ArtistsRepository,
    seed_artist_id: &str,
    storefront: &str,
) -> usize {
    let Ok(similar) = state
        .rip_deps
        .catalog()
        .fetch_similar_artists(seed_artist_id, storefront)
        .await
    else {
        return 0;
    };
    let pairs: Vec<(String, Option<String>)> =
        similar.into_iter().map(|a| (a.id, a.name)).collect();
    if pairs.is_empty() {
        return 0;
    }
    match repo.upsert_discovered(&pairs).await {
        Ok(inserted) => inserted,
        Err(error) => {
            tracing::warn!(seed_artist_id, %error, "Failed saving similar artists to DB");
            0
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn gather_candidates(
    state: &BotState,
    repo: &ArtistsRepository,
    default_storefront: &str,
    tried_ids: &HashSet<String>,
    expanded_similar_for: &mut HashSet<String>,
    discovery_round: &mut usize,
    skipped_recent: &mut usize,
    similar_discovered: &mut usize,
) -> Vec<(String, Option<String>)> {
    let exclude: Vec<String> = tried_ids.iter().cloned().collect();
    let now = Utc::now();

    let mut pool = match repo
        .pick_random_eligible(now, DB_CANDIDATE_BATCH, &exclude)
        .await
    {
        Ok(rows) => rows
            .into_iter()
            .map(|r| (r.apple_id, r.name))
            .collect::<Vec<_>>(),
        Err(error) => {
            tracing::warn!(%error, "Failed loading eligible artists from DB");
            Vec::new()
        }
    };

    if pool.len() < 10 {
        let storefronts = discovery_storefronts(default_storefront);
        let sf = &storefronts[*discovery_round % storefronts.len()];

        // Expand similar artists from existing known DB artists when available.
        if let Ok(seeds) = repo.pick_random_seed_ids(4).await {
            for seed_id in seeds {
                if expanded_similar_for.insert(seed_id.clone())
                    && let Ok(similar) = state
                        .rip_deps
                        .catalog()
                        .fetch_similar_artists(&seed_id, sf)
                        .await
                {
                    let pairs: Vec<(String, Option<String>)> =
                        similar.into_iter().map(|a| (a.id, a.name)).collect();
                    if let Ok(inserted) = repo.upsert_discovered(&pairs).await {
                        *similar_discovered += inserted;
                    }
                    collect_eligible_candidates(
                        repo,
                        pairs,
                        tried_ids,
                        now,
                        &mut pool,
                        skipped_recent,
                    )
                    .await;
                }
            }
        }

        if pool.len() < 10 {
            let discovered = if *discovery_round < storefronts.len() {
                state
                    .rip_deps
                    .catalog()
                    .discover_chart_artists(sf)
                    .await
                    .unwrap_or_default()
            } else {
                let term_idx = (*discovery_round - storefronts.len()) % FALLBACK_SEARCH_TERMS.len();
                let term = FALLBACK_SEARCH_TERMS[term_idx];
                state
                    .rip_deps
                    .catalog()
                    .search_artists(term, 25, sf)
                    .await
                    .unwrap_or_default()
            };
            *discovery_round += 1;

            let pairs: Vec<(String, Option<String>)> =
                discovered.into_iter().map(|a| (a.id, a.name)).collect();
            if let Err(error) = repo.upsert_discovered(&pairs).await {
                tracing::warn!(%error, "Failed saving discovered artists to DB");
            }
            collect_eligible_candidates(repo, pairs, tried_ids, now, &mut pool, skipped_recent)
                .await;
        }
    }

    let mut rng = rand::rng();
    pool.shuffle(&mut rng);
    pool
}

async fn collect_eligible_candidates(
    repo: &ArtistsRepository,
    pairs: Vec<(String, Option<String>)>,
    tried_ids: &HashSet<String>,
    now: DateTime<Utc>,
    pool: &mut Vec<(String, Option<String>)>,
    skipped_recent: &mut usize,
) {
    for (id, name) in pairs {
        if tried_ids.contains(&id) || pool.iter().any(|(existing, _)| existing == &id) {
            continue;
        }
        match repo.is_eligible(&id, now).await {
            Ok(true) => pool.push((id, name)),
            Ok(false) => *skipped_recent += 1,
            Err(_) => {}
        }
    }
}

fn discovery_storefronts(default_storefront: &str) -> Vec<String> {
    let mut storefronts = Vec::new();
    let primary = default_storefront.trim().to_ascii_lowercase();
    if !primary.is_empty() {
        storefronts.push(primary.clone());
    }
    if primary != "us" {
        storefronts.push("us".to_owned());
    }
    for region in apple::catalog::REGIONAL_STOREFRONTS {
        if !storefronts.iter().any(|sf| sf == region) {
            storefronts.push(region.to_owned());
        }
    }
    storefronts
}

async fn dump_artist_albums(
    state: &BotState,
    album_ids: &[String],
    storefront: &str,
) -> (usize, usize, usize, usize, usize) {
    let base_options = engine::orchestrator::types::RipTaskOptions {
        chat_id: 0,
        user_id: state.admin_id,
        user_name: Some("Scheduler".to_owned()),
        delivery_chat_id: 0,
        is_group: false,
        is_force: false,
        is_cache_only: true,
        single_storefront: Some(storefront.to_owned()),
        parsed_items: Vec::new(),
        reply_to_message_id: None,
        is_admin: true,
        codec_preference: None,
        rendition_policy: RenditionPolicy::PrimaryWithOptionalAtmos,
        origin: JobOrigin {
            source: RequestSource::TelegramBot,
            expanded_from_artist: true,
        },
    };

    let mut jobs = JoinSet::new();
    for album_id in album_ids {
        let mut options = base_options.clone();
        options.parsed_items = vec![ParsedTargetItem {
            id: album_id.clone(),
            kind: TargetKind::Album,
            storefront: Some(storefront.to_owned()),
        }];
        let orchestrator = Arc::clone(&state.rip_orchestrator);
        let deps = Arc::clone(&state.rip_deps);
        let id = album_id.clone();
        jobs.spawn(async move {
            let outcome = orchestrator.start_task(deps, &options).await;
            (id, outcome)
        });
    }

    let mut succeeded = 0usize;
    let mut failed = 0usize;
    let mut ripped = 0usize;
    let mut cached = 0usize;
    let mut failed_tracks = 0usize;

    while let Some(joined) = jobs.join_next().await {
        match joined {
            Ok((_, Ok(summary))) => {
                succeeded += 1;
                ripped += summary.ripped_count;
                cached += summary.cached_count;
                failed_tracks += summary.failed_count;
            }
            Ok((album_id, Err(error))) => {
                failed += 1;
                tracing::warn!(album_id, error = %error, "Scheduled album dump failed");
            }
            Err(error) => {
                failed += 1;
                tracing::error!(error = %error, "Scheduled album dump task panicked");
            }
        }
    }

    (succeeded, failed, ripped, cached, failed_tracks)
}

async fn send_admin_summary(
    state: &BotState,
    stats: &RunStats,
    album_limit: usize,
    elapsed_secs: u64,
) {
    let artist_preview = if stats.artist_names.is_empty() {
        "None".to_owned()
    } else if stats.artist_names.len() <= 8 {
        stats
            .artist_names
            .iter()
            .map(|name| escape(name))
            .collect::<Vec<_>>()
            .join(", ")
    } else {
        let head = stats
            .artist_names
            .iter()
            .take(8)
            .map(|name| escape(name))
            .collect::<Vec<_>>()
            .join(", ");
        format!("{head} (+{} more)", stats.artist_names.len() - 8)
    };

    let status_line = if stats.aborted_disabled {
        "<b>Scheduled Artist Dump Stopped (Disabled)</b>"
    } else {
        "<b>Scheduled Artist Dump Complete</b>"
    };
    let text = format!(
        "{status_line}<br/><br/>\
         • <b>Artists dumped:</b> {} ({artist_preview})<br/>\
         • <b>Similar artists discovered:</b> {}<br/>\
         • <b>Skipped (&lt; 6 months):</b> {}<br/>\
         • <b>Albums queued:</b> {} (target ≥ {album_limit})<br/>\
         • <b>Albums OK / Failed:</b> {} / {}<br/>\
         • <b>Tracks (Ripped · Cached · Failed):</b> {} · {} · {}<br/>\
         • <b>Elapsed:</b> {}",
        stats.artists_dumped,
        stats.similar_discovered,
        stats.skipped_recent,
        stats.albums_queued,
        stats.albums_succeeded,
        stats.albums_failed,
        stats.tracks_ripped,
        stats.tracks_cached,
        stats.tracks_failed,
        readable_time_compact(elapsed_secs),
    );

    if let Err(error) = state
        .client
        .send_message(PeerRef::from(state.admin_id), InputMessage::html(text))
        .await
    {
        tracing::warn!(%error, "Failed sending scheduler summary DM to admin");
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    #[test]
    fn utc_midnight_calculation_advances_to_next_day_00_00() {
        let mid_day = Utc.with_ymd_and_hms(2026, 12, 15, 14, 9, 6).unwrap();
        let next = next_utc_midnight_after(mid_day);
        assert_eq!(next, Utc.with_ymd_and_hms(2026, 12, 16, 0, 0, 0).unwrap());

        let exact = Utc.with_ymd_and_hms(2026, 12, 15, 0, 0, 0).unwrap();
        assert_eq!(
            next_utc_midnight_after(exact),
            Utc.with_ymd_and_hms(2026, 12, 16, 0, 0, 0).unwrap()
        );
    }

    #[test]
    fn first_boot_and_missed_day_trigger_immediately() {
        let now = Utc.with_ymd_and_hms(2026, 12, 15, 8, 30, 0).unwrap();
        assert!(should_run_now(None, now));

        let yesterday = Utc.with_ymd_and_hms(2026, 12, 14, 23, 59, 0).unwrap();
        assert!(should_run_now(Some(yesterday), now));

        let earlier_today = Utc.with_ymd_and_hms(2026, 12, 15, 0, 0, 5).unwrap();
        assert!(!should_run_now(Some(earlier_today), now));
    }
}
