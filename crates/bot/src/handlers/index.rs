use std::{
    cmp::max,
    collections::HashSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

use engine::{Codec, orchestrator::deps::SaveTrackInput};
use ferogram::{
    InputMessage, PeerRef,
    filters::{self, Dispatcher},
    media::Document,
};
use peerless_core::retry::exponential_delay;

use crate::{
    BotState,
    caption::{parse_dump_caption, parse_zip_dump_caption},
    html::{escape, parse_dynamic_html},
};

static INDEXING: AtomicBool = AtomicBool::new(false);
const INDEX_BATCH_SIZE: i32 = 100;
const INDEX_BATCH_RETRIES: u32 = 3;
/// Base of the doubling backoff between dump-batch scan retries.
const INDEX_BATCH_RETRY_BASE_MS: u64 = 250;

#[derive(Debug, Clone, PartialEq, Eq)]
struct IndexSummary {
    scanned: u64,
    synced: u64,
    pruned: u64,
    skipped: u64,
    duration_ms: u128,
}

pub fn register(dp: &mut Dispatcher, state: Arc<BotState>) {
    dp.on_message(filters::command("index"), move |msg| {
        let state = Arc::clone(&state);
        async move { handle_index(state, msg).await }
    });
}

async fn handle_index(state: Arc<BotState>, msg: ferogram::update::IncomingMessage) {
    let sender = msg.sender_user_id().unwrap_or_default();
    if !state.auth.is_admin(sender) {
        let _ = msg
            .reply(InputMessage::html(parse_dynamic_html(
                "🔒 <b>Access Restricted:</b> This command is restricted to the bot owner.",
            )))
            .await;
        return;
    }

    if INDEXING
        .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
        .is_err()
    {
        let _ = msg
            .reply(InputMessage::html(parse_dynamic_html(
                "! <b>Dump channel sync is already in progress.</b>",
            )))
            .await;
        return;
    }

    let result = run_index(state, msg).await;
    INDEXING.store(false, Ordering::Release);
    result
}

async fn run_index(state: Arc<BotState>, msg: ferogram::update::IncomingMessage) {
    let status = msg
        .reply(InputMessage::html(parse_dynamic_html(
            "… <b>Initializing dump channel sync</b>",
        )))
        .await;

    let Ok(status_msg) = status else {
        let error = status
            .err()
            .map(|error| escape(&error.to_string()))
            .unwrap_or_else(|| "Unknown error".to_owned());
        let text = format!("× <b>Indexing failed.</b><br/><code>{error}</code>");
        let _ = msg
            .reply(InputMessage::html(parse_dynamic_html(&text)))
            .await;
        return;
    };

    let peer = super::chat_peer_ref(&msg);
    let status_id = status_msg.id();
    let last_update = Arc::new(Mutex::new(Instant::now()));
    let progress_client = state.client.clone();
    let progress_peer = peer.clone();
    let progress_last_update = Arc::clone(&last_update);
    let on_progress = move |scanned: u64, synced: u64| {
        let now = Instant::now();
        let should_update = progress_last_update
            .lock()
            .map(|mut last| {
                if now.duration_since(*last).as_millis() >= 2000 {
                    *last = now;
                    true
                } else {
                    false
                }
            })
            .unwrap_or(false);
        if should_update {
            let client = progress_client.clone();
            let peer = progress_peer.clone();
            let text = format!(
                "… <b>Syncing with dump channel</b><br/><br/>\
                 • Scanned: <code>{scanned}</code> messages<br/>\
                 • Synced: <code>{synced}</code> tracks"
            );
            tokio::spawn(async move {
                let _ = client
                    .edit_message(
                        peer,
                        status_id,
                        InputMessage::html(parse_dynamic_html(&text)),
                    )
                    .await;
            });
        }
    };

    let result = index_dump_channel(&state, &on_progress).await;
    match result {
        Ok(summary) => {
            let text = format_index_summary(&summary);
            if state
                .client
                .edit_message(
                    peer.clone(),
                    status_id,
                    InputMessage::html(parse_dynamic_html(&text)),
                )
                .await
                .is_err()
            {
                let _ = msg
                    .reply(InputMessage::html(parse_dynamic_html(&text)))
                    .await;
            }
        }
        Err(error) => {
            let text = format!(
                "× <b>Indexing failed.</b><br/><code>{}</code>",
                escape(&error)
            );
            if state
                .client
                .edit_message(
                    peer,
                    status_id,
                    InputMessage::html(parse_dynamic_html(&text)),
                )
                .await
                .is_err()
            {
                let _ = msg
                    .reply(InputMessage::html(parse_dynamic_html(&text)))
                    .await;
            }
        }
    }
}

async fn index_dump_channel(
    state: &BotState,
    on_progress: &(dyn Fn(u64, u64) + Send + Sync),
) -> Result<IndexSummary, String> {
    let dump_peer = state.music_dump_peer().await?;
    let started = Instant::now();
    let mut scanned = 0;
    let mut synced = 0;
    let mut skipped = 0;
    let mut valid_track_ids = HashSet::new();
    let mut valid_zip_msg_ids: HashSet<i32> = HashSet::new();

    let probe = state
        .client
        .send_message(dump_peer.clone(), InputMessage::text("Indexing"))
        .await
        .map_err(|error| error.to_string())?;
    let max_id = probe.id();
    if let Ok(messages) = state
        .client
        .get_messages(dump_peer.clone(), &[max_id])
        .await
        && let Some(message) = messages.first()
    {
        let _ = message.delete().await;
    }

    let mut end = max_id - 1;
    while end >= 1 {
        let ids = batch_ids(end, INDEX_BATCH_SIZE);
        let messages = get_messages_with_retry(state, &dump_peer, &ids, end).await?;
        for message in messages {
            scanned += 1;
            let Some(document) = message.media().and_then(Document::from_media) else {
                skipped += 1;
                continue;
            };
            let is_audio = document.raw.attributes.iter().any(|attribute| {
                matches!(
                    attribute,
                    ferogram::tl::enums::DocumentAttribute::Audio(audio) if !audio.voice
                )
            });

            if is_audio {
                let Some(meta) = parse_dump_caption(message.text()) else {
                    skipped += 1;
                    continue;
                };

                let (file_id, file_unique_id) = file_ids(&document);
                state
                    .rip_deps
                    .tracks()
                    .save_track(&SaveTrackInput {
                        track_id: meta.track_id.clone(),
                        codec: meta.codec,
                        message_id: i64::from(message.id()),
                        file_id,
                        file_unique_id,
                    })
                    .await
                    .map_err(|error| error.to_string())?;

                valid_track_ids.insert((meta.track_id, meta.codec));
                synced += 1;
                continue;
            }

            if let Some(zip_meta) = parse_zip_dump_caption(message.text()) {
                let (file_id, file_unique_id) = file_ids(&document);
                let file_size = document.raw.size;
                let zip_repo = db::AlbumsRepository::new(state.db_client.clone());
                let save_res = zip_repo
                    .save_album(&db::NewAlbum {
                        album_id: &zip_meta.album_id,
                        codec: zip_meta.codec,
                        part_index: zip_meta.part_index,
                        total_parts: zip_meta.total_parts,
                        message_id: message.id(),
                        file_id: &file_id,
                        file_unique_id: &file_unique_id,
                        file_size,
                        generation_hash: &zip_meta.generation_hash,
                    })
                    .await;
                match save_res {
                    Ok(_) => {
                        valid_zip_msg_ids.insert(message.id());
                        synced += 1;
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "failed to index album ZIP part");
                        skipped += 1;
                    }
                }
                continue;
            }

            skipped += 1;
        }
        on_progress(scanned, synced);
        let start = max(1, end - (INDEX_BATCH_SIZE - 1));
        if start == 1 {
            break;
        }
        end -= INDEX_BATCH_SIZE;
    }

    let valid_ids_vec: Vec<(String, Codec)> = valid_track_ids.into_iter().collect();
    let mut pruned = state
        .rip_deps
        .tracks()
        .delete_tracks_not_in(&valid_ids_vec)
        .await
        .map_err(|error| error.to_string())?;

    let zip_repo = db::AlbumsRepository::new(state.db_client.clone());
    if let Ok(zip_rows) = zip_repo.list_albums().await {
        for row in zip_rows {
            if !valid_zip_msg_ids.contains(&row.message_id) {
                let _ = zip_repo.delete_albums(&row.album_id, Some(row.codec)).await;
                pruned += 1;
            }
        }
    }

    Ok(IndexSummary {
        scanned,
        synced,
        pruned,
        skipped,
        duration_ms: started.elapsed().as_millis(),
    })
}

async fn get_messages_with_retry(
    state: &BotState,
    dump_peer: &PeerRef,
    ids: &[i32],
    batch_end: i32,
) -> Result<Vec<ferogram::update::IncomingMessage>, String> {
    let mut last_error = String::new();
    for retry_index in 0..INDEX_BATCH_RETRIES {
        match state.client.get_messages(dump_peer.clone(), ids).await {
            Ok(messages) => return Ok(messages),
            Err(error) => {
                last_error = error.to_string();
                if retry_index + 1 < INDEX_BATCH_RETRIES {
                    tokio::time::sleep(exponential_delay(INDEX_BATCH_RETRY_BASE_MS, retry_index))
                        .await;
                }
            }
        }
    }
    Err(format!(
        "failed to scan dump channel batch ending at message {batch_end} after {INDEX_BATCH_RETRIES} attempts: {last_error}"
    ))
}

fn file_ids(document: &Document) -> (String, String) {
    (
        format!(
            "mtproto:v1:{}:{}:{}",
            document.raw.dc_id,
            document.id(),
            document.access_hash()
        ),
        format!("mtproto:document:{}", document.id()),
    )
}

fn batch_ids(end: i32, batch_size: i32) -> Vec<i32> {
    let start = max(1, end - batch_size + 1);
    (start..=end).rev().collect()
}

fn format_index_summary(summary: &IndexSummary) -> String {
    let time_sec = summary.duration_ms as f64 / 1000.0;
    [
        "✓ <b>Dump channel sync complete</b>".to_owned(),
        String::new(),
        format!(
            "• <b>Messages scanned:</b> <code>{}</code>",
            summary.scanned
        ),
        format!("• <b>Tracks synced:</b> <code>{}</code>", summary.synced),
        format!(
            "• <b>Ghost tracks pruned:</b> <code>{}</code>",
            summary.pruned
        ),
        format!(
            "• <b>Skipped (non-tracks):</b> <code>{}</code>",
            summary.skipped
        ),
        format!("• <b>Time elapsed:</b> <code>{time_sec:.1}s</code>"),
    ]
    .join("<br/>")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_index_summary_renders_expected_text() {
        let summary = IndexSummary {
            scanned: 250,
            synced: 240,
            pruned: 3,
            skipped: 10,
            duration_ms: 4520,
        };
        assert_eq!(
            format_index_summary(&summary),
            "✓ <b>Dump channel sync complete</b><br/><br/>• <b>Messages scanned:</b> <code>250</code><br/>• <b>Tracks synced:</b> <code>240</code><br/>• <b>Ghost tracks pruned:</b> <code>3</code><br/>• <b>Skipped (non-tracks):</b> <code>10</code><br/>• <b>Time elapsed:</b> <code>4.5s</code>"
        );
    }

    #[test]
    fn batch_ids_are_descending_and_bounded() {
        let ids = batch_ids(250, 100);
        assert_eq!(ids.len(), 100);
        assert_eq!(ids, (151..=250).rev().collect::<Vec<_>>());
    }
}
