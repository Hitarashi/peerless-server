use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use base64::{Engine, engine::general_purpose};
pub use db::hash_token as hash_bot_token;
use ferogram::PeerRef;
use tokio::sync::{Mutex, Semaphore};

#[derive(Debug, thiserror::Error)]
pub enum WorkerPoolError {
    #[error(
        "STREAM_WORKER_BOT_TOKENS is required: configure at least one auxiliary upload bot token"
    )]
    NoWorkersConfigured,

    #[error("All upload swarm workers are busy or unavailable")]
    AllWorkersUnavailable,

    #[error("Telegram connect error: {0}")]
    Connect(#[from] ferogram::QuickConnectError),

    #[error("Telegram invocation error: {0}")]
    Telegram(#[from] ferogram::InvocationError),
}

pub struct WorkerInstance {
    pub id: usize,
    pub client: ferogram::Client,
    pub in_flight: Arc<AtomicUsize>,
    pub username: Option<String>,
    pub home_dc: i32,
    pub slow_until: Arc<Mutex<Option<Instant>>>,
    upload_slot: Arc<Semaphore>,
}

pub fn extract_dc_from_session_str(session_str: &str) -> Option<i32> {
    let s = session_str.trim();
    let decoded = general_purpose::URL_SAFE_NO_PAD
        .decode(s)
        .or_else(|_| general_purpose::STANDARD.decode(s))
        .ok()?;
    if decoded.len() >= 2 {
        Some(decoded[1] as i32)
    } else {
        None
    }
}

fn count_upload_sessions<'a>(workers: impl IntoIterator<Item = &'a Arc<Semaphore>>) -> usize {
    workers.into_iter().count()
}

fn claim_upload_worker<T>(
    candidates: impl IntoIterator<Item = (T, Arc<Semaphore>)>,
) -> Option<(T, tokio::sync::OwnedSemaphorePermit)> {
    candidates
        .into_iter()
        .find_map(|(worker, slot)| slot.try_acquire_owned().ok().map(|permit| (worker, permit)))
}

pub struct UploadWorkerLease {
    pub worker_id: usize,
    pub client: ferogram::Client,
    pub home_dc: i32,
    counter: Arc<AtomicUsize>,
    _upload_permit: tokio::sync::OwnedSemaphorePermit,
}

impl Drop for UploadWorkerLease {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Pool of auxiliary Telegram bot sessions used exclusively for rip uploads.
pub struct UploadWorkerPool {
    workers: Vec<WorkerInstance>,
}

impl UploadWorkerPool {
    pub fn empty() -> Arc<Self> {
        Arc::new(Self {
            workers: Vec::new(),
        })
    }

    pub async fn new(
        tokens: &[String],
        api_id: i32,
        api_hash: &str,
        session_store: Option<db::WorkerSessionStore>,
    ) -> Result<Arc<Self>, WorkerPoolError> {
        let valid_tokens: Vec<&str> = tokens
            .iter()
            .map(|t| t.trim())
            .filter(|t| !t.is_empty())
            .collect();

        if valid_tokens.is_empty() {
            return Err(WorkerPoolError::NoWorkersConfigured);
        }

        let mut workers = Vec::with_capacity(valid_tokens.len());
        tracing::info!(
            count = valid_tokens.len(),
            "Initializing dedicated MTProto upload worker swarm..."
        );
        for (idx, token) in valid_tokens.into_iter().enumerate() {
            let token_hash = hash_bot_token(token);
            let saved_session = if let Some(ref store) = session_store {
                match store.get_session(&token_hash).await {
                    Ok(session) => session,
                    Err(error) => {
                        tracing::warn!(worker_id = idx, %error, "Failed to check session store for worker");
                        None
                    }
                }
            } else {
                None
            };

            let mut home_dc = saved_session
                .as_deref()
                .and_then(extract_dc_from_session_str)
                .unwrap_or(0);

            let client = if let Some(ref session_data) = saved_session {
                let connect_res = ferogram::Client::builder()
                    .api_id(api_id)
                    .api_hash(api_hash)
                    .catch_up(false)
                    .experimental_features(ferogram::ExperimentalFeatures {
                        allow_zero_hash: true,
                        ..Default::default()
                    })
                    .session_string(session_data)
                    .connect()
                    .await;

                match connect_res {
                    Ok((connected, _shutdown)) => match connected.get_me().await {
                        Ok(_) => connected,
                        Err(err) => {
                            tracing::warn!(
                                worker_id = idx,
                                %err,
                                "Saved worker session not authorized; falling back to fresh bot_sign_in"
                            );
                            create_fresh_client_and_sign_in(
                                api_id,
                                api_hash,
                                token,
                                &token_hash,
                                session_store.as_ref(),
                                idx,
                            )
                            .await?
                        }
                    },
                    Err(err) => {
                        tracing::warn!(
                            worker_id = idx,
                            %err,
                            "Saved worker session invalid or failed connect; falling back to bot_sign_in"
                        );
                        create_fresh_client_and_sign_in(
                            api_id,
                            api_hash,
                            token,
                            &token_hash,
                            session_store.as_ref(),
                            idx,
                        )
                        .await?
                    }
                }
            } else {
                create_fresh_client_and_sign_in(
                    api_id,
                    api_hash,
                    token,
                    &token_hash,
                    session_store.as_ref(),
                    idx,
                )
                .await?
            };

            if home_dc == 0
                && let Ok(exported) = client.export_session_string().await
                && let Some(dc) = extract_dc_from_session_str(&exported)
            {
                home_dc = dc;
            }

            let me = client.get_me().await.ok();
            let username = me.and_then(|u| u.username);
            tracing::info!(
                worker_id = idx,
                username = ?username,
                home_dc,
                "Upload swarm worker initialized"
            );

            workers.push(WorkerInstance {
                id: idx,
                client,
                in_flight: Arc::new(AtomicUsize::new(0)),
                username,
                home_dc,
                slow_until: Arc::new(Mutex::new(None)),
                upload_slot: Arc::new(Semaphore::new(1)),
            });
        }

        Ok(Arc::new(Self { workers }))
    }

    pub fn upload_session_count(&self) -> usize {
        count_upload_sessions(self.workers.iter().map(|worker| &worker.upload_slot))
    }

    pub fn worker_count(&self) -> usize {
        self.workers.len()
    }

    pub async fn warm_channel_peer(&self, peer: &PeerRef) {
        for worker in &self.workers {
            if let Err(error) = peer.clone().resolve(&worker.client).await {
                tracing::warn!(
                    worker_id = worker.id,
                    %error,
                    "Failed to pre-resolve channel peer for worker"
                );
            }
        }
    }

    pub fn lease_upload_worker(&self) -> Result<UploadWorkerLease, WorkerPoolError> {
        let now = Instant::now();
        let mut healthy: Vec<&WorkerInstance> = Vec::new();
        let mut cooled: Vec<(Option<Instant>, &WorkerInstance)> = Vec::new();

        for worker in &self.workers {
            let slow_until = match worker.slow_until.try_lock() {
                Ok(guard) => *guard,
                Err(_) => None,
            };
            match slow_until {
                Some(until) if now < until => cooled.push((Some(until), worker)),
                _ => healthy.push(worker),
            }
        }

        healthy.sort_by_key(|worker| worker.in_flight.load(Ordering::Relaxed));
        cooled.sort_by_key(|(until, worker)| (*until, worker.in_flight.load(Ordering::Relaxed)));

        let ordered = healthy
            .into_iter()
            .chain(cooled.into_iter().map(|(_, worker)| worker));

        // Permit acquisition is atomic, unlike snapshots of in_flight.
        if let Some((worker, permit)) =
            claim_upload_worker(ordered.map(|worker| (worker, Arc::clone(&worker.upload_slot))))
        {
            worker.in_flight.fetch_add(1, Ordering::SeqCst);
            return Ok(UploadWorkerLease {
                worker_id: worker.id,
                client: worker.client.clone(),
                home_dc: worker.home_dc,
                counter: Arc::clone(&worker.in_flight),
                _upload_permit: permit,
            });
        }
        Err(WorkerPoolError::AllWorkersUnavailable)
    }

    pub fn mark_worker_slow(&self, worker_id: usize, duration: Duration) {
        if let Some(worker) = self.workers.iter().find(|worker| worker.id == worker_id) {
            let until = Instant::now() + duration;
            if let Ok(mut guard) = worker.slow_until.try_lock() {
                *guard = Some(until);
                tracing::warn!(worker_id, ?duration, "MTProto worker marked as slow");
            } else {
                let slow_until = Arc::clone(&worker.slow_until);
                tokio::spawn(async move {
                    let mut guard = slow_until.lock().await;
                    *guard = Some(until);
                });
                tracing::warn!(
                    worker_id,
                    ?duration,
                    "MTProto worker marked as slow (deferred lock)"
                );
            }
        }
    }
}

async fn create_fresh_client_and_sign_in(
    api_id: i32,
    api_hash: &str,
    token: &str,
    token_hash: &str,
    store: Option<&db::WorkerSessionStore>,
    idx: usize,
) -> Result<ferogram::Client, WorkerPoolError> {
    let (client, _shutdown) = ferogram::Client::builder()
        .api_id(api_id)
        .api_hash(api_hash)
        .catch_up(false)
        .experimental_features(ferogram::ExperimentalFeatures {
            allow_zero_hash: true,
            ..Default::default()
        })
        .session_string("")
        .connect()
        .await?;
    client.bot_sign_in(token).await?;
    if let Some(store) = store {
        match client.export_session_string().await {
            Ok(session_str) => {
                if let Err(e) = store.save_session(token_hash, &session_str).await {
                    tracing::warn!(worker_id = idx, error = %e, "Failed to persist worker session");
                } else {
                    tracing::info!(worker_id = idx, "Saved worker session to database");
                }
            }
            Err(e) => {
                tracing::warn!(worker_id = idx, error = %e, "Failed to export session string");
            }
        }
    }
    Ok(client)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upload_capacity_counts_only_swarm_workers() {
        let workers = std::array::from_fn::<_, 3, _>(|_| Arc::new(Semaphore::new(1)));
        assert_eq!(UploadWorkerPool::empty().upload_session_count(), 0);
        assert_eq!(count_upload_sessions(&workers), 3);
    }

    #[test]
    fn upload_leases_skip_busy_sessions_and_release_on_drop() {
        let slots = [Arc::new(Semaphore::new(1)), Arc::new(Semaphore::new(1))];
        let claim = || {
            claim_upload_worker(
                slots
                    .iter()
                    .enumerate()
                    .map(|(id, slot)| (id, Arc::clone(slot))),
            )
        };
        let (first_id, first) = claim().unwrap();
        let (second_id, second) = claim().unwrap();
        assert_eq!((first_id, second_id), (0, 1));
        assert!(claim().is_none());
        drop(first);
        let (next_id, next) = claim().unwrap();
        assert_eq!(next_id, 0);
        drop((second, next));
        assert!(slots.iter().all(|slot| slot.available_permits() == 1));
    }

    #[test]
    fn test_extract_dc_from_session_str() {
        let raw = vec![2u8, 4u8, 0, 0, 0];
        let encoded_url_safe = general_purpose::URL_SAFE_NO_PAD.encode(&raw);
        assert_eq!(extract_dc_from_session_str(&encoded_url_safe), Some(4));

        let encoded_std = general_purpose::STANDARD.encode(&raw);
        assert_eq!(extract_dc_from_session_str(&encoded_std), Some(4));

        let raw_dc2 = vec![1u8, 2u8];
        let enc2 = general_purpose::URL_SAFE_NO_PAD.encode(&raw_dc2);
        assert_eq!(extract_dc_from_session_str(&enc2), Some(2));

        assert_eq!(extract_dc_from_session_str(""), None);
        let single_byte = general_purpose::URL_SAFE_NO_PAD.encode([1u8]);
        assert_eq!(extract_dc_from_session_str(&single_byte), None);
    }
}
