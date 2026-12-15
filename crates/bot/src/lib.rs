pub mod caption;
pub mod command_catalog;
pub mod dashboard;
pub mod dashboard_map;
pub mod event_bridge;
pub mod handlers;
pub mod html;
pub mod interaction;
pub mod mirror_health;
mod pending;
pub mod presentation;
pub mod providers;
pub mod rip_deps;
pub mod scheduler;
pub mod spectrogram;
pub mod telegram_retry;
pub mod telegram_sink;
pub mod worker_pool;

use std::{
    sync::{Arc, OnceLock},
    time::Instant,
};

#[derive(Clone)]
pub struct BotState {
    pub client: ferogram::Client,
    pub auth: db::Auth,
    pub rip_deps: Arc<rip_deps::RipDeps>,
    pub rip_orchestrator: Arc<engine::orchestrator::RipOrchestrator>,

    pub admin_id: i64,
    pub bot_id: i64,
    pub bot_username: Option<String>,
    pub channels: db::ChannelsRepository,
    pub worker_pool: Arc<worker_pool::UploadWorkerPool>,

    pub stats: Option<db::StatsRepository>,

    pub db_client: db::DbPool,

    pub started_at: Instant,

    pub tracks_repo: Arc<db::TracksRepository>,
}

impl BotState {
    pub async fn music_dump_channel_id(&self) -> Option<i64> {
        self.channels.music_channel_id().await.ok().flatten()
    }

    pub async fn music_dump_peer(&self) -> Result<ferogram::PeerRef, String> {
        let id = self.music_dump_channel_id().await.ok_or_else(|| {
            "No music channel is configured. Run /addchannel <chat_id> music first.".to_owned()
        })?;
        Ok(ferogram::PeerRef::from(id))
    }
}

pub type SharedState = Arc<BotState>;

static DASHBOARD: OnceLock<Arc<dashboard::DashboardManager>> = OnceLock::new();
pub fn dashboard_manager() -> Arc<dashboard::DashboardManager> {
    DASHBOARD
        .get_or_init(|| Arc::new(dashboard::DashboardManager::new()))
        .clone()
}
