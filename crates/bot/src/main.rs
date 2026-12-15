use std::sync::Arc;

use anyhow::{Context, Result, anyhow};
use bot::{BotState, handlers};
use ferogram::{Client, InputMessage, PeerRef, filters::Dispatcher};
use tokio::{signal, sync::Semaphore};
use tracing::info;
use tracing_subscriber::EnvFilter;

const MIN_APP_KEY_LEN: usize = 32;

#[derive(Debug)]
struct Env {
    api_id: i32,
    api_hash: String,
    bot_token: String,
    admin_id: i64,
    database_url: String,
    log_level: String,
    worker_bot_tokens: Vec<String>,
}

fn required(name: &str, invalid: &mut Vec<String>) -> String {
    match std::env::var(name) {
        Ok(value) if !value.trim().is_empty() => value,
        _ => {
            invalid.push(name.to_owned());
            String::new()
        }
    }
}

fn parse<T: std::str::FromStr>(name: &str, value: String, invalid: &mut Vec<String>) -> Option<T> {
    if value.trim().is_empty() {
        if !invalid.iter().any(|item| item == name) {
            invalid.push(name.to_owned());
        }
        return None;
    }
    match value.parse() {
        Ok(parsed) => Some(parsed),
        Err(_) => {
            if !invalid.iter().any(|item| item == name) {
                invalid.push(name.to_owned());
            }
            None
        }
    }
}

fn load_env() -> Result<Env> {
    let _ = dotenvy::from_filename(".env");
    let mut invalid = Vec::new();
    let api_id =
        parse("API_ID", required("API_ID", &mut invalid), &mut invalid).unwrap_or_default();
    let api_hash = required("API_HASH", &mut invalid);
    let bot_token = required("BOT_TOKEN", &mut invalid);
    let admin_id =
        parse("ADMIN_ID", required("ADMIN_ID", &mut invalid), &mut invalid).unwrap_or_default();
    let database_url = required("DATABASE_URL", &mut invalid);

    let app_key = required("APP_KEY", &mut invalid);

    let log_level = std::env::var("LOG_LEVEL")
        .or_else(|_| std::env::var("RUST_LOG"))
        .unwrap_or_else(|_| "info".to_owned());
    let worker_bot_tokens: Vec<String> = std::env::var("STREAM_WORKER_BOT_TOKENS")
        .ok()
        .map(|s| {
            s.split(',')
                .map(|t| t.trim().to_string())
                .filter(|t| !t.is_empty())
                .collect()
        })
        .unwrap_or_default();
    if worker_bot_tokens.is_empty() {
        invalid.push("STREAM_WORKER_BOT_TOKENS".to_owned());
    }
    if !invalid.is_empty() {
        return Err(anyhow!(
            "missing or invalid environment variables: {}",
            invalid.join(", ")
        ));
    }

    if app_key.trim().len() < MIN_APP_KEY_LEN {
        return Err(anyhow!(
            "invalid environment variable: APP_KEY must be at least {MIN_APP_KEY_LEN} characters; \
             set it to a private, unique secret (for example: openssl rand -hex {MIN_APP_KEY_LEN})"
        ));
    }
    Ok(Env {
        api_id,
        api_hash,
        bot_token,
        admin_id,
        database_url,
        log_level,
        worker_bot_tokens,
    })
}

fn init_tracing(log_level: &str) {
    let level = if log_level.eq_ignore_ascii_case("critical") {
        "error"
    } else {
        log_level
    };
    let filter = format!("warn,bot={level},db={level},engine={level},apple={level},media={level}");
    let mut filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(filter));
    for directive in [
        "symphonia_core::formats::probe=error",
        "ferogram=warn",
        "ferogram_connect=warn",
        "ferogram_mtsender=warn",
        "ferogram_session=warn",
        "ferogram_msgbox=warn",
    ] {
        filter = filter.add_directive(directive.parse().expect("static log directive is valid"));
    }
    tracing_subscriber::fmt().with_env_filter(filter).init();
}

#[tokio::main]
async fn main() -> Result<()> {
    let env = load_env().context("invalid startup configuration")?;
    init_tracing(&env.log_level);

    info!("Running database migrations...");
    let database = db::connect(&env.database_url)
        .await
        .context("connect to PostgreSQL")?;
    db::migrate(&database)
        .await
        .context("run database migrations")?;
    info!("Migrations completed successfully!");
    let auth = db::Auth::new(database.clone(), env.admin_id);
    auth.sync_admins().await.context("sync admin list")?;
    let channels = db::ChannelsRepository::new(database.clone());

    let (client, shutdown) = Client::builder()
        .api_id(env.api_id)
        .api_hash(env.api_hash.clone())
        .session("bot-data/session")
        .catch_up(true)
        .experimental_features(ferogram::ExperimentalFeatures {
            allow_zero_hash: true,
            ..Default::default()
        })
        .retry_policy(Arc::new(
            bot::telegram_retry::BoundedTelegramRetry::default(),
        ))
        .connect()
        .await
        .context("connect to Telegram")?;
    let is_authorized = client.is_authorized().await.unwrap_or(false);
    if !is_authorized {
        client
            .bot_sign_in(&env.bot_token)
            .await
            .context("sign in bot")?;
        client
            .save_session()
            .await
            .context("save Telegram session")?;
    }
    let me = client.get_me().await.context("get bot identity")?;
    let music_channel_id = channels.music_channel_id().await.ok().flatten();
    info!(username = ?me.username, bot_id = me.id, ?music_channel_id, "Bot started successfully");

    let session_store = db::WorkerSessionStore::from_env(database.clone());
    let worker_pool = bot::worker_pool::UploadWorkerPool::new(
        &env.worker_bot_tokens,
        env.api_id,
        &env.api_hash,
        Some(session_store),
    )
    .await
    .context("initialize upload worker swarm")?;
    if let Some(channel_id) = music_channel_id {
        worker_pool
            .warm_channel_peer(&PeerRef::from(channel_id))
            .await;
    }

    let settings_store = Arc::new(db::SettingsStore::new(database.clone()));
    let rip_deps = Arc::new(
        bot::rip_deps::RipDeps::new(
            Arc::new(client.clone()),
            channels.clone(),
            db::TracksRepository::new(database.clone()),
            Arc::clone(&settings_store),
            database.clone(),
        )
        .await
        .map_err(|error| anyhow!(error))
        .context("initialize rip dependencies")?
        .with_worker_pool(worker_pool.clone()),
    );

    let upload_sessions = worker_pool.upload_session_count();
    info!(
        upload_sessions,
        "Upload concurrency derived from upload swarm workers"
    );
    let orchestrator = Arc::new(engine::orchestrator::RipOrchestrator::new(
        bot::rip_deps::orchestrator_config(upload_sessions),
    ));

    let tracks_repo = Arc::new(db::TracksRepository::new(database.clone()));

    let state = Arc::new(BotState {
        client: client.clone(),
        auth,
        rip_deps,
        rip_orchestrator: orchestrator,
        admin_id: env.admin_id,
        bot_id: me.id,
        bot_username: me.username.clone(),
        channels,
        worker_pool,
        stats: Some(db::StatsRepository::new(database.clone())),
        db_client: database.clone(),
        started_at: std::time::Instant::now(),
        tracks_repo,
    });

    bot::event_bridge::start(Arc::clone(&state));
    bot::scheduler::start(Arc::clone(&state));
    let mut dispatcher = Dispatcher::new();
    handlers::register(&mut dispatcher, Arc::clone(&state));

    if let Err(error) = client
        .send_message(
            PeerRef::from(env.admin_id),
            InputMessage::html("<b>Peerless is up and alive.</b>\nStartup completed successfully."),
        )
        .await
    {
        tracing::warn!(error = %error, "startup notification to administrator failed");
    }

    let dispatcher = Arc::new(dispatcher);
    let update_slots = Arc::new(Semaphore::new(32));
    let mut updates = client.stream_updates();
    #[cfg(unix)]
    let mut sigterm = signal::unix::signal(signal::unix::SignalKind::terminate())
        .context("install SIGTERM handler")?;
    #[cfg(unix)]
    let sigterm_signal = async { sigterm.recv().await };
    #[cfg(not(unix))]
    let sigterm_signal = std::future::pending::<Option<()>>();
    tokio::select! {
        _ = async {
            while let Some(update) = updates.next().await {
                let state = Arc::clone(&state);
                let dispatcher = Arc::clone(&dispatcher);
                let Ok(slot) = Arc::clone(&update_slots).acquire_owned().await else {
                    break;
                };
                tokio::spawn(async move {
                    handlers::dispatch_update(state, dispatcher, update).await;
                    drop(slot);
                });
            }
        } => {},
        _ = signal::ctrl_c() => {},
        _ = sigterm_signal => {},
        _ = shutdown.cancelled() => {},
    }
    info!("Shutting down bot...");
    shutdown.cancel();
    Ok(())
}
