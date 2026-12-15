use std::sync::Arc;

use ferogram::{
    InputMessage, PeerRef, filters,
    filters::Dispatcher,
    keyboard::{Button, InlineKeyboard},
    update::CallbackQuery,
};

use crate::{
    BotState,
    html::parse_dynamic_html,
    interaction::{SettingFeature, SettingPage, SettingsAction},
};

fn toggle_label(label: &str, enabled: bool) -> String {
    format!("{label}: {}", if enabled { "ON" } else { "OFF" })
}

fn mode_description(mode: engine::settings::RippingMode) -> &'static str {
    use engine::settings::RippingMode::{CacheOnly, Live, Paused};
    match mode {
        Live => "<b>Live ripping</b> (Cache hits and live decryption)",
        CacheOnly => "<b>Cache only</b> (Serves cached songs; live decryption blocked)",
        Paused => "! <b>Paused</b> (Ripping commands suspended for regular users)",
    }
}

fn flag(enabled: bool) -> &'static str {
    if enabled { "Enabled" } else { "Disabled" }
}

pub fn render_settings_text(settings: &engine::settings::BotSettings) -> String {
    render_catalog_text(settings)
}

pub fn render_catalog_text(settings: &engine::settings::BotSettings) -> String {
    let storefront = engine::settings::resolve_default_storefront(settings);

    format!(
        "<b>Bot settings and operation controls</b><br/><br/>\
<b>Engine & Operations:</b><br/>\
• <b>Engine Mode:</b> {}<br/>\
• <b>Apple Music Ripping:</b> {}<br/>\
• <b>Default Storefront:</b> <code>{}</code><br/>\
• <b>Daily Artist Scheduler:</b> {}<br/>\
• <b>Scheduler Album Limit:</b> <code>{}</code><br/><br/>\
<b>Content Scopes (User Limits):</b><br/>\
• <b>Album Ripping:</b> {}<br/>\
• <b>Playlist Ripping:</b> {}<br/>\
• <b>Artist Ripping:</b> {}<br/>\
• <b>.TXT File Ripping:</b> {}<br/>\
• <b>Multi-Link Ripping:</b> {}<br/><br/>\
<blockquote><i>Select a setting below to view details, learn how to configure it, or change values.</i></blockquote>",
        mode_description(settings.ripping_mode),
        flag(settings.apple_rip_enabled),
        storefront,
        flag(settings.scheduler_enabled),
        engine::settings::resolve_scheduler_album_limit(settings),
        flag(settings.album_rip_enabled),
        flag(settings.playlist_rip_enabled),
        flag(settings.artist_rip_enabled),
        flag(settings.txt_rip_enabled),
        flag(settings.multi_link_rip_enabled),
    )
}

fn catalog_keyboard(settings: &engine::settings::BotSettings) -> ferogram::tl::enums::ReplyMarkup {
    let mode_str = match settings.ripping_mode {
        engine::settings::RippingMode::Live => "Live",
        engine::settings::RippingMode::CacheOnly => "Cache Only",
        engine::settings::RippingMode::Paused => "Paused",
    };
    let sf = engine::settings::resolve_default_storefront(settings);
    InlineKeyboard::new()
        .row([Button::callback(
            format!("Engine Mode: {mode_str} »"),
            b"settings:view:mode",
        )])
        .row([Button::callback(
            format!(
                "Apple Music: {} »",
                if settings.apple_rip_enabled {
                    "ON"
                } else {
                    "OFF"
                }
            ),
            b"settings:view:apple",
        )])
        .row([Button::callback(
            "Content Scopes (Albums, TXT...) »",
            b"settings:view:scopes",
        )])
        .row([Button::callback(
            format!("Default Storefront: {sf} »"),
            b"settings:view:storefront",
        )])
        .row([Button::callback(
            format!(
                "Daily Scheduler: {} »",
                if settings.scheduler_enabled {
                    "ON"
                } else {
                    "OFF"
                }
            ),
            b"settings:view:scheduler",
        )])
        .row([
            Button::callback("Refresh", b"settings:refresh"),
            Button::callback("Close", b"settings:close"),
        ])
        .into_markup()
}

fn render_mode_text(settings: &engine::settings::BotSettings) -> String {
    format!(
        "<b>Engine Operating Mode</b><br/><br/>\
Current mode: {}<br/><br/>\
<b>Mode descriptions:</b><br/>\
• <b>Live:</b> Normal operations. Cache hits are served and live decryption/ripping is enabled.<br/>\
• <b>Cache Only:</b> Only serves tracks already cached in the database. New live decryptions are blocked.<br/>\
• <b>Paused:</b> All user ripping commands are temporarily suspended for regular users.<br/><br/>\
<b>How to configure via command:</b><br/>\
<code>/settings mode &lt;live|cache_only|paused&gt;</code><br/><br/>\
<blockquote><i>Select a mode below to switch immediately, or use the command.</i></blockquote>",
        mode_description(settings.ripping_mode),
    )
}

fn mode_keyboard(current: engine::settings::RippingMode) -> ferogram::tl::enums::ReplyMarkup {
    use engine::settings::RippingMode::{CacheOnly, Live, Paused};
    InlineKeyboard::new()
        .row([
            Button::callback(
                if current == Live {
                    "✓ Live Ripping"
                } else {
                    "Live Ripping"
                },
                b"settings:set_mode:live",
            ),
            Button::callback(
                if current == CacheOnly {
                    "✓ Cache Only"
                } else {
                    "Cache Only"
                },
                b"settings:set_mode:cache_only",
            ),
            Button::callback(
                if current == Paused {
                    "✓ Fully Paused"
                } else {
                    "Fully Paused"
                },
                b"settings:set_mode:paused",
            ),
        ])
        .row([
            Button::callback("« Back to Catalog", b"settings:home"),
            Button::callback("Close", b"settings:close"),
        ])
        .into_markup()
}

fn render_apple_text(settings: &engine::settings::BotSettings) -> String {
    let status = if settings.apple_rip_enabled {
        "Enabled"
    } else {
        "Disabled"
    };
    format!(
        "<b>Apple Music Ripping</b><br/><br/>\
Current status: <b>{status}</b><br/><br/>\
<b>About this setting:</b><br/>\
Controls whether Apple Music downloads are allowed for regular users. When disabled, non-admin users cannot download Apple Music songs, albums, or playlists.<br/><br/>\
<b>How to configure via command:</b><br/>\
<code>/settings apple &lt;on|off&gt;</code><br/><br/>\
<blockquote><i>Use the button below to toggle this setting.</i></blockquote>",
    )
}

fn apple_keyboard(enabled: bool) -> ferogram::tl::enums::ReplyMarkup {
    let toggle_label = if enabled { "Turn OFF" } else { "Turn ON" };
    InlineKeyboard::new()
        .row([Button::callback(toggle_label, b"settings:apple")])
        .row([
            Button::callback("« Back to Catalog", b"settings:home"),
            Button::callback("Close", b"settings:close"),
        ])
        .into_markup()
}

fn render_scopes_text(settings: &engine::settings::BotSettings) -> String {
    format!(
        "<b>Download Content Scopes</b><br/><br/>\
Controls which content types regular users are permitted to download. Admins always bypass these restrictions.<br/><br/>\
• <b>Albums:</b> {}<br/>\
• <b>Playlists:</b> {}<br/>\
• <b>Artists:</b> {}<br/>\
• <b>.TXT Batch Files:</b> {}<br/>\
• <b>Multi-Link Messages:</b> {}<br/><br/>\
<b>How to configure via command:</b><br/>\
<code>/settings &lt;album|playlist|artist|txt|multilink&gt; &lt;on|off&gt;</code><br/><br/>\
<blockquote><i>Tap any button below to toggle that scope on or off.</i></blockquote>",
        flag(settings.album_rip_enabled),
        flag(settings.playlist_rip_enabled),
        flag(settings.artist_rip_enabled),
        flag(settings.txt_rip_enabled),
        flag(settings.multi_link_rip_enabled),
    )
}

fn scopes_keyboard(settings: &engine::settings::BotSettings) -> ferogram::tl::enums::ReplyMarkup {
    InlineKeyboard::new()
        .row([
            Button::callback(
                toggle_label("Albums", settings.album_rip_enabled),
                b"settings:album",
            ),
            Button::callback(
                toggle_label("Playlists", settings.playlist_rip_enabled),
                b"settings:playlist",
            ),
        ])
        .row([
            Button::callback(
                toggle_label("Artists", settings.artist_rip_enabled),
                b"settings:artist",
            ),
            Button::callback(
                toggle_label(".TXT Batch", settings.txt_rip_enabled),
                b"settings:txt",
            ),
        ])
        .row([Button::callback(
            toggle_label("Multi-Link", settings.multi_link_rip_enabled),
            b"settings:multilink",
        )])
        .row([
            Button::callback("« Back to Catalog", b"settings:home"),
            Button::callback("Close", b"settings:close"),
        ])
        .into_markup()
}

fn render_storefront_text(settings: &engine::settings::BotSettings) -> String {
    let current_sf = engine::settings::resolve_default_storefront(settings);
    format!(
        "<b>Default Storefront</b><br/><br/>\
Current storefront: <code>{current_sf}</code><br/><br/>\
<b>About this setting:</b><br/>\
Two-letter Apple Music country storefront code used for searching and fetching songs when no storefront is specified in the request or URL.<br/><br/>\
<b>How to configure via command:</b><br/>\
<code>/settings storefront &lt;country_code&gt;</code><br/><br/>\
<b>Example:</b><br/>\
<code>/settings storefront us</code><br/><br/>\
<blockquote><i>Select a popular preset below or set any 2-letter code using the command.</i></blockquote>",
    )
}

fn storefront_keyboard(current_sf: &str) -> ferogram::tl::enums::ReplyMarkup {
    InlineKeyboard::new()
        .row([
            Button::callback(
                if current_sf == "in" {
                    "✓ IN (India)"
                } else {
                    "IN (India)"
                },
                b"settings:sf:in",
            ),
            Button::callback(
                if current_sf == "us" {
                    "✓ US (United States)"
                } else {
                    "US (United States)"
                },
                b"settings:sf:us",
            ),
        ])
        .row([
            Button::callback(
                if current_sf == "gb" {
                    "✓ GB (United Kingdom)"
                } else {
                    "GB (United Kingdom)"
                },
                b"settings:sf:gb",
            ),
            Button::callback(
                if current_sf == "jp" {
                    "✓ JP (Japan)"
                } else {
                    "JP (Japan)"
                },
                b"settings:sf:jp",
            ),
        ])
        .row([
            Button::callback("« Back to Catalog", b"settings:home"),
            Button::callback("Close", b"settings:close"),
        ])
        .into_markup()
}

fn render_scheduler_text(settings: &engine::settings::BotSettings) -> String {
    let status = if settings.scheduler_enabled {
        "Enabled"
    } else {
        "Disabled"
    };
    let limit = engine::settings::resolve_scheduler_album_limit(settings);
    format!(
        "<b>Daily Artist Scheduler</b><br/><br/>\
Current status: <b>{status}</b><br/>\
Album quota per run: <code>{limit}</code><br/><br/>\
<b>About this setting:</b><br/>\
Runs daily at <code>00:00 UTC</code> (and once on initial boot if never run). Picks random Apple Music artists (charts + similar artists + DB pool), skips any dumped within the last 6 months, and queues all their albums to the music dump channel until at least <code>{limit}</code> albums are queued.<br/><br/>\
<b>How to configure via command:</b><br/>\
<code>/settings scheduler &lt;on|off&gt;</code><br/>\
<code>/settings scheduler_limit &lt;count&gt;</code><br/><br/>\
<blockquote><i>Use the buttons below to toggle or set a preset quota.</i></blockquote>",
    )
}

fn scheduler_keyboard(enabled: bool, current_limit: usize) -> ferogram::tl::enums::ReplyMarkup {
    let toggle_label = if enabled { "Turn OFF" } else { "Turn ON" };
    let limit_btn = |val: usize, data: &'static [u8]| {
        let label = if current_limit == val {
            format!("✓ {val} albums")
        } else {
            format!("{val} albums")
        };
        Button::callback(label, data)
    };
    InlineKeyboard::new()
        .row([Button::callback(toggle_label, b"settings:scheduler")])
        .row([
            limit_btn(350, b"settings:sched_limit:350"),
            limit_btn(700, b"settings:sched_limit:700"),
        ])
        .row([
            limit_btn(1400, b"settings:sched_limit:1400"),
            limit_btn(2500, b"settings:sched_limit:2500"),
        ])
        .row([
            Button::callback("« Back to Catalog", b"settings:home"),
            Button::callback("Close", b"settings:close"),
        ])
        .into_markup()
}

pub(crate) async fn render_settings_view(
    state: &BotState,
    peer: &PeerRef,
    page: SettingPage,
    message_id: Option<i32>,
    reply_to: Option<i32>,
) {
    let settings = state.rip_deps.settings_snapshot();
    let (text, markup) = match page {
        SettingPage::Catalog => (render_catalog_text(&settings), catalog_keyboard(&settings)),
        SettingPage::Mode => (
            render_mode_text(&settings),
            mode_keyboard(settings.ripping_mode),
        ),
        SettingPage::Apple => (
            render_apple_text(&settings),
            apple_keyboard(settings.apple_rip_enabled),
        ),
        SettingPage::Scopes => (render_scopes_text(&settings), scopes_keyboard(&settings)),
        SettingPage::Storefront => {
            let sf = engine::settings::resolve_default_storefront(&settings);
            (render_storefront_text(&settings), storefront_keyboard(sf))
        }
        SettingPage::Scheduler => (
            render_scheduler_text(&settings),
            scheduler_keyboard(
                settings.scheduler_enabled,
                engine::settings::resolve_scheduler_album_limit(&settings),
            ),
        ),
    };

    let input = InputMessage::html(parse_dynamic_html(&text)).reply_markup(markup);
    if let Some(message_id) = message_id {
        let _ = state
            .client
            .edit_message(peer.clone(), message_id, input)
            .await;
    } else if let Some(reply_to) = reply_to {
        let _ = state
            .client
            .send_message(peer.clone(), input.reply_to(Some(reply_to)))
            .await;
    } else {
        let _ = state.client.send_message(peer.clone(), input).await;
    }
}

pub(crate) async fn render_settings_message(
    state: &BotState,
    peer: &PeerRef,
    message_id: Option<i32>,
    reply_to: Option<i32>,
) {
    render_settings_view(state, peer, SettingPage::Catalog, message_id, reply_to).await;
}

pub async fn command(state: Arc<BotState>, msg: ferogram::update::IncomingMessage) {
    let sender = msg.sender_user_id().unwrap_or_default();
    if !state.auth.is_admin(sender) {
        return;
    }

    let Some(peer) = msg.peer_id() else {
        return;
    };
    let peer = PeerRef::Peer(peer.clone());

    let text = msg.text().unwrap_or_default();
    let parts: Vec<&str> = text.split_whitespace().collect();

    if parts.len() >= 3 {
        let sub = parts[1].to_lowercase();
        let raw_value = parts[2..].join(" ");

        if let Some(reply) = subcommand_reply(Arc::clone(&state), &sub, &raw_value).await {
            let _ = msg
                .reply(InputMessage::html(parse_dynamic_html(&reply)))
                .await;
            return;
        }
    }

    render_settings_message(&state, &peer, None, Some(msg.id())).await;
}

async fn subcommand_reply(state: Arc<BotState>, sub: &str, raw_value: &str) -> Option<String> {
    let settings_store = state.rip_deps.settings();
    let normalized_value = raw_value.to_ascii_lowercase();

    match sub {
        "mode" => {
            let mode = match normalized_value.as_str() {
                "live" | "cache_only" | "paused" => normalized_value.as_str(),
                _ => {
                    return Some(
                        "Usage: <code>/settings mode &lt;live|cache_only|paused&gt;</code>"
                            .to_owned(),
                    );
                }
            };
            state
                .rip_deps
                .settings()
                .set_setting("ripping_mode", serde_json::json!(mode))
                .await;
            Some(format!("Engine mode set to: <b>{mode}</b>"))
        }
        "apple" | "apple_music" => {
            let val = matches!(normalized_value.as_str(), "on" | "true" | "1");
            settings_store
                .set_setting("apple_rip_enabled", serde_json::json!(val))
                .await;
            Some(format!(
                "Apple Music ripping set to: <b>{}</b>",
                if val { "ON" } else { "OFF" }
            ))
        }
        "album" | "playlist" | "artist" | "txt" | "batch_txt" | "multilink" | "multi_link" => {
            let val = matches!(normalized_value.as_str(), "on" | "true" | "1");
            let (key, label) = match sub {
                "album" => ("album_rip_enabled", "Album ripping"),
                "playlist" => ("playlist_rip_enabled", "Playlist ripping"),
                "artist" => ("artist_rip_enabled", "Artist ripping"),
                "txt" | "batch_txt" => ("txt_rip_enabled", ".TXT batch ripping"),
                _ => ("multi_link_rip_enabled", "Multi-link ripping"),
            };
            settings_store
                .set_setting(key, serde_json::json!(val))
                .await;
            Some(format!(
                "{label} set to: <b>{}</b>",
                if val { "ON" } else { "OFF" }
            ))
        }
        "storefront" | "default_storefront" => {
            let sf = normalized_value.trim().to_ascii_lowercase();
            if sf.len() == 2 && sf.chars().all(|c| c.is_ascii_alphabetic()) {
                settings_store
                    .set_setting("default_storefront", serde_json::json!(sf))
                    .await;
                Some(format!("Default storefront set to: <code>{sf}</code>"))
            } else {
                Some(
                    "Usage: <code>/settings storefront &lt;2-letter country code (e.g. us, in, jp)&gt;</code>"
                        .to_owned(),
                )
            }
        }
        "scheduler" | "scheduler_enabled" => {
            if let Some(raw_limit) = normalized_value.strip_prefix("limit ") {
                return set_scheduler_limit_reply(settings_store, raw_limit).await;
            }
            let val = matches!(normalized_value.as_str(), "on" | "true" | "1");
            settings_store
                .set_setting("scheduler_enabled", serde_json::json!(val))
                .await;
            Some(format!(
                "Daily artist scheduler set to: <b>{}</b>",
                if val { "ON" } else { "OFF" }
            ))
        }
        "scheduler_limit" | "scheduler_album_limit" => {
            set_scheduler_limit_reply(settings_store, &normalized_value).await
        }
        _ => None,
    }
}

async fn set_scheduler_limit_reply(
    settings_store: &db::SettingsStore,
    raw_value: &str,
) -> Option<String> {
    if let Ok(limit) = raw_value.trim().parse::<u32>()
        && limit > 0
    {
        settings_store
            .set_setting("scheduler_album_limit", serde_json::json!(limit))
            .await;
        Some(format!(
            "Scheduler album limit set to: <code>{limit}</code>"
        ))
    } else {
        Some("Usage: <code>/settings scheduler_limit &lt;positive integer&gt;</code>".to_owned())
    }
}

pub async fn callback(state: Arc<BotState>, query: CallbackQuery, action: SettingsAction) {
    if !state.auth.is_admin(query.user_id) {
        let _ = query
            .answer()
            .alert("Unauthorized. Owner only.")
            .send(&state.client)
            .await;
        return;
    }

    let peer = query.chat_peer.clone().map(PeerRef::Peer);
    let message_id = query.message_id;

    match action {
        SettingsAction::Close => {
            let _ = query.answer().send(&state.client).await;
            if let (Some(peer), Some(id)) = (peer, message_id) {
                delete_panel_message(state, peer, id).await;
            }
        }
        SettingsAction::Refresh => {
            let _ = query
                .answer()
                .text("Settings refreshed")
                .send(&state.client)
                .await;
            if let (Some(peer), Some(id)) = (peer, message_id) {
                render_settings_view(&state, &peer, SettingPage::Catalog, Some(id), None).await;
            }
        }
        SettingsAction::View(page) => {
            let _ = query.answer().send(&state.client).await;
            if let (Some(peer), Some(id)) = (peer, message_id) {
                render_settings_view(&state, &peer, page, Some(id), None).await;
            }
        }
        SettingsAction::Mode => {
            let new_mode = state.rip_deps.settings().cycle_ripping_mode().await;
            let label = match new_mode {
                engine::settings::RippingMode::Live => "Mode: Live Ripping",
                engine::settings::RippingMode::CacheOnly => "Mode: Cache Only",
                engine::settings::RippingMode::Paused => "Mode: Fully Paused",
            };
            let _ = query.answer().text(label).send(&state.client).await;
            if let (Some(peer), Some(id)) = (peer, message_id) {
                render_settings_view(&state, &peer, SettingPage::Mode, Some(id), None).await;
            }
        }
        SettingsAction::SetMode(mode) => {
            state
                .rip_deps
                .settings()
                .set_setting("ripping_mode", serde_json::json!(mode.as_str()))
                .await;
            let label = match mode {
                engine::settings::RippingMode::Live => "Mode set to: Live Ripping",
                engine::settings::RippingMode::CacheOnly => "Mode set to: Cache Only",
                engine::settings::RippingMode::Paused => "Mode set to: Fully Paused",
            };
            let _ = query.answer().text(label).send(&state.client).await;
            if let (Some(peer), Some(id)) = (peer, message_id) {
                render_settings_view(&state, &peer, SettingPage::Mode, Some(id), None).await;
            }
        }
        SettingsAction::Toggle(feature) => {
            let settings_store = state.rip_deps.settings();
            let (enabled, label, page) = match feature {
                SettingFeature::Apple => (
                    settings_store.toggle_apple().await,
                    "Apple Music",
                    SettingPage::Apple,
                ),
                SettingFeature::Album => (
                    settings_store.toggle_album().await,
                    "Album ripping",
                    SettingPage::Scopes,
                ),
                SettingFeature::Playlist => (
                    settings_store.toggle_playlist().await,
                    "Playlist ripping",
                    SettingPage::Scopes,
                ),
                SettingFeature::Artist => (
                    settings_store.toggle_artist().await,
                    "Artist ripping",
                    SettingPage::Scopes,
                ),
                SettingFeature::Txt => (
                    settings_store.toggle_txt().await,
                    ".TXT batch ripping",
                    SettingPage::Scopes,
                ),
                SettingFeature::MultiLink => (
                    settings_store.toggle_multi_link_rip().await,
                    "Multi-link ripping",
                    SettingPage::Scopes,
                ),
                SettingFeature::Scheduler => (
                    settings_store.toggle_scheduler().await,
                    "Daily scheduler",
                    SettingPage::Scheduler,
                ),
            };
            let _ = query
                .answer()
                .text(format!("{label}: {}", if enabled { "ON" } else { "OFF" }))
                .send(&state.client)
                .await;
            if let (Some(peer), Some(id)) = (peer, message_id) {
                render_settings_view(&state, &peer, page, Some(id), None).await;
            }
        }
        SettingsAction::SetStorefront(sf) => {
            state
                .rip_deps
                .settings()
                .set_setting("default_storefront", serde_json::json!(sf))
                .await;
            let _ = query
                .answer()
                .text(format!("Storefront set to: {sf}"))
                .send(&state.client)
                .await;
            if let (Some(peer), Some(id)) = (peer, message_id) {
                render_settings_view(&state, &peer, SettingPage::Storefront, Some(id), None).await;
            }
        }
        SettingsAction::SetSchedulerLimit(limit) => {
            state
                .rip_deps
                .settings()
                .set_setting("scheduler_album_limit", serde_json::json!(limit))
                .await;
            let _ = query
                .answer()
                .text(format!("Scheduler album limit set to: {limit}"))
                .send(&state.client)
                .await;
            if let (Some(peer), Some(id)) = (peer, message_id) {
                render_settings_view(&state, &peer, SettingPage::Scheduler, Some(id), None).await;
            }
        }
    }
}

async fn delete_panel_message(state: Arc<BotState>, peer: PeerRef, id: i32) {
    if let Ok(messages) = state.client.get_messages(peer, &[id]).await
        && let Some(message) = messages.first()
    {
        let _ = message.delete().await;
    }
}

pub fn register(dp: &mut Dispatcher, state: Arc<BotState>) {
    dp.on_message(filters::command("settings"), move |msg| {
        let state = Arc::clone(&state);
        async move {
            command(state, msg).await;
        }
    });
}
