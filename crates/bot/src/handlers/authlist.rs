use std::sync::Arc;

use ferogram::{
    InputMessage, PeerRef, filters,
    filters::Dispatcher,
    keyboard::{Button, InlineKeyboard},
    update::CallbackQuery,
};

use crate::{
    BotState,
    html::{escape, parse_dynamic_html},
    interaction::TelegramAction,
};

const PAGE_SIZE: usize = 20;

fn keyboard(page: usize, pages: usize) -> ferogram::tl::enums::ReplyMarkup {
    if pages <= 1 {
        return InlineKeyboard::new()
            .row([
                Button::callback("Refresh", format!("authpage:{page}").as_bytes()),
                Button::callback("Close", b"authclose"),
            ])
            .into_markup();
    }
    let mut nav = Vec::new();
    if page > 1 {
        nav.push(Button::callback(
            "< Prev",
            format!("authpage:{}", page - 1).as_bytes(),
        ));
    }
    nav.push(Button::callback(format!("{page} / {pages}"), b"noop"));
    if page < pages {
        nav.push(Button::callback(
            "Next >",
            format!("authpage:{}", page + 1).as_bytes(),
        ));
    }
    InlineKeyboard::new()
        .row(nav)
        .row([
            Button::callback("Refresh", format!("authpage:{page}").as_bytes()),
            Button::callback("Close", b"authclose"),
        ])
        .into_markup()
}

pub(crate) async fn render(
    state: &BotState,
    peer: PeerRef,
    message_id: Option<i32>,
    requested: usize,
    reply: Option<&ferogram::update::IncomingMessage>,
) {
    let Ok(items) = state.auth.list_active_users().await else {
        return;
    };
    if items.is_empty() {
        let input = InputMessage::html(parse_dynamic_html(
            "<b>No users or groups are authorized yet.</b><br/>Use <code>/allow &lt;id | @username&gt;</code> to grant access.",
        ));
        if let Some(msg) = reply {
            let _ = msg.reply(input).await;
        } else if let Some(id) = message_id {
            let _ = state.client.edit_message(peer, id, input).await;
        }
        return;
    }
    let pages = items.len().div_ceil(PAGE_SIZE);
    let page = requested.clamp(1, pages);
    let start = (page - 1) * PAGE_SIZE;
    let mut rows = Vec::new();
    for (index, item) in items.iter().skip(start).take(PAGE_SIZE).enumerate() {
        let icon = match item.telegram_id {
            Some(id) if id < 0 => "👥",
            _ => "👤",
        };
        let display = item
            .name
            .as_deref()
            .map(str::to_owned)
            .or_else(|| item.username.as_deref().map(|u| format!("@{u}")))
            .unwrap_or_else(|| "Unknown".to_owned());
        let id_str = item
            .telegram_id
            .map(|id| format!("<code>{id}</code>"))
            .unwrap_or_else(|| "<i>pending-first-dm</i>".to_owned());
        let role_tag = if item.role == "admin" { " [admin]" } else { "" };
        if let Some(id) = item.telegram_id {
            let link = super::peer_link(&display, id);
            rows.push(format!(
                "{}. {icon}{role_tag} <a href=\"{link}\">{}</a> — {id_str}",
                start + index + 1,
                escape(&display),
            ));
        } else {
            rows.push(format!(
                "{}. {icon}{role_tag} {} — {id_str}",
                start + index + 1,
                escape(&display),
            ));
        }
    }
    let footer = if pages > 1 {
        format!("<i>Page {page}/{pages} • Total: {}</i>", items.len())
    } else {
        format!("<i>Total: {}</i>", items.len())
    };
    let text = format!(
        "👥 <b>Authorized Users & Groups</b><br/>{footer}<br/><br/><blockquote>{}</blockquote>",
        rows.join("<br/>")
    );
    let input = InputMessage::html(parse_dynamic_html(&text)).reply_markup(keyboard(page, pages));
    if let Some(message_id) = message_id {
        let _ = state.client.edit_message(peer, message_id, input).await;
    } else if let Some(msg) = reply {
        let _ = msg.reply(input).await;
    }
}

pub fn register(dp: &mut Dispatcher, state: Arc<BotState>) {
    let authlist_state = Arc::clone(&state);
    dp.on_message(filters::command("authlist"), move |msg| {
        let state = Arc::clone(&authlist_state);
        async move {
            if state
                .auth
                .is_admin(msg.sender_user_id().unwrap_or_default())
            {
                let page = msg
                    .text()
                    .and_then(|t| t.split_whitespace().nth(1))
                    .and_then(|p| p.parse().ok())
                    .unwrap_or(1);
                if let Some(peer) = msg.peer_id() {
                    render(&state, PeerRef::Peer(peer.clone()), None, page, Some(&msg)).await;
                }
            }
        }
    });
    let users_state = Arc::clone(&state);
    dp.on_message(filters::command("users"), move |msg| {
        let state = Arc::clone(&users_state);
        async move {
            if state
                .auth
                .is_admin(msg.sender_user_id().unwrap_or_default())
            {
                let page = msg
                    .text()
                    .and_then(|t| t.split_whitespace().nth(1))
                    .and_then(|p| p.parse().ok())
                    .unwrap_or(1);
                if let Some(peer) = msg.peer_id() {
                    render(&state, PeerRef::Peer(peer.clone()), None, page, Some(&msg)).await;
                }
            }
        }
    });
}

pub async fn callback(state: Arc<BotState>, query: CallbackQuery, action: TelegramAction) {
    if !state.auth.is_admin(query.user_id) {
        let _ = query
            .answer()
            .alert("Unauthorized.")
            .send(&state.client)
            .await;
        return;
    }

    let peer = query.chat_peer.clone().map(PeerRef::Peer);
    match action {
        TelegramAction::Noop => {
            let _ = query.answer().send(&state.client).await;
        }
        TelegramAction::AuthClose => {
            let _ = query.answer().send(&state.client).await;
            if let (Some(peer), Some(id)) = (peer, query.message_id)
                && let Ok(messages) = state.client.get_messages(peer, &[id]).await
                && let Some(message) = messages.first()
            {
                let _ = message.delete().await;
            }
        }
        TelegramAction::AuthPage { page } => {
            let _ = query.answer().send(&state.client).await;
            if let (Some(peer), Some(id)) = (peer, query.message_id) {
                render(&state, peer, Some(id), page, None).await;
            }
        }
        _ => {
            let _ = query
                .answer()
                .alert("This action is unavailable. Open the authorization list again.")
                .send(&state.client)
                .await;
        }
    }
}
