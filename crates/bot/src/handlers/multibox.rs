use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use ferogram::{
    ErrorKind, InputMessage, InvocationErrorExt, PeerRef,
    filters::{self, Dispatcher},
    tl,
    update::{IncomingMessage, JoinRequestUpdate},
};

use crate::{
    BotState,
    html::{escape, parse_dynamic_html},
};

const INVITE_TTL_SECONDS: i64 = 300;

struct GeneratedInvite {
    chat_id: i64,
    purpose: String,
    title: String,
    invite_link: String,
}

async fn sender_username(msg: &IncomingMessage) -> Option<String> {
    msg.sender_user()
        .await
        .ok()
        .flatten()
        .and_then(|u| u.username().map(str::to_owned))
}

fn bare_channel_id(marked_chat_id: i64) -> Option<i64> {
    marked_chat_id
        .checked_neg()
        .and_then(|v| v.checked_sub(1_000_000_000_000))
        .filter(|&id| id > 0)
}

fn extract_forwarded_channel(msg: &IncomingMessage) -> Option<(i64, Option<String>)> {
    let tl::enums::MessageFwdHeader::MessageFwdHeader(fwd) = msg.forward_header()?;
    let Some(tl::enums::Peer::Channel(ch)) = &fwd.from_id else {
        return None;
    };
    let marked = -(1_000_000_000_000i64 + ch.channel_id);
    Some((marked, fwd.from_name.clone()))
}

async fn verify_channel_admin_invite_rights(
    client: &ferogram::Client,
    chat_id: i64,
) -> Result<String, String> {
    let bare_id = bare_channel_id(chat_id).ok_or_else(|| {
        "Channel chat_id must be a negative Telegram channel ID (e.g. -1001234567890).".to_owned()
    })?;
    let tl::enums::messages::ChatFull::ChatFull(full) = client
        .get_chat_full(PeerRef::from(chat_id))
        .await
        .map_err(|err| format!("Failed to inspect channel: {err}"))?;

    let channel = full
        .chats
        .into_iter()
        .find_map(|chat| match chat {
            tl::enums::Chat::Channel(ch) if ch.id == bare_id => Some(ch),
            _ => None,
        })
        .ok_or_else(|| "Channel not found or bot is not a member.".to_owned())?;

    let can_invite = channel.creator
        || matches!(
            channel.admin_rights,
            Some(tl::enums::ChatAdminRights::ChatAdminRights(ref rights)) if rights.invite_users
        );
    if !can_invite {
        return Err(
            "Bot must be an admin in that channel with \"Invite Users via Link\" permission."
                .to_owned(),
        );
    }

    Ok(channel.title.trim().to_owned())
}

async fn is_user_already_in_channel(
    client: &ferogram::Client,
    chat_id: i64,
    user_id: i64,
) -> Result<bool, ferogram::InvocationError> {
    match client
        .get_permissions(PeerRef::from(chat_id), user_id)
        .await
    {
        Ok(perms) => Ok(!perms.is_left && !perms.is_banned),
        Err(err) => {
            if matches!(err.kind(), ErrorKind::Rpc { ref name, .. } if name == "USER_NOT_PARTICIPANT")
                || err.to_string().contains("USER_NOT_PARTICIPANT")
            {
                Ok(false)
            } else {
                Err(err)
            }
        }
    }
}

async fn notify_users_channels_updated(state: &BotState) {
    let Ok(users) = state.auth.list_active_users().await else {
        return;
    };
    for user in users {
        let Some(tg_id) = user.telegram_id else {
            continue;
        };
        if tg_id <= 0 {
            continue;
        }
        let _ = state
            .client
            .send_message(
                PeerRef::from(tg_id),
                InputMessage::text("MULTIBOX_SYNC_NEEDED"),
            )
            .await;
    }
}

async fn safe_delete_dm_messages(client: &ferogram::Client, ids: &[i32]) {
    if ids.is_empty() {
        return;
    }
    let _ = client.delete_messages(ids, true).await;
}

async fn connect_command(state: Arc<BotState>, msg: IncomingMessage) {
    if !msg.is_private() {
        return;
    }
    let Some(sender) = msg.sender_user_id() else {
        return;
    };
    let username = sender_username(&msg).await;
    let actor = match state.auth.resolve_actor(sender, username.as_deref()).await {
        Ok(Some(actor)) => actor,
        Ok(None) => {
            let text = format!(
                "Access denied.\nShare your ID ({sender}) or @username with the admin so they can run /allow."
            );
            let _ = msg.reply(InputMessage::text(text)).await;
            return;
        }
        Err(err) => {
            tracing::error!(%err, user_id = sender, "failed to resolve actor on /connect");
            return;
        }
    };

    let is_admin = actor.role == "admin" || state.auth.is_admin(sender);
    let configured = match state.channels.list_enabled_channels().await {
        Ok(list) => list,
        Err(err) => {
            tracing::error!(%err, "failed to load registered channels");
            return;
        }
    };

    if configured.is_empty() {
        let text = if is_admin {
            format!(
                "Authorized as admin, but no channels are registered yet.\nUse /addchannel <chat_id> <{}> (or forward a post with \"/addchannel music\").",
                db::VALID_PURPOSES.join("|")
            )
        } else {
            "You are authorized, but no channels are registered yet.".to_owned()
        };
        let _ = msg.reply(InputMessage::text(text)).await;
        return;
    }

    let now_unix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    let expire_date = i32::try_from(now_unix + INVITE_TTL_SECONDS).unwrap_or(i32::MAX);

    let mut invites = Vec::new();
    for ch in &configured {
        match is_user_already_in_channel(&state.client, ch.chat_id, sender).await {
            Ok(true) => continue,
            Ok(false) => {}
            Err(err) => {
                tracing::warn!(chat_id = ch.chat_id, user_id = sender, %err, "membership check failed; issuing invite link");
            }
        }

        let title = format!("mb_{sender}_{}", ch.purpose);
        let exported = match state
            .client
            .export_invite_link(
                PeerRef::from(ch.chat_id),
                Some(expire_date),
                None,
                true,
                Some(title),
            )
            .await
        {
            Ok(inv) => inv,
            Err(err) => {
                tracing::error!(chat_id = ch.chat_id, %err, "failed to create join-request invite link");
                let _ = msg
                    .reply(InputMessage::text(format!(
                        "Failed to create invite link for {} ({}): {err}",
                        ch.title, ch.chat_id
                    )))
                    .await;
                return;
            }
        };
        let invite_link = match exported {
            tl::enums::ExportedChatInvite::ChatInviteExported(inv) => inv.link,
            tl::enums::ExportedChatInvite::ChatInvitePublicJoinRequests => {
                tracing::warn!(
                    chat_id = ch.chat_id,
                    "unexpected ChatInvitePublicJoinRequests"
                );
                continue;
            }
        };
        invites.push(GeneratedInvite {
            chat_id: ch.chat_id,
            purpose: ch.purpose.clone(),
            title: if ch.title.is_empty() {
                ch.purpose.clone()
            } else {
                ch.title.clone()
            },
            invite_link,
        });
    }

    let channels_json: Vec<serde_json::Value> = configured
        .iter()
        .map(|c| {
            serde_json::json!({
                "id": c.chat_id,
                "purpose": c.purpose,
                "title": c.title,
            })
        })
        .collect();
    let manifest_json = serde_json::json!({ "channels": channels_json }).to_string();

    if invites.is_empty() {
        let text = format!(
            "All {} channel(s) are already joined.\nMULTIBOX_CONFIG:{manifest_json}",
            configured.len()
        );
        let _ = msg.reply(InputMessage::text(text)).await;
        return;
    }

    let mut lines = vec![
        "Tap each one-time request link below to join your Multibox channels.".to_owned(),
        "Approval is automatic and this message deletes itself once joined (expires in 5m):"
            .to_owned(),
        String::new(),
    ];
    for inv in &invites {
        lines.push(format!(
            "• [{}] {}: {}",
            inv.purpose.to_ascii_uppercase(),
            inv.title,
            inv.invite_link
        ));
    }
    lines.push(String::new());
    lines.push(format!("MULTIBOX_CONFIG:{manifest_json}"));

    let sent = match msg.reply(InputMessage::text(lines.join("\n"))).await {
        Ok(m) => m,
        Err(err) => {
            tracing::warn!(%err, user_id = sender, "failed to send /connect response");
            return;
        }
    };

    let prompt_msg_id = Some(sent.id());
    let command_msg_id = Some(msg.id());
    for inv in &invites {
        if let Err(err) = state
            .channels
            .record_pending_invite(
                sender,
                inv.chat_id,
                &inv.purpose,
                &inv.invite_link,
                prompt_msg_id,
                command_msg_id,
            )
            .await
        {
            tracing::warn!(%err, chat_id = inv.chat_id, "failed to persist pending invite");
        }
    }
}

async fn cleanup_command(state: Arc<BotState>, msg: IncomingMessage) {
    if !msg.is_private() {
        return;
    }
    let Some(sender) = msg.sender_user_id() else {
        return;
    };
    let username = sender_username(&msg).await;
    let Ok(Some(_)) = state.auth.resolve_actor(sender, username.as_deref()).await else {
        return;
    };

    let Ok(rows) = state.channels.list_user_invites(sender).await else {
        return;
    };
    let mut deleted_msg_ids = std::collections::HashSet::new();
    let mut prompts_removed = 0usize;

    for row in rows {
        if let Some(prompt_id) = row.prompt_msg_id
            && deleted_msg_ids.insert(prompt_id)
        {
            safe_delete_dm_messages(&state.client, &[prompt_id]).await;
            prompts_removed += 1;
        }
        if row.status == "pending" {
            let _ = state
                .client
                .revoke_invite_link(PeerRef::from(row.chat_id), &row.invite_link)
                .await;
            let _ = state.channels.update_invite_status(row.id, "revoked").await;
        }
    }

    let _ = msg
        .reply(InputMessage::text(format!(
            "Cleaned {prompts_removed} invite prompt(s) and revoked any pending links."
        )))
        .await;
}

async fn whoami_command(state: Arc<BotState>, msg: IncomingMessage) {
    if !msg.is_private() {
        return;
    }
    let Some(sender) = msg.sender_user_id() else {
        return;
    };
    let username = sender_username(&msg).await;
    let actor = state
        .auth
        .resolve_actor(sender, username.as_deref())
        .await
        .ok()
        .flatten();
    let uname = username
        .as_deref()
        .map(|u| format!("@{u}"))
        .unwrap_or_else(|| "none".to_owned());
    let role = actor
        .map(|u| u.role)
        .unwrap_or_else(|| "unauthorized".to_owned());
    let _ = msg
        .reply(InputMessage::text(format!(
            "ID: {sender}\nUsername: {uname}\nRole: {role}"
        )))
        .await;
}

async fn addchannel_command(state: Arc<BotState>, msg: IncomingMessage) {
    if !msg.is_private() {
        return;
    }
    let Some(sender) = msg.sender_user_id() else {
        return;
    };
    if !state.auth.is_admin(sender) {
        return;
    }

    let text = msg.text().unwrap_or_default().trim();
    let args: Vec<&str> = text.split_whitespace().skip(1).collect();

    let mut forwarded = extract_forwarded_channel(&msg);
    if forwarded.is_none()
        && let Ok(Some(reply)) = msg.get_reply_with(&state.client).await
    {
        forwarded = extract_forwarded_channel(&reply);
    }

    let (target_chat_id, raw_purpose, fallback_title) = if let Some((fwd_id, fwd_title)) = forwarded
        && let Some(first) = args.first()
        && db::normalize_purpose(first).is_some()
    {
        (Some(fwd_id), Some(*first), fwd_title.unwrap_or_default())
    } else {
        let chat_id = args.first().and_then(|s| s.parse::<i64>().ok());
        let purpose = args.get(1).copied();
        let title = if args.len() > 2 {
            args[2..].join(" ")
        } else {
            String::new()
        };
        (chat_id, purpose, title)
    };

    let Some(purpose) = raw_purpose.and_then(db::normalize_purpose) else {
        let _ = msg
            .reply(InputMessage::html(parse_dynamic_html(&format!(
                "<b>Usage:</b><br/><code>/addchannel &lt;chat_id&gt; &lt;purpose&gt; [title]</code><br/>Or forward any post from your channel with caption <code>/addchannel &lt;purpose&gt;</code>.<br/><br/><b>Purposes:</b> <code>{}</code>",
                db::VALID_PURPOSES.join(", ")
            ))))
            .await;
        return;
    };

    let Some(chat_id) = target_chat_id.filter(|&id| id < 0) else {
        let _ = msg
            .reply(InputMessage::text(
                "Channel chat_id must be a negative Telegram channel ID (e.g. -1001234567890).",
            ))
            .await;
        return;
    };

    let live_title = match verify_channel_admin_invite_rights(&state.client, chat_id).await {
        Ok(title) => title,
        Err(reason) => {
            let _ = msg.reply(InputMessage::text(reason)).await;
            return;
        }
    };

    let title = if !live_title.is_empty() {
        live_title
    } else if !fallback_title.trim().is_empty() {
        fallback_title.trim().to_owned()
    } else {
        format!("Channel {chat_id}")
    };

    match state
        .channels
        .register_channel(chat_id, purpose, &title)
        .await
    {
        Ok(channel) => {
            if purpose == "music" {
                state
                    .worker_pool
                    .warm_channel_peer(&PeerRef::from(channel.chat_id))
                    .await;
            }
            notify_users_channels_updated(&state).await;
            let _ = msg
                .reply(InputMessage::html(parse_dynamic_html(&format!(
                    "✓ Registered <code>[{}]</code> <b>{}</b> (<code>{}</code>).",
                    escape(&channel.purpose),
                    escape(&channel.title),
                    channel.chat_id
                ))))
                .await;
        }
        Err(err) => {
            tracing::error!(%err, chat_id, "failed to save registered channel");
            let _ = msg
                .reply(InputMessage::text(format!("Failed to save channel: {err}")))
                .await;
        }
    }
}

async fn removechannel_command(state: Arc<BotState>, msg: IncomingMessage) {
    if !msg.is_private() {
        return;
    }
    let Some(sender) = msg.sender_user_id() else {
        return;
    };
    if !state.auth.is_admin(sender) {
        return;
    }

    let text = msg.text().unwrap_or_default();
    let Some(chat_id) = text
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<i64>().ok())
    else {
        let _ = msg
            .reply(InputMessage::text("Usage: /removechannel <chat_id>"))
            .await;
        return;
    };

    match state.channels.remove_channel(chat_id).await {
        Ok(Some(removed)) => {
            notify_users_channels_updated(&state).await;
            let _ = msg
                .reply(InputMessage::html(parse_dynamic_html(&format!(
                    "✓ Removed <b>{}</b> (<code>{}</code>).",
                    escape(&removed.title),
                    removed.chat_id
                ))))
                .await;
        }
        Ok(None) => {
            let _ = msg
                .reply(InputMessage::text("Channel is not registered."))
                .await;
        }
        Err(err) => {
            tracing::error!(%err, chat_id, "failed to remove channel");
        }
    }
}

async fn channels_command(state: Arc<BotState>, msg: IncomingMessage) {
    if !msg.is_private() {
        return;
    }
    let Some(sender) = msg.sender_user_id() else {
        return;
    };
    if !state.auth.is_admin(sender) {
        return;
    }

    match state.channels.list_enabled_channels().await {
        Ok(list) if list.is_empty() => {
            let _ = msg
                .reply(InputMessage::text("No channels configured."))
                .await;
        }
        Ok(list) => {
            let lines = list
                .into_iter()
                .map(|c| {
                    let title = if c.title.is_empty() {
                        "Untitled".to_owned()
                    } else {
                        c.title
                    };
                    format!(
                        "• [<code>{}</code>] <b>{}</b> (<code>{}</code>)",
                        escape(&c.purpose),
                        escape(&title),
                        c.chat_id
                    )
                })
                .collect::<Vec<_>>();
            let _ = msg
                .reply(InputMessage::html(parse_dynamic_html(&format!(
                    "📡 <b>Registered Channels</b><br/><br/><blockquote>{}</blockquote>",
                    lines.join("<br/>")
                ))))
                .await;
        }
        Err(err) => {
            tracing::error!(%err, "failed to list channels");
        }
    }
}

pub async fn handle_join_request(state: Arc<BotState>, req: JoinRequestUpdate) {
    let chat_id = super::marked_peer_id(&req.peer);
    let invite_link = match &req.invite {
        tl::enums::ExportedChatInvite::ChatInviteExported(inv) => Some(inv.link.as_str()),
        tl::enums::ExportedChatInvite::ChatInvitePublicJoinRequests => None,
    };

    let actor = state
        .auth
        .resolve_actor(req.user_id, None)
        .await
        .ok()
        .flatten();
    let pending = match invite_link {
        Some(link) => state
            .channels
            .find_pending_invite_by_link(link)
            .await
            .ok()
            .flatten(),
        None => None,
    };

    let matches_authorized = actor.is_some()
        && pending.as_ref().is_some_and(|p| {
            p.status == "pending" && p.chat_id == chat_id && p.user_tg_id == req.user_id
        });

    if !matches_authorized {
        let _ = state
            .client
            .join_request(PeerRef::Peer(req.peer.clone()), req.user_id, false)
            .await;
        if let Some(link) = invite_link {
            let _ = state
                .client
                .revoke_invite_link(PeerRef::Peer(req.peer.clone()), link)
                .await;
        }
        if let Some(p) = pending
            && p.status == "pending"
        {
            let _ = state.channels.update_invite_status(p.id, "declined").await;
        }
        return;
    }

    let Some(p) = pending else {
        return;
    };

    if let Err(err) = state
        .client
        .join_request(PeerRef::Peer(req.peer.clone()), req.user_id, true)
        .await
    {
        tracing::warn!(%err, chat_id, user_id = req.user_id, "failed to approve chat join request");
        return;
    }

    let _ = state
        .client
        .revoke_invite_link(PeerRef::Peer(req.peer), &p.invite_link)
        .await;
    let _ = state.channels.update_invite_status(p.id, "approved").await;

    if let Some(prompt_id) = p.prompt_msg_id
        && let Ok(remaining) = state
            .channels
            .count_pending_in_prompt(req.user_id, prompt_id)
            .await
        && remaining == 0
    {
        let mut to_delete = vec![prompt_id];
        if let Some(cmd_id) = p.command_msg_id {
            to_delete.push(cmd_id);
        }
        safe_delete_dm_messages(&state.client, &to_delete).await;
    }
}

pub fn register(dp: &mut Dispatcher, state: Arc<BotState>) {
    let connect_state = Arc::clone(&state);
    dp.on_message(filters::command("connect"), move |msg| {
        connect_command(Arc::clone(&connect_state), msg)
    });

    let cleanup_state = Arc::clone(&state);
    dp.on_message(filters::command("cleanup"), move |msg| {
        cleanup_command(Arc::clone(&cleanup_state), msg)
    });

    let whoami_state = Arc::clone(&state);
    dp.on_message(filters::command("whoami"), move |msg| {
        whoami_command(Arc::clone(&whoami_state), msg)
    });

    let add_state = Arc::clone(&state);
    dp.on_message(filters::command("addchannel"), move |msg| {
        addchannel_command(Arc::clone(&add_state), msg)
    });

    let rm_state = Arc::clone(&state);
    dp.on_message(filters::command("removechannel"), move |msg| {
        removechannel_command(Arc::clone(&rm_state), msg)
    });

    let list_state = Arc::clone(&state);
    dp.on_message(filters::command("channels"), move |msg| {
        channels_command(Arc::clone(&list_state), msg)
    });
}
