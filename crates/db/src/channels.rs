use diesel::prelude::*;
use diesel_async::RunQueryDsl;

use crate::{
    DbError, DbPool,
    models::{Channel, NewChannel, NewPendingInvite, PendingInvite},
    schema::{channels, pending_invites},
};

pub const VALID_PURPOSES: &[&str] = &[
    "music",
    "video",
    "audio",
    "subtitle",
    "movie_video",
    "movie_audio",
    "movie_subtitle",
    "show_video",
    "show_audio",
    "show_subtitle",
    "anime_video",
    "anime_audio",
    "anime_subtitle",
    "movies",
    "readings",
];

pub fn normalize_purpose(raw: &str) -> Option<&'static str> {
    let cleaned = raw.trim().to_ascii_lowercase();
    match cleaned.as_str() {
        "music" => Some("music"),
        "video" | "videos" => Some("video"),
        "audio" | "audios" => Some("audio"),
        "subtitle" | "subtitles" | "sub" | "subs" => Some("subtitle"),
        "movie_video" | "movies_video" => Some("movie_video"),
        "movie_audio" | "movies_audio" => Some("movie_audio"),
        "movie_subtitle" | "movie_subtitles" | "movie_sub" | "movie_subs" | "movies_subtitle" => {
            Some("movie_subtitle")
        }
        "show_video" | "shows_video" => Some("show_video"),
        "show_audio" | "shows_audio" => Some("show_audio"),
        "show_subtitle" | "show_subtitles" | "show_sub" | "show_subs" | "shows_subtitle" => {
            Some("show_subtitle")
        }
        "anime_video" => Some("anime_video"),
        "anime_audio" => Some("anime_audio"),
        "anime_subtitle" | "anime_subtitles" | "anime_sub" | "anime_subs" => Some("anime_subtitle"),
        "movies" | "movie" => Some("movies"),
        "readings" | "reading" | "manga" | "manhwa" | "manhua" | "webtoon" | "novel"
        | "light_novel" => Some("readings"),
        _ => None,
    }
}

#[derive(Clone)]
pub struct ChannelsRepository {
    pool: DbPool,
}

impl ChannelsRepository {
    pub fn new(pool: DbPool) -> Self {
        Self { pool }
    }

    pub async fn register_channel(
        &self,
        chat_id: i64,
        purpose: &str,
        title: &str,
    ) -> Result<Channel, DbError> {
        let mut connection = self.pool.connection().await?;
        let existing = channels::table
            .filter(channels::chat_id.eq(chat_id))
            .select(Channel::as_select())
            .first::<Channel>(&mut *connection)
            .await
            .optional()?;
        if let Some(row) = existing {
            let updated = diesel::update(channels::table.filter(channels::id.eq(row.id)))
                .set((
                    channels::purpose.eq(purpose),
                    channels::title.eq(title),
                    channels::enabled.eq(true),
                ))
                .returning(Channel::as_returning())
                .get_result::<Channel>(&mut *connection)
                .await?;
            Ok(updated)
        } else {
            let inserted = diesel::insert_into(channels::table)
                .values(NewChannel {
                    chat_id,
                    purpose,
                    title,
                    enabled: true,
                })
                .returning(Channel::as_returning())
                .get_result::<Channel>(&mut *connection)
                .await?;
            Ok(inserted)
        }
    }

    pub async fn remove_channel(&self, chat_id: i64) -> Result<Option<Channel>, DbError> {
        let mut connection = self.pool.connection().await?;
        let existing = channels::table
            .filter(channels::chat_id.eq(chat_id))
            .select(Channel::as_select())
            .first::<Channel>(&mut *connection)
            .await
            .optional()?;
        let Some(row) = existing else {
            return Ok(None);
        };
        diesel::delete(channels::table.filter(channels::id.eq(row.id)))
            .execute(&mut *connection)
            .await?;
        Ok(Some(row))
    }

    pub async fn list_enabled_channels(&self) -> Result<Vec<Channel>, DbError> {
        let mut connection = self.pool.connection().await?;
        channels::table
            .filter(channels::enabled.eq(true))
            .select(Channel::as_select())
            .order((channels::purpose.asc(), channels::id.asc()))
            .load::<Channel>(&mut *connection)
            .await
            .map_err(DbError::from)
    }

    pub async fn is_registered_channel(&self, chat_id: i64) -> Result<bool, DbError> {
        let mut connection = self.pool.connection().await?;
        let found = channels::table
            .filter(channels::chat_id.eq(chat_id))
            .filter(channels::enabled.eq(true))
            .select(channels::id)
            .first::<i32>(&mut *connection)
            .await
            .optional()?;
        Ok(found.is_some())
    }

    pub async fn music_channel_id(&self) -> Result<Option<i64>, DbError> {
        let mut connection = self.pool.connection().await?;
        channels::table
            .filter(channels::purpose.eq("music"))
            .filter(channels::enabled.eq(true))
            .select(channels::chat_id)
            .order(channels::id.asc())
            .first::<i64>(&mut *connection)
            .await
            .optional()
            .map_err(DbError::from)
    }

    pub async fn record_pending_invite(
        &self,
        user_tg_id: i64,
        chat_id: i64,
        purpose: &str,
        invite_link: &str,
        prompt_msg_id: Option<i32>,
        command_msg_id: Option<i32>,
    ) -> Result<(), DbError> {
        let mut connection = self.pool.connection().await?;
        let existing = pending_invites::table
            .filter(pending_invites::invite_link.eq(invite_link))
            .select(pending_invites::id)
            .first::<i32>(&mut *connection)
            .await
            .optional()?;
        if let Some(id) = existing {
            diesel::update(pending_invites::table.filter(pending_invites::id.eq(id)))
                .set((
                    pending_invites::user_tg_id.eq(user_tg_id),
                    pending_invites::chat_id.eq(chat_id),
                    pending_invites::purpose.eq(purpose),
                    pending_invites::prompt_msg_id.eq(prompt_msg_id),
                    pending_invites::command_msg_id.eq(command_msg_id),
                    pending_invites::status.eq("pending"),
                ))
                .execute(&mut *connection)
                .await?;
        } else {
            diesel::insert_into(pending_invites::table)
                .values(NewPendingInvite {
                    user_tg_id,
                    chat_id,
                    purpose,
                    invite_link,
                    prompt_msg_id,
                    command_msg_id,
                    status: "pending",
                })
                .execute(&mut *connection)
                .await?;
        }
        Ok(())
    }

    pub async fn find_pending_invite_by_link(
        &self,
        invite_link: &str,
    ) -> Result<Option<PendingInvite>, DbError> {
        let mut connection = self.pool.connection().await?;
        pending_invites::table
            .filter(pending_invites::invite_link.eq(invite_link))
            .select(PendingInvite::as_select())
            .first::<PendingInvite>(&mut *connection)
            .await
            .optional()
            .map_err(DbError::from)
    }

    pub async fn update_invite_status(&self, id: i32, status: &str) -> Result<(), DbError> {
        let mut connection = self.pool.connection().await?;
        diesel::update(pending_invites::table.filter(pending_invites::id.eq(id)))
            .set(pending_invites::status.eq(status))
            .execute(&mut *connection)
            .await?;
        Ok(())
    }

    pub async fn count_pending_in_prompt(
        &self,
        user_tg_id: i64,
        prompt_msg_id: i32,
    ) -> Result<i64, DbError> {
        let mut connection = self.pool.connection().await?;
        pending_invites::table
            .filter(pending_invites::user_tg_id.eq(user_tg_id))
            .filter(pending_invites::prompt_msg_id.eq(prompt_msg_id))
            .filter(pending_invites::status.eq("pending"))
            .count()
            .get_result::<i64>(&mut *connection)
            .await
            .map_err(DbError::from)
    }

    pub async fn list_user_invites(&self, user_tg_id: i64) -> Result<Vec<PendingInvite>, DbError> {
        let mut connection = self.pool.connection().await?;
        pending_invites::table
            .filter(pending_invites::user_tg_id.eq(user_tg_id))
            .select(PendingInvite::as_select())
            .load::<PendingInvite>(&mut *connection)
            .await
            .map_err(DbError::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn purpose_normalization_accepts_canonical_and_aliases() {
        assert_eq!(normalize_purpose("music"), Some("music"));
        assert_eq!(normalize_purpose("videos"), Some("video"));
        assert_eq!(normalize_purpose("subs"), Some("subtitle"));
        assert_eq!(normalize_purpose("movie_subs"), Some("movie_subtitle"));
        assert_eq!(normalize_purpose("manga"), Some("readings"));
        assert_eq!(normalize_purpose("unknown_purpose"), None);
    }
}
