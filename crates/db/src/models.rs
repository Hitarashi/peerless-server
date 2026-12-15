use chrono::{DateTime, Utc};
use diesel::prelude::*;
use music::Codec;

use crate::schema::{
    albums, artists, channels, pending_invites, scheduler_state, settings, tg_worker_sessions,
    tracks, users,
};

#[derive(Debug, Clone, Default, Queryable, Selectable)]
#[diesel(table_name = users)]
pub struct User {
    pub id: i32,
    pub telegram_id: Option<i64>,
    pub username: Option<String>,
    pub name: Option<String>,
    pub role: String,
    pub active: bool,
    pub added_by_tg_id: Option<i64>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Queryable, Selectable, QueryableByName)]
#[diesel(table_name = tracks)]
pub struct Track {
    #[diesel(sql_type = diesel::sql_types::Integer)]
    pub id: i32,
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub track_id: String,
    #[diesel(sql_type = diesel::sql_types::VarChar)]
    pub codec: Codec,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    pub message_id: i32,
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub file_id: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub file_unique_id: String,
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    pub created_at: DateTime<Utc>,
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Queryable, Selectable)]
#[diesel(table_name = settings)]
pub struct SettingsRow {
    pub id: i16,
    pub data: serde_json::Value,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Queryable, Selectable)]
#[diesel(table_name = albums)]
pub struct Album {
    pub id: i32,
    pub album_id: String,
    pub codec: Codec,
    pub part_index: i32,
    pub total_parts: i32,
    pub message_id: i32,
    pub file_id: String,
    pub file_unique_id: String,
    pub file_size: i64,
    pub generation_hash: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Insertable)]
#[diesel(table_name = users)]
pub struct NewUser<'a> {
    pub telegram_id: Option<i64>,
    pub username: Option<&'a str>,
    pub name: Option<&'a str>,
    pub role: &'a str,
    pub active: bool,
    pub added_by_tg_id: Option<i64>,
}

#[derive(Debug, Clone, Insertable)]
#[diesel(table_name = tracks)]
pub struct NewTrack<'a> {
    pub track_id: &'a str,
    pub codec: Codec,
    pub message_id: i32,
    pub file_id: &'a str,
    pub file_unique_id: &'a str,
}

#[derive(Debug, Clone, Insertable)]
#[diesel(table_name = albums)]
pub struct NewAlbum<'a> {
    pub album_id: &'a str,
    pub codec: Codec,
    pub part_index: i32,
    pub total_parts: i32,
    pub message_id: i32,
    pub file_id: &'a str,
    pub file_unique_id: &'a str,
    pub file_size: i64,
    pub generation_hash: &'a str,
}

#[derive(Debug, Clone, Queryable, Selectable)]
#[diesel(table_name = tg_worker_sessions)]
pub struct TgWorkerSession {
    pub bot_token_hash: String,
    pub session_data: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Insertable, AsChangeset)]
#[diesel(table_name = tg_worker_sessions)]
pub struct NewTgWorkerSession<'a> {
    pub bot_token_hash: &'a str,
    pub session_data: &'a str,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Queryable, Selectable)]
#[diesel(table_name = channels)]
pub struct Channel {
    pub id: i32,
    pub chat_id: i64,
    pub purpose: String,
    pub title: String,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Insertable)]
#[diesel(table_name = channels)]
pub struct NewChannel<'a> {
    pub chat_id: i64,
    pub purpose: &'a str,
    pub title: &'a str,
    pub enabled: bool,
}

#[derive(Debug, Clone, Queryable, Selectable)]
#[diesel(table_name = pending_invites)]
pub struct PendingInvite {
    pub id: i32,
    pub user_tg_id: i64,
    pub chat_id: i64,
    pub purpose: String,
    pub invite_link: String,
    pub prompt_msg_id: Option<i32>,
    pub command_msg_id: Option<i32>,
    pub status: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Insertable)]
#[diesel(table_name = pending_invites)]
pub struct NewPendingInvite<'a> {
    pub user_tg_id: i64,
    pub chat_id: i64,
    pub purpose: &'a str,
    pub invite_link: &'a str,
    pub prompt_msg_id: Option<i32>,
    pub command_msg_id: Option<i32>,
    pub status: &'a str,
}

#[derive(Debug, Clone, Queryable, Selectable)]
#[diesel(table_name = artists)]
pub struct Artist {
    pub apple_id: String,
    pub name: Option<String>,
    pub last_run_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Insertable)]
#[diesel(table_name = artists)]
pub struct NewArtist<'a> {
    pub apple_id: &'a str,
    pub name: Option<&'a str>,
    pub last_run_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Queryable, Selectable)]
#[diesel(table_name = scheduler_state)]
pub struct SchedulerState {
    pub id: i16,
    pub last_run_at: Option<DateTime<Utc>>,
    pub last_status: String,
    pub last_artists_count: i32,
    pub last_albums_count: i32,
    pub updated_at: DateTime<Utc>,
}
