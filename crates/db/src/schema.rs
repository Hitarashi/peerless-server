diesel::table! {
    users (id) {
        id -> Integer,
        telegram_id -> Nullable<BigInt>,
        username -> Nullable<Text>,
        name -> Nullable<Text>,
        role -> Varchar,
        active -> Bool,
        added_by_tg_id -> Nullable<BigInt>,
        created_at -> Timestamptz,
    }
}

diesel::table! {
    tracks (id) {
        id -> Integer,
        track_id -> Text,
        codec -> Varchar,
        message_id -> Integer,
        file_id -> Text,
        file_unique_id -> Text,
        created_at -> Timestamptz,
        updated_at -> Timestamptz,
    }
}

diesel::table! {
    settings (id) {
        id -> SmallInt,
        data -> Jsonb,
        updated_at -> Timestamptz,
    }
}

diesel::table! {
    albums (id) {
        id -> Integer,
        album_id -> Text,
        codec -> Varchar,
        part_index -> Integer,
        total_parts -> Integer,
        message_id -> Integer,
        file_id -> Text,
        file_unique_id -> Text,
        file_size -> BigInt,
        generation_hash -> Varchar,
        created_at -> Timestamptz,
    }
}

diesel::table! {
    tg_worker_sessions (bot_token_hash) {
        bot_token_hash -> Varchar,
        session_data -> Text,
        created_at -> Timestamptz,
        updated_at -> Timestamptz,
    }
}

diesel::table! {
    channels (id) {
        id -> Integer,
        chat_id -> BigInt,
        purpose -> Varchar,
        title -> Text,
        enabled -> Bool,
        created_at -> Timestamptz,
    }
}

diesel::table! {
    pending_invites (id) {
        id -> Integer,
        user_tg_id -> BigInt,
        chat_id -> BigInt,
        purpose -> Varchar,
        invite_link -> Text,
        prompt_msg_id -> Nullable<Integer>,
        command_msg_id -> Nullable<Integer>,
        status -> Varchar,
        created_at -> Timestamptz,
    }
}

diesel::table! {
    artists (apple_id) {
        apple_id -> Text,
        name -> Nullable<Text>,
        last_run_at -> Nullable<Timestamptz>,
        created_at -> Timestamptz,
        updated_at -> Timestamptz,
    }
}

diesel::table! {
    scheduler_state (id) {
        id -> SmallInt,
        last_run_at -> Nullable<Timestamptz>,
        last_status -> Varchar,
        last_artists_count -> Integer,
        last_albums_count -> Integer,
        updated_at -> Timestamptz,
    }
}

diesel::allow_tables_to_appear_in_same_query!(
    users,
    tracks,
    settings,
    albums,
    tg_worker_sessions,
    channels,
    pending_invites,
    artists,
    scheduler_state,
);
