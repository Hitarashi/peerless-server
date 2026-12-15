use std::sync::{Arc, RwLock};

use diesel::prelude::*;
use diesel_async::RunQueryDsl;
use peerless_core::{BotSettings, RippingMode, default_settings};
use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::{DbError, DbPool, models::SettingsRow, schema::settings};

pub struct SettingsStore {
    pool: DbPool,
    cached_settings: RwLock<BotSettings>,
    changed_notify: Arc<Notify>,
}

impl SettingsStore {
    pub fn new(pool: DbPool) -> Self {
        Self {
            pool,
            cached_settings: RwLock::new(default_settings()),
            changed_notify: Arc::new(Notify::new()),
        }
    }

    pub fn changed_notify(&self) -> Arc<Notify> {
        Arc::clone(&self.changed_notify)
    }

    pub async fn init(&self) -> Result<(), DbError> {
        self.reload().await
    }

    pub async fn reload(&self) -> Result<(), DbError> {
        let result = self.load().await?;
        *self
            .cached_settings
            .write()
            .expect("settings lock poisoned") = result;
        Ok(())
    }

    async fn load(&self) -> Result<BotSettings, DbError> {
        let mut connection = self.pool.connection().await?;
        let row = settings::table
            .filter(settings::id.eq(1_i16))
            .select(SettingsRow::as_select())
            .first::<SettingsRow>(&mut *connection)
            .await?;
        Ok(from_row(row))
    }

    pub fn get_settings(&self) -> BotSettings {
        self.cached_settings
            .read()
            .expect("settings lock poisoned")
            .clone()
    }

    pub async fn set_setting(&self, key: &str, value: Value) -> BotSettings {
        let mut next = self.get_settings();
        let canonical = canonical_key(key);
        let applied = match canonical {
            Some(k) => {
                next.extra.remove(key);
                next.extra.remove(k);
                apply_value(&mut next, k, &value)
            }
            None => {
                next.extra.insert(key.to_owned(), value);
                true
            }
        };
        if !applied {
            return self.get_settings();
        }
        if let Err(error) = self.persist(&next).await {
            tracing::error!(%error, setting = key, "failed to persist setting");
            return self.get_settings();
        }
        *self
            .cached_settings
            .write()
            .expect("settings lock poisoned") = next.clone();
        self.changed_notify.notify_waiters();
        next
    }

    async fn persist(&self, value: &BotSettings) -> Result<(), DbError> {
        let mut connection = self.pool.connection().await?;
        let data_json = serde_json::to_value(value).map_err(|e| DbError::Row(e.to_string()))?;
        diesel::update(settings::table.filter(settings::id.eq(1_i16)))
            .set((
                settings::data.eq(data_json),
                settings::updated_at.eq(diesel::dsl::now),
            ))
            .execute(&mut *connection)
            .await?;
        Ok(())
    }

    pub async fn cycle_ripping_mode(&self) -> RippingMode {
        let next = self.get_settings().cycled_mode();
        self.set_setting("ripping_mode", json!(next.as_str()))
            .await
            .ripping_mode
    }

    pub async fn toggle_apple(&self) -> bool {
        self.toggle("apple_rip_enabled").await
    }
    pub async fn toggle_album(&self) -> bool {
        self.toggle("album_rip_enabled").await
    }
    pub async fn toggle_playlist(&self) -> bool {
        self.toggle("playlist_rip_enabled").await
    }
    pub async fn toggle_artist(&self) -> bool {
        self.toggle("artist_rip_enabled").await
    }
    pub async fn toggle_txt(&self) -> bool {
        self.toggle("txt_rip_enabled").await
    }
    pub async fn toggle_multi_link_rip(&self) -> bool {
        self.toggle("multi_link_rip_enabled").await
    }
    pub async fn toggle_scheduler(&self) -> bool {
        self.toggle("scheduler_enabled").await
    }
    async fn toggle(&self, key: &str) -> bool {
        let current = self.get_settings();
        let value = match key {
            "apple_rip_enabled" => !current.apple_rip_enabled,
            "album_rip_enabled" => !current.album_rip_enabled,
            "playlist_rip_enabled" => !current.playlist_rip_enabled,
            "artist_rip_enabled" => !current.artist_rip_enabled,
            "txt_rip_enabled" => !current.txt_rip_enabled,
            "scheduler_enabled" => !current.scheduler_enabled,
            _ => !current.multi_link_rip_enabled,
        };
        let settings = self.set_setting(key, json!(value)).await;
        match key {
            "apple_rip_enabled" => settings.apple_rip_enabled,
            "album_rip_enabled" => settings.album_rip_enabled,
            "playlist_rip_enabled" => settings.playlist_rip_enabled,
            "artist_rip_enabled" => settings.artist_rip_enabled,
            "txt_rip_enabled" => settings.txt_rip_enabled,
            "scheduler_enabled" => settings.scheduler_enabled,
            _ => settings.multi_link_rip_enabled,
        }
    }
}

fn from_row(row: SettingsRow) -> BotSettings {
    let mut settings: BotSettings = serde_json::from_value(row.data).unwrap_or_else(|error| {
        tracing::warn!(%error, "failed to decode stored settings; using defaults");
        default_settings()
    });
    settings.extra.remove("lyricsporn_api_url");
    settings
}

fn canonical_key(key: &str) -> Option<&'static str> {
    match key {
        "ripping_mode" | "rippingMode" => Some("ripping_mode"),
        "apple_rip_enabled" | "appleRipEnabled" | "apple" => Some("apple_rip_enabled"),
        "album_rip_enabled" | "albumRipEnabled" => Some("album_rip_enabled"),
        "playlist_rip_enabled" | "playlistRipEnabled" => Some("playlist_rip_enabled"),
        "artist_rip_enabled" | "artistRipEnabled" => Some("artist_rip_enabled"),
        "txt_rip_enabled" | "txtRipEnabled" => Some("txt_rip_enabled"),
        "multi_link_rip_enabled" | "multiLinkRipEnabled" => Some("multi_link_rip_enabled"),
        "default_storefront" | "defaultStorefront" | "storefront" => Some("default_storefront"),
        "scheduler_enabled" | "schedulerEnabled" | "scheduler" => Some("scheduler_enabled"),
        "scheduler_album_limit" | "schedulerAlbumLimit" | "scheduler_limit" => {
            Some("scheduler_album_limit")
        }
        _ => None,
    }
}

fn apply_value(settings: &mut BotSettings, key: &str, value: &Value) -> bool {
    match key {
        "ripping_mode" => value
            .as_str()
            .and_then(RippingMode::parse)
            .map(|mode| settings.ripping_mode = mode)
            .is_some(),
        "apple_rip_enabled" => value
            .as_bool()
            .map(|v| settings.apple_rip_enabled = v)
            .is_some(),
        "album_rip_enabled" => value
            .as_bool()
            .map(|v| settings.album_rip_enabled = v)
            .is_some(),
        "playlist_rip_enabled" => value
            .as_bool()
            .map(|v| settings.playlist_rip_enabled = v)
            .is_some(),
        "artist_rip_enabled" => value
            .as_bool()
            .map(|v| settings.artist_rip_enabled = v)
            .is_some(),
        "txt_rip_enabled" => value
            .as_bool()
            .map(|v| settings.txt_rip_enabled = v)
            .is_some(),
        "multi_link_rip_enabled" => value
            .as_bool()
            .map(|v| settings.multi_link_rip_enabled = v)
            .is_some(),
        "default_storefront" => {
            if let Some(s) = value.as_str() {
                let trimmed = s.trim().to_ascii_lowercase();
                if trimmed.len() == 2 && trimmed.chars().all(|c| c.is_ascii_alphabetic()) {
                    settings.default_storefront = trimmed;
                    true
                } else {
                    false
                }
            } else {
                false
            }
        }
        "scheduler_enabled" => value
            .as_bool()
            .map(|v| settings.scheduler_enabled = v)
            .is_some(),
        "scheduler_album_limit" => {
            if let Some(limit) = value
                .as_u64()
                .and_then(|v| u32::try_from(v).ok())
                .filter(|&v| v > 0)
            {
                settings.scheduler_album_limit = limit;
                true
            } else {
                false
            }
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn test_apply_value_storefront_settings() {
        let mut settings = default_settings();

        assert_eq!(canonical_key("storefront"), Some("default_storefront"));
        assert_eq!(
            canonical_key("default_storefront"),
            Some("default_storefront")
        );

        assert!(apply_value(
            &mut settings,
            "default_storefront",
            &json!("us")
        ));
        assert_eq!(settings.default_storefront, "us");

        assert!(apply_value(
            &mut settings,
            "default_storefront",
            &json!("  GB  ")
        ));
        assert_eq!(settings.default_storefront, "gb");

        assert!(!apply_value(
            &mut settings,
            "default_storefront",
            &json!("invalid")
        ));
        assert!(!apply_value(
            &mut settings,
            "default_storefront",
            &json!("12")
        ));
        assert_eq!(settings.default_storefront, "gb");
    }

    #[test]
    fn test_apply_value_scheduler_limit() {
        let mut settings = default_settings();
        assert_eq!(settings.scheduler_album_limit, 700);
        assert_eq!(
            canonical_key("scheduler_limit"),
            Some("scheduler_album_limit")
        );

        assert!(apply_value(
            &mut settings,
            "scheduler_album_limit",
            &json!(1200)
        ));
        assert_eq!(settings.scheduler_album_limit, 1200);

        assert!(!apply_value(
            &mut settings,
            "scheduler_album_limit",
            &json!(0)
        ));
        assert!(!apply_value(
            &mut settings,
            "scheduler_album_limit",
            &json!(-5)
        ));
        assert_eq!(settings.scheduler_album_limit, 1200);
    }
}
