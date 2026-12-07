use std::{
    collections::HashSet,
    sync::{Arc, RwLock},
};

use chrono::{DateTime, Utc};
use diesel::prelude::*;
use diesel_async::RunQueryDsl;

use crate::{DbError, DbPool, User, models::NewUser, schema::users};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthedPeer {
    pub telegram_id: i64,
    pub name: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UserTarget {
    Id(i64),
    Username(String),
}

pub fn normalize_username(raw: &str) -> Option<String> {
    let cleaned = raw.trim().trim_start_matches('@').to_ascii_lowercase();
    if cleaned.len() >= 3
        && cleaned.len() <= 32
        && cleaned
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        Some(cleaned)
    } else {
        None
    }
}

pub fn parse_user_target(raw: &str) -> Option<UserTarget> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(id) = trimmed.parse::<i64>()
        && id != 0
    {
        return Some(UserTarget::Id(id));
    }
    if trimmed.starts_with('@')
        || trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return normalize_username(trimmed).map(UserTarget::Username);
    }
    None
}

#[derive(Clone)]
pub struct Auth {
    pool: DbPool,
    admin_id: i64,
    admin_ids: Arc<RwLock<HashSet<i64>>>,
}

impl Auth {
    pub fn new(pool: DbPool, admin_id: i64) -> Self {
        let mut set = HashSet::new();
        if admin_id > 0 {
            set.insert(admin_id);
        }
        Self {
            pool,
            admin_id,
            admin_ids: Arc::new(RwLock::new(set)),
        }
    }

    pub fn root_admin_id(&self) -> i64 {
        self.admin_id
    }

    pub fn is_admin(&self, user_id: i64) -> bool {
        if user_id == self.admin_id && self.admin_id > 0 {
            return true;
        }
        self.admin_ids
            .read()
            .expect("admin set lock poisoned")
            .contains(&user_id)
    }

    pub async fn sync_admins(&self) -> Result<(), DbError> {
        let mut connection = self.pool.connection().await?;
        let db_admins = users::table
            .filter(users::role.eq("admin"))
            .filter(users::active.eq(true))
            .filter(users::telegram_id.is_not_null())
            .select(users::telegram_id)
            .load::<Option<i64>>(&mut *connection)
            .await?;
        let mut set = self.admin_ids.write().expect("admin set lock poisoned");
        set.clear();
        if self.admin_id > 0 {
            set.insert(self.admin_id);
        }
        for id in db_admins.into_iter().flatten() {
            set.insert(id);
        }
        Ok(())
    }

    pub async fn resolve_actor(
        &self,
        tg_id: i64,
        raw_username: Option<&str>,
    ) -> Result<Option<User>, DbError> {
        let username = raw_username.and_then(normalize_username);
        if tg_id == self.admin_id && self.admin_id > 0 {
            return Ok(Some(User {
                id: 0,
                telegram_id: Some(tg_id),
                username,
                name: None,
                role: "admin".to_owned(),
                active: true,
                added_by_tg_id: Some(tg_id),
                created_at: Utc::now(),
            }));
        }

        let mut connection = self.pool.connection().await?;
        if let Some(mut row) = users::table
            .filter(users::telegram_id.eq(tg_id))
            .select(User::as_select())
            .first::<User>(&mut *connection)
            .await
            .optional()?
        {
            if let Some(ref uname) = username
                && row.username.as_deref() != Some(uname.as_str())
            {
                diesel::update(users::table.filter(users::id.eq(row.id)))
                    .set(users::username.eq(uname))
                    .execute(&mut *connection)
                    .await?;
                row.username = Some(uname.clone());
            }
            return Ok(row.active.then_some(row));
        }

        if let Some(ref uname) = username
            && let Some(mut by_username) = users::table
                .filter(users::username.eq(uname))
                .select(User::as_select())
                .first::<User>(&mut *connection)
                .await
                .optional()?
            && by_username.active
            && (by_username.telegram_id.is_none() || by_username.telegram_id == Some(tg_id))
        {
            diesel::update(users::table.filter(users::id.eq(by_username.id)))
                .set(users::telegram_id.eq(Some(tg_id)))
                .execute(&mut *connection)
                .await?;
            by_username.telegram_id = Some(tg_id);
            drop(connection);
            let _ = self.sync_admins().await;
            return Ok(Some(by_username));
        }

        Ok(None)
    }

    pub async fn is_authorized(&self, user_id: i64, chat_id: Option<i64>) -> Result<bool, DbError> {
        if self.is_admin(user_id) {
            return Ok(true);
        }
        let ids: Vec<Option<i64>> = chat_id
            .filter(|id| *id != user_id)
            .map_or_else(|| vec![Some(user_id)], |cid| vec![Some(user_id), Some(cid)]);
        let mut connection = self.pool.connection().await?;
        let found = users::table
            .filter(users::telegram_id.eq_any(ids))
            .filter(users::active.eq(true))
            .select(users::id)
            .first::<i32>(&mut *connection)
            .await
            .optional()?;
        Ok(found.is_some())
    }

    pub async fn authorize(&self, telegram_id: i64, name: Option<&str>) -> Result<bool, DbError> {
        self.allow_target(UserTarget::Id(telegram_id), name, "user", self.admin_id)
            .await
    }

    pub async fn allow_target(
        &self,
        target: UserTarget,
        name: Option<&str>,
        role: &str,
        added_by_tg_id: i64,
    ) -> Result<bool, DbError> {
        let normalized_role = if role == "admin" { "admin" } else { "user" };
        let mut connection = self.pool.connection().await?;
        let inserted = match target {
            UserTarget::Id(tg_id) => {
                let existing = users::table
                    .filter(users::telegram_id.eq(tg_id))
                    .select(User::as_select())
                    .first::<User>(&mut *connection)
                    .await
                    .optional()?;
                if let Some(row) = existing {
                    let was_inactive = !row.active;
                    diesel::update(users::table.filter(users::id.eq(row.id)))
                        .set((
                            users::active.eq(true),
                            users::role.eq(normalized_role),
                            users::name.eq(name.or(row.name.as_deref())),
                            users::added_by_tg_id.eq(Some(added_by_tg_id)),
                        ))
                        .execute(&mut *connection)
                        .await?;
                    was_inactive
                } else {
                    diesel::insert_into(users::table)
                        .values(NewUser {
                            telegram_id: Some(tg_id),
                            username: None,
                            name,
                            role: normalized_role,
                            active: true,
                            added_by_tg_id: Some(added_by_tg_id),
                        })
                        .execute(&mut *connection)
                        .await?;
                    true
                }
            }
            UserTarget::Username(ref uname) => {
                let existing = users::table
                    .filter(users::username.eq(uname))
                    .select(User::as_select())
                    .first::<User>(&mut *connection)
                    .await
                    .optional()?;
                if let Some(row) = existing {
                    let was_inactive = !row.active;
                    diesel::update(users::table.filter(users::id.eq(row.id)))
                        .set((
                            users::active.eq(true),
                            users::role.eq(normalized_role),
                            users::name.eq(name.or(row.name.as_deref())),
                            users::added_by_tg_id.eq(Some(added_by_tg_id)),
                        ))
                        .execute(&mut *connection)
                        .await?;
                    was_inactive
                } else {
                    diesel::insert_into(users::table)
                        .values(NewUser {
                            telegram_id: None,
                            username: Some(uname.as_str()),
                            name,
                            role: normalized_role,
                            active: true,
                            added_by_tg_id: Some(added_by_tg_id),
                        })
                        .execute(&mut *connection)
                        .await?;
                    true
                }
            }
        };
        drop(connection);
        self.sync_admins().await?;
        Ok(inserted)
    }

    pub async fn revoke(&self, telegram_id: i64) -> Result<bool, DbError> {
        self.revoke_target(UserTarget::Id(telegram_id)).await
    }

    pub async fn revoke_target(&self, target: UserTarget) -> Result<bool, DbError> {
        if let UserTarget::Id(id) = target
            && id == self.admin_id
        {
            return Ok(false);
        }
        let mut connection = self.pool.connection().await?;
        let existing = match target {
            UserTarget::Id(tg_id) => users::table
                .filter(users::telegram_id.eq(tg_id))
                .filter(users::active.eq(true))
                .select(User::as_select())
                .first::<User>(&mut *connection)
                .await
                .optional()?,
            UserTarget::Username(ref uname) => users::table
                .filter(users::username.eq(uname))
                .filter(users::active.eq(true))
                .select(User::as_select())
                .first::<User>(&mut *connection)
                .await
                .optional()?,
        };
        let Some(row) = existing else {
            return Ok(false);
        };
        if row.telegram_id == Some(self.admin_id) {
            return Ok(false);
        }
        let changed = diesel::update(
            users::table
                .filter(users::id.eq(row.id))
                .filter(users::active.eq(true)),
        )
        .set(users::active.eq(false))
        .execute(&mut *connection)
        .await?
            > 0;
        drop(connection);
        self.sync_admins().await?;
        Ok(changed)
    }

    pub async fn list_authorized(&self) -> Result<Vec<AuthedPeer>, DbError> {
        let mut connection = self.pool.connection().await?;
        let rows = users::table
            .filter(users::active.eq(true))
            .filter(users::telegram_id.is_not_null())
            .select(User::as_select())
            .order(users::created_at.asc())
            .load::<User>(&mut *connection)
            .await?;
        Ok(rows
            .into_iter()
            .filter_map(|row| {
                row.telegram_id.map(|telegram_id| AuthedPeer {
                    telegram_id,
                    name: row.name.or(row.username.map(|u| format!("@{u}"))),
                    created_at: row.created_at,
                })
            })
            .collect())
    }

    pub async fn list_active_users(&self) -> Result<Vec<User>, DbError> {
        let mut connection = self.pool.connection().await?;
        users::table
            .filter(users::active.eq(true))
            .select(User::as_select())
            .order(users::id.asc())
            .load::<User>(&mut *connection)
            .await
            .map_err(DbError::from)
    }
}
