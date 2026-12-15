use chrono::{DateTime, Duration, Months, Utc};
use diesel::prelude::*;
use diesel_async::RunQueryDsl;

use crate::{
    DbError, DbPool,
    models::{Artist, NewArtist, SchedulerState},
    schema::{artists, scheduler_state},
};

pub const ARTIST_COOLDOWN_MONTHS: u32 = 6;

diesel::define_sql_function!(fn random() -> diesel::sql_types::Double);

pub fn cooldown_cutoff(now: DateTime<Utc>) -> DateTime<Utc> {
    now.checked_sub_months(Months::new(ARTIST_COOLDOWN_MONTHS))
        .unwrap_or_else(|| now - Duration::days(180))
}

pub fn is_artist_eligible(last_run_at: Option<DateTime<Utc>>, now: DateTime<Utc>) -> bool {
    match last_run_at {
        None => true,
        Some(ts) => ts <= cooldown_cutoff(now),
    }
}

#[derive(Clone)]
pub struct ArtistsRepository {
    pool: DbPool,
}

impl ArtistsRepository {
    pub fn new(pool: DbPool) -> Self {
        Self { pool }
    }

    pub async fn upsert_discovered(
        &self,
        discovered: &[(String, Option<String>)],
    ) -> Result<usize, DbError> {
        let now = Utc::now();
        let rows: Vec<NewArtist<'_>> = discovered
            .iter()
            .filter(|(id, _)| !id.trim().is_empty())
            .map(|(id, name)| NewArtist {
                apple_id: id.as_str(),
                name: name.as_deref().filter(|n| !n.trim().is_empty()),
                last_run_at: None,
                updated_at: now,
            })
            .collect();
        if rows.is_empty() {
            return Ok(0);
        }

        let mut connection = self.pool.connection().await?;
        let inserted = diesel::insert_into(artists::table)
            .values(&rows)
            .on_conflict(artists::apple_id)
            .do_nothing()
            .execute(&mut *connection)
            .await?;
        Ok(inserted)
    }

    pub async fn find_by_id(&self, apple_id: &str) -> Result<Option<Artist>, DbError> {
        let mut connection = self.pool.connection().await?;
        Ok(artists::table
            .filter(artists::apple_id.eq(apple_id))
            .select(Artist::as_select())
            .first::<Artist>(&mut *connection)
            .await
            .optional()?)
    }

    pub async fn is_eligible(&self, apple_id: &str, now: DateTime<Utc>) -> Result<bool, DbError> {
        let existing = self.find_by_id(apple_id).await?;
        Ok(match existing {
            Some(row) => is_artist_eligible(row.last_run_at, now),
            None => true,
        })
    }

    pub async fn pick_random_eligible(
        &self,
        now: DateTime<Utc>,
        limit: i64,
        exclude_ids: &[String],
    ) -> Result<Vec<Artist>, DbError> {
        if limit <= 0 {
            return Ok(Vec::new());
        }
        let cutoff = cooldown_cutoff(now);
        let mut connection = self.pool.connection().await?;
        let mut query = artists::table
            .filter(
                artists::last_run_at
                    .is_null()
                    .or(artists::last_run_at.le(cutoff)),
            )
            .into_boxed();
        if !exclude_ids.is_empty() {
            query = query.filter(diesel::dsl::not(artists::apple_id.eq_any(exclude_ids)));
        }
        Ok(query
            .order(random())
            .limit(limit)
            .select(Artist::as_select())
            .load::<Artist>(&mut *connection)
            .await?)
    }

    pub async fn pick_random_seed_ids(&self, limit: i64) -> Result<Vec<String>, DbError> {
        if limit <= 0 {
            return Ok(Vec::new());
        }
        let mut connection = self.pool.connection().await?;
        Ok(artists::table
            .order(random())
            .limit(limit)
            .select(artists::apple_id)
            .load::<String>(&mut *connection)
            .await?)
    }

    pub async fn mark_run(
        &self,
        apple_id: &str,
        name: Option<&str>,
        run_at: DateTime<Utc>,
    ) -> Result<Artist, DbError> {
        let clean_name = name.map(str::trim).filter(|n| !n.is_empty());
        let row = NewArtist {
            apple_id,
            name: clean_name,
            last_run_at: Some(run_at),
            updated_at: run_at,
        };
        let mut connection = self.pool.connection().await?;
        diesel::insert_into(artists::table)
            .values(&row)
            .on_conflict(artists::apple_id)
            .do_update()
            .set((
                artists::last_run_at.eq(Some(run_at)),
                artists::updated_at.eq(run_at),
            ))
            .execute(&mut *connection)
            .await?;

        if let Some(artist_name) = clean_name {
            diesel::update(artists::table.filter(artists::apple_id.eq(apple_id)))
                .set(artists::name.eq(Some(artist_name)))
                .execute(&mut *connection)
                .await?;
        }

        artists::table
            .filter(artists::apple_id.eq(apple_id))
            .select(Artist::as_select())
            .first::<Artist>(&mut *connection)
            .await
            .map_err(DbError::from)
    }

    pub async fn get_scheduler_state(&self) -> Result<SchedulerState, DbError> {
        let mut connection = self.pool.connection().await?;
        if let Some(row) = scheduler_state::table
            .filter(scheduler_state::id.eq(1_i16))
            .select(SchedulerState::as_select())
            .first::<SchedulerState>(&mut *connection)
            .await
            .optional()?
        {
            return Ok(row);
        }

        let now = Utc::now();
        diesel::insert_into(scheduler_state::table)
            .values((
                scheduler_state::id.eq(1_i16),
                scheduler_state::last_status.eq("idle"),
                scheduler_state::last_artists_count.eq(0),
                scheduler_state::last_albums_count.eq(0),
                scheduler_state::updated_at.eq(now),
            ))
            .on_conflict(scheduler_state::id)
            .do_nothing()
            .execute(&mut *connection)
            .await?;

        scheduler_state::table
            .filter(scheduler_state::id.eq(1_i16))
            .select(SchedulerState::as_select())
            .first::<SchedulerState>(&mut *connection)
            .await
            .map_err(DbError::from)
    }

    pub async fn record_scheduler_run(
        &self,
        run_at: DateTime<Utc>,
        status: &str,
        artists_count: i32,
        albums_count: i32,
    ) -> Result<(), DbError> {
        let mut connection = self.pool.connection().await?;
        diesel::insert_into(scheduler_state::table)
            .values((
                scheduler_state::id.eq(1_i16),
                scheduler_state::last_run_at.eq(Some(run_at)),
                scheduler_state::last_status.eq(status),
                scheduler_state::last_artists_count.eq(artists_count),
                scheduler_state::last_albums_count.eq(albums_count),
                scheduler_state::updated_at.eq(run_at),
            ))
            .on_conflict(scheduler_state::id)
            .do_update()
            .set((
                scheduler_state::last_run_at.eq(Some(run_at)),
                scheduler_state::last_status.eq(status),
                scheduler_state::last_artists_count.eq(artists_count),
                scheduler_state::last_albums_count.eq(albums_count),
                scheduler_state::updated_at.eq(run_at),
            ))
            .execute(&mut *connection)
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    #[test]
    fn eligibility_respects_six_month_cooldown() {
        let now = Utc.with_ymd_and_hms(2026, 12, 15, 0, 0, 0).unwrap();
        assert!(is_artist_eligible(None, now));

        let recent = Utc.with_ymd_and_hms(2026, 6, 16, 0, 0, 0).unwrap();
        assert!(!is_artist_eligible(Some(recent), now));

        let exact_cutoff = Utc.with_ymd_and_hms(2026, 6, 15, 0, 0, 0).unwrap();
        assert!(is_artist_eligible(Some(exact_cutoff), now));

        let older = Utc.with_ymd_and_hms(2026, 5, 1, 0, 0, 0).unwrap();
        assert!(is_artist_eligible(Some(older), now));
    }
}
