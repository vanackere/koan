//! `createShare` with `unlisted=true` lets a speaker fetch one track without
//! signing in. A `stream` URL would expose the account's credentials.
//!
//! The server keeps these shares in memory and omits them from all lists.
//! A restart ends them. So does an account change made through this
//! server, such as a password change or key revocation.

use std::collections::HashMap;
use std::sync::Arc;

use koan_core::auth::account_changed_after;
use koan_core::db::connection::DbError;
use koan_core::db::queries::shares::{ShareRow, Slice, new_id};
use parking_lot::Mutex;

/// Maximum lifetime in seconds. Allow for pauses during playback.
const LONGEST: i64 = 12 * 60 * 60;

/// The current and next tracks on several devices.
const PER_ACCOUNT: usize = 64;

struct Unlisted {
    track: i64,
    account: i64,
    /// Unix seconds.
    expires: i64,
    /// The server takes this `account_mark` before authenticating `createShare`.
    mark: u64,
}

impl Unlisted {
    fn is_live(&self, now: i64) -> bool {
        self.expires > now && !account_changed_after(self.account, self.mark)
    }
}

/// The Subsonic API creates unlisted shares here. The share routes look
/// them up by id.
#[derive(Clone, Default)]
pub struct UnlistedShares(Arc<Mutex<HashMap<String, Unlisted>>>);

impl UnlistedShares {
    /// Share `track` until `expires`, up to `LONGEST` seconds. At the
    /// account limit, remove the share that expires first.
    pub(crate) fn make(
        &self,
        account: i64,
        track: i64,
        mark: u64,
        now: i64,
        expires: Option<i64>,
    ) -> Result<ShareRow, DbError> {
        let id = new_id()?;
        let last = now + LONGEST;
        let expires = expires.map_or(last, |at| at.min(last));
        let mut held = self.0.lock();
        held.retain(|_, s| s.is_live(now));
        let own = || held.iter().filter(|(_, s)| s.account == account);
        if own().count() >= PER_ACCOUNT {
            let first = own().min_by_key(|(_, s)| s.expires);
            if let Some(id) = first.map(|(id, _)| id.clone()) {
                held.remove(&id);
            }
        }
        held.insert(
            id.clone(),
            Unlisted {
                track,
                account,
                expires,
                mark,
            },
        );
        Ok(ShareRow {
            id,
            description: None,
            created_at: now,
            expires_at: Some(expires),
            visits: 0,
            last_visited: None,
            slice: Slice::TRACKS,
            track_ids: vec![track],
        })
    }

    /// Returns the track if share `id` is still live.
    pub(super) fn track(&self, id: &str, now: i64) -> Option<i64> {
        let held = self.0.lock();
        held.get(id).filter(|s| s.is_live(now)).map(|s| s.track)
    }

    /// End share `id` if `account` owns it. Returns `true` on removal.
    pub(crate) fn end(&self, account: i64, id: &str) -> bool {
        let mut held = self.0.lock();
        let own = held.get(id).is_some_and(|s| s.account == account);
        own && held.remove(id).is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shares_last_twelve_hours_at_most_and_each_account_holds_so_many() {
        // Use account ids that no other test changes.
        let (one, another) = (9_000_001, 9_000_002);
        let shares = UnlistedShares::default();
        let make = |account, track, now, expires| {
            let made = shares.make(account, track, 0, now, expires).unwrap();
            (made.id, made.expires_at.unwrap())
        };
        let (first, end) = make(one, 7, 1_000, None);
        assert_eq!(end, 1_000 + 12 * 60 * 60);
        assert_eq!(shares.track(&first, end - 1), Some(7));
        assert_eq!(shares.track(&first, end), None);
        assert_eq!(make(another, 8, 1_000, Some(i64::MAX)).1, end);
        let (soon, at) = make(another, 8, 1_000, Some(1_060));
        assert_eq!((at, shares.track(&soon, 1_060)), (1_060, None));

        let (other, _) = make(another, 8, 1_000, None);
        for n in 1..=PER_ACCOUNT as i64 {
            make(one, 9, 1_000 + n, None);
        }
        assert_eq!(shares.track(&first, 1_000), None, "the oldest made room");
        assert_eq!(shares.track(&other, 1_000), Some(8), "another account's");
    }
}
