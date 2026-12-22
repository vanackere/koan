//! `koanMediaUrl` issues a random, temporary URL for one track and its cover.
//!
//! A speaker fetches the track itself but cannot sign in, and a `stream` URL
//! would expose the account's credentials. The server keeps URLs in memory and
//! invalidates them on shutdown or on account changes such as a new password,
//! key revocation or account deletion.

use std::collections::HashMap;
use std::time::Instant;

use axum::extract::Path;
use koan_core::auth::{account_changed_after, account_mark};

use super::*;

/// The URL lifetime allows for a pause during playback. After expiry the app
/// requests a new URL.
const LIFETIME: Duration = Duration::from_secs(12 * 60 * 60);

/// The per-account limit allows for the current and next tracks on several
/// devices.
const PER_ACCOUNT: usize = 64;

struct Address {
    track: i64,
    account: i64,
    made: Instant,
    /// `account_mark` from before the request that made it was authenticated.
    mark: u64,
}

impl Address {
    fn is_good(&self, now: Instant) -> bool {
        now.duration_since(self.made) < LIFETIME && !account_changed_after(self.account, self.mark)
    }
}

/// Media URLs indexed by token.
#[derive(Default)]
pub(in crate::subsonic) struct MediaUrls(parking_lot::Mutex<HashMap<String, Address>>);

impl MediaUrls {
    fn make(
        &self,
        account: i64,
        track: i64,
        mark: u64,
        now: Instant,
    ) -> Result<String, SubsonicError> {
        let mut bytes = [0u8; 16];
        getrandom::fill(&mut bytes).map_err(|e| SubsonicError::internal(e.to_string()))?;
        let token: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        let mut held = self.0.lock();
        held.retain(|_, a| a.is_good(now));
        if held.values().filter(|a| a.account == account).count() >= PER_ACCOUNT {
            let oldest = held
                .iter()
                .filter(|(_, a)| a.account == account)
                .min_by_key(|(_, a)| a.made)
                .map(|(token, _)| token.clone());
            if let Some(oldest) = oldest {
                held.remove(&oldest);
            }
        }
        held.insert(
            token.clone(),
            Address {
                track,
                account,
                made: now,
                mark,
            },
        );
        Ok(token)
    }

    fn track(&self, token: &str, now: Instant) -> Option<i64> {
        self.0
            .lock()
            .get(token)
            .filter(|a| a.is_good(now))
            .map(|a| a.track)
    }

    /// Revoke only URLs for `account` without revealing whether others exist.
    fn revoke(&self, account: i64, token: &str) {
        let mut held = self.0.lock();
        if held.get(token).is_some_and(|a| a.account == account) {
            held.remove(token);
        }
    }
}

/// Returns relative paths for track `id` and its cover, with the file's MIME
/// type in `contentType`. The client chooses the base URL because the speaker
/// may need a different server address.
pub(in crate::subsonic) async fn koan_media_url(
    State(state): State<Arc<AppState>>,
    RawQuery(raw): RawQuery,
) -> Response {
    let mark = account_mark();
    offload_response(move || {
        let params = RawParams::parse(raw.as_deref());
        let auth = params.auth();
        respond_db_caller(&state, &auth, Role::Readonly, |db, caller, b| {
            let id = require_id(db, params.get("id"), EntityKind::Song)?;
            let track = queries::get_track_row(&db.conn, id)
                .map_err(|e| SubsonicError::internal(e.to_string()))?
                .ok_or_else(|| SubsonicError::not_found("Track"))?;
            // Only offer files held here because the upstream server controls
            // access to its files and may return a different version.
            let suffix = track_file_path(&track)
                .map(std::path::Path::new)
                .filter(|p| p.is_file())
                .and_then(|p| p.extension()?.to_str())
                .map(str::to_ascii_lowercase)
                .ok_or_else(|| SubsonicError::not_found("A file for this track"))?;
            let token = state.media.make(caller.user_id, id, mark, Instant::now())?;
            Ok(b.child(
                XmlNode::new(Tag::KoanMediaUrl)
                    // Some speakers use the extension to identify the format.
                    .attr("path", &format!("/rest/koanMedia/{token}.{suffix}"))
                    .attr("coverPath", &format!("/rest/koanMedia/{token}/cover"))
                    .attr("contentType", extension_to_mime(&suffix)),
            ))
        })
    })
    .await
}

/// Revoke a URL before expiry when the app no longer needs the track.
pub(in crate::subsonic) async fn koan_revoke_media_url(
    State(state): State<Arc<AppState>>,
    RawQuery(raw): RawQuery,
) -> Response {
    offload_response(move || {
        let params = RawParams::parse(raw.as_deref());
        let auth = params.auth();
        respond(&state, &auth, |caller, b| {
            let path = params
                .get("path")
                .ok_or_else(|| SubsonicError::missing_param("path"))?;
            let name = path.rsplit('/').next().unwrap_or_default();
            state.media.revoke(caller.user_id, token_in(name));
            Ok(b)
        })
    })
    .await
}

/// The token in an address's last segment, `token.flac`.
fn token_in(name: &str) -> &str {
    name.split('.').next().unwrap_or_default()
}

/// Returns the track or an HTTP status, with 404 for both expired and unknown
/// URLs.
async fn addressed(state: &Arc<AppState>, name: String) -> Result<queries::TrackRow, StatusCode> {
    let state = state.clone();
    let track = offload(move || {
        let Some(id) = state.media.track(token_in(&name), Instant::now()) else {
            return Ok(None);
        };
        let db = state.open_db()?;
        queries::get_track_row(&db.conn, id).map_err(|e| SubsonicError::internal(e.to_string()))
    })
    .await;
    match track {
        Ok(Some(track)) => Ok(track),
        Ok(None) => Err(StatusCode::NOT_FOUND),
        // Logged as it was made.
        Err(_) => Err(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

/// Serves the original file to anyone with the URL and honours byte ranges like
/// `download`.
pub(in crate::subsonic) async fn koan_media(
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    let track = match addressed(&state, name).await {
        Ok(track) => track,
        Err(status) => return status.into_response(),
    };
    let Some(path) = track_file_path(&track).map(PathBuf::from) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut response = match serve_local_file(&path, &headers).await {
        Ok(response) => response,
        Err(e) => {
            // A speaker says nothing of why it stopped.
            log::warn!(
                "media: could not serve track {} to a speaker: {e}",
                track.id
            );
            return match e.kind() {
                std::io::ErrorKind::NotFound => StatusCode::NOT_FOUND,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            }
            .into_response();
        }
    };
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("private, no-store"),
    );
    response
}

/// The cover of the track an address names.
pub(in crate::subsonic) async fn koan_media_cover(
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
) -> Response {
    let track = match addressed(&state, name).await {
        Ok(track) => track,
        Err(status) => return status.into_response(),
    };
    let art = offload(move || {
        Ok(state
            .covers
            .cover(std::slice::from_ref(&track), crate::covers::snap(Some(600))))
    })
    .await;
    match art {
        Ok(art) => crate::share::jpeg(art, false),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::subsonic::testing::*;

    const OWNER: &str = "u=owner&p=sesame&v=1.16.1&c=test&f=json";

    async fn address(app: &axum::Router, id: &str) -> serde_json::Value {
        let form = format!("{MATE}&id={id}");
        let body = post_form(app.clone(), "/rest/koanMediaUrl", &form).await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        v["subsonic-response"]["koanMediaUrl"].clone()
    }

    async fn path_of(app: &axum::Router, id: &str) -> String {
        address(app, id).await["path"].as_str().unwrap().to_owned()
    }

    async fn ask(app: &axum::Router, method: &str, path: &str, range: Option<&str>) -> Response {
        let mut request = Request::builder().method(method).uri(path);
        if let Some(range) = range {
            request = request.header(header::RANGE, range);
        }
        let request = request.body(Body::empty()).unwrap();
        app.clone().oneshot(request).await.unwrap()
    }

    async fn status(app: &axum::Router, path: &str) -> StatusCode {
        ask(app, "GET", path, None).await.status()
    }

    /// A server with one track containing `fLaC0123456789`. Each test gives
    /// `mate` a unique id because account changes apply by id across the
    /// process.
    fn served() -> (axum::Router, Arc<AppState>, String, tempfile::TempDir) {
        static MATES: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(9_100_000);
        let mate = MATES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (state, dir) = test_state();
        let renumber = "UPDATE users SET id = ?1 WHERE username = 'mate'";
        let db = state.open_db().unwrap();
        db.conn.execute(renumber, [mate]).unwrap();
        drop(db);
        let id = seed_local_file(&state, dir.path(), b"fLaC0123456789");
        let uid = uid_of(&state, queries::UidKind::Track, id);
        (build_test_router(state.clone()), state, uid, dir)
    }

    #[tokio::test]
    async fn an_address_serves_one_track_by_range_without_signing_in() {
        let (app, _, uid, _dir) = served();
        let made = address(&app, &uid).await;
        assert_eq!(made["contentType"], "audio/flac", "{made}");
        let path = made["path"].as_str().unwrap();
        assert!(path.ends_with(".flac"), "{path}");
        assert!(!path.contains("mate") && !path.contains(&uid), "{path}");

        let answer = ask(&app, "GET", path, Some("bytes=4-7")).await;
        assert_eq!(answer.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(answer.headers()[header::CACHE_CONTROL], "private, no-store");
        let body = axum::body::to_bytes(answer.into_body(), 1024)
            .await
            .unwrap();
        assert_eq!(&body[..], b"0123");

        let head = ask(&app, "HEAD", path, None).await;
        assert_eq!(head.status(), StatusCode::OK);
        assert_eq!(head.headers()[header::CONTENT_LENGTH], "14");
        let past = ask(&app, "GET", path, Some("bytes=99-")).await;
        assert_eq!(past.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        let cover = made["coverPath"].as_str().unwrap();
        assert_eq!(status(&app, cover).await, StatusCode::NOT_FOUND, "no art");
    }

    #[tokio::test]
    async fn only_its_own_account_ends_an_address() {
        let (app, _, uid, _dir) = served();
        let path = path_of(&app, &uid).await;
        for (who, then) in [(OWNER, StatusCode::OK), (MATE, StatusCode::NOT_FOUND)] {
            let form = format!("{who}&path={path}");
            post_form(app.clone(), "/rest/koanRevokeMediaUrl", &form).await;
            assert_eq!(status(&app, &path).await, then, "{who}");
        }
    }

    /// A password change invalidates the account's speaker URLs.
    #[tokio::test]
    async fn an_address_ends_with_the_accounts_password() {
        let (app, state, uid, _dir) = served();
        let path = path_of(&app, &uid).await;
        assert_eq!(status(&app, &path).await, StatusCode::OK);
        let db = state.open_db().unwrap();
        koan_auth::accounts::set_password(&db.conn, "mate", Some("another-password")).unwrap();
        assert_eq!(status(&app, &path).await, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn an_address_needs_an_account_a_post_and_a_file() {
        let (app, _, uid, dir) = served();
        let form = format!("u=mate&p=wrong&v=1.16.1&c=test&f=json&id={uid}");
        let refused = post_form(app.clone(), "/rest/koanMediaUrl", &form).await;
        assert!(!refused.contains("koanMedia/"), "{refused}");
        let get = format!("/rest/koanMediaUrl?{MATE}&id={uid}");
        assert_eq!(status(&app, &get).await, StatusCode::METHOD_NOT_ALLOWED);
        assert!(address(&app, "nothing").await.is_null());
        let unknown = format!("/rest/koanMedia/{}.flac", "0".repeat(32));
        assert_eq!(status(&app, &unknown).await, StatusCode::NOT_FOUND);

        let path = path_of(&app, &uid).await;
        std::fs::remove_file(dir.path().join("real.flac")).unwrap();
        assert_eq!(status(&app, &path).await, StatusCode::NOT_FOUND);
        assert!(address(&app, &uid).await.is_null(), "no file to give");
    }

    #[test]
    fn addresses_last_twelve_hours_and_each_account_holds_so_many() {
        // Accounts no other test announces a change to.
        let (one, another) = (9_000_001, 9_000_002);
        let urls = MediaUrls::default();
        let start = Instant::now();
        let first = urls.make(one, 7, 0, start).unwrap();
        let other = urls.make(another, 8, 0, start).unwrap();
        let end = start + Duration::from_secs(12 * 60 * 60);
        assert_eq!(urls.track(&first, end - Duration::from_secs(1)), Some(7));
        assert_eq!(urls.track(&first, end), None);
        for n in 1..=PER_ACCOUNT as u64 {
            let now = start + Duration::from_secs(n);
            urls.make(one, 9, 0, now).unwrap();
        }
        assert_eq!(urls.track(&first, start), None, "the oldest made room");
        assert_eq!(
            urls.track(&other, start),
            Some(8),
            "another account's stays"
        );
    }
}
