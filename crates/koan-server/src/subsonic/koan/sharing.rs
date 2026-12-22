//! Sharing: links this server serves itself at `/share/{id}`.

use super::*;

pub(in crate::subsonic) fn iso(secs: i64) -> String {
    chrono::DateTime::from_timestamp(secs, 0)
        .unwrap_or_default()
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string()
}

pub(in crate::subsonic) fn share_node(
    db: &Database,
    caller: &Caller,
    share: &queries::shares::ShareRow,
    base: &str,
    username: &str,
) -> Result<XmlNode, SubsonicError> {
    let rows = queries::tracks_by_ids(&db.conn, &share.track_ids)
        .map_err(|e| SubsonicError::internal(e.to_string()))?;
    let mut node = XmlNode::new(Tag::Share)
        .array_of(Tag::Entry)
        .attr("id", &share.id)
        .attr("url", &koan_core::helpers::share_url(base, &share.id))
        .attr("username", username)
        .attr("created", &iso(share.created_at))
        .attr_int("visitCount", share.visits)
        .attr_opt("description", share.description.as_deref());
    if let Some(e) = share.expires_at {
        node = node.attr("expires", &iso(e));
    }
    if let Some(v) = share.last_visited {
        node = node.attr("lastVisited", &iso(v));
    }
    let extras = song_extras(db, caller, &rows)?;
    for id in &share.track_ids {
        if let Some(t) = rows.iter().find(|t| t.id == *id) {
            node = node.child(track_node(t, Tag::Entry, &extras));
        }
    }
    Ok(node)
}

/// Where share links point; sharing is refused without it rather than
/// handing out an address that may not be reachable.
pub(in crate::subsonic) fn share_base(state: &AppState) -> Result<String, SubsonicError> {
    state.server_url().ok_or_else(|| {
        SubsonicError::generic("this server has no public address to share links on")
    })
}

/// `expires` is milliseconds since the epoch; 0 or absent never expires.
pub(in crate::subsonic) fn expires_param(params: &RawParams) -> Option<i64> {
    params
        .get("expires")
        .and_then(|v| v.parse::<i64>().ok())
        .filter(|ms| *ms > 0)
        .map(|ms| ms / 1000)
}

/// What a `createShare` asks for. One song shares its album cued to it, an
/// album the album, an artist their albums; several ids stay a track list,
/// albums among them expanded in place.
pub(in crate::subsonic) fn share_target(
    db: &Database,
    ids: &[(Option<EntityKind>, i64)],
) -> Result<koan_core::helpers::ShareTarget, SubsonicError> {
    use koan_core::helpers::ShareTarget;
    Ok(match ids {
        [] => return Err(SubsonicError::missing_param("id")),
        [(Some(EntityKind::Artist), id)] => ShareTarget::Artist(*id),
        [(Some(EntityKind::Album), id)] => ShareTarget::Album {
            album_id: *id,
            start_track_id: None,
        },
        _ => {
            let mut track_ids = Vec::new();
            for (kind, id) in ids {
                match kind {
                    Some(EntityKind::Album) => track_ids.extend(
                        queries::tracks_for_album(&db.conn, *id)
                            .map_err(|e| SubsonicError::internal(e.to_string()))?
                            .into_iter()
                            .map(|t| t.id),
                    ),
                    Some(EntityKind::Song) | None => track_ids.push(*id),
                    Some(EntityKind::Artist) => return Err(SubsonicError::bad_param("id")),
                }
            }
            ShareTarget::Tracks(track_ids)
        }
    })
}

/// Create an unlisted share of one song for a speaker. Any account can
/// create one because any account can stream the song.
fn unlisted_share(
    state: &AppState,
    db: &Database,
    caller: &Caller,
    params: &RawParams,
    mark: u64,
) -> Result<XmlNode, SubsonicError> {
    let base = share_base(state)?;
    let [id] = song_ids(db, params.all("id"))?[..] else {
        return Err(SubsonicError::bad_param("id"));
    };
    let now = koan_core::clock::unix_secs();
    let expires = expires_param(params);
    // Refuse an expiry date in the past. Such a share would use up a place in
    // the account limit.
    if expires.is_some_and(|at| at <= now) {
        return Err(SubsonicError::bad_param("expires"));
    }
    // Share links need a local or cached file. They cannot proxy an upstream stream.
    queries::get_track_row(&db.conn, id)
        .map_err(|e| SubsonicError::internal(e.to_string()))?
        .as_ref()
        .and_then(track_file_path)
        .filter(|path| std::path::Path::new(path).is_file())
        .ok_or_else(|| SubsonicError::not_found("A file for this song"))?;
    let share = state
        .unlisted
        .make(caller.user_id, id, mark, now, expires)
        .map_err(|e| SubsonicError::internal(e.to_string()))?;
    share_node(db, caller, &share, &base, &state.username)
}

/// `createShare` uses `share_target` to select a slice of the library.
/// With `unlisted=true`, `unlisted_share` shares one song.
pub(in crate::subsonic) async fn create_share(
    State(state): State<Arc<AppState>>,
    RawQuery(raw): RawQuery,
) -> Response {
    let mark = koan_core::auth::account_mark();
    offload_response(move || {
        let params = RawParams::parse(raw.as_deref());
        let auth = params.auth();
        if params.get("unlisted") == Some("true") {
            return respond_db_caller(&state, &auth, Role::Readonly, |db, caller, b| {
                let share = unlisted_share(&state, db, caller, &params, mark)?;
                Ok(b.child(XmlNode::new(Tag::Shares).array_of(Tag::Share).child(share)))
            });
        }
        respond_db_caller(&state, &auth, Role::User, |db, caller, b| {
            let user = caller.user_id;
            let base = share_base(&state)?;
            let ids: Vec<_> = params
                .all("id")
                .map(|raw| resolve_entity(db, raw))
                .collect::<Result<_, _>>()?;
            let target = share_target(db, &ids)?;
            let (slice, track_ids) =
                koan_core::helpers::resolve_share(&db.conn, &target).map_err(|e| match e {
                    koan_core::helpers::ShareError::NothingToShare => {
                        SubsonicError::not_found("Song")
                    }
                    e => SubsonicError::internal(e.to_string()),
                })?;
            let now = chrono::Utc::now().timestamp();
            let share = queries::shares::create_share(
                &db.conn,
                user,
                slice,
                &track_ids,
                params.get("description"),
                now,
                expires_param(&params),
            )
            .map_err(|e| SubsonicError::internal(e.to_string()))?;
            Ok(b.child(
                XmlNode::new(Tag::Shares)
                    .array_of(Tag::Share)
                    .child(share_node(db, caller, &share, &base, &state.username)?),
            ))
        })
    })
    .await
}

pub(in crate::subsonic) async fn get_shares(
    State(state): State<Arc<AppState>>,
    Query(params): Query<SubsonicParams>,
) -> Response {
    offload_response(move || {
        respond_db_caller(&state, &params, Role::Readonly, |db, caller, b| {
            let base = share_base(&state)?;
            let mut node = XmlNode::new(Tag::Shares).array_of(Tag::Share);
            for share in queries::shares::list_shares(&db.conn, caller.share_owner())
                .map_err(|e| SubsonicError::internal(e.to_string()))?
            {
                node = node.child(share_node(db, caller, &share, &base, &state.username)?);
            }
            Ok(b.child(node))
        })
    })
    .await
}

pub(in crate::subsonic) async fn update_share(
    State(state): State<Arc<AppState>>,
    RawQuery(raw): RawQuery,
) -> Response {
    offload_response(move || {
        let params = RawParams::parse(raw.as_deref());
        let auth = params.auth();
        respond_db_caller(&state, &auth, Role::User, |db, caller, b| {
            let id = params
                .get("id")
                .ok_or_else(|| SubsonicError::missing_param("id"))?;
            let found = queries::shares::update_share(
                &db.conn,
                caller.share_owner(),
                id,
                params.get("description"),
                expires_param(&params),
            )
            .map_err(|e| SubsonicError::internal(e.to_string()))?;
            if found {
                Ok(b)
            } else {
                Err(SubsonicError::not_found("Share"))
            }
        })
    })
    .await
}

pub(in crate::subsonic) async fn delete_share(
    State(state): State<Arc<AppState>>,
    RawQuery(raw): RawQuery,
) -> Response {
    offload_response(move || {
        let params = RawParams::parse(raw.as_deref());
        let auth = params.auth();
        respond_db_caller(&state, &auth, Role::Readonly, |db, caller, b| {
            let id = params
                .get("id")
                .ok_or_else(|| SubsonicError::missing_param("id"))?;
            if state.unlisted.end(caller.user_id, id) {
                return Ok(b);
            }
            require_write(caller.role)?;
            let found = queries::shares::delete_share(&db.conn, caller.share_owner(), id)
                .map_err(|e| SubsonicError::internal(e.to_string()))?;
            if found {
                Ok(b)
            } else {
                Err(SubsonicError::not_found("Share"))
            }
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::subsonic::testing::*;

    #[test]
    fn create_share_picks_the_slice_from_what_was_picked() {
        use koan_core::helpers::ShareTarget;
        let (state, _dir) = test_state();
        let db = Database::open(state.pool.path()).unwrap();
        let a = queries::upsert_track(&db.conn, &track_meta("/m/a.flac", "A", "One", 1)).unwrap();
        let b = queries::upsert_track(&db.conn, &track_meta("/m/b.flac", "B", "One", 2)).unwrap();
        let album = queries::tracks_by_ids(&db.conn, &[a]).unwrap()[0]
            .album_id
            .unwrap();
        let target = |raw: &[&str]| {
            let ids: Vec<_> = raw.iter().map(|r| parse_entity_id(r).unwrap()).collect();
            share_target(&db, &ids).ok()
        };
        assert_eq!(
            target(&[&format!("mf-{a}")]),
            Some(ShareTarget::Tracks(vec![a]))
        );
        assert_eq!(
            target(&[&format!("al-{album}")]),
            Some(ShareTarget::Album {
                album_id: album,
                start_track_id: None
            })
        );
        assert_eq!(target(&["ar-7"]), Some(ShareTarget::Artist(7)));
        assert_eq!(
            target(&[&format!("al-{album}"), &b.to_string()]),
            Some(ShareTarget::Tracks(vec![a, b, b]))
        );
        assert_eq!(target(&["ar-7", "ar-8"]), None);
        assert_eq!(target(&[]), None);
    }

    const SERVER: &str = "https://music.example";
    const OWNER: &str = "u=owner&p=sesame&v=1.16.1&c=test&f=json";

    async fn share(app: &axum::Router, form: &str) -> serde_json::Value {
        let body = post_form(app.clone(), "/rest/createShare", form).await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        v["subsonic-response"]["shares"]["share"][0].clone()
    }

    fn path_of(share: &serde_json::Value) -> String {
        let path = share["url"].as_str().unwrap().strip_prefix(SERVER);
        path.unwrap().to_owned()
    }

    /// Returns the path and id of `mate`'s unlisted share of `song`.
    async fn unlisted(app: &axum::Router, song: &str) -> (String, String) {
        let made = share(app, &format!("{MATE}&unlisted=true&id={song}")).await;
        (path_of(&made), made["id"].as_str().unwrap().to_owned())
    }

    async fn ask(app: &axum::Router, method: &str, path: &str, range: Option<&str>) -> Response {
        let mut request = axum::http::Request::builder().method(method).uri(path);
        if let Some(range) = range {
            request = request.header(header::RANGE, range);
        }
        let request = request.body(Body::empty()).unwrap();
        app.clone().oneshot(request).await.unwrap()
    }

    async fn status(app: &axum::Router, path: &str) -> StatusCode {
        ask(app, "GET", path, None).await.status()
    }

    /// A test server with share routes and one track containing `fLaC0123456789`.
    /// Each test gives the read-only account `mate` a unique id because
    /// the whole process tracks account changes by id.
    fn served() -> (axum::Router, Arc<AppState>, String, tempfile::TempDir) {
        static MATES: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(9_100_000);
        let mate = MATES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (mut state, dir) = test_state();
        let url = crate::ServerUrl::Fixed(Some(SERVER.into()));
        Arc::get_mut(&mut state).unwrap().server_url = url;
        let renumber = "UPDATE users SET id = ?1 WHERE username = 'mate'";
        let db = state.open_db().unwrap();
        db.conn.execute(renumber, [mate]).unwrap();
        drop(db);
        let id = seed_local_file(&state, dir.path(), b"fLaC0123456789");
        let uid = uid_of(&state, queries::UidKind::Track, id);
        let links = crate::share::router(
            state.pool.clone(),
            crate::ServerUrl::Fixed(None),
            state.covers.clone(),
            state.unlisted.clone(),
        );
        let app = build_test_router(state.clone()).merge(links);
        (app, state, uid, dir)
    }

    #[tokio::test]
    async fn an_unlisted_share_serves_one_track_by_range_without_signing_in() {
        let (app, _, uid, _dir) = served();
        let made = share(&app, &format!("{MATE}&unlisted=true&id={uid}")).await;
        assert_eq!(made["entry"][0]["contentType"], "audio/flac", "{made}");
        assert!(made["expires"].is_string(), "{made}");
        let url = path_of(&made);

        let track = format!("{url}/1.flac");
        let answer = ask(&app, "GET", &track, Some("bytes=4-7")).await;
        assert_eq!(answer.status(), StatusCode::PARTIAL_CONTENT);
        let body = axum::body::to_bytes(answer.into_body(), 1024)
            .await
            .unwrap();
        assert_eq!(&body[..], b"0123");
        let head = ask(&app, "HEAD", &track, None).await;
        assert_eq!(head.status(), StatusCode::OK);
        assert_eq!(head.headers()[header::CONTENT_LENGTH], "14");
        assert_eq!(status(&app, &format!("{url}/1")).await, StatusCode::OK);
        for other in ["/2.flac", "/0", "/x.flac", "", "/download"] {
            let path = format!("{url}{other}");
            assert_eq!(status(&app, &path).await, StatusCode::NOT_FOUND, "{path}");
        }
    }

    #[tokio::test]
    async fn an_unlisted_share_is_in_no_list_and_only_its_account_ends_it() {
        let (app, _, uid, _dir) = served();
        let (url, id) = unlisted(&app, &uid).await;
        for who in [MATE, OWNER] {
            let (_, listed) = get_response(app.clone(), &format!("/rest/getShares?{who}")).await;
            assert!(listed.contains(r#""status":"ok""#), "{listed}");
            assert!(!listed.contains(&id), "{listed}");
        }
        let track = format!("{url}/1");
        for (who, then) in [(OWNER, StatusCode::OK), (MATE, StatusCode::NOT_FOUND)] {
            let form = format!("{who}&id={id}");
            post_form(app.clone(), "/rest/deleteShare", &form).await;
            assert_eq!(status(&app, &track).await, then, "{who}");
        }
    }

    #[tokio::test]
    async fn an_unlisted_share_ends_with_the_accounts_password() {
        let (app, state, uid, _dir) = served();
        let track = format!("{}/1", unlisted(&app, &uid).await.0);
        assert_eq!(status(&app, &track).await, StatusCode::OK);
        let db = state.open_db().unwrap();
        koan_auth::accounts::set_password(&db.conn, "mate", Some("another-password")).unwrap();
        assert_eq!(status(&app, &track).await, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn an_unlisted_share_needs_an_account_and_one_song_with_a_file() {
        let (app, _, uid, dir) = served();
        let refused = [
            format!("u=mate&p=wrong&v=1.16.1&c=test&f=json&unlisted=true&id={uid}"),
            format!("{MATE}&unlisted=true"),
            format!("{MATE}&unlisted=true&id=nothing"),
            format!("{MATE}&unlisted=true&id={uid}&id={uid}"),
            // Album 1, not song 1.
            format!("{MATE}&unlisted=true&id=al-1"),
            format!("{MATE}&unlisted=true&id={uid}&expires=1000"),
        ];
        for form in &refused {
            assert!(share(&app, form).await.is_null(), "{form}");
        }
        let track = format!("{}/1", unlisted(&app, &uid).await.0);
        std::fs::remove_file(dir.path().join("real.flac")).unwrap();
        assert_eq!(status(&app, &track).await, StatusCode::NOT_FOUND);
        let gone = share(&app, &format!("{MATE}&unlisted=true&id={uid}")).await;
        assert!(gone.is_null(), "no file to give");
    }

    /// Read-only accounts can list their shares but cannot change listed shares.
    #[tokio::test]
    async fn a_read_only_account_neither_makes_nor_deletes_a_listed_share() {
        let (app, state, uid, _dir) = served();
        assert!(share(&app, &format!("{MATE}&id={uid}")).await.is_null());
        let db = state.open_db().unwrap();
        let mate = "SELECT id FROM users WHERE username = 'mate'";
        let mate = db.conn.query_row(mate, [], |r| r.get(0)).unwrap();
        let kept = queries::shares::create_share(
            &db.conn,
            mate,
            queries::shares::Slice::TRACKS,
            &[],
            None,
            0,
            None,
        )
        .unwrap();
        let form = format!("{MATE}&id={}", kept.id);
        post_form(app.clone(), "/rest/deleteShare", &form).await;
        let still = queries::shares::get_share(&db.conn, &kept.id).unwrap();
        assert!(still.is_some());
    }
}
