//! Downloading a remote track into the cache.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::config::Config;
use crate::db::queries;
use crate::player::commands::PlayerCommand;
use crate::player::state::SharedPlayerState;
use crate::remote::client::{SubsonicClient, SubsonicError};
use crate::remote::download::DownloadError;
use crate::remote::opus_copies;

use super::*;

/// Whether a cached file plausibly holds audio.
///
/// A stored Subsonic error is a few hundred bytes of JSON or XML; no real
/// encoded track comes close to that, so the size check alone settles almost
/// every case and the leading byte covers the rest.
pub(super) fn is_cached_audio(path: &std::path::Path) -> bool {
    const MIN_PLAUSIBLE_BYTES: u64 = 4096;
    match std::fs::metadata(path) {
        Ok(meta) if meta.len() >= MIN_PLAUSIBLE_BYTES => true,
        Ok(_) => {
            let mut first = [0u8; 1];
            match std::fs::File::open(path)
                .and_then(|mut f| std::io::Read::read_exact(&mut f, &mut first).map(|_| first[0]))
            {
                Ok(b) => b != b'{' && b != b'<',
                Err(_) => false,
            }
        }
        Err(_) => false,
    }
}

/// Resolve a track to a playable file, downloading from remote if needed.
///
/// Resolution order:
/// 1. Local library path (DB `path` field) -- use directly if file exists
/// 2. Cache path -- use if already downloaded
/// 3. Download from remote to cache -- stream while downloading
///
/// When `remote::opus_copies` selects Opus, step 3 reuses a cached copy or
/// fetches one. Offline downloads and playback through a renderer use the
/// original. Many renderers cannot play Opus.
///
/// Runs the transfer the download queue claimed for this track in the
/// player's store. `cancelled` says when nothing wants it any more; `None` is
/// returned then. Says nothing to the queue entries waiting on it: the caller
/// settles them, all at once, with [`crate::remote::downloads::settle`].
pub(crate) fn download_track(
    db_id: i64,
    cancelled: &dyn Fn() -> bool,
    tx: &crossbeam_channel::Sender<PlayerCommand>,
    state: &SharedPlayerState,
    cfg: &Config,
    client: &SubsonicClient,
) -> Option<Result<PathBuf, String>> {
    // From the pool. This runs once per track fetched, and opening a
    // connection runs the schema DDL and a WAL checkpoint — with several
    // transfers going, several init cycles would contend with each other and
    // with library reads.
    let db = match crate::db::pool::shared().get() {
        Ok(db) => db,
        Err(e) => return Some(Err(format!("db error: {e}"))),
    };
    download_from(&db.conn, db_id, cancelled, tx, state, cfg, client)
}

/// Run [`download_track`] with the supplied database connection.
fn download_from(
    conn: &rusqlite::Connection,
    db_id: i64,
    cancelled: &dyn Fn() -> bool,
    tx: &crossbeam_channel::Sender<PlayerCommand>,
    state: &SharedPlayerState,
    cfg: &Config,
    client: &SubsonicClient,
) -> Option<Result<PathBuf, String>> {
    let Ok(Some(track)) = queries::get_track_row(conn, db_id) else {
        return Some(Err("track not found".into()));
    };

    // 1. The library's own file, when there is one.
    if let Some(p) = track.path.as_deref().map(PathBuf::from)
        && p.exists()
    {
        log::info!("download_track: local file exists, using {}", p.display());
        return Some(Ok(p));
    }
    let Some(remote_id) = track.remote_id.clone() else {
        return Some(Err(
            "not in the library folder, and no remote copy to fetch".into(),
        ));
    };

    let album_date: Option<String> = track
        .album_id
        .and_then(|aid| queries::album_date(conn, aid).ok().flatten());

    let cache_dir = cfg.cache_dir();
    let dest = cache_path_for_track(&cache_dir, &track, album_date.as_deref());
    if !path_within(&cache_dir, &dest) {
        return Some(Err(format!(
            "cache path escapes the cache: {}",
            dest.display()
        )));
    }

    // 2. Already cached.
    //
    // Older builds could write a Subsonic error body here as if it were audio,
    // leaving a tiny JSON file that reports Ready and then fails to decode
    // forever. Treat those as absent so they get re-fetched.
    if dest.exists() && !is_cached_audio(&dest) {
        log::warn!(
            "discarding non-audio cache entry {} (likely a stored server error)",
            dest.display()
        );
        let _ = std::fs::remove_file(&dest);
    }
    if dest.exists() {
        adopt_cached(conn, &track, &dest);
        return Some(Ok(dest));
    }
    // A copy filed under the track artist, as downloads were before the album
    // artist filed them, is the same download: recorded where it lies.
    if let Some(older) = cache_paths_for_track(&cache_dir, &track, album_date.as_deref())
        .skip(1)
        .find(|p| path_within(&cache_dir, p) && p.exists() && is_cached_audio(p))
    {
        adopt_cached(conn, &track, &older);
        return Some(Ok(older));
    }

    let store = state.downloads();

    // 3. Keep Opus copies out of `cached_path` so only the original counts
    // as a download.
    let kbps = opus_copies::kbps_for(cfg, &track, client.auth())
        .filter(|_| !store.kept(db_id) && state.renderer().is_none());
    if let Some(kbps) = kbps
        && let Some(uid) = uid_of(conn, db_id)
        && let Some(copy) = opus_copies::path_for(cfg, &uid)
    {
        if let Some(held) = opus_copies::held(cfg, &uid) {
            return Some(Ok(held));
        }
        let result = fetch(db_id, &track, &copy, tx, state, |on_progress| {
            client.download_opus(&remote_id, kbps, &copy, cancelled, on_progress)
        });
        match result {
            Err(SubsonicError::Download(DownloadError::NotTranscoded)) => log::info!(
                "{}: the server did not return the expected Opus stream. Fetching the original.",
                track.title
            ),
            Ok(()) if !opus_copies::is_whole(&copy) => {
                let _ = std::fs::remove_file(&copy);
                store.lost(db_id);
                return Some(Err("could not verify that the Opus copy is complete".into()));
            }
            result => return outcome(db_id, &track, copy, result, state),
        }
    }

    let result = fetch(db_id, &track, &dest, tx, state, |on_progress| {
        client.download_with_progress(&remote_id, &dest, cancelled, on_progress)
    });
    if result.is_ok()
        // Without this row the file is invisible to cache eviction and never reclaimed.
        && let Err(e) = queries::set_cached_path(conn, db_id, &dest.to_string_lossy())
    {
        log::warn!(
            "cached {} but failed to record it ({}) — it will not be evicted",
            dest.display(),
            e
        );
    }
    outcome(db_id, &track, dest, result, state)
}

fn uid_of(conn: &rusqlite::Connection, db_id: i64) -> Option<String> {
    queries::uids::uids_for(conn, queries::uids::UidKind::Track, [db_id])
        .ok()?
        .remove(&db_id)
}

/// Pass a progress callback to `transfer`. The decoder can stream from the
/// `.part` file while the transfer writes it, before the rename to `dest`.
fn fetch(
    db_id: i64,
    track: &queries::TrackRow,
    dest: &std::path::Path,
    tx: &crossbeam_channel::Sender<PlayerCommand>,
    state: &SharedPlayerState,
    transfer: impl FnOnce(&dyn Fn(u64, u64)) -> Result<(), SubsonicError>,
) -> Result<(), SubsonicError> {
    let store = state.downloads();
    let bytes_written = store.announce(
        db_id,
        track.title.clone(),
        track.artist_name.clone(),
        crate::remote::download::part_path(dest),
        dest.to_path_buf(),
    );

    let stream_ready_flag = std::sync::atomic::AtomicBool::new(false);
    // A retry restarts the byte count from zero, so a changed total re-announces.
    let announced_total = AtomicU64::new(u64::MAX);
    transfer(&|downloaded, total| {
        bytes_written.set(downloaded);
        // What knows a transfer moved is the code moving it. Held to a reading
        // every 250ms inside, so a chunk landing costs an atomic and a compare.
        store.progressed();
        if announced_total.swap(total, Ordering::Relaxed) != total {
            store.started(db_id, total);
        }
        if !stream_ready_flag.load(Ordering::Relaxed)
            && downloaded >= crate::player::state::STREAM_THRESHOLD
        {
            stream_ready_flag.store(true, Ordering::Relaxed);
            // Every entry waiting on it: whichever is under the cursor is the
            // one the player starts streaming.
            for id in store.waiters(db_id) {
                tx.send(PlayerCommand::TrackStreamReady(id)).ok();
            }
        }
    })
}

/// Return the transfer result for the caller to settle, or `None` if the
/// transfer was cancelled.
fn outcome(
    db_id: i64,
    track: &queries::TrackRow,
    dest: PathBuf,
    result: Result<(), SubsonicError>,
    state: &SharedPlayerState,
) -> Option<Result<PathBuf, String>> {
    match result {
        Err(SubsonicError::Download(DownloadError::Cancelled)) => None,
        Err(e) => {
            log::warn!("x {} — {}", track.title, e);
            // Cut short or never answered: the network's doing, not the
            // track's, and fetched again when the server is back.
            if matches!(&e, SubsonicError::Download(d) if d.is_retryable() || d.is_unavailable()) {
                state.downloads().lost(db_id);
            }
            Some(Err(e.to_string()))
        }
        Ok(()) => {
            cache_grew(std::fs::metadata(&dest).map_or(0, |m| m.len()));
            log::info!("+ {} — {}", track.title, track.artist_name);
            Some(Ok(dest))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::path::Path;
    use std::sync::Arc;

    use parking_lot::Mutex;

    use super::*;
    use crate::config::StreamingQuality;
    use crate::db::connection::Database;
    use crate::player::state::ItemState;

    /// The fake server's response to `stream`.
    #[derive(Clone)]
    enum Answer {
        /// An Opus stream without a `Content-Length` header.
        Opus(Vec<u8>),
        /// The original, as a busy server or one without transcoding may send.
        Original,
    }

    /// Serve one track and record the requested paths.
    fn serve(original: Vec<u8>, stream: Answer) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let asked = Arc::new(Mutex::new(Vec::new()));
        let log = asked.clone();
        std::thread::spawn(move || {
            for socket in listener.incoming().filter_map(Result::ok) {
                let mut lines = BufReader::new(&socket).lines().map_while(Result::ok);
                let Some(request) = lines.next() else {
                    continue;
                };
                lines.by_ref().find(|line| line.is_empty());
                let asked_for = request.split_whitespace().nth(1).unwrap_or_default();
                let path = asked_for.split('?').next().unwrap_or_default().to_owned();
                let (kind, length, body) = match &stream {
                    Answer::Opus(opus) if path.ends_with("/stream") => {
                        ("audio/ogg", String::new(), opus)
                    }
                    _ => (
                        "audio/flac",
                        format!("Content-Length: {}\r\n", original.len()),
                        &original,
                    ),
                };
                log.lock().push(path);
                let mut socket = &socket;
                let _ = write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Type: {kind}\r\n{length}Connection: close\r\n\r\n"
                );
                let _ = socket.write_all(body);
            }
        });
        (url, asked)
    }

    struct Fixture {
        dir: tempfile::TempDir,
        db: Database,
        cfg: Config,
        track: i64,
        client: SubsonicClient,
        asked: Arc<Mutex<Vec<String>>>,
        state: Arc<SharedPlayerState>,
    }

    impl Fixture {
        fn new(bitrate: i32, stream: Answer) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let db = Database::open(&dir.path().join("koan.db")).unwrap();
            let meta = queries::TrackMeta {
                path: None,
                codec: Some("FLAC".into()),
                bitrate: Some(bitrate),
                source: "remote".into(),
                remote_id: Some("t1".into()),
                ..queries::sample_meta("Seawhite", "Skanfrom", "Split")
            };
            let track = queries::upsert_track(&db.conn, &meta).unwrap();
            let mut original = b"fLaC".to_vec();
            original.resize(4096, 0);
            let (url, asked) = serve(original, stream);
            let mut cfg = Config::default();
            cfg.remote.cache_dir = Some(dir.path().join("cache"));
            cfg.remote.streaming_quality = StreamingQuality::Opus;
            Self {
                client: SubsonicClient::new(&url, "koan", "pw"),
                state: SharedPlayerState::new(),
                dir,
                db,
                cfg,
                track,
                asked,
            }
        }

        fn download(&self) -> Result<PathBuf, String> {
            let (tx, _rx) = crossbeam_channel::unbounded();
            download_from(
                &self.db.conn,
                self.track,
                &|| false,
                &tx,
                &self.state,
                &self.cfg,
                &self.client,
            )
            .expect("not cancelled")
        }

        fn recorded(&self) -> Option<String> {
            queries::get_track_row(&self.db.conn, self.track)
                .unwrap()
                .unwrap()
                .cached_path
        }

        fn asked(&self) -> Vec<String> {
            std::mem::take(&mut *self.asked.lock())
        }
    }

    fn opus() -> Vec<u8> {
        let dir = tempfile::tempdir().unwrap();
        let wav = dir.path().join("tone.wav");
        crate::test_utils::generate_wav_tone(&wav, 48_000, 440.0, 2.0);
        let mut out = Vec::new();
        crate::audio::opus_encode::encode_ogg_opus(&wav, 128, 0, &mut out).unwrap();
        out
    }

    fn is_original(path: &Path) -> bool {
        std::fs::read(path).unwrap().starts_with(b"fLaC")
    }

    #[test]
    fn an_opus_copy_is_fetched_once_and_never_recorded_as_the_download() {
        let f = Fixture::new(900, Answer::Opus(opus()));
        let copy = f.download().unwrap();
        assert!(opus_copies::is_copy(&copy) && copy.starts_with(f.dir.path()));
        assert_eq!(f.recorded(), None);
        assert_eq!(f.asked(), ["/rest/stream"]);
        assert_eq!(f.download().unwrap(), copy);
        assert!(f.asked().is_empty(), "the copy here is played again");
    }

    #[test]
    fn the_original_is_fetched_once_originals_are_wanted_again() {
        let mut f = Fixture::new(900, Answer::Opus(opus()));
        f.download().unwrap();
        f.cfg.remote.streaming_quality = StreamingQuality::Original;
        f.asked();
        let original = f.download().unwrap();
        assert!(is_original(&original));
        assert_eq!(f.recorded().as_deref(), original.to_str());
        assert_eq!(f.asked(), ["/rest/download"]);
    }

    #[test]
    fn a_track_already_downloaded_is_not_fetched_as_a_copy() {
        let mut f = Fixture::new(900, Answer::Opus(opus()));
        f.cfg.remote.streaming_quality = StreamingQuality::Original;
        let original = f.download().unwrap();
        f.cfg.remote.streaming_quality = StreamingQuality::Opus;
        f.asked();
        assert_eq!(f.download().unwrap(), original);
        assert!(f.asked().is_empty());
    }

    #[test]
    fn a_renderer_is_given_the_original_in_place_of_a_copy() {
        let f = Fixture::new(900, Answer::Opus(opus()));
        let copy = f.download().unwrap();
        let row = queries::get_track_row(&f.db.conn, f.track)
            .unwrap()
            .unwrap();
        let item =
            crate::helpers::playlist_items::playlist_items_with(&f.db, &f.cfg, &[row]).remove(0);
        let id = item.id;
        assert_eq!((&item.path, &item.state), (&copy, &ItemState::Ready));
        f.state.add_items(vec![item]);
        assert!(f.state.item_source_on_disk(id).is_some(), "plays here");

        f.state.set_renderer(Some(crate::upnp::Output {
            udn: "uuid:kitchen".into(),
            name: "Kitchen".into(),
            volume: None,
            problem: None,
            kept_off: false,
        }));
        assert!(f.state.item_source_on_disk(id).is_none());
        assert_eq!(f.state.item_state(id), Some(ItemState::Pending));
        assert!(is_original(&f.download().unwrap()));
    }

    #[test]
    fn a_small_lossy_track_is_fetched_as_it_is() {
        let f = Fixture::new(160, Answer::Opus(opus()));
        assert!(is_original(&f.download().unwrap()));
        assert_eq!(f.asked(), ["/rest/download"]);
    }

    #[test]
    fn a_server_that_sends_no_copy_is_asked_for_the_original() {
        let f = Fixture::new(900, Answer::Original);
        let original = f.download().unwrap();
        assert!(is_original(&original) && !opus_copies::is_copy(&original));
        assert_eq!(f.recorded().as_deref(), original.to_str());
        assert_eq!(f.asked().last().unwrap(), "/rest/download");
    }

    #[test]
    fn a_copy_cut_short_is_not_kept() {
        let mut cut = opus();
        cut.truncate(cut.len() / 2);
        let f = Fixture::new(900, Answer::Opus(cut));
        assert!(f.download().is_err());
        assert_eq!(opus_copies::bytes(&f.cfg), 0);
    }
}
