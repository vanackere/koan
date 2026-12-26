//! An unlisted share (`koanUnlistedShares`) lets a speaker fetch a track from
//! the server without connecting to this device.
//!
//! [`Addresses`] keeps the server round trip off the player thread. The player
//! opens the track when the worker replies, as it does after a download.

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crossbeam_channel::{Receiver, Sender};
use parking_lot::Mutex;

use crate::audio::buffer::StreamInfo;
use crate::db::queries::TrackRow;
use crate::db::{pool, queries};
use crate::helpers;
use crate::remote::client::{SubsonicAuth, SubsonicShare};
use crate::remote::profile::{self, ServerProfile};
use crate::upnp::sonos::Sonos;

/// How long to wait for the server before using the local file. A longer wait
/// delays the start of playback.
pub(super) const PATIENCE: Duration = Duration::from_secs(3);

/// Pause new lookups after a failure so this device can serve tracks
/// without waiting for `PATIENCE`.
const REST: Duration = Duration::from_secs(60);

/// How many lookups may wait for the worker. The player requests only the
/// current and next tracks. The queue fills only if the listener skips many
/// tracks while the server is slow.
const WAITING: usize = 16;

/// How many revocations may wait for the worker. When the queue is full, the
/// share is not revoked and expires on its own.
const ENDING: usize = 64;

/// A track a speaker can fetch from the server. Anyone with the URL can
/// fetch it, so `Offer` omits `Debug` to keep the URL out of logs.
#[derive(Clone, PartialEq)]
pub struct Offer {
    pub url: String,
    pub cover: String,
    /// The file's MIME type.
    pub mime: String,
}

/// The library's metadata for the server's copy of a track.
#[derive(Clone, Debug)]
pub struct Facts {
    /// The extension of the file's container.
    pub extension: &'static str,
    pub info: StreamInfo,
}

impl Facts {
    /// Return `None` for a local library file, a missing remote ID or
    /// insufficient metadata to check playback. A cached download does
    /// not rule out direct playback.
    fn of(row: &TrackRow) -> Option<Self> {
        if row.path.is_some() || row.remote_id.is_none() {
            return None;
        }
        let codec = row.codec.clone()?;
        let (extension, lossless) = match codec.to_ascii_lowercase().as_str() {
            "flac" => ("flac", true),
            "alac" => ("m4a", true),
            "wav" => ("wav", true),
            "aiff" => ("aiff", true),
            "mp3" => ("mp3", false),
            "aac" => ("m4a", false),
            "vorbis" => ("ogg", false),
            _ => return None,
        };
        let bit_depth = row.bit_depth.and_then(|b| u16::try_from(b).ok());
        if lossless && bit_depth.is_none() {
            return None;
        }
        Some(Self {
            extension,
            info: StreamInfo {
                codec,
                sample_rate: u32::try_from(row.sample_rate?).ok().filter(|r| *r > 0)?,
                channels: u16::try_from(row.channels?).ok().filter(|c| *c > 0)?,
                bit_depth,
                bitrate_kbps: row.bitrate.and_then(|b| u32::try_from(b).ok()),
                duration_ms: row.duration_ms.and_then(|d| u64::try_from(d).ok())?,
            },
        })
    }
}

/// Cache which tracks the speaker can play from the server without a
/// download to this device. Each speaker connection has its own cache.
pub struct Direct {
    source: Arc<dyn Source>,
    speaker: Sonos,
    /// Metadata for each track checked so far. `None` rules out direct
    /// playback, so this device needs a local copy.
    known: Mutex<HashMap<i64, Option<Facts>>>,
}

impl std::fmt::Debug for Direct {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Direct")
            .field("speaker", &self.speaker.player)
            .finish_non_exhaustive()
    }
}

impl Direct {
    pub(crate) fn new(source: Arc<dyn Source>, speaker: Sonos) -> Self {
        Self {
            source,
            speaker,
            known: Mutex::default(),
        }
    }

    /// Return metadata for the tracks the speaker can play directly.
    pub fn facts(&self, tracks: &[i64]) -> HashMap<i64, Facts> {
        let unknown: Vec<i64> = {
            let known = self.known.lock();
            let unknown = tracks.iter().filter(|t| !known.contains_key(t));
            unknown.copied().collect()
        };
        if !unknown.is_empty() {
            let mut found = self.source.facts(&unknown);
            let mut known = self.known.lock();
            for track in unknown {
                let facts = found.remove(&track).filter(|f| self.plays(f));
                known.entry(track).or_insert(facts);
            }
        }
        let known = self.known.lock();
        tracks
            .iter()
            .filter_map(|track| Some((*track, known.get(track)?.clone()?)))
            .collect()
    }

    fn plays(&self, facts: &Facts) -> bool {
        let Facts { extension, info } = facts;
        crate::upnp::sonos::mime_for(extension).is_some()
            && self
                .speaker
                .refuses(extension, info.sample_rate, info.channels, info.bit_depth)
                .is_none()
    }

    /// Rule out direct playback for `track` because the renderer has no
    /// usable server URL. This device now needs a local copy.
    pub fn refuse(&self, track: i64) {
        self.known.lock().insert(track, None);
    }

    /// Clear all cached results so the next lookup retries refused tracks.
    pub(crate) fn retry(&self) {
        self.known.lock().clear();
    }
}

/// A source a renderer can use instead of this device.
pub trait Source: Send + Sync {
    /// Return library metadata for the server's files. Omit tracks that
    /// this device must serve.
    fn facts(&self, tracks: &[i64]) -> HashMap<i64, Facts>;
    /// Returns an offer for library track `track`, `Ok(None)` if this device
    /// must serve it, or an error if the lookup fails.
    fn offer(&self, track: i64) -> Result<Option<Offer>, String>;
    /// Revoke `url` when the renderer no longer needs it.
    fn revoke(&self, url: &str) -> Result<(), String>;
}

/// Path prefix for share links.
const PATH: &str = "/share/";

/// Hide share URLs in logs. Anyone with the URL can fetch the track.
pub fn loggable(uri: &str) -> &str {
    if uri.contains(PATH) {
        "a track at a kōan server"
    } else {
        uri
    }
}

/// The koan server this device is signed in to.
pub struct Server;

impl Source for Server {
    fn facts(&self, tracks: &[i64]) -> HashMap<i64, Facts> {
        let cfg = crate::config::Config::cached();
        // If the server profile is unknown, let `offer` check whether
        // the server supports unlisted shares.
        let offers = helpers::subsonic_client(&cfg).is_some_and(|client| {
            profile::probed(client.auth()).is_none_or(|p| p.offers(profile::UNLISTED_SHARES))
        });
        if !offers {
            return HashMap::new();
        }
        let rows = pool::shared()
            .get()
            .and_then(|db| queries::tracks_by_ids(&db.conn, tracks));
        match rows {
            Ok(rows) => rows
                .iter()
                .filter_map(|row| Some((row.id, Facts::of(row)?)))
                .collect(),
            Err(e) => {
                log::warn!("media: could not read track metadata from the library: {e}");
                HashMap::new()
            }
        }
    }

    fn offer(&self, track: i64) -> Result<Option<Offer>, String> {
        if helpers::server_cut_off() || crate::remote::offline::active() {
            return Ok(None);
        }
        let Some(client) = helpers::subsonic_client(&crate::config::Config::cached()) else {
            return Ok(None);
        };
        if !profile_of(client.auth())?.offers(profile::UNLISTED_SHARES) {
            return Ok(None);
        }
        let row = {
            let db = pool::shared().get().map_err(|e| e.to_string())?;
            queries::get_track_row(&db.conn, track).map_err(|e| e.to_string())?
        };
        // Prefer this device's own file. The server's copy may use a sample
        // rate the speaker cannot play. A download matches the server's copy.
        let Some(remote) = row.filter(|r| r.path.is_none()).and_then(|r| r.remote_id) else {
            return Ok(None);
        };
        let share = match client.create_unlisted_share(&remote) {
            Ok(share) => share,
            // An API error means the server replied. Keep trying other tracks.
            Err(crate::remote::client::SubsonicError::Api { message, .. }) => {
                log::info!("media: no address for a speaker: {message}");
                return Ok(None);
            }
            Err(e) => return Err(e.to_string()),
        };
        Ok(offer_of(&share))
    }

    fn revoke(&self, url: &str) -> Result<(), String> {
        let (Some(id), Some(client)) = (
            share_in(url),
            helpers::subsonic_client(&crate::config::Config::cached()),
        ) else {
            return Ok(());
        };
        client.end_unlisted_share(id).map_err(|e| e.to_string())
    }
}

/// Returns the profile of the server, which lists the extensions it offers.
/// Playback can resume before kōan has fetched this profile. In that case,
/// fetch the profile here and wait for `PATIENCE` at most.
fn profile_of(auth: &SubsonicAuth) -> Result<ServerProfile, String> {
    if let Some(known) = profile::probed(auth) {
        return Ok(known);
    }
    let (tx, answer) = crossbeam_channel::bounded(1);
    let auth = auth.clone();
    std::thread::Builder::new()
        .name("koan-media-profile".into())
        .spawn(move || {
            // Sending fails if `profile_of` has stopped waiting. Ignore it.
            let _ = tx.send(profile::for_auth(&auth));
        })
        .map_err(|e| e.to_string())?;
    answer
        .recv_timeout(PATIENCE)
        .ok()
        .flatten()
        .ok_or_else(|| "could not fetch the list of extensions from the server".into())
}

/// Build the track and cover URLs from the server's share URL.
fn offer_of(share: &SubsonicShare) -> Option<Offer> {
    let (page, entry) = (share.url.as_deref()?, share.entry.first()?);
    Some(Offer {
        url: format!("{page}/1.{}", entry.suffix.as_deref()?),
        cover: format!("{page}/1/cover"),
        mime: entry.content_type.clone()?,
    })
}

/// Extract the share id from `url`.
fn share_in(url: &str) -> Option<&str> {
    url.rsplit_once(PATH)?.1.split('/').next()
}

/// Where the renderer can fetch a track.
pub enum Address {
    /// This device.
    Here,
    /// The lookup is in progress. `answered` is called when the lookup ends.
    Pending,
    There(Offer),
}

#[derive(Default)]
struct Asked {
    /// One entry per requested track. `None` means the lookup is pending.
    answers: HashMap<i64, Option<Option<Offer>>>,
    /// When to resume new lookups after an error.
    resting: Option<Instant>,
}

impl Asked {
    fn is_resting(&self) -> bool {
        self.resting.is_some_and(|until| Instant::now() < until)
    }
}

/// Tracks pending lookups and unused URLs. When `Addresses` is dropped, its
/// worker revokes the queued URLs and the URLs that the player never collected,
/// then exits.
pub struct Addresses {
    asked: Arc<Mutex<Asked>>,
    ask: Sender<i64>,
    end: Sender<String>,
}

impl Addresses {
    /// Keep this device's listener on `port` while the addresses are in use.
    /// See [`given_here`].
    pub fn new(source: Arc<dyn Source>, port: u16, answered: impl Fn() + Send + 'static) -> Self {
        let asked = Arc::new(Mutex::new(Asked::default()));
        let (ask, asks) = crossbeam_channel::bounded(WAITING);
        let (end, ends) = crossbeam_channel::bounded(ENDING);
        let spawned = std::thread::Builder::new()
            .name("koan-media".into())
            .spawn({
                let asked = asked.clone();
                move || run(&*source, port, &asked, &asks, &ends, answered)
            });
        if let Err(e) = spawned {
            // The channels are closed, so every track is `Here`.
            log::warn!("media: URL worker failed to start: {e}");
        }
        Self { asked, ask, end }
    }

    /// Returns the source for `track` and requests a URL if needed.
    /// Each call consumes any offer ready for that track.
    pub fn get(&self, track: i64) -> Address {
        let mut asked = self.asked.lock();
        match asked.answers.get(&track) {
            Some(None) => return Address::Pending,
            Some(Some(_)) => {
                return match asked.answers.remove(&track).flatten().flatten() {
                    Some(offer) => Address::There(offer),
                    None => Address::Here,
                };
            }
            None => {}
        }
        if asked.is_resting() || self.ask.try_send(track).is_err() {
            return Address::Here;
        }
        asked.answers.insert(track, None);
        Address::Pending
    }

    /// Allow new lookups immediately, even during the pause that follows a
    /// failed lookup.
    pub fn stop_resting(&self) {
        self.asked.lock().resting = None;
    }

    /// Queue revocation when the renderer drops `url`.
    pub fn end(&self, url: String) {
        // The share expires on its own if the queue is full or has no worker.
        let _ = self.end.try_send(url);
    }

    /// Queue the revocation of the offers that the player never collected.
    pub fn end_unused(&self) {
        self.asked.lock().answers.retain(|_, answer| {
            if let Some(Some(offer)) = answer {
                self.end(std::mem::take(&mut offer.url));
            }
            answer.is_none()
        });
    }
}

fn run(
    source: &dyn Source,
    port: u16,
    asked: &Mutex<Asked>,
    asks: &Receiver<i64>,
    ends: &Receiver<String>,
    answered: impl Fn(),
) {
    // Skip revocation during the pause. URLs expire on their own, and
    // waiting for the server would delay playback requests.
    let end = |url: String| {
        if asked.lock().is_resting() {
            return;
        }
        if let Err(e) = source.revoke(&url) {
            log::info!("media: could not revoke URL: {e}");
        }
    };
    loop {
        // Give playback requests priority over revocations.
        let track = match asks.try_recv() {
            Ok(track) => track,
            Err(_) => crossbeam_channel::select! {
                recv(asks) -> track => match track {
                    Ok(track) => track,
                    Err(_) => break,
                },
                recv(ends) -> url => {
                    if let Ok(url) = url {
                        end(url);
                    }
                    continue;
                }
            },
        };
        // The pause also applies to lookups queued before it: answer them
        // without asking the server.
        let resting = asked.lock().is_resting();
        let offer = match resting {
            true => Ok(None),
            false => source.offer(track),
        };
        // Write the file before taking the `asked` lock: the player takes the
        // same lock and must not wait for the disk.
        if let Ok(Some(offer)) = &offer {
            note_given(&given_file(), &offer.url, port);
        }
        {
            let mut asked = asked.lock();
            let offer = offer.unwrap_or_else(|e| {
                log::warn!(
                    "media: URL lookup failed, pausing new lookups for {}s: {e}",
                    REST.as_secs()
                );
                asked.resting = Some(Instant::now() + REST);
                None
            });
            asked.answers.insert(track, Some(offer));
        }
        answered();
    }
    ends.iter().for_each(end);
    let left = std::mem::take(&mut asked.lock().answers);
    left.into_values()
        .flatten()
        .flatten()
        .for_each(|offer| end(offer.url));
}

/// Four URLs cover the current and next tracks on both outputs during a switch.
const REMEMBERED: usize = 4;

fn given_file() -> PathBuf {
    // Keep tests from writing to the developer's state directory.
    #[cfg(test)]
    let dir = crate::config::config_dir();
    #[cfg(not(test))]
    let dir = crate::places::state();
    dir.join("speaker-addresses")
}

fn digest(url: &str) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(url))
}

/// Save the digest of `url` so the next run recognises it if the speaker
/// keeps playing. The URL itself is secret.
fn note_given(path: &Path, url: &str, port: u16) {
    let before = std::fs::read_to_string(path).unwrap_or_default();
    let lines: Vec<String> = std::iter::once(format!("{port} {}", digest(url)))
        .chain(before.lines().map(str::to_owned))
        .take(REMEMBERED)
        .collect();
    let written = path
        .parent()
        .map_or(Ok(()), std::fs::create_dir_all)
        .and_then(|()| {
            let new = path.with_extension("new");
            std::fs::write(&new, lines.join("\n"))?;
            std::fs::rename(&new, path)
        });
    if let Err(e) = written {
        log::warn!("media: could not save URL digest and port: {e}");
    }
}

#[cfg(test)]
pub(crate) fn note_given_for_tests(url: &str, port: u16) {
    note_given(&given_file(), url, port);
}

/// Checks whether this device offered `uri` and its listener has gone away.
/// If the port still answers, assume another kōan instance still uses the URL.
pub fn given_here(uri: &str) -> bool {
    given_in(&given_file(), uri)
}

fn given_in(path: &Path, uri: &str) -> bool {
    let given = digest(uri);
    let file = std::fs::read_to_string(path).unwrap_or_default();
    file.lines()
        .filter_map(|line| line.split_once(' '))
        .find(|(_, d)| *d == given)
        .and_then(|(port, _)| port.parse::<u16>().ok())
        .is_some_and(|port| {
            let at = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
            TcpStream::connect_timeout(&at, Duration::from_millis(500)).is_err()
        })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn a_track_plays_direct_only_if_its_format_is_known_and_no_file_is_here() {
        let row = TrackRow {
            id: 1,
            album_id: None,
            artist_id: None,
            album_artist_id: None,
            artist_name: String::new(),
            album_artist_name: String::new(),
            album_title: String::new(),
            disc: None,
            track_number: None,
            title: String::new(),
            duration_ms: Some(200_000),
            path: None,
            codec: Some("FLAC".into()),
            sample_rate: Some(44_100),
            bit_depth: Some(16),
            channels: Some(2),
            bitrate: Some(900),
            genre: None,
            source: "remote".into(),
            remote_id: Some("r1".into()),
            cached_path: None,
        };
        let facts = |change: &dyn Fn(&mut TrackRow)| {
            let mut row = row.clone();
            change(&mut row);
            Facts::of(&row).map(|f| f.extension)
        };
        assert_eq!(facts(&|_| {}), Some("flac"));
        assert_eq!(facts(&|r| r.codec = Some("ALAC".into())), Some("m4a"));
        let mp3 = |r: &mut TrackRow| {
            r.codec = Some("MP3".into());
            r.bit_depth = None;
        };
        assert_eq!(facts(&mp3), Some("mp3"), "MP3 has no bit depth");

        assert_eq!(facts(&|r| r.bit_depth = None), None);
        assert_eq!(facts(&|r| r.sample_rate = None), None);
        assert_eq!(facts(&|r| r.codec = Some("Opus".into())), None);
        assert_eq!(facts(&|r| r.path = Some("/music/a.flac".into())), None);
        assert_eq!(facts(&|r| r.remote_id = None), None);
    }

    /// Waits for `go`, then returns an offer or a timeout error.
    #[derive(Default)]
    struct Slow {
        go: AtomicBool,
        fails: AtomicBool,
        asked: AtomicUsize,
        revoked: Mutex<Vec<String>>,
    }

    impl Source for Slow {
        fn facts(&self, _: &[i64]) -> HashMap<i64, Facts> {
            HashMap::new()
        }

        fn offer(&self, track: i64) -> Result<Option<Offer>, String> {
            self.asked.fetch_add(1, Ordering::SeqCst);
            while !self.go.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(2));
            }
            if self.fails.load(Ordering::SeqCst) {
                return Err("timed out".into());
            }
            Ok(Some(Offer {
                url: format!("https://server{PATH}{track}"),
                cover: String::new(),
                mime: "audio/flac".into(),
            }))
        }
        fn revoke(&self, url: &str) -> Result<(), String> {
            self.revoked.lock().push(url.to_owned());
            Ok(())
        }
    }

    fn addresses(source: &Arc<Slow>) -> (Addresses, Receiver<()>) {
        crate::config::isolate_config_for_tests();
        let (tx, rx) = crossbeam_channel::unbounded();
        let answered = move || {
            let _ = tx.send(());
        };
        (Addresses::new(source.clone(), 1, answered), rx)
    }

    const SOON: Duration = Duration::from_secs(5);

    /// A port where no server listens. A port that the test opens and closes
    /// would not be safe: another test could take it.
    const NOBODY: u16 = 1;

    #[test]
    fn a_server_not_asked_yet_is_asked_what_it_offers() {
        let _guard = crate::config::tests::PERSIST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (url, asked) = profile::tests::unread_list("koan", 200);
        let client = crate::remote::client::SubsonicClient::new(&url, "u", "p");
        assert!(profile::probed(client.auth()).is_none());
        let profile = profile_of(client.auth()).unwrap();
        assert_eq!(profile.kind.as_deref(), Some("koan"));
        assert!(asked.load(Ordering::SeqCst) > 0);
    }

    #[test]
    fn a_server_that_does_not_answer_is_an_error() {
        crate::config::isolate_config_for_tests();
        let url = format!("http://127.0.0.1:{NOBODY}");
        let client = crate::remote::client::SubsonicClient::new(&url, "u", "p");
        assert!(profile_of(client.auth()).is_err());
    }

    #[test]
    fn asking_waits_on_nothing_and_each_track_is_asked_for_once() {
        let server = Arc::new(Slow::default());
        let (addresses, answered) = addresses(&server);
        for _ in 0..3 {
            assert!(matches!(addresses.get(7), Address::Pending));
        }
        server.go.store(true, Ordering::SeqCst);
        answered.recv_timeout(SOON).unwrap();
        assert_eq!(server.asked.load(Ordering::SeqCst), 1);
        let Address::There(offer) = addresses.get(7) else {
            panic!("an address");
        };
        assert!(offer.url.ends_with("/7"));
    }

    #[test]
    fn a_server_that_does_not_answer_is_left_alone_for_a_while() {
        let server = Arc::new(Slow::default());
        server.go.store(true, Ordering::SeqCst);
        server.fails.store(true, Ordering::SeqCst);
        let (addresses, answered) = addresses(&server);
        assert!(matches!(addresses.get(1), Address::Pending));
        answered.recv_timeout(SOON).unwrap();
        assert!(matches!(addresses.get(1), Address::Here));
        assert!(matches!(addresses.get(2), Address::Here), "at once");
        assert_eq!(server.asked.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn an_address_nobody_used_is_ended() {
        let server = Arc::new(Slow::default());
        server.go.store(true, Ordering::SeqCst);
        let (addresses, answered) = addresses(&server);
        assert!(matches!(addresses.get(3), Address::Pending));
        answered.recv_timeout(SOON).unwrap();
        addresses.end_unused();
        drop(addresses);
        let deadline = Instant::now() + SOON;
        while server.revoked.lock().is_empty() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(server.revoked.lock().len(), 1);
    }

    /// The server answers after playback moved to another track, or while kōan
    /// quits.
    #[test]
    fn an_address_that_comes_too_late_is_ended() {
        let server = Arc::new(Slow::default());
        let (addresses, _answered) = addresses(&server);
        assert!(matches!(addresses.get(3), Address::Pending));
        addresses.end_unused();
        drop(addresses);
        server.go.store(true, Ordering::SeqCst);
        let deadline = Instant::now() + SOON;
        while server.revoked.lock().is_empty() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(server.revoked.lock().len(), 1);
    }

    /// After one failed lookup, the lookups already queued end without asking
    /// the server.
    #[test]
    fn queued_lookups_do_not_wait_for_a_failing_server() {
        let server = Arc::new(Slow::default());
        server.fails.store(true, Ordering::SeqCst);
        let (addresses, answered) = addresses(&server);
        let asked = 1..=WAITING as i64;
        for track in asked.clone() {
            assert!(matches!(addresses.get(track), Address::Pending));
        }
        for track in 100..=100 + WAITING as i64 {
            addresses.get(track);
        }
        assert!(matches!(addresses.get(999), Address::Here), "queue full");
        server.go.store(true, Ordering::SeqCst);
        for track in asked {
            answered.recv_timeout(SOON).unwrap();
            assert!(matches!(addresses.get(track), Address::Here));
        }
        assert_eq!(server.asked.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn what_a_speaker_was_given_is_known_after_the_run_that_gave_it() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("given");
        let live = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = live.local_addr().unwrap().port();
        let url = format!("https://server{PATH}given-here.flac");
        note_given(&file, &url, NOBODY);
        assert!(given_in(&file, &url));
        note_given(&file, &url, port);
        assert!(!given_in(&file, &url), "a kōan is still playing it");
        assert!(!given_in(&file, &format!("https://server{PATH}other.flac")));
        let kept = std::fs::read_to_string(&file).unwrap();
        assert!(!kept.contains("given-here"), "{kept}");
    }

    #[test]
    fn a_share_gives_its_track_and_its_cover() {
        let share: SubsonicShare = serde_json::from_value(serde_json::json!({
            "id": "ab12", "url": "https://music.example/share/koan/share/ab12",
            "entry": [{"id": "x", "suffix": "flac", "contentType": "audio/flac"}],
        }))
        .unwrap();
        let offer = offer_of(&share).unwrap();
        assert_eq!(
            offer.url,
            "https://music.example/share/koan/share/ab12/1.flac"
        );
        assert_eq!(
            offer.cover,
            "https://music.example/share/koan/share/ab12/1/cover"
        );
        assert_eq!(offer.mime, "audio/flac");
        assert_eq!(share_in(&offer.url), Some("ab12"));
    }

    #[test]
    fn an_address_is_not_logged() {
        assert!(!loggable(&format!("https://server{PATH}secret.flac")).contains("secret"));
        assert_eq!(loggable("http://phone/a.flac"), "http://phone/a.flac");
    }
}
