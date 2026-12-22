//! `koanMediaUrl` lets a speaker fetch a track from the server without
//! connecting to this device.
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

use crate::db::{pool, queries};
use crate::helpers;
use crate::remote::profile;

/// How long to wait for the server before using the local file. A longer wait
/// delays the start of playback.
pub(super) const PATIENCE: Duration = Duration::from_secs(3);

/// How long to pause new lookups after an error so this device serves tracks
/// without waiting for `PATIENCE`.
const REST: Duration = Duration::from_secs(60);

/// A track at the server, for a speaker to fetch. Whoever holds the address
/// can fetch it, so this has no `Debug` to print one.
#[derive(Clone, PartialEq)]
pub struct Offer {
    pub url: String,
    pub cover: String,
    /// The file's MIME type.
    pub mime: String,
}

/// A source a renderer can use instead of this device.
pub trait Source: Send + Sync {
    /// Returns a URL for library track `track`, `Ok(None)` if this device must
    /// serve it, or an error if the lookup fails.
    fn offer(&self, track: i64) -> Result<Option<Offer>, String>;
    /// Revoke `url` when the renderer no longer needs it.
    fn revoke(&self, url: &str) -> Result<(), String>;
}

/// The path every address has on the server.
const PATH: &str = "/rest/koanMedia/";

/// Returns `uri` for logging, hiding media URLs because anyone with the URL can
/// fetch the track.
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
    fn offer(&self, track: i64) -> Result<Option<Offer>, String> {
        let Some(profile) = profile::current().filter(|p| p.offers(profile::MEDIA_URL)) else {
            return Ok(None);
        };
        if helpers::server_cut_off() || crate::remote::offline::active() {
            return Ok(None);
        }
        let row = {
            let db = pool::shared().get().map_err(|e| e.to_string())?;
            queries::get_track_row(&db.conn, track).map_err(|e| e.to_string())?
        };
        // The server's copy may differ from this device's own file and use a
        // rate the speaker cannot play. A download matches the server's copy.
        let Some(remote) = row.filter(|r| r.path.is_none()).and_then(|r| r.remote_id) else {
            return Ok(None);
        };
        let Some(client) = helpers::subsonic_client(&crate::config::Config::cached()) else {
            return Ok(None);
        };
        let made = match client.koan_media_url(&remote) {
            Ok(made) => made,
            // The server replied, even if it has no file.
            Err(crate::remote::client::SubsonicError::Api { message, .. }) => {
                log::info!("media: no address for a speaker: {message}");
                return Ok(None);
            }
            Err(e) => return Err(e.to_string()),
        };
        // Prefer the advertised URL because the speaker may not reach the
        // address this device uses.
        let base = profile
            .url
            .filter(|u| !u.is_empty())
            .unwrap_or_else(|| client.base_url().to_owned());
        let base = base.trim_end_matches('/');
        Ok(Some(Offer {
            url: format!("{base}{}", made.path),
            cover: format!("{base}{}", made.cover_path),
            mime: made.content_type,
        }))
    }

    fn revoke(&self, url: &str) -> Result<(), String> {
        let (Some(at), Some(client)) = (
            url.find(PATH),
            helpers::subsonic_client(&crate::config::Config::cached()),
        ) else {
            return Ok(());
        };
        client
            .koan_revoke_media_url(&url[at..])
            .map_err(|e| e.to_string())
    }
}

/// Where a track is to be fetched from.
pub enum Address {
    /// This device.
    Here,
    /// Not known yet: `answered` is called when it is.
    Pending,
    There(Offer),
}

#[derive(Default)]
struct Asked {
    /// Each track asked about: `None` until the answer arrives.
    answers: HashMap<i64, Option<Option<Offer>>>,
    /// When to resume new lookups after an error.
    resting: Option<Instant>,
}

impl Asked {
    fn is_resting(&self) -> bool {
        self.resting.is_some_and(|until| Instant::now() < until)
    }
}

/// Tracks pending requests and unused URLs. When `Addresses` drops, its worker
/// drains the revocation queue before exiting.
pub struct Addresses {
    asked: Arc<Mutex<Asked>>,
    ask: Sender<i64>,
    end: Sender<String>,
}

impl Addresses {
    /// `port` is where this device's own listener answers for as long as the
    /// addresses are in use: see [`given_here`].
    pub fn new(source: Arc<dyn Source>, port: u16, answered: impl Fn() + Send + 'static) -> Self {
        let asked = Arc::new(Mutex::new(Asked::default()));
        let (ask, asks) = crossbeam_channel::unbounded();
        let (end, ends) = crossbeam_channel::unbounded();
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

    /// Returns the source for `track`, requesting a URL if needed. Each offer
    /// goes to the caller once.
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
        if asked.is_resting() || self.ask.send(track).is_err() {
            return Address::Here;
        }
        asked.answers.insert(track, None);
        Address::Pending
    }

    /// Queue revocation when the renderer drops `url`.
    pub fn end(&self, url: String) {
        // Closed only when there was no thread, and then none was given.
        let _ = self.end.send(url);
    }

    /// Queue revocation of offers nobody collected.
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
    // URLs expire on their own, so skip revocation during the pause to avoid
    // waiting for the server.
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
        let offer = source.offer(track);
        {
            let mut asked = asked.lock();
            let offer = match offer {
                Ok(offer) => {
                    asked.resting = None;
                    offer
                }
                Err(e) => {
                    log::warn!(
                        "media: URL lookup failed, pausing new lookups for {}s: {e}",
                        REST.as_secs()
                    );
                    asked.resting = Some(Instant::now() + REST);
                    None
                }
            };
            if let Some(offer) = &offer {
                note_given(&given_file(), &offer.url, port);
            }
            asked.answers.insert(track, Some(offer));
        }
        answered();
    }
    ends.iter().for_each(end);
}

/// Four URLs cover the current and next tracks on both outputs during a switch.
const REMEMBERED: usize = 4;

fn given_file() -> PathBuf {
    // In tests `places` points to the developer's state directory.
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

/// Record `url` so the next run recognises it if this run ends without stopping
/// the speaker. Store only its digest because the URL is secret.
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

/// Checks whether an earlier run offered `uri` on this device. A live listener
/// marks the URL as still in use by another kōan instance.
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

    /// A server that answers when let, or not at all.
    #[derive(Default)]
    struct Slow {
        go: AtomicBool,
        fails: AtomicBool,
        asked: AtomicUsize,
        revoked: Mutex<Vec<String>>,
    }

    impl Source for Slow {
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

    /// A port nothing answers on: one just let go may be another test's next.
    const NOBODY: u16 = 1;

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
    fn an_address_is_not_logged() {
        assert!(!loggable(&format!("https://server{PATH}secret.flac")).contains("secret"));
        assert_eq!(loggable("http://phone/a.flac"), "http://phone/a.flac");
    }
}
