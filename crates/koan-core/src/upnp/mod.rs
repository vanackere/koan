//! Playing to UPnP AV MediaRenderers: network amplifiers and streamers that
//! fetch a URL they are given and decode it themselves.
//!
//! A renderer is this koan's output, the way a USB DAC is. The queue, cursor,
//! history and everything else stay in the `Player`; only the audio goes
//! elsewhere, as the original file, so playback stays bit-perfect up to the
//! renderer's own DAC. Nothing here involves the server.
//!
//! Hand-rolled on std threads and the blocking reqwest koan already uses:
//! eight AVTransport actions, two RenderingControl ones, SSDP and GENA.
//! Sonos players are renderers too, with groups of their own (`sonos`).

pub mod description;
pub mod didl;
pub mod discovery;
pub mod serve;
pub mod session;
pub mod soap;
pub mod sonos;
pub mod stream;
mod xml;

#[cfg(test)]
pub(crate) mod fake;

pub use description::Renderer;

/// The renderer this koan is playing to, as the front ends show it.
#[derive(Debug, Clone, PartialEq)]
pub struct Output {
    pub udn: String,
    pub name: String,
    /// 0–100, when the renderer has a volume control.
    pub volume: Option<u8>,
    /// Why the current track is not playing there, when koan skipped it.
    pub problem: Option<String>,
    /// macOS keeps this app off the local network, so it cannot be told
    /// anything: see `session::Session::kept_off`.
    pub kept_off: bool,
}

impl Output {
    /// What to say is wrong with it, if anything is.
    pub fn trouble(&self) -> Option<String> {
        if self.kept_off {
            return Some("macOS is keeping kōan from it".into());
        }
        self.problem.clone()
    }
}

/// An open session with a renderer, for the player to play to.
///
/// What the renderer is heard to do reaches the player as
/// `PlayerCommand::Renderer`, tagged with the number of the player session it
/// was heard in: `tag`, which the player keeps up to date. An event from a
/// session already over is recognised and dropped.
#[derive(Debug)]
pub struct Connection {
    pub session: session::Session,
    pub tag: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

/// Open a session with `renderer` whose events go to `player`.
pub fn open(
    renderer: Renderer,
    player: &crossbeam_channel::Sender<crate::player::commands::PlayerCommand>,
) -> Result<Connection, String> {
    let tag = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let tx = player.clone();
    let tagged = tag.clone();
    let session = session::Session::open(renderer, move |event| {
        let cmd = crate::player::commands::PlayerCommand::Renderer {
            session: tagged.load(std::sync::atomic::Ordering::Acquire),
            event,
        };
        match &cmd {
            // Only a wake-up: the player reads the loss from the session. It
            // can be raised on the player's own thread, or under the
            // discovery lock, where waiting for room in the channel could
            // never end.
            crate::player::commands::PlayerCommand::Renderer {
                event: session::Event::Gone,
                ..
            } => {
                let _ = tx.try_send(cmd);
            }
            _ => {
                let _ = tx.send(cmd);
            }
        }
    })?;
    Ok(Connection { session, tag })
}

/// Each choice of output, in the order they were made. Opening a session
/// takes a few round trips; one that finishes after a later choice is
/// dropped, so the last one picked is where the music goes.
static CHOICE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Tests hold this lock so that no other test changes the output meanwhile.
#[cfg(test)]
pub(crate) static CHOOSING: parking_lot::ReentrantMutex<()> = parking_lot::ReentrantMutex::new(());

/// Record a choice of output, made now, and return its place. Called when the
/// choice is made, before any work towards it: every output change (a
/// renderer, a local device, the system default) takes one.
pub fn choose() -> u64 {
    #[cfg(test)]
    let _alone = CHOOSING.lock();
    CHOICE.fetch_add(1, std::sync::atomic::Ordering::AcqRel) + 1
}

/// Make the renderer `udn` this koan's output, carrying on from where the
/// music is, unless a later choice was made while the session opened.
/// `choice` is what `choose` returned when this one was picked. Blocks for
/// the few round trips a session takes to open, so call it from a thread
/// nothing is waiting on.
pub fn connect(
    udn: &str,
    choice: u64,
    player: &crossbeam_channel::Sender<crate::player::commands::PlayerCommand>,
) -> Result<(), String> {
    let renderer = discovery::find(udn)
        .ok_or_else(|| "That renderer is no longer on the network.".to_string())?;
    let connection = open(sonos::resolve(renderer)?, player)?;
    // The music stays where it is rather than moving to where it cannot play.
    if connection.session.refused() {
        return Err(format!(
            "macOS isn't letting kōan on the local network, so {} can't be reached.",
            connection.session.renderer().name
        ));
    }
    if CHOICE.load(std::sync::atomic::Ordering::Acquire) != choice {
        log::info!(
            "upnp: {} opened after a later choice of output; not used",
            connection.session.renderer().name
        );
        return Ok(());
    }
    player
        .send(crate::player::commands::PlayerCommand::UseRenderer(Some(
            Box::new(connection),
        )))
        .map_err(|_| "The player has stopped.".to_string())
}

/// Held while kōan changes a Sonos group. Two changes at the same time would
/// conflict, because each would start from a group that the other is changing.
static GROUPING: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

/// Have Sonos room `room` join or leave the group of renderer `udn`. If the
/// coordinator leaves the active group, the remaining rooms continue from
/// the current position. This blocks like `connect` and waits for the
/// speakers to regroup.
pub fn group_room(
    udn: &str,
    room: &str,
    join: bool,
    state: &crate::player::state::SharedPlayerState,
    player: &crossbeam_channel::Sender<crate::player::commands::PlayerCommand>,
) -> Result<(), String> {
    let _one = GROUPING.lock();
    let renderer = discovery::find(udn)
        .ok_or_else(|| "That renderer is no longer on the network.".to_string())?;
    if state.renderer().is_none_or(|r| r.udn != udn) {
        return sonos::regroup(&renderer, room, join).map(|_| ());
    }
    regroup(udn, player, || sonos::regroup(&renderer, room, join))
}

/// Select Sonos room `room` alone. If its group is the active output,
/// remove the other rooms and carry playback over. Otherwise detach `room`
/// from its group and connect to it. `choice` comes from `choose`, as for
/// `connect`. This blocks like `group_room`.
pub fn use_room(
    room: &str,
    choice: u64,
    state: &crate::player::state::SharedPlayerState,
    player: &crossbeam_channel::Sender<crate::player::commands::PlayerCommand>,
) -> Result<(), String> {
    let _one = GROUPING.lock();
    if CHOICE.load(std::sync::atomic::Ordering::Acquire) != choice {
        log::info!("sonos: a later choice of output came while waiting");
        return Ok(());
    }
    let speaker = sonos::room(room)?;
    let with = sonos::players_with(room);
    let playing = state
        .renderer()
        .and_then(|r| discovery::find(&r.udn))
        .filter(|r| r.sonos.as_ref().is_some_and(|s| with.contains(&s.player)));
    match playing {
        Some(_) if with.len() < 2 => Ok(()),
        Some(lead) => regroup(&lead.udn, player, || sonos::alone(&lead, room)),
        None => {
            if with.len() > 1 {
                sonos::regroup(&speaker, room, false)?;
            }
            connect(&speaker.udn, choice, player)
        }
    }
}

/// Run `change` on the active group led by renderer `udn`.
fn regroup(
    udn: &str,
    player: &crossbeam_channel::Sender<crate::player::commands::PlayerCommand>,
    change: impl FnOnce() -> Result<sonos::Regrouped, String>,
) -> Result<(), String> {
    use crate::player::commands::PlayerCommand;
    // Tell the player before and after the change. A coordinator stops when it
    // leaves its group, and the player must not take this for a stop by the
    // listener. The player also records a pause or an output change made
    // meanwhile.
    let tell = |cmd| {
        player
            .send(cmd)
            .map_err(|_| "The player has stopped.".to_string())
    };
    tell(PlayerCommand::Regrouping(udn.to_owned()))?;
    let done = change().and_then(|now| {
        let connection = now.lead.map(|lead| open(lead, player)).transpose()?;
        Ok((now.name, connection.map(Box::new)))
    });
    let (result, now) = match done {
        Ok(now) => (Ok(()), Some(now)),
        Err(e) => (Err(e), None),
    };
    tell(PlayerCommand::Regrouped {
        udn: udn.to_owned(),
        now,
    })?;
    result
}

/// Why the player checks a Sonos group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lookup {
    /// A topology event arrived, or the polling interval elapsed.
    Changed,
    /// The speaker stopped before the end of the track.
    Stopped,
    /// The speaker stopped where the track ends.
    Ended,
}

/// Run `sonos::follow` off the player thread and return the result through
/// `PlayerCommand::Followed` with `lookup` and `why`. `rooms` lists the last
/// known members of `renderer`'s group. `tokens` identify its current and
/// queued tracks.
pub fn follow_group(
    renderer: Renderer,
    rooms: Vec<String>,
    tokens: Vec<String>,
    why: Lookup,
    lookup: u64,
    player: &crossbeam_channel::Sender<crate::player::commands::PlayerCommand>,
) {
    use crate::player::commands::PlayerCommand;
    let tx = player.clone();
    let look = move || {
        let ours = |uri: &str| tokens.iter().any(|t| uri.contains(t.as_str()));
        let now = sonos::follow(&renderer, &rooms, why == Lookup::Stopped, ours)?;
        let connection = now.lead.map(|lead| open(lead, &tx)).transpose()?;
        Ok::<_, String>((now.name, connection.map(Box::new)))
    };
    let tx = player.clone();
    let spawned = std::thread::Builder::new()
        .name("koan-sonos-follow".into())
        .spawn(move || {
            let now = look()
                .inspect_err(|e| log::info!("sonos: could not follow the group: {e}"))
                .ok();
            let _ = tx.send(PlayerCommand::Followed { lookup, why, now });
        });
    if let Err(e) = spawned {
        log::warn!("sonos: could not follow the group: {e}");
        let _ = player.try_send(PlayerCommand::Followed {
            lookup,
            why,
            now: None,
        });
    }
}

/// Set the Sonos room `room` of the group `udn` to the volume recorded by
/// `sonos::want_room_volume`. The other rooms keep their volume.
pub fn set_room_volume(udn: &str, room: &str) -> Result<(), String> {
    let renderer = discovery::find(udn)
        .ok_or_else(|| "That renderer is no longer on the network.".to_string())?;
    sonos::apply_room_volume(&renderer, room)
}

/// How long after launch the renderer used last time is looked for.
const RESUME_WINDOW: std::time::Duration = std::time::Duration::from_secs(6);

/// Go back to the renderer `udn`, used last time, on a thread of its own:
/// look for it for `RESUME_WINDOW`, waking on each change discovery
/// announces, and hand the player an open session as
/// `PlayerCommand::ResumeRenderer` if it turns up idle. The player takes it
/// only if nobody has played anything or picked an output meanwhile.
pub fn resume(
    udn: String,
    player: &crossbeam_channel::Sender<crate::player::commands::PlayerCommand>,
) {
    let choice = CHOICE.load(std::sync::atomic::Ordering::Acquire);
    let player = player.clone();
    let _ = std::thread::Builder::new()
        .name("koan-upnp-resume".into())
        .spawn(move || {
            let _ = player.send(match resume_onto(&udn, RESUME_WINDOW, choice, &player) {
                Some(connection) => {
                    crate::player::commands::PlayerCommand::ResumeRenderer(Box::new(connection))
                }
                None => crate::player::commands::PlayerCommand::ResumeRendererMissed,
            });
        });
}

/// The session `resume` hands over, if the renderer is found within `window`,
/// nothing else has been picked since `choice`, and it is not playing or
/// paused for something else: whatever is driving it, a phone on the same
/// amplifier say, is not taken over by a launch nobody asked for. Still on a
/// track a kōan on this machine sent it, a run that ended without stopping
/// it, it is ours to take back.
fn resume_onto(
    udn: &str,
    window: std::time::Duration,
    choice: u64,
    player: &crossbeam_channel::Sender<crate::player::commands::PlayerCommand>,
) -> Option<Connection> {
    let Some(renderer) = await_renderer(udn, window) else {
        log::info!("upnp: {udn}, used last time, is not on the network; playing here");
        return None;
    };
    let renderer = sonos::resolve(renderer)
        .inspect_err(|e| log::info!("upnp: could not go back to {udn}: {e}"))
        .ok()?;
    if CHOICE.load(std::sync::atomic::Ordering::Acquire) != choice {
        return None;
    }
    match discovery::in_use(&renderer) {
        Some(false) => {}
        Some(true)
            if discovery::playing_uri(&renderer)
                .is_some_and(|uri| left_by_a_run_here(&renderer, &uri)) =>
        {
            log::info!(
                "upnp: {} is still on what a kōan here sent it; taking it back",
                renderer.name
            );
        }
        _ => {
            log::info!(
                "upnp: {}, used last time, is busy or not answering; playing here",
                renderer.name
            );
            return None;
        }
    }
    open(renderer, player)
        .inspect_err(|e| log::info!("upnp: could not go back to {udn}: {e}"))
        .ok()
}

/// Whether a previous koan run on this machine gave `renderer` the local
/// or server URL `uri` and ended without stopping it.
fn left_by_a_run_here(renderer: &Renderer, uri: &str) -> bool {
    served_from_here(renderer, uri) && !still_served(uri) || crate::remote::media::given_here(uri)
}

/// Whether `uri` is one a kōan on this machine served `renderer`: a track's
/// tokenised path (`serve`'s `/t/<token>`) on this machine's address towards
/// it. The port is not compared: every run listens on a new one.
fn served_from_here(renderer: &Renderer, uri: &str) -> bool {
    let Ok(url) = url::Url::parse(uri) else {
        return false;
    };
    let host = |u: &url::Url| {
        u.host_str()
            .and_then(|h| h.parse::<std::net::IpAddr>().ok())
    };
    let Some(here) = host(&renderer.location).and_then(serve::local_ip_towards) else {
        return false;
    };
    let token = url
        .path()
        .strip_prefix("/t/")
        .and_then(|t| t.split('.').next())
        .unwrap_or_default();
    host(&url) == Some(here) && token.len() == 32 && token.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Whether a kōan is still serving `uri`: another one on this machine, a
/// TUI beside the app say, is playing to the renderer, and it is not ours to
/// take. A run that has ended refuses the connection; a live one that has let
/// the track go answers 404.
fn still_served(uri: &str) -> bool {
    use std::io::{Read, Write};
    let Ok(url) = url::Url::parse(uri) else {
        return false;
    };
    let Some(addr) = url
        .socket_addrs(|| Some(80))
        .ok()
        .and_then(|a| a.into_iter().next())
    else {
        return false;
    };
    let timeout = std::time::Duration::from_millis(500);
    let Ok(mut stream) = std::net::TcpStream::connect_timeout(&addr, timeout) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(timeout));
    if write!(stream, "HEAD {} HTTP/1.1\r\nHost: x\r\n\r\n", url.path()).is_err() {
        return false;
    }
    let mut head = [0u8; 12];
    stream.read_exact(&mut head).is_ok() && head.starts_with(b"HTTP/1.1 2")
}

/// The renderer `udn` once discovery has found it, waiting at most `window`.
fn await_renderer(udn: &str, window: std::time::Duration) -> Option<Renderer> {
    let signal = crate::signal::engine_changed();
    let mut seen = signal.generation();
    let deadline = std::time::Instant::now() + window;
    discovery::search();
    loop {
        if let Some(renderer) = discovery::find(udn) {
            return Some(renderer);
        }
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        if left.is_zero() {
            return None;
        }
        seen = signal.wait_until(seen, left);
    }
}

/// Bring the music back to this device's own output.
pub fn disconnect(player: &crossbeam_channel::Sender<crate::player::commands::PlayerCommand>) {
    choose();
    let _ = player.send(crate::player::commands::PlayerCommand::UseRenderer(None));
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A renderer discovery knows is found at once; one it never hears of
    /// is given up on when the window closes, and the music stays here.
    #[test]
    fn a_remembered_renderer_is_found_or_given_up_on() {
        // Its search keeps whatever answers on the network it runs on.
        crate::config::isolate_config_for_tests();
        let fake = fake::FakeRenderer::start("http-get:*:audio/wav:*", true, false);
        let renderer = fake.renderer();
        discovery::remember(renderer.clone(), std::time::Duration::from_secs(60));
        assert_eq!(
            await_renderer(&renderer.udn, std::time::Duration::from_secs(1)).map(|r| r.udn),
            Some(renderer.udn)
        );

        let start = std::time::Instant::now();
        let window = std::time::Duration::from_millis(300);
        assert!(await_renderer("uuid:nowhere", window).is_none());
        assert!(start.elapsed() >= window);
    }

    /// A renderer playing for something else when the app launches is left
    /// to it; an idle one is gone back to.
    #[test]
    fn a_busy_renderer_is_not_taken_at_launch() {
        crate::config::isolate_config_for_tests();
        let fake = fake::FakeRenderer::start("http-get:*:audio/wav:*", true, false);
        let renderer = fake.renderer();
        discovery::remember(renderer.clone(), std::time::Duration::from_secs(60));
        let (tx, _rx) = crossbeam_channel::unbounded();
        let window = std::time::Duration::from_secs(1);
        let now = CHOICE.load(std::sync::atomic::Ordering::Acquire);

        fake.play_foreign("http://phone/track.flac");
        assert!(resume_onto(&renderer.udn, window, now, &tx).is_none());

        // Still on a track a kōan here sent it, from a run that ended
        // without stopping it: ours, taken back.
        let gone = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let gone_port = gone.local_addr().unwrap().port();
        drop(gone);
        fake.play_foreign(&format!(
            "http://127.0.0.1:{gone_port}/t/{}.flac",
            "0a".repeat(16)
        ));
        assert!(resume_onto(&renderer.udn, window, now, &tx).is_some());

        // On a track a kōan here is still serving, a TUI beside the app say:
        // that one's, left alone.
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("t.flac");
        std::fs::write(&file, b"fLaC").unwrap();
        let live = serve::Listener::start(0, Box::new(|_, _| {})).unwrap();
        let token = live.add(serve::Served::File {
            path: file,
            mime: "audio/flac".into(),
        });
        fake.play_foreign(&format!("http://127.0.0.1:{}/t/{token}.flac", live.port()));
        assert!(resume_onto(&renderer.udn, window, now, &tx).is_none());

        fake.press_stop(0);
        assert!(resume_onto(&renderer.udn, window, now, &tx).is_some());
    }

    /// After a crash, koan reconnects to a speaker still playing its server
    /// URL to avoid duplicate playback here. It leaves the speaker alone if
    /// another device supplied the URL.
    #[test]
    fn a_speaker_still_on_our_track_from_the_server_is_gone_back_to() {
        crate::config::isolate_config_for_tests();
        let fake = fake::FakeRenderer::start("http-get:*:audio/wav:*", true, false);
        let renderer = fake.renderer();
        discovery::remember(renderer.clone(), std::time::Duration::from_secs(60));
        let (tx, _rx) = crossbeam_channel::unbounded();
        let window = std::time::Duration::from_secs(1);
        let now = CHOICE.load(std::sync::atomic::Ordering::Acquire);

        // No server listens on port 1, which simulates a kōan run that has
        // ended.
        let ours = "http://127.0.0.1:9/share/ours/1.flac";
        crate::remote::media::note_given_for_tests(ours, 1);
        fake.play_foreign(ours);
        assert!(resume_onto(&renderer.udn, window, now, &tx).is_some());
        fake.play_foreign("http://127.0.0.1:9/share/anothers/1.flac");
        assert!(resume_onto(&renderer.udn, window, now, &tx).is_none());
    }
}
