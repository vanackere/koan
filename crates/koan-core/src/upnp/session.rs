//! Driving one renderer: its transport, its volume, and hearing what it does.
//!
//! An event from the renderer is a reason to look, never a reading. Events
//! arrive late and out of order with respect to the commands koan sends, and
//! AVTransport leaves position out of them altogether, so each one is
//! answered by asking the renderer where it is (`GetTransportInfo` and
//! `GetPositionInfo`) and handing the player that answer.
//!
//! Every answer carries the command epoch it was asked under. The epoch moves
//! once a command has been acknowledged, so an answer asked before the
//! renderer had taken the last command is recognisably stale and dropped.
//!
//! A renderer that refuses a subscription, or sends no initial event after
//! one (GENA requires it), is asked once a second instead, and only while it
//! is playing.
//!
//! A renderer that turns a connection away is gone, as is one that says
//! goodbye. One that cannot be reached may only look gone: a phone just woken
//! has no network for its first seconds. It is asked again for `PATIENCE`,
//! while commands to it fail at once instead of each waiting out a timeout,
//! and is given up on after that. See `Reach`.
//!
//! macOS can also keep the app off the local network while a session is open:
//! its permission is withdrawn, or its bundle is replaced while it runs. The
//! renderer is then as it was, and no number of tries reaches it, so the
//! session is kept (`Session::kept_off`), and tried again when a command, a
//! search or a change of network gives reason to.
//!
//! The renderer reaches this device at an address too, for the music and for
//! its events, and that can change under a session: another Wi-Fi, or the
//! listener losing its port. `check` notices, subscribes again from the new
//! one and says `Event::Moved`, since the URLs handed out are dead.

use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU16, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::thread;
use std::time::{Duration, Instant};

use crossbeam_channel::{Receiver, RecvTimeoutError, Sender};
use parking_lot::Mutex;

use super::description::{Renderer, Service};
use super::serve::{Listener, Served};
use super::soap::{self, SoapError, arg};
use super::{didl, sonos, xml};
use crate::clock::Moment;
use crate::remote::media::{self, Address, Addresses, Direct};

const SUBSCRIPTION_SECONDS: u64 = 1800;
/// How long the initial event may take before the renderer is taken to send
/// none.
const INITIAL_EVENT: Duration = Duration::from_secs(3);
const POLL: Duration = Duration::from_secs(1);
/// How long a renderer that cannot be reached is tried for. Counted while this
/// device is awake, since asleep it is not trying.
const PATIENCE: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 15 });
/// Between tries: soon at first, for a network on its way back.
const RETRY_FIRST: Duration = Duration::from_millis(250);
const RETRY_MOST: Duration = Duration::from_secs(2);
/// Before a subscription that could not be renewed is asked for again.
const RESUBSCRIBE: Duration = Duration::from_secs(60);
/// Group refresh interval during playback in polling mode.
const POLL_GROUPS: Duration = Duration::from_secs(10);
const UNKNOWN_VOLUME: u16 = u16::MAX;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    Playing,
    Paused,
    Stopped,
    /// Between states: loading, buffering, seeking.
    Transitioning,
    NoMedia,
}

impl Transport {
    fn parse(s: &str) -> Self {
        match s.trim() {
            "PLAYING" => Self::Playing,
            "PAUSED_PLAYBACK" | "PAUSED_RECORDING" => Self::Paused,
            "TRANSITIONING" => Self::Transitioning,
            "NO_MEDIA_PRESENT" => Self::NoMedia,
            _ => Self::Stopped,
        }
    }
}

/// Where the renderer is, as it answered.
#[derive(Debug, Clone, PartialEq)]
pub struct Snapshot {
    pub epoch: u64,
    pub transport: Transport,
    pub track_uri: String,
    pub position_ms: Option<u64>,
    pub duration_ms: Option<u64>,
    /// When the answer came back, to extrapolate the position from.
    pub at: Moment,
    /// The first answer after a gap: it could not be reached, or this device
    /// was suspended or changed network. It may not have been able to read
    /// what it was playing meanwhile.
    pub regained: bool,
}

#[derive(Debug, Clone)]
pub enum Event {
    Snapshot(Snapshot),
    Volume(u8),
    /// A topology event or polling deadline calls for a group refresh.
    Groups,
    /// A track URL lookup finished, with or without an offer.
    Addressed,
    /// The renderer stopped answering, or said goodbye on the network. A
    /// reason to check `Session::is_lost`, which says which renderer.
    Gone,
    /// macOS began keeping this app off the network, or let it back. A reason
    /// to read `Session::kept_off`.
    KeptOff,
    /// The renderer reaches this device at another address: the URLs it was
    /// given are dead, and what it plays has to be given to it again.
    Moved,
}

struct Subscription {
    service: Service,
    sid: String,
    renew_at: Moment,
}

/// Whether the renderer answers, as far as this device can tell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Reach {
    Answering,
    /// It could not be reached and is being tried again. Nothing is sent.
    Silent,
    /// Gone, for good: a renderer that comes back is picked again.
    Lost,
}

struct Shared {
    renderer: Renderer,
    http: reqwest::blocking::Client,
    epoch: AtomicU64,
    look: Sender<()>,
    renew: Sender<()>,
    /// It takes subscriptions and sends nothing.
    mute: AtomicBool,
    /// It has no subscription to its transport.
    unsubscribed: AtomicBool,
    /// Whether to poll for the groups, because the renderer sends no topology
    /// events. It may still send other events.
    polling_groups: AtomicBool,
    playing: AtomicBool,
    /// Its volume as last read or heard, `UNKNOWN_VOLUME` until then.
    volume: Arc<AtomicU16>,
    subscriptions: Mutex<Vec<Subscription>>,
    trust: Arc<Trust>,
    /// Where the renderer is, and the listener's port: what `base` is
    /// worked out from.
    host: IpAddr,
    port: Arc<AtomicU16>,
    /// `http://ip:port`, as the renderer reaches the listener.
    base: Mutex<String>,
    /// The next answer is the first after a gap: see `Snapshot::regained`.
    gap: AtomicBool,
    /// A stop that did not reach it.
    stop_owed: AtomicBool,
    closed: AtomicBool,
    reach: AtomicU8,
    /// It cannot be reached because macOS keeps this app off the network.
    kept_off: AtomicBool,
    /// Stands in for a network that is down.
    #[cfg(test)]
    cut_off: Arc<AtomicBool>,
    /// Stands in for macOS being why.
    #[cfg(test)]
    refusing: AtomicBool,
    on_event: Arc<dyn Fn(Event) + Send + Sync>,
}

/// Which `NOTIFY`s to believe. The listener is open to the whole network,
/// so only events carrying a SID this session subscribed under are read, and
/// while a subscription is being made, before its SID is known, only as a
/// reason to look.
#[derive(Default)]
struct Trust {
    sids: Mutex<Vec<String>>,
    subscribing: AtomicBool,
}

pub struct Session {
    shared: Arc<Shared>,
    listener: Listener,
    sink: Vec<Option<String>>,
    /// Server URL requests and replies.
    addresses: Addresses,
    /// Direct playback cache for Sonos. `None` for other renderers.
    direct: Option<Arc<Direct>>,
    /// Server URLs the renderer may still play.
    at_server: Mutex<Vec<String>>,
    /// Set when the renderer fails to play from the server. While it is set, the
    /// session serves local files. `retry_server` clears it.
    server_failed: AtomicBool,
    stop: Sender<()>,
    gone: u64,
}

impl Session {
    /// Open a session with `renderer`: start the listener, read what it
    /// plays, and subscribe to its events.
    pub fn open(
        renderer: Renderer,
        on_event: impl Fn(Event) + Send + Sync + 'static,
    ) -> Result<Self, String> {
        let host: IpAddr = renderer
            .location
            .host_str()
            .and_then(|h| h.trim_matches(['[', ']']).parse().ok())
            .ok_or_else(|| format!("{} has no address", renderer.name))?;
        let ip = super::serve::local_ip_towards(host)
            .ok_or_else(|| format!("no route to {}", renderer.name))?;

        let on_event: Arc<dyn Fn(Event) + Send + Sync> = Arc::new(on_event);
        let (look_tx, look_rx) = crossbeam_channel::bounded::<()>(1);
        let (renew_tx, renew_rx) = crossbeam_channel::bounded::<()>(1);
        let seen = Arc::new(AtomicBool::new(false));
        let trust = Arc::new(Trust::default());
        let volume = Arc::new(AtomicU16::new(UNKNOWN_VOLUME));
        let listener = {
            let look = look_tx.clone();
            let on_event = on_event.clone();
            let seen = seen.clone();
            let trust = trust.clone();
            let heard = volume.clone();
            let sonos_player = renderer.sonos.as_ref().map(|s| s.player.clone());
            let port = crate::config::Config::cached().playback.renderer_port;
            Listener::start(
                port,
                Box::new(move |sid, body| {
                    let known = trust.sids.lock().iter().any(|s| s == sid);
                    if !known && !trust.subscribing.load(Ordering::Acquire) {
                        return;
                    }
                    let change = parse_notify(&body);
                    // A topology event does not prove that transport events
                    // arrive.
                    if !change.groups {
                        seen.store(true, Ordering::Release);
                    }
                    // While kōan sets the rooms one by one, the group volume is
                    // not final. See `Shared::is_settling`.
                    let settling = sonos_player
                        .as_deref()
                        .is_some_and(sonos::is_setting_volume);
                    if let Some(volume) = change.volume.filter(|_| known && !settling) {
                        heard.store(u16::from(volume), Ordering::Release);
                        on_event(Event::Volume(volume));
                    }
                    if change.transport {
                        let _ = look.try_send(());
                    }
                    if change.groups && known {
                        on_event(Event::Groups);
                    }
                }),
            )
            .map_err(|e| format!("cannot listen for {}: {e}", renderer.name))?
        };
        let base = base_url(ip, listener.port());
        {
            let renew = renew_tx.clone();
            listener.on_moved(move || {
                let _ = renew.try_send(());
            });
        }

        let http = soap::client();
        let sink = renderer
            .connection_manager
            .as_ref()
            .and_then(|cm| soap::call(&http, cm, "GetProtocolInfo", &[]).ok())
            .and_then(|args| arg(&args, "Sink").map(didl::sink_mimes))
            .unwrap_or_default();
        log::info!(
            "upnp: {} plays {}",
            renderer.name,
            if sink.is_empty() {
                "anything it is given (no protocol info)".to_string()
            } else {
                sink.iter()
                    .map(|m| m.as_deref().unwrap_or("*"))
                    .collect::<Vec<_>>()
                    .join(", ")
            }
        );

        let shared = Arc::new(Shared {
            renderer,
            http,
            epoch: AtomicU64::new(0),
            look: look_tx,
            renew: renew_tx,
            mute: AtomicBool::new(false),
            unsubscribed: AtomicBool::new(false),
            polling_groups: AtomicBool::new(false),
            playing: AtomicBool::new(false),
            volume: volume.clone(),
            subscriptions: Mutex::new(Vec::new()),
            trust,
            host,
            port: listener.port_now(),
            base: Mutex::new(base),
            gap: AtomicBool::new(false),
            stop_owed: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            reach: AtomicU8::new(Reach::Answering as u8),
            kept_off: AtomicBool::new(false),
            #[cfg(test)]
            cut_off: Default::default(),
            #[cfg(test)]
            refusing: AtomicBool::new(false),
            on_event: on_event.clone(),
        });

        let services: Vec<Service> = std::iter::once(shared.renderer.av_transport.clone())
            .chain(shared.volume_service().cloned())
            .chain(shared.renderer.sonos.as_ref().map(|s| s.topology.clone()))
            .collect();
        shared.trust.subscribing.store(true, Ordering::Release);
        for (i, service) in services.into_iter().enumerate() {
            match shared.subscribe(&service) {
                Ok(sub) => shared.subscriptions.lock().push(sub),
                Err(e) => {
                    log::info!("upnp: {} refused a subscription: {e}", shared.renderer.name);
                    if i == 0 {
                        shared.unsubscribed.store(true, Ordering::Release);
                    }
                    shared.lost_topology(&service);
                }
            }
        }
        shared.trust.subscribing.store(false, Ordering::Release);

        // A renderer saying goodbye is gone, whether or not anything was
        // being sent to it.
        let gone = {
            let weak = Arc::downgrade(&shared);
            super::discovery::on_gone(&shared.renderer.udn, move || {
                if let Some(shared) = weak.upgrade() {
                    shared.lost();
                }
            })
        };

        // Kept rather than sent: nothing plays to this renderer yet, and an
        // event now would land on whatever output the player has before it.
        if let Some(v) = shared.volume() {
            volume.store(u16::from(v), Ordering::Release);
        }

        let server = Arc::new(media::Server);
        let addresses = ask_through(server.clone(), &shared, listener.port());
        let direct = direct_from(server, &shared);
        let (stop_tx, stop_rx) = crossbeam_channel::bounded::<()>(1);
        spawn_watcher(shared.clone(), look_rx, seen, on_event, stop_rx.clone());
        spawn_renewer(shared.clone(), renew_rx, stop_rx);
        {
            let mut open = OPEN.lock();
            open.retain(|s| s.strong_count() > 0);
            // What an earlier session still owes this renderer would stop
            // what this one plays.
            for earlier in open.iter().filter_map(Weak::upgrade) {
                if earlier.renderer.udn == shared.renderer.udn {
                    earlier.stop_owed.store(false, Ordering::Release);
                }
            }
            open.push(Arc::downgrade(&shared));
        }

        Ok(Self {
            shared,
            listener,
            sink,
            addresses,
            direct,
            at_server: Mutex::new(Vec::new()),
            server_failed: AtomicBool::new(false),
            stop: stop_tx,
            gone,
        })
    }

    pub fn renderer(&self) -> &Renderer {
        &self.shared.renderer
    }

    /// The MIME type to serve a file with this extension as, or `None` when
    /// the renderer says it cannot play it.
    pub fn mime_for(&self, extension: &str) -> Option<&'static str> {
        if self.shared.renderer.sonos.is_some() {
            return sonos::mime_for(extension);
        }
        didl::choose_mime(extension, &self.sink)
    }

    /// Return the reason a file or stream in a supported format exceeds a
    /// known renderer limit, or `None` if all checks pass.
    pub fn refuses(
        &self,
        extension: &str,
        rate: u32,
        channels: u16,
        bits: Option<u16>,
    ) -> Option<String> {
        self.shared
            .renderer
            .sonos
            .as_ref()?
            .refuses(extension, rate, channels, bits)
    }

    /// The renderer's known format limits for `extension`.
    pub fn limits(&self, extension: &str) -> Option<sonos::Limits> {
        self.shared.renderer.sonos.as_ref()?.limits(extension)
    }

    #[cfg(test)]
    pub(crate) fn set_source(&mut self, source: Arc<dyn media::Source>) {
        self.addresses = ask_through(source.clone(), &self.shared, self.listener.port());
        self.direct = direct_from(source, &self.shared);
    }

    /// Return the token, track URL and cover URL for `track` as `serve` does.
    /// Prefer the server for Sonos and fall back to the local file at `path`.
    /// A pending lookup returns `None`, so retry on `Event::Addressed`.
    ///
    /// Sonos speakers often use a separate network that allows outbound
    /// connections but blocks access to this device. Other renderers share
    /// this device's network, making it the nearer source.
    pub fn serve_track(
        &self,
        track: Option<i64>,
        path: &std::path::Path,
        mime: &str,
        extension: &str,
    ) -> Option<(String, String, String)> {
        match self.serve_from_server(track, mime) {
            Address::Pending => None,
            Address::There(offer) => Some((offer.url.clone(), offer.url, offer.cover)),
            Address::Here => Some(self.serve(path, mime, extension)),
        }
    }

    /// Return the server's offer for `track` if its MIME type matches
    /// `mime`, `Address::Pending` during lookup or `Address::Here` if
    /// the renderer cannot use a server URL.
    pub fn serve_from_server(&self, track: Option<i64>, mime: &str) -> Address {
        let address = track
            .filter(|_| {
                self.shared.renderer.sonos.is_some() && !self.server_failed.load(Ordering::Acquire)
            })
            .map_or(Address::Here, |track| self.addresses.get(track));
        match address {
            Address::There(offer) if offer.mime == mime => {
                self.at_server.lock().push(offer.url.clone());
                Address::There(offer)
            }
            // A different MIME type may mean a different file.
            Address::There(offer) => {
                self.addresses.end(offer.url);
                Address::Here
            }
            other => other,
        }
    }

    /// Return the Sonos playback cache unless the speaker failed to play
    /// from the server. `retry_server` enables direct playback again.
    pub fn direct(&self) -> Option<Arc<Direct>> {
        self.direct
            .clone()
            .filter(|_| !self.server_failed.load(Ordering::Acquire))
    }

    /// Whether `token` is a server URL this session holds.
    pub fn is_at_server(&self, token: &str) -> bool {
        self.at_server.lock().iter().any(|url| url == token)
    }

    /// Whether this session holds any server URLs.
    pub fn was_sent_to_server(&self) -> bool {
        !self.at_server.lock().is_empty()
    }

    /// Serve local files after the renderer fails to play from the server.
    /// `retry_server` ends this.
    pub fn give_up_on_server(&self) {
        log::info!(
            "upnp: {} could not play from the server. Serving local files",
            self.shared.renderer.name
        );
        self.server_failed.store(true, Ordering::Release);
    }

    /// Request the next track from the server again. Called when the renderer
    /// cannot fetch local files from this device either. Without this call,
    /// playback would stay blocked until the session closes.
    pub fn retry_server(&self) {
        if self.server_failed.swap(false, Ordering::AcqRel) {
            log::info!(
                "upnp: {} cannot fetch local files either. The next track will come from the server",
                self.shared.renderer.name
            );
        }
        self.addresses.stop_resting();
        if let Some(direct) = &self.direct {
            direct.retry();
        }
    }

    /// Revoke the server URLs that are not in `tokens`.
    fn end_addresses(&self, tokens: &[&str]) {
        self.addresses.end_unused();
        self.at_server.lock().retain(|url| {
            let kept = tokens.contains(&url.as_str());
            if !kept {
                self.addresses.end(url.clone());
            }
            kept
        });
    }

    /// Serve `path` and return its token, its URL and its cover's URL.
    pub fn serve(
        &self,
        path: &std::path::Path,
        mime: &str,
        extension: &str,
    ) -> (String, String, String) {
        self.offer(
            Served::File {
                path: path.to_path_buf(),
                mime: mime.to_string(),
            },
            extension,
        )
    }

    /// Serve a processed stream, its cover read from `art`. Returns as
    /// `serve` does.
    pub fn serve_stream(
        &self,
        pipe: Arc<super::stream::Pipe>,
        art: &std::path::Path,
        extension: &str,
    ) -> (String, String, String) {
        self.offer(
            Served::Stream {
                pipe,
                art: art.to_path_buf(),
            },
            extension,
        )
    }

    fn offer(&self, served: Served, extension: &str) -> (String, String, String) {
        let token = self.listener.add(served);
        let base = self.shared.base.lock();
        let url = format!("{base}/t/{token}.{extension}");
        let art = format!("{base}/art/{token}");
        (token, url, art)
    }

    /// How much of what `token` names the renderer has been sent, following on
    /// from the share `from` of a file.
    pub fn sent(&self, token: &str, from: f64) -> Option<super::serve::Sent> {
        self.listener.sent(token, from)
    }

    /// Stop serving every token but these, ending their connections.
    pub fn retain(&self, tokens: &[&str]) {
        self.end_addresses(tokens);
        self.listener.retain(tokens);
    }

    /// Stop serving every token but these, leaving connections open on
    /// them to finish.
    pub fn revoke(&self, tokens: &[&str]) {
        self.end_addresses(tokens);
        self.listener.revoke(tokens);
    }

    /// The token in a URL this session handed out, at whichever address it
    /// then had: a token is random, and names one track wherever it is. A
    /// server URL is its own token.
    pub fn token_of<'a>(&self, uri: &'a str) -> Option<&'a str> {
        if self.is_at_server(uri) {
            return Some(uri);
        }
        let (_, path) = uri.strip_prefix("http://")?.split_once('/')?;
        let token = path.strip_prefix("t/")?.split('.').next()?;
        (token.len() == 32 && token.bytes().all(|b| b.is_ascii_hexdigit())).then_some(token)
    }

    /// Report a connection problem for a local `token` until the renderer
    /// requests a track here. Return `None` after that or for a server URL.
    pub fn unreached(&self, token: &str) -> Option<String> {
        (!self.is_at_server(token) && !self.listener.fetched()).then(|| {
            format!(
                "{} cannot fetch music from this device ({}): a firewall or a separate network blocks the connection",
                self.shared.renderer.name,
                self.shared.base.lock().trim_start_matches("http://")
            )
        })
    }

    /// Whether the renderer requested the track for `token` from this device.
    pub fn fetched(&self, token: &str) -> bool {
        self.listener.fetched_token(token)
    }

    /// It turned a connection away, said goodbye on the network, or could not
    /// be reached for `PATIENCE`: nothing more is sent to it.
    pub fn is_lost(&self) -> bool {
        self.shared.reach() == Reach::Lost
    }

    /// Whether a command would be sent: not while the renderer cannot be
    /// reached, nor once it is lost.
    pub fn answers(&self) -> bool {
        self.shared.reach() == Reach::Answering
    }

    /// It cannot be reached because macOS keeps this app off the local
    /// network, as last found.
    pub fn kept_off(&self) -> bool {
        self.shared.kept_off.load(Ordering::Acquire)
    }

    /// `kept_off`, found out now if the renderer is not answering.
    pub(crate) fn refused(&self) -> bool {
        // Without a volume to read, opening the session asked it nothing
        // that says whether it answers.
        if self.shared.renderer.rendering_control.is_none() {
            let id = [("InstanceID", "0")];
            let service = &self.shared.renderer.av_transport;
            let _ = self.shared.ask(service, "GetTransportInfo", &id);
        }
        !self.answers() && self.shared.refused()
    }

    /// This device may have missed something: ask the renderer where it is,
    /// and renew the subscriptions its events come by.
    pub fn check(&self) {
        self.shared.check();
    }

    /// Cut the renderer off, or put it back, as this device's network going
    /// and coming would.
    #[cfg(test)]
    pub(crate) fn cut_off(&self, off: bool) {
        self.shared.cut_off.store(off, Ordering::Release);
    }

    /// As `cut_off`, with macOS the one refusing.
    #[cfg(test)]
    pub(crate) fn keep_off(&self, off: bool) {
        self.let_back(!off);
        self.cut_off(off);
    }

    /// macOS allows the app again, or not, whether or not the renderer can
    /// be reached.
    #[cfg(test)]
    pub(crate) fn let_back(&self, back: bool) {
        self.shared.refusing.store(!back, Ordering::Release);
    }

    /// The switch `cut_off` works, which outlasts the session.
    #[cfg(test)]
    pub(crate) fn cut_off_switch(&self) -> Arc<AtomicBool> {
        self.shared.cut_off.clone()
    }

    /// As `check_open` does, for this session alone.
    #[cfg(test)]
    pub(crate) fn check_after_gap(&self) {
        self.shared.check_after_gap();
    }

    #[cfg(test)]
    pub(crate) fn listener(&self) -> &Listener {
        &self.listener
    }

    pub fn epoch(&self) -> u64 {
        self.shared.epoch.load(Ordering::Acquire)
    }

    /// Ask the renderer where it is, and hand the answer to the player.
    pub fn look(&self) {
        let _ = self.shared.look.try_send(());
    }

    pub fn set_uri(&self, uri: &str, metadata: &str) -> Result<(), SoapError> {
        self.shared.stop_owed.store(false, Ordering::Release);
        self.transport(
            "SetAVTransportURI",
            &[("CurrentURI", uri), ("CurrentURIMetaData", metadata)],
        )
    }

    pub fn set_next(&self, uri: &str, metadata: &str) -> Result<(), SoapError> {
        self.transport(
            "SetNextAVTransportURI",
            &[("NextURI", uri), ("NextURIMetaData", metadata)],
        )
    }

    pub fn play(&self) -> Result<(), SoapError> {
        self.shared.playing.store(true, Ordering::Release);
        self.transport("Play", &[("Speed", "1")])
    }

    pub fn pause(&self) -> Result<(), SoapError> {
        self.shared.playing.store(false, Ordering::Release);
        self.transport("Pause", &[])
    }

    /// Stop. If the renderer cannot be reached it is stopped once it can be,
    /// even with this session closed by then: it may have minutes buffered.
    pub fn stop(&self) -> Result<(), SoapError> {
        self.shared.playing.store(false, Ordering::Release);
        // Owed before it is tried, so an answer in between finds it.
        self.shared.stop_owed.store(true, Ordering::Release);
        let result = self.transport("Stop", &[]);
        if !matches!(result, Err(SoapError::Unreachable(_))) || self.is_lost() {
            self.shared.stop_owed.store(false, Ordering::Release);
        }
        result
    }

    pub fn seek(&self, position_ms: u64) -> Result<(), SoapError> {
        self.transport(
            "Seek",
            &[
                ("Unit", "REL_TIME"),
                ("Target", &soap::format_time(position_ms)),
            ],
        )
    }

    /// Its volume, 0–100, as last read or heard; `None` when it has no
    /// volume control or has not said.
    pub fn volume(&self) -> Option<u8> {
        match self.shared.volume.load(Ordering::Acquire) {
            UNKNOWN_VOLUME => None,
            v => Some(v as u8),
        }
    }

    pub fn set_volume(&self, volume: u8) -> Result<(), SoapError> {
        self.reachable()?;
        let volume = volume.min(100);
        if let Some(sonos) = &self.shared.renderer.sonos
            && !sonos::players_with(&sonos.player).is_empty()
        {
            self.shared
                .volume
                .store(u16::from(volume), Ordering::Release);
            let shared = self.shared.clone();
            sonos::set_group_volume(&sonos.player, volume, move || shared.tell_volume());
            return Ok(());
        }
        // kōan does not know the rooms, so let Sonos set the volume of each
        // room. Do not take a snapshot at volume 0: it would lose the balance
        // between the rooms.
        if let Some(group) = self.shared.group_volume() {
            let id = ("InstanceID", "0");
            if self.volume() != Some(0) {
                self.shared.ask(group, "SnapshotGroupVolume", &[id])?;
            }
            let level = volume.to_string();
            let args = [id, ("DesiredVolume", level.as_str())];
            self.shared.ask(group, "SetGroupVolume", &args)?;
            self.shared
                .volume
                .store(u16::from(volume), Ordering::Release);
            return Ok(());
        }
        let Some(rc) = &self.shared.renderer.rendering_control else {
            return Ok(());
        };
        self.shared
            .volume
            .store(u16::from(volume), Ordering::Release);
        let args = [
            ("InstanceID", "0"),
            ("Channel", "Master"),
            ("DesiredVolume", &volume.to_string()),
        ];
        self.shared.ask(rc, "SetVolume", &args).map(|_| ())
    }

    /// An error once the renderer has failed to answer at all. Nothing more is
    /// sent until it does: each attempt would hold the player for a timeout,
    /// and a skip is three of them.
    fn reachable(&self) -> Result<(), SoapError> {
        if self.answers() {
            return Ok(());
        }
        // A session macOS keeps off tries again only when there is reason to.
        if self.kept_off() {
            self.look();
        }
        Err(SoapError::Unreachable(format!(
            "{} is not answering",
            self.shared.renderer.name
        )))
    }

    /// Run an AVTransport action, and move the epoch once the renderer has
    /// taken it.
    fn transport(&self, action: &str, args: &[(&str, &str)]) -> Result<(), SoapError> {
        self.reachable()?;
        let mut full = vec![("InstanceID", "0")];
        full.extend_from_slice(args);
        let service = &self.shared.renderer.av_transport;
        let result = self.shared.ask(service, action, &full);
        self.shared.epoch.fetch_add(1, Ordering::AcqRel);
        if let Err(e) = &result {
            log::warn!("upnp: {}: {e}", self.shared.renderer.name);
        }
        result.map(|_| ())
    }
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("renderer", &self.shared.renderer.name)
            .field("base", &*self.shared.base.lock())
            .finish()
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::Release);
        let _ = self.stop.try_send(());
        self.end_addresses(&[]);
        super::discovery::forget_gone(self.gone);
        // Unsubscribe off this thread: the renderer may be gone, and whoever
        // closed the session is not waiting on its answer.
        let shared = self.shared.clone();
        let _ = thread::Builder::new()
            .name("koan-upnp-close".into())
            .spawn(move || {
                for sub in shared.subscriptions.lock().drain(..) {
                    let _ = shared
                        .http
                        .request(method("UNSUBSCRIBE"), sub.service.events.clone())
                        .header("SID", &sub.sid)
                        .send();
                }
            });
    }
}

/// Create a direct playback cache for `source` if the renderer is a
/// Sonos player. Return `None` for other renderers.
fn direct_from(source: Arc<dyn media::Source>, shared: &Shared) -> Option<Arc<Direct>> {
    let speaker = shared.renderer.sonos.clone()?;
    Some(Arc::new(Direct::new(source, speaker)))
}

/// Ask `source` for addresses, and tell the player as each answer arrives.
fn ask_through(source: Arc<dyn media::Source>, shared: &Arc<Shared>, port: u16) -> Addresses {
    let on_event = shared.on_event.clone();
    Addresses::new(source, port, move || on_event(Event::Addressed))
}

fn method(name: &str) -> reqwest::Method {
    reqwest::Method::from_bytes(name.as_bytes()).expect("valid method")
}

/// The sessions open, for `check_open`.
static OPEN: Mutex<Vec<Weak<Shared>>> = Mutex::new(Vec::new());

/// `Session::check` for every session open: the app was suspended, or this
/// device moved to another network, and what a renderer sent meanwhile may not
/// have arrived.
pub fn check_open() {
    let open: Vec<_> = OPEN.lock().iter().filter_map(Weak::upgrade).collect();
    for shared in open {
        shared.check_after_gap();
    }
}

/// `http://ip:port`, as a renderer reaches the listener.
fn base_url(ip: IpAddr, port: u16) -> String {
    match ip {
        IpAddr::V6(v6) => format!("http://[{v6}]:{port}"),
        IpAddr::V4(v4) => format!("http://{v4}:{port}"),
    }
}

impl Shared {
    fn reach(&self) -> Reach {
        match self.reach.load(Ordering::Acquire) {
            0 => Reach::Answering,
            1 => Reach::Silent,
            _ => Reach::Lost,
        }
    }

    /// Move from one reach to another; `false` if it was not `from`.
    fn move_reach(&self, from: Reach, to: Reach) -> bool {
        self.reach
            .compare_exchange(from as u8, to as u8, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// Whether `service` is the one that says how the rooms are grouped.
    fn is_topology(&self, service: &Service) -> bool {
        let sonos = self.renderer.sonos.as_ref();
        sonos.is_some_and(|s| s.topology == *service)
    }

    /// Start polling for the groups if `service`, which has stopped sending
    /// events, is the topology service.
    fn lost_topology(&self, service: &Service) {
        if self.is_topology(service) {
            self.polling_groups.store(true, Ordering::Release);
            let _ = self.look.try_send(());
        }
    }

    /// Say once that the renderer is gone.
    fn lost(&self) {
        let before = self.reach.swap(Reach::Lost as u8, Ordering::AcqRel);
        if before != Reach::Lost as u8 && !self.closed.load(Ordering::Acquire) {
            log::info!("upnp: {} is gone", self.renderer.name);
            (self.on_event)(Event::Gone);
        }
    }

    /// The renderer could not be reached: have the watcher try it again.
    fn unanswered(&self) {
        if self.move_reach(Reach::Answering, Reach::Silent) {
            log::info!(
                "upnp: {} cannot be reached; trying it for {}s",
                self.renderer.name,
                PATIENCE.as_secs()
            );
            let _ = self.look.try_send(());
        }
    }

    fn check(&self) {
        // The renewer looks once it is done, but not at a renderer that does
        // not answer it.
        let _ = self.renew.try_send(());
        if self.kept_off.load(Ordering::Acquire) {
            let _ = self.look.try_send(());
        }
    }

    /// Whether macOS is what keeps the renderer out of reach, asked now; as
    /// last found where there is no telling, as with no network.
    fn refused(&self) -> bool {
        #[cfg(test)]
        return self.refusing.load(Ordering::Acquire);
        #[cfg(not(test))]
        super::discovery::refused_now().unwrap_or_else(|| self.kept_off.load(Ordering::Acquire))
    }

    fn set_kept_off(&self, off: bool) {
        if self.kept_off.swap(off, Ordering::AcqRel) != off && !self.closed.load(Ordering::Acquire)
        {
            if off {
                log::warn!(
                    "upnp: macOS keeps this app off the local network; {} stays the output",
                    self.renderer.name
                );
            }
            (self.on_event)(Event::KeptOff);
        }
    }

    fn check_after_gap(&self) {
        self.gap.store(true, Ordering::Release);
        self.check();
    }

    /// Take the address the renderer now reaches this device at. `true` if it
    /// is another one than before.
    fn readdress(&self) -> bool {
        let Some(ip) = super::serve::local_ip_towards(self.host) else {
            return false;
        };
        let now = base_url(ip, self.port.load(Ordering::Acquire));
        let mut base = self.base.lock();
        if *base == now {
            return false;
        }
        log::info!(
            "upnp: {} is served from {now}, not {base}",
            self.renderer.name
        );
        *base = now;
        true
    }

    fn polling(&self) -> bool {
        self.mute.load(Ordering::Acquire) || self.unsubscribed.load(Ordering::Acquire)
    }

    /// Run an action, and note what a failure to connect says about the
    /// renderer.
    fn ask(
        &self,
        service: &Service,
        action: &str,
        args: &[(&str, &str)],
    ) -> Result<Vec<(String, String)>, SoapError> {
        #[cfg(test)]
        if self.cut_off.load(Ordering::Acquire) {
            self.unanswered();
            return Err(SoapError::Unreachable("cut off".into()));
        }
        let result = soap::call(&self.http, service, action, args);
        match &result {
            Err(SoapError::Refused(_)) => self.lost(),
            Err(SoapError::Unreachable(_)) => self.unanswered(),
            _ => {}
        }
        result
    }

    /// Ask a renderer that could not be reached where it is until it answers,
    /// and say what it answered; `None` once it is given up on or the session
    /// is over. A stop it is owed is sent first, and outlasts the session.
    /// With macOS the one refusing it is not given up on: after `PATIENCE` it
    /// is tried once for each `look`, and for `PATIENCE` again once macOS lets
    /// the app back.
    fn win_back(&self, look: &Receiver<()>, stop: &Receiver<()>) -> Option<Snapshot> {
        self.set_kept_off(self.refused());
        let mut since = Instant::now();
        let mut gap = RETRY_FIRST;
        self.gap.store(true, Ordering::Release);
        loop {
            let answer = self.snapshot();
            // Before any other command is let through, which it would undo.
            if answer.is_ok() && self.stop_owed.swap(false, Ordering::AcqRel) {
                let id = [("InstanceID", "0")];
                let _ = self.ask(&self.renderer.av_transport, "Stop", &id);
                self.epoch.fetch_add(1, Ordering::AcqRel);
            }
            match answer {
                Ok(snapshot)
                    if self.move_reach(Reach::Silent, Reach::Answering)
                        || self.reach() == Reach::Answering =>
                {
                    log::info!("upnp: {} answers again", self.renderer.name);
                    self.set_kept_off(false);
                    super::discovery::set_blocked(false);
                    // Its events went nowhere meanwhile, and it may have
                    // dropped the subscriptions for it.
                    let _ = self.renew.try_send(());
                    return Some(snapshot);
                }
                _ if self.reach() == Reach::Lost => return None,
                _ => {}
            }
            if since.elapsed() >= PATIENCE {
                let was = self.kept_off.load(Ordering::Acquire);
                let closed = self.closed.load(Ordering::Acquire);
                let refused = !closed && self.refused();
                self.set_kept_off(refused);
                if refused {
                    crossbeam_channel::select! {
                        recv(look) -> _ => {}
                        recv(stop) -> _ => {}
                    }
                    continue;
                }
                if closed || !was {
                    self.lost();
                    return None;
                }
                since = Instant::now();
                gap = RETRY_FIRST;
            }
            if self.closed.load(Ordering::Acquire) {
                if !self.stop_owed.load(Ordering::Acquire) {
                    return None;
                }
                thread::sleep(gap);
            } else if stop.recv_timeout(gap) != Err(RecvTimeoutError::Timeout) {
                continue;
            }
            gap = (gap * 2).min(RETRY_MOST);
        }
    }

    fn subscribe(&self, service: &Service) -> Result<Subscription, String> {
        let response = self
            .http
            .request(method("SUBSCRIBE"), service.events.clone())
            .header("CALLBACK", format!("<{}/events/>", self.base.lock()))
            .header("NT", "upnp:event")
            .header("TIMEOUT", format!("Second-{SUBSCRIPTION_SECONDS}"))
            .send()
            .and_then(|r| r.error_for_status())
            .map_err(|e| e.to_string())?;
        let sub = subscription(service, &response)?;
        self.trust.sids.lock().push(sub.sid.clone());
        Ok(sub)
    }

    fn renew(&self, sub: &Subscription) -> Result<Subscription, String> {
        let response = self
            .http
            .request(method("SUBSCRIBE"), sub.service.events.clone())
            .header("SID", &sub.sid)
            .header("TIMEOUT", format!("Second-{SUBSCRIPTION_SECONDS}"))
            .send()
            .and_then(|r| r.error_for_status())
            .map_err(|e| e.to_string())?;
        let renewed = subscription(&sub.service, &response)?;
        // A renewal usually keeps its SID; one that does not ends the old.
        let mut sids = self.trust.sids.lock();
        sids.retain(|s| *s != sub.sid);
        sids.push(renewed.sid.clone());
        drop(sids);
        Ok(renewed)
    }

    fn snapshot(&self) -> Result<Snapshot, SoapError> {
        let epoch = self.epoch.load(Ordering::Acquire);
        let id = [("InstanceID", "0")];
        let service = &self.renderer.av_transport;
        let info = self.ask(service, "GetTransportInfo", &id)?;
        let position = self.ask(service, "GetPositionInfo", &id)?;
        Ok(Snapshot {
            epoch,
            transport: Transport::parse(arg(&info, "CurrentTransportState").unwrap_or_default()),
            track_uri: arg(&position, "TrackURI").unwrap_or_default().to_string(),
            position_ms: arg(&position, "RelTime").and_then(soap::parse_time),
            duration_ms: arg(&position, "TrackDuration")
                .and_then(soap::parse_time)
                .filter(|d| *d > 0),
            at: Moment::now(),
            regained: self.gap.swap(false, Ordering::AcqRel),
        })
    }

    /// Whether kōan is setting the volume of a group room by room. Until it
    /// ends, the group volume that Sonos reports is not the requested volume.
    fn is_settling(&self) -> bool {
        let sonos = self.renderer.sonos.as_ref();
        sonos.is_some_and(|s| sonos::is_setting_volume(&s.player))
    }

    /// Read the volume and report it, unless the volume was set or reported
    /// while this read was in progress.
    fn tell_volume(&self) {
        let before = self.volume.load(Ordering::Acquire);
        let Some(volume) = self.volume() else {
            return;
        };
        let held = &self.volume;
        let now = u16::from(volume);
        if !self.is_settling()
            && held
                .compare_exchange(before, now, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            (self.on_event)(Event::Volume(volume));
        }
    }

    /// The Sonos group volume service, if the renderer offers it.
    fn group_volume(&self) -> Option<&Service> {
        self.renderer.sonos.as_ref()?.group_volume.as_ref()
    }

    fn volume_service(&self) -> Option<&Service> {
        self.group_volume()
            .or(self.renderer.rendering_control.as_ref())
    }

    fn volume(&self) -> Option<u8> {
        let service = self.volume_service()?;
        let args = if self.group_volume().is_some() {
            self.ask(service, "GetGroupVolume", &[("InstanceID", "0")])
        } else {
            let channel = [("InstanceID", "0"), ("Channel", "Master")];
            self.ask(service, "GetVolume", &channel)
        }
        .ok()?;
        arg(&args, "CurrentVolume")?
            .parse::<u32>()
            .ok()
            .map(|v| v.min(100) as u8)
    }
}

fn subscription(
    service: &Service,
    response: &reqwest::blocking::Response,
) -> Result<Subscription, String> {
    let header = |name: &str| {
        response
            .headers()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    };
    let sid = header("SID").ok_or("no SID in the reply")?;
    let seconds = header("TIMEOUT")
        .and_then(|t| {
            t.trim()
                .strip_prefix("Second-")
                .and_then(|s| s.parse().ok())
        })
        .unwrap_or(SUBSCRIPTION_SECONDS)
        .max(30);
    Ok(Subscription {
        service: service.clone(),
        sid,
        // Renewed at half its lifetime, so one failed attempt leaves time
        // for another.
        renew_at: Moment::now() + Duration::from_secs(seconds / 2),
    })
}

fn spawn_watcher(
    shared: Arc<Shared>,
    look: Receiver<()>,
    seen: Arc<AtomicBool>,
    on_event: Arc<dyn Fn(Event) + Send + Sync>,
    stop: Receiver<()>,
) {
    let spawned = thread::Builder::new()
        .name("koan-upnp-watch".into())
        .spawn(move || {
            let started = Instant::now();
            let mut asked_groups = started;
            loop {
                let polling = shared.polling();
                let wait = if polling {
                    shared.playing.load(Ordering::Acquire).then_some(POLL)
                } else if !seen.load(Ordering::Acquire) {
                    Some(INITIAL_EVENT.saturating_sub(started.elapsed()))
                } else if shared.polling_groups.load(Ordering::Acquire) {
                    shared
                        .playing
                        .load(Ordering::Acquire)
                        .then_some(POLL_GROUPS)
                } else {
                    None
                };
                let woke = crossbeam_channel::select! {
                    recv(look) -> r => r.is_ok(),
                    recv(stop) -> _ => false,
                    default(wait.unwrap_or(Duration::from_secs(3600))) => wait.is_some(),
                };
                if shared.closed.load(Ordering::Acquire) {
                    if shared.stop_owed.load(Ordering::Acquire) {
                        shared.win_back(&look, &stop);
                    }
                    return;
                }
                if !woke {
                    continue;
                }
                if !polling && !seen.load(Ordering::Acquire) && started.elapsed() >= INITIAL_EVENT {
                    log::info!(
                        "upnp: {} sent no events; asking it once a second while playing",
                        shared.renderer.name
                    );
                    shared.mute.store(true, Ordering::Release);
                }
                match shared.reach() {
                    Reach::Answering => {}
                    Reach::Lost => continue,
                    Reach::Silent => {
                        if let Some(snapshot) = shared.win_back(&look, &stop) {
                            on_event(Event::Snapshot(snapshot));
                        }
                        if shared.closed.load(Ordering::Acquire) {
                            return;
                        }
                        continue;
                    }
                }
                match shared.snapshot() {
                    Ok(snapshot) => on_event(Event::Snapshot(snapshot)),
                    Err(e) => log::debug!("upnp: {}: {e}", shared.renderer.name),
                }
                // The renderer sends no events, so poll for volume changes. A
                // room that joins the group also changes the volume.
                if polling
                    && !shared.is_settling()
                    && let Some(v) = shared.volume()
                    && shared.volume.swap(u16::from(v), Ordering::AcqRel) != u16::from(v)
                {
                    on_event(Event::Volume(v));
                }
                if (polling || shared.polling_groups.load(Ordering::Acquire))
                    && shared.renderer.sonos.is_some()
                    && asked_groups.elapsed() >= POLL_GROUPS
                {
                    asked_groups = Instant::now();
                    on_event(Event::Groups);
                }
            }
        });
    if let Err(e) = spawned {
        log::warn!("upnp: could not start the watcher: {e}");
    }
}

/// Renews each subscription at half its life, and all of them when told to on
/// `renew`.
fn spawn_renewer(shared: Arc<Shared>, renew: Receiver<()>, stop: Receiver<()>) {
    let spawned = thread::Builder::new()
        .name("koan-upnp-renew".into())
        .spawn(move || {
            loop {
                let next = shared.subscriptions.lock().iter().map(|s| s.renew_at).min();
                let wait = next
                    .map(|at| at.since(Moment::now()))
                    .unwrap_or(Duration::from_secs(3600));
                let all = crossbeam_channel::select! {
                    recv(renew) -> _ => true,
                    recv(stop) -> _ => return,
                    default(wait) => false,
                };
                if shared.closed.load(Ordering::Acquire) {
                    return;
                }
                let mut moved = false;
                if all {
                    // An address is only worth taking on a network the
                    // renderer is on, so it is asked for something first. One
                    // that does not answer is being tried by the watcher,
                    // which has this done once it does.
                    let id = [("InstanceID", "0")];
                    let _ = shared.ask(&shared.renderer.av_transport, "GetTransportInfo", &id);
                    if shared.reach() != Reach::Answering {
                        continue;
                    }
                    moved = shared.readdress();
                    if moved {
                        (shared.on_event)(Event::Moved);
                    }
                }
                let now = Moment::now();
                let due: Vec<Subscription> = {
                    let mut subs = shared.subscriptions.lock();
                    let (due, keep) = subs.drain(..).partition(|s| all || s.renew_at <= now);
                    *subs = keep;
                    due
                };
                for sub in due {
                    // A renderer that rebooted has forgotten the SID, and one
                    // told of another address sends to it only what is
                    // subscribed from there.
                    let renewed = if moved {
                        shared.subscribe(&sub.service)
                    } else {
                        shared
                            .renew(&sub)
                            .or_else(|_| shared.subscribe(&sub.service))
                    };
                    let transport = sub.service == shared.renderer.av_transport;
                    let kept = match renewed {
                        Ok(s) => {
                            if transport {
                                shared.unsubscribed.store(false, Ordering::Release);
                            }
                            if shared.is_topology(&sub.service) {
                                shared.polling_groups.store(false, Ordering::Release);
                            }
                            s
                        }
                        Err(e) => {
                            log::info!("upnp: no events from {}: {e}", shared.renderer.name);
                            shared.lost_topology(&sub.service);
                            if transport {
                                shared.unsubscribed.store(true, Ordering::Release);
                                let _ = shared.look.try_send(());
                            }
                            Subscription {
                                renew_at: Moment::now() + RESUBSCRIBE,
                                ..sub
                            }
                        }
                    };
                    shared.subscriptions.lock().push(kept);
                }
                if all {
                    // What happened before the renewals went through, which a
                    // renewed subscription does not repeat.
                    let _ = shared.look.try_send(());
                    if shared.renderer.sonos.is_some() {
                        (shared.on_event)(Event::Groups);
                    }
                    if let Some(volume) = shared.volume()
                        && !shared.is_settling()
                        && shared.volume.swap(u16::from(volume), Ordering::AcqRel)
                            != u16::from(volume)
                    {
                        (shared.on_event)(Event::Volume(volume));
                    }
                }
            }
        });
    if let Err(e) = spawned {
        log::warn!("upnp: could not start subscription renewal: {e}");
    }
}

#[derive(Debug, Default, PartialEq)]
pub(crate) struct Change {
    /// Something about the transport moved: the state or the track.
    pub transport: bool,
    pub volume: Option<u8>,
    /// A `ZoneGroupState` notification prompts a fresh household lookup.
    pub groups: bool,
}

/// Read a GENA `NOTIFY` body: a property set whose `LastChange` holds an
/// escaped `<Event>` document.
pub(crate) fn parse_notify(body: &str) -> Change {
    let mut change = Change::default();
    let Ok(set) = xml::parse(body) else {
        return change;
    };
    for property in set.children_named("property") {
        // Sonos sends `GroupVolume` outside `LastChange`.
        if let Some(volume) = property
            .child_text("GroupVolume")
            .and_then(|v| v.parse::<u32>().ok())
        {
            change.volume = Some(volume.min(100) as u8);
        }
        change.groups |= property.child("ZoneGroupState").is_some();
        let Some(last) = property.child("LastChange") else {
            continue;
        };
        let Ok(event) = xml::parse(last.text.trim()) else {
            continue;
        };
        for instance in event.children_named("InstanceID") {
            for var in &instance.children {
                match var.name.as_str() {
                    "TransportState" | "CurrentTrackURI" | "AVTransportURI" => {
                        change.transport = true;
                    }
                    "Volume" if var.attr("channel").is_none_or(|c| c == "Master") => {
                        change.volume = var
                            .attr("val")
                            .and_then(|v| v.parse::<u32>().ok())
                            .map(|v| v.min(100) as u8);
                    }
                    _ => {}
                }
            }
        }
    }
    change
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wrap(event: &str) -> String {
        format!(
            "<?xml version=\"1.0\"?><e:propertyset xmlns:e=\"urn:schemas-upnp-org:event-1-0\"><e:property><LastChange>{}</LastChange></e:property></e:propertyset>",
            xml::escape(event)
        )
    }

    #[test]
    fn a_transport_change_asks_for_a_look() {
        let change = parse_notify(&wrap(include_str!("fixtures/lastchange-avt.xml")));
        assert_eq!(
            change,
            Change {
                transport: true,
                ..Change::default()
            }
        );
    }

    #[test]
    fn a_volume_change_carries_the_master_volume() {
        let change = parse_notify(&wrap(include_str!("fixtures/lastchange-rc.xml")));
        assert_eq!(
            change,
            Change {
                volume: Some(37),
                ..Change::default()
            }
        );
    }

    #[test]
    fn a_sonos_group_sends_its_volume_bare() {
        let body = r#"<e:propertyset xmlns:e="urn:schemas-upnp-org:event-1-0"><e:property><GroupVolume>31</GroupVolume></e:property><e:property><GroupMute>0</GroupMute></e:property></e:propertyset>"#;
        assert_eq!(
            parse_notify(body),
            Change {
                volume: Some(31),
                ..Change::default()
            }
        );
    }

    #[test]
    fn a_sonos_household_says_its_groups_changed() {
        let body = r#"<e:propertyset xmlns:e="urn:schemas-upnp-org:event-1-0"><e:property><ZoneGroupState>&lt;ZoneGroupState/&gt;</ZoneGroupState></e:property></e:propertyset>"#;
        assert_eq!(
            parse_notify(body),
            Change {
                groups: true,
                ..Change::default()
            }
        );
    }

    #[test]
    fn garbage_is_no_change() {
        assert_eq!(parse_notify("not xml <"), Change::default());
    }

    #[test]
    fn transport_states_parse() {
        assert_eq!(Transport::parse("PLAYING"), Transport::Playing);
        assert_eq!(Transport::parse("PAUSED_PLAYBACK"), Transport::Paused);
        assert_eq!(Transport::parse("STOPPED"), Transport::Stopped);
        assert_eq!(Transport::parse("NO_MEDIA_PRESENT"), Transport::NoMedia);
    }
}
