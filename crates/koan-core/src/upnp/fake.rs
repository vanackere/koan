//! A renderer in a thread, for tests: enough AVTransport, RenderingControl,
//! ConnectionManager and GENA to be driven the way a real one is.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;

use parking_lot::Mutex;
use url::Url;

use super::description::{
    AV_TRANSPORT, CONNECTION_MANAGER, GROUP_RENDERING_CONTROL, RENDERING_CONTROL, Renderer,
    Service, ZONE_GROUP_TOPOLOGY,
};
use super::serve::read_request;
use super::xml;

#[derive(Debug, Default)]
pub struct State {
    pub transport: &'static str,
    pub uri: String,
    pub next_uri: String,
    pub position_ms: u64,
    pub volume: u8,
    /// Every action, in order, with its arguments.
    pub actions: Vec<(String, Vec<(String, String)>)>,
    /// URLs it fetched, and how many bytes came back. A stream is counted
    /// once it ends.
    pub fetched: Vec<(String, usize)>,
    /// The body of the last stream it was sent, as far as it has read.
    pub streamed: Vec<u8>,
    callbacks: Vec<String>,
}

/// A Sonos household with each group's player IDs and description URLs,
/// coordinator first.
pub type Household = Arc<Mutex<Vec<Vec<(String, String)>>>>;

pub struct FakeRenderer {
    pub state: Arc<Mutex<State>>,
    port: u16,
    pub sink: &'static str,
    pub gapless: bool,
    pub events: bool,
    /// Go on reporting the previous URI after a new one is set, as Kodi
    /// does while it opens the new one.
    pub lag: std::sync::atomic::AtomicBool,
    /// Ignore a seek unless playing, as several renderers do while they
    /// open a file.
    pub seeks_only_playing: std::sync::atomic::AtomicBool,
    /// Fault `SetNextAVTransportURI`, as Kodi does while it opens a file.
    pub refuses_next: std::sync::atomic::AtomicBool,
    /// Fault this many `SetAVTransportURI`s, as a renderer that is busy.
    pub refuses_uri: std::sync::atomic::AtomicUsize,
    /// Hang up on a file after this many bytes, as a network that goes would
    /// have it; 0 reads all of it.
    pub reads: std::sync::atomic::AtomicUsize,
    /// Simulate a firewall that allows replies but blocks track requests
    /// and events.
    pub cut_off: std::sync::atomic::AtomicBool,
    /// Drop every connection.
    pub away: std::sync::atomic::AtomicBool,
    /// Acknowledge `Play` but stay stopped to simulate a failed fetch.
    pub silent: std::sync::atomic::AtomicBool,
    /// Refuse `Play` after a pause to simulate Sonos dropping a stream
    /// without `Content-Length`.
    pub drops_streams: std::sync::atomic::AtomicBool,
    /// Switched off: the port is closed, so nothing connects.
    off: std::sync::atomic::AtomicBool,
    subscribed: std::sync::atomic::AtomicUsize,
    stale_uri: Mutex<Option<String>>,
    /// The Sonos player it stands in for, and its `ZoneGroupState`.
    player: Mutex<String>,
    groups: Mutex<String>,
    household: Mutex<Option<Household>>,
}

impl FakeRenderer {
    pub fn start(sink: &'static str, gapless: bool, events: bool) -> Arc<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let fake = Arc::new(Self {
            state: Arc::new(Mutex::new(State {
                transport: "NO_MEDIA_PRESENT",
                volume: 20,
                ..Default::default()
            })),
            port,
            sink,
            gapless,
            events,
            lag: Default::default(),
            seeks_only_playing: Default::default(),
            refuses_next: Default::default(),
            refuses_uri: Default::default(),
            reads: Default::default(),
            cut_off: Default::default(),
            away: Default::default(),
            silent: Default::default(),
            drops_streams: Default::default(),
            off: Default::default(),
            subscribed: Default::default(),
            stale_uri: Default::default(),
            player: Default::default(),
            groups: Default::default(),
            household: Default::default(),
        });
        let serving = fake.clone();
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                if serving.off.load(std::sync::atomic::Ordering::Acquire) {
                    // Dropping the listener closes the port.
                    return;
                }
                if serving.away.load(std::sync::atomic::Ordering::Acquire) {
                    continue;
                }
                let fake = serving.clone();
                thread::spawn(move || fake.handle(stream));
            }
        });
        fake
    }

    fn url(&self, path: &str) -> Url {
        Url::parse(&format!("http://127.0.0.1:{}{path}", self.port)).unwrap()
    }

    pub fn renderer(&self) -> Renderer {
        let service = |kind: &str, name: &str| Service {
            service_type: kind.to_string(),
            control: self.url(&format!("/{name}/control")),
            events: self.url(&format!("/{name}/event")),
            scpd: self.url(&format!("/{name}/scpd")),
        };
        Renderer {
            udn: format!("uuid:fake-{}", self.port),
            name: "Fake Amp".into(),
            manufacturer: "Test".into(),
            model: "F1".into(),
            location: self.url("/desc.xml"),
            av_transport: service(AV_TRANSPORT, "avt"),
            rendering_control: Some(service(RENDERING_CONTROL, "rc")),
            connection_manager: Some(service(CONNECTION_MANAGER, "cm")),
            gapless: self.gapless,
            openhome: false,
            sonos: None,
        }
    }

    /// `renderer`, as the device describes itself.
    fn description(&self) -> String {
        let r = self.renderer();
        let services: String = [
            Some(&r.av_transport),
            r.rendering_control.as_ref(),
            r.connection_manager.as_ref(),
        ]
        .into_iter()
        .flatten()
        .map(|s| {
            format!(
                "<service><serviceType>{}</serviceType><controlURL>{}</controlURL><eventSubURL>{}</eventSubURL><SCPDURL>{}</SCPDURL></service>",
                s.service_type,
                s.control.path(),
                s.events.path(),
                s.scpd.path()
            )
        })
        .collect();
        format!(
            "<root><device><deviceType>urn:schemas-upnp-org:device:MediaRenderer:1</deviceType><friendlyName>{}</friendlyName><manufacturer>{}</manufacturer><modelName>{}</modelName><UDN>{}</UDN><serviceList>{services}</serviceList></device></root>",
            r.name, r.manufacturer, r.model, r.udn
        )
    }

    /// Return the fake as Sonos player `player` with groups from `set_groups`.
    pub fn sonos(&self, player: &str, s2: bool) -> Renderer {
        let service = |kind: &str, name: &str| Service {
            service_type: kind.to_string(),
            control: self.url(&format!("/{name}/control")),
            events: self.url(&format!("/{name}/event")),
            scpd: self.url(&format!("/{name}/scpd")),
        };
        *self.player.lock() = player.to_string();
        Renderer {
            udn: format!("uuid:{player}_MR"),
            name: player.to_string(),
            sonos: Some(super::sonos::Sonos {
                player: player.to_string(),
                topology: service(ZONE_GROUP_TOPOLOGY, "zgt"),
                group_volume: Some(service(GROUP_RENDERING_CONTROL, "grc")),
                generation: if s2 {
                    sonos_mgr::Generation::S2
                } else {
                    sonos_mgr::Generation::S1
                },
            }),
            ..self.renderer()
        }
    }

    /// Share group changes with the other speakers in `household`.
    pub fn live_in(&self, household: Household) {
        *self.household.lock() = Some(household);
    }

    /// Leave the current group. Join the group of `lead`, or start a new group
    /// if `lead` is `None`.
    fn move_to(&self, lead: Option<&str>) {
        let household = self.household.lock().clone().expect("a household");
        let mut groups = household.lock();
        let me = self.player.lock().clone();
        let mut moved = None;
        for group in groups.iter_mut() {
            if let Some(at) = group.iter().position(|(p, _)| *p == me) {
                moved = Some(group.remove(at));
            }
        }
        groups.retain(|g| !g.is_empty());
        let moved = moved.expect("in a group");
        match lead {
            Some(lead) => groups
                .iter_mut()
                .find(|g| g[0].0 == lead)
                .expect("a group to join")
                .push(moved),
            None => groups.push(vec![moved]),
        }
        drop(groups);
        // A player that leaves a group stops playing.
        self.state.lock().transport = "STOPPED";
    }

    /// Make `lead` the group's coordinator.
    fn hand_over(&self, lead: &str) {
        let household = self.household.lock().clone().expect("a household");
        for group in household.lock().iter_mut() {
            if let Some(at) = group.iter().position(|(p, _)| p == lead) {
                group.swap(0, at);
            }
        }
    }

    /// Simulate removing this speaker in the Sonos app. If it led the
    /// group, `other` takes over at the same URI and position.
    pub fn taken_out(&self, other: &Self) {
        self.hand_group_to(other);
        self.notify_transport();
        for speaker in [self, other] {
            speaker.send(
                "<e:property><ZoneGroupState>&lt;ZoneGroupState/&gt;</ZoneGroupState></e:property>",
            );
        }
    }

    /// Like `taken_out`, but sends no event.
    pub fn hand_group_to(&self, other: &Self) {
        let household = self.household.lock().clone().expect("a household");
        let led = household
            .lock()
            .iter()
            .any(|g| g[0].0 == *self.player.lock());
        if led {
            let (uri, at) = {
                let s = self.state.lock();
                (s.uri.clone(), s.position_ms)
            };
            let mut s = other.state.lock();
            (s.uri, s.position_ms, s.transport) = (uri, at, "PLAYING");
        }
        self.move_to(None);
    }

    fn zone_group_state(&self) -> String {
        let Some(household) = self.household.lock().clone() else {
            return self.groups.lock().clone();
        };
        let groups: String = household
            .lock()
            .iter()
            .map(|g| {
                let members: String = g
                    .iter()
                    .map(|(p, at)| {
                        format!(r#"<ZoneGroupMember UUID="{p}" Location="{at}" ZoneName="{p}"/>"#)
                    })
                    .collect();
                format!(
                    r#"<ZoneGroup Coordinator="{}" ID="1">{members}</ZoneGroup>"#,
                    g[0].0
                )
            })
            .collect();
        format!("<ZoneGroupState><ZoneGroups>{groups}</ZoneGroups></ZoneGroupState>")
    }

    pub fn set_groups(&self, state: &str) {
        *self.groups.lock() = state.to_string();
    }

    /// Describe the fake Sonos player with the service paths from `sonos`.
    fn sonos_description(&self) -> String {
        let service = |kind: &str, name: &str| {
            format!(
                "<service><serviceType>{kind}</serviceType><controlURL>/{name}/control</controlURL><eventSubURL>/{name}/event</eventSubURL><SCPDURL>/{name}/scpd</SCPDURL></service>"
            )
        };
        let player = self.player.lock().clone();
        format!(
            "<root><device><deviceType>urn:schemas-upnp-org:device:ZonePlayer:1</deviceType><swGen>2</swGen><UDN>uuid:{player}</UDN><roomName>{player}</roomName><serviceList>{}</serviceList><deviceList><device><UDN>uuid:{player}_MR</UDN><serviceList>{}{}{}</serviceList></device></deviceList></device></root>",
            service(ZONE_GROUP_TOPOLOGY, "zgt"),
            service(AV_TRANSPORT, "avt"),
            service(RENDERING_CONTROL, "rc"),
            service(GROUP_RENDERING_CONTROL, "grc"),
        )
    }

    pub fn actions(&self) -> Vec<String> {
        self.state
            .lock()
            .actions
            .iter()
            .map(|(a, _)| a.clone())
            .collect()
    }

    /// The track reaches its end, as the renderer would play it out.
    pub fn finish_track(&self) {
        let next = {
            let mut s = self.state.lock();
            s.position_ms = 0;
            if s.next_uri.is_empty() {
                s.transport = "STOPPED";
                None
            } else {
                s.uri = std::mem::take(&mut s.next_uri);
                s.transport = "PLAYING";
                Some(s.uri.clone())
            }
        };
        if let Some(next) = next {
            self.fetch(&next);
        }
        self.notify_transport();
    }

    /// Someone pressed stop on the amplifier's remote.
    pub fn press_stop(&self, at_ms: u64) {
        {
            let mut s = self.state.lock();
            s.transport = "STOPPED";
            s.position_ms = at_ms;
        }
        self.notify_transport();
    }

    /// Another control point starts something on it.
    pub fn play_foreign(&self, uri: &str) {
        {
            let mut s = self.state.lock();
            s.uri = uri.to_string();
            s.next_uri.clear();
            s.transport = "PLAYING";
            s.position_ms = 0;
        }
        self.notify_transport();
    }

    /// Switch it off: its port closes, and every request after this fails to
    /// connect.
    pub fn power_off(&self) {
        self.off.store(true, std::sync::atomic::Ordering::Release);
        // Wake the accept loop so it sees the flag and lets the port go.
        let _ = TcpStream::connect(("127.0.0.1", self.port));
        thread::sleep(std::time::Duration::from_millis(50));
    }

    /// Subscriptions asked for, renewals included.
    pub fn subscriptions(&self) -> usize {
        self.subscribed.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Simulate an external group volume change.
    pub fn group_volume_moved(&self, volume: u8) {
        self.state.lock().volume = volume;
        self.send(&format!(
            "<e:property><GroupVolume>{volume}</GroupVolume></e:property>"
        ));
    }

    pub fn set_position(&self, ms: u64) {
        self.state.lock().position_ms = ms;
    }

    fn notify_transport(&self) {
        let (state, uri) = {
            let s = self.state.lock();
            (s.transport, s.uri.clone())
        };
        self.notify(&format!(
            "<Event xmlns=\"urn:schemas-upnp-org:metadata-1-0/AVT/\"><InstanceID val=\"0\"><TransportState val=\"{state}\"/><CurrentTrackURI val=\"{}\"/></InstanceID></Event>",
            xml::escape(&uri)
        ));
    }

    fn notify(&self, event: &str) {
        self.send(&format!(
            "<e:property><LastChange>{}</LastChange></e:property>",
            xml::escape(event)
        ));
    }

    /// Send a property set to whoever subscribed.
    fn send(&self, properties: &str) {
        if !self.events || self.cut_off.load(std::sync::atomic::Ordering::Relaxed) {
            return;
        }
        let body = format!(
            "<?xml version=\"1.0\"?><e:propertyset xmlns:e=\"urn:schemas-upnp-org:event-1-0\">{properties}</e:propertyset>"
        );
        let callbacks = self.state.lock().callbacks.clone();
        for callback in callbacks {
            let url = Url::parse(callback.trim_matches(['<', '>'])).unwrap();
            let body = body.clone();
            thread::spawn(move || {
                // The session it was subscribed for may have closed.
                let Ok(mut stream) =
                    TcpStream::connect((url.host_str().unwrap(), url.port().unwrap()))
                else {
                    return;
                };
                write!(
                    stream,
                    "NOTIFY {} HTTP/1.1\r\nHOST: x\r\nCONTENT-TYPE: text/xml\r\nNT: upnp:event\r\nNTS: upnp:propchange\r\nSID: uuid:sub\r\nSEQ: 0\r\nContent-Length: {}\r\n\r\n{body}",
                    url.path(),
                    body.len()
                )
                .unwrap();
                let mut sink = Vec::new();
                let _ = stream.read_to_end(&mut sink);
            });
        }
    }

    fn handle(&self, mut stream: TcpStream) {
        let Ok(req) = read_request(&stream) else {
            return;
        };
        match req.method.as_str() {
            "SUBSCRIBE" => {
                self.subscribed
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if let Some(cb) = req.header("CALLBACK") {
                    self.state.lock().callbacks.push(cb.to_string());
                }
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nSID: uuid:sub\r\nTIMEOUT: Second-1800\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                drop(stream);
                if req.path.starts_with("/avt") {
                    self.notify_transport();
                }
            }
            "UNSUBSCRIBE" => {
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
            }
            "POST" => {
                let soap_action = req.header("SOAPACTION").unwrap_or_default().to_string();
                let action = soap_action
                    .trim_matches('"')
                    .rsplit('#')
                    .next()
                    .unwrap_or_default()
                    .to_string();
                let envelope = xml::parse(&String::from_utf8_lossy(&req.body)).unwrap();
                let args: Vec<(String, String)> = envelope
                    .child("Body")
                    .and_then(|b| b.children.first())
                    .map(|a| {
                        a.children
                            .iter()
                            .map(|c| (c.name.clone(), c.text.clone()))
                            .collect()
                    })
                    .unwrap_or_default();
                use std::sync::atomic::Ordering::Relaxed;
                let dropped = action == "Play"
                    && self.drops_streams.load(Relaxed)
                    && self.state.lock().transport == "PAUSED_PLAYBACK";
                let refused = match action.as_str() {
                    "SetNextAVTransportURI" => self.refuses_next.load(Relaxed),
                    "SetAVTransportURI" => self
                        .refuses_uri
                        .try_update(Relaxed, Relaxed, |n| n.checked_sub(1))
                        .is_ok(),
                    _ => dropped,
                };
                if refused {
                    {
                        let mut s = self.state.lock();
                        s.actions.push((action.clone(), args.clone()));
                        if dropped {
                            s.transport = "STOPPED";
                            s.position_ms = 0;
                        }
                    }
                    let fault = "<?xml version=\"1.0\"?><s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\"><s:Body><s:Fault><faultcode>s:Client</faultcode><faultstring>UPnPError</faultstring><detail><UPnPError xmlns=\"urn:schemas-upnp-org:control-1-0\"><errorCode>501</errorCode><errorDescription>Action Failed</errorDescription></UPnPError></detail></s:Fault></s:Body></s:Envelope>";
                    let _ = write!(
                        stream,
                        "HTTP/1.1 500 Internal Server Error\r\nContent-Type: text/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{fault}",
                        fault.len()
                    );
                    return;
                }
                let out = self.act(&action, &args);
                let body: String = out
                    .iter()
                    .map(|(k, v)| format!("<{k}>{}</{k}>", xml::escape(v)))
                    .collect();
                let reply = format!(
                    "<?xml version=\"1.0\"?><s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\"><s:Body><u:{action}Response xmlns:u=\"x\">{body}</u:{action}Response></s:Body></s:Envelope>"
                );
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: text/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                    reply.len()
                );
            }
            "GET" if req.path == "/desc.xml" => {
                let doc = if self.player.lock().is_empty() {
                    self.description()
                } else {
                    self.sonos_description()
                };
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: text/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{doc}",
                    doc.len()
                );
            }
            _ => {
                let _ = write!(
                    stream,
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
            }
        }
    }

    fn act(&self, action: &str, args: &[(String, String)]) -> Vec<(String, String)> {
        let get = |name: &str| {
            args.iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.clone())
                .unwrap_or_default()
        };
        let mut s = self.state.lock();
        s.actions.push((action.to_string(), args.to_vec()));
        let mut transport_changed = false;
        let out = match action {
            "GetProtocolInfo" => vec![
                ("Source".into(), String::new()),
                ("Sink".into(), self.sink.to_string()),
            ],
            "BecomeCoordinatorOfStandaloneGroup" => {
                drop(s);
                self.move_to(None);
                self.notify_transport();
                s = self.state.lock();
                vec![]
            }
            "DelegateGroupCoordinationTo" => {
                drop(s);
                self.hand_over(&get("NewCoordinator"));
                self.move_to(None);
                self.notify_transport();
                s = self.state.lock();
                vec![]
            }
            "SetAVTransportURI" if get("CurrentURI").starts_with("x-rincon:") => {
                drop(s);
                self.move_to(get("CurrentURI").strip_prefix("x-rincon:"));
                s = self.state.lock();
                vec![]
            }
            "SetAVTransportURI" => {
                if self.lag.load(std::sync::atomic::Ordering::Relaxed) && !s.uri.is_empty() {
                    *self.stale_uri.lock() = Some(s.uri.clone());
                }
                s.uri = get("CurrentURI");
                s.next_uri.clear();
                s.transport = "STOPPED";
                s.position_ms = 0;
                let uri = s.uri.clone();
                drop(s);
                self.fetch(&uri);
                s = self.state.lock();
                vec![]
            }
            "SetNextAVTransportURI" => {
                s.next_uri = get("NextURI");
                vec![]
            }
            "Play" if self.silent.load(std::sync::atomic::Ordering::Relaxed) => vec![],
            "Play" => {
                s.transport = "PLAYING";
                transport_changed = true;
                vec![]
            }
            "Pause" => {
                s.transport = "PAUSED_PLAYBACK";
                transport_changed = true;
                vec![]
            }
            "Stop" => {
                s.transport = "STOPPED";
                transport_changed = true;
                vec![]
            }
            "Seek"
                if self
                    .seeks_only_playing
                    .load(std::sync::atomic::Ordering::Relaxed)
                    && s.transport != "PLAYING" =>
            {
                vec![]
            }
            "Seek" => {
                s.position_ms = super::soap::parse_time(&get("Target")).unwrap_or(0);
                vec![]
            }
            "GetTransportInfo" => vec![
                ("CurrentTransportState".into(), s.transport.to_string()),
                ("CurrentTransportStatus".into(), "OK".into()),
                ("CurrentSpeed".into(), "1".into()),
            ],
            "GetPositionInfo" => vec![
                ("Track".into(), "1".into()),
                ("TrackDuration".into(), "0:00:30".into()),
                (
                    "TrackURI".into(),
                    self.stale_uri
                        .lock()
                        .clone()
                        .unwrap_or_else(|| s.uri.clone()),
                ),
                ("RelTime".into(), super::soap::format_time(s.position_ms)),
            ],
            "GetVolume" => vec![("CurrentVolume".into(), s.volume.to_string())],
            "GetZoneGroupState" => {
                vec![("ZoneGroupState".into(), self.zone_group_state())]
            }
            "GetGroupVolume" => vec![("CurrentVolume".into(), s.volume.to_string())],
            "SetVolume" | "SetGroupVolume" => {
                s.volume = get("DesiredVolume").parse().unwrap_or(0);
                vec![]
            }
            _ => vec![],
        };
        drop(s);
        if transport_changed {
            self.notify_transport();
        }
        out
    }

    /// Fetch what it was given, as a renderer starts to. A file is read
    /// whole; a stream, which has no length, is read on as it is made.
    fn fetch(&self, uri: &str) {
        if self.cut_off.load(std::sync::atomic::Ordering::Relaxed) {
            return;
        }
        let Ok(url) = Url::parse(uri) else { return };
        let Ok(mut stream) = TcpStream::connect((url.host_str().unwrap(), url.port().unwrap()))
        else {
            return;
        };
        let _ = write!(stream, "GET {} HTTP/1.1\r\nHost: x\r\n\r\n", url.path());
        let mut out = Vec::new();
        let mut buf = [0u8; 4096];
        let head = loop {
            match stream.read(&mut buf) {
                Ok(0) | Err(_) => break None,
                Ok(n) => out.extend_from_slice(&buf[..n]),
            }
            if let Some(at) = out.windows(4).position(|w| w == b"\r\n\r\n") {
                break Some(at);
            }
        };
        let Some(at) = head else { return };
        let is_stream = !String::from_utf8_lossy(&out[..at])
            .to_ascii_lowercase()
            .contains("content-length");
        let mut body = out.split_off(at + 4);
        if !is_stream {
            let most = self.reads.load(std::sync::atomic::Ordering::Relaxed);
            let _ = if most == 0 {
                stream.read_to_end(&mut body)
            } else {
                (&stream).take(most as u64).read_to_end(&mut body)
            };
            self.state
                .lock()
                .fetched
                .push((uri.to_string(), body.len()));
            return;
        }
        self.state.lock().streamed = body;
        let state = self.state.clone();
        let uri = uri.to_string();
        thread::spawn(move || {
            loop {
                match stream.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => state.lock().streamed.extend_from_slice(&buf[..n]),
                }
            }
            let mut s = state.lock();
            let len = s.streamed.len();
            s.fetched.push((uri, len));
        });
    }
}
