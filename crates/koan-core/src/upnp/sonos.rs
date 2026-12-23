//! Sonos speakers, on the `sonos-mgr` crate.
//!
//! Each player announces a MediaRenderer, but only a group's coordinator
//! accepts tracks. The crate reads and changes the groups, and their volumes.
//! This ties them to the renderers discovery finds: it lists each group once,
//! by room name, and opens sessions on its coordinator. koan changes groups
//! only on request, through `regroup` and `alone`.

use std::collections::HashMap;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use sonos_mgr::{
    Error, Excess, Failure, Followed, Generation, Group, Household, Request, Response,
};
pub use sonos_mgr::{Limits, Room};
use url::Url;

use super::description::{Renderer, Service};
use super::soap;

/// The part of a Sonos player's description a plain renderer lacks.
#[derive(Debug, Clone, PartialEq)]
pub struct Sonos {
    /// The topology's `RINCON_…` player ID.
    pub player: String,
    pub topology: Service,
    /// The coordinator's volume service for the whole group.
    pub group_volume: Option<Service>,
    pub generation: Generation,
}

impl Sonos {
    /// The limits for files with this extension, if Sonos plays them.
    pub fn limits(&self, extension: &str) -> Option<Limits> {
        let extension = if extension == "alac" {
            "m4a"
        } else {
            extension
        };
        Limits::new(self.generation, extension)
    }

    /// The Sonos limit a file or stream exceeds, or `None` if it passes.
    /// `GetProtocolInfo` lists containers but omits rates and bit depths.
    /// koan checks first because Sonos accepts `Play` for a 96 kHz file,
    /// then reports `STOPPED` with status `OK` and plays nothing.
    pub fn refuses(
        &self,
        extension: &str,
        rate: u32,
        channels: u16,
        bits: Option<u16>,
    ) -> Option<String> {
        let excess = self.limits(extension)?.exceeded_by(rate, channels, bits)?;
        Some(match excess {
            Excess::Rate(top) => format!(
                "Sonos plays up to {} kHz, and this is {} kHz",
                f64::from(top) / 1000.0,
                f64::from(rate) / 1000.0
            ),
            Excess::Channels(_) => {
                format!("Sonos plays stereo files, and this has {channels} channels")
            }
            Excess::Bits(top) => format!(
                "Sonos plays this format up to {top}-bit, and this is {}",
                bits.unwrap_or_default()
            ),
        })
    }

    /// Whether a supported file needs rate or depth conversion. koan skips
    /// files with more than two channels because it cannot downmix.
    pub fn needs_converting(
        &self,
        extension: &str,
        rate: u32,
        channels: u16,
        bits: Option<u16>,
    ) -> bool {
        let excess = self
            .limits(extension)
            .and_then(|l| l.exceeded_by(rate, channels, bits));
        matches!(excess, Some(Excess::Rate(_) | Excess::Bits(_)))
    }
}

/// The Sonos MIME type for `extension`. koan uses a fixed mapping because
/// firmware versions advertise different MIME spellings.
pub fn mime_for(extension: &str) -> Option<&'static str> {
    match extension {
        "flac" | "mp3" | "m4a" | "m4b" | "mp4" | "alac" | "aac" | "ogg" | "oga" | "wav" | "aif"
        | "aiff" | "aifc" => super::didl::mime_candidates(extension).first().copied(),
        _ => None,
    }
}

/// The suffix Sonos adds to the player ID to announce its embedded renderer.
const RENDERER_SUFFIX: &str = "_MR";

/// Convert a Sonos player's `udn` to the UDN of its embedded renderer.
/// Leave all other UDNs unchanged.
pub fn renderer_udn(udn: String) -> String {
    let player = udn
        .strip_prefix("uuid:RINCON_")
        .is_some_and(|id| !id.ends_with(RENDERER_SUFFIX) && !id.ends_with("_MS"));
    if player { udn + RENDERER_SUFFIX } else { udn }
}

/// koan's own HTTP client, for the crate's requests.
struct Http;

impl sonos_mgr::Http for Http {
    fn send(&self, request: &Request<'_>) -> Result<Response, Failure> {
        let http = soap::client();
        let url = request.url.clone();
        let mut sending = match request.body {
            Some(body) => http.post(url).body(body.to_owned()),
            None => http.get(url),
        }
        .timeout(request.timeout);
        for (name, value) in request.headers {
            sending = sending.header(*name, *value);
        }
        let response = sending.send().map_err(|e| Failure {
            reason: e.to_string(),
            sent: !e.is_connect(),
        })?;
        Ok(Response {
            status: response.status().as_u16(),
            body: soap::read_body(response).map_err(|reason| Failure { reason, sent: true })?,
        })
    }
}

/// Every household found: one for each Sonos system on the network.
static HOUSEHOLDS: Mutex<Vec<Arc<Household>>> = Mutex::new(Vec::new());

/// The household and the group of `player`, from the last read.
fn known(player: &str) -> Option<(Arc<Household>, Group)> {
    HOUSEHOLDS
        .lock()
        .iter()
        .find_map(|h| Some((h.clone(), h.group_of(player).ok()?)))
}

/// Read the groups again and return the household and the group of `player`.
/// `location` is the URL of the player's description.
fn read(player: &str, location: &Url) -> Result<(Arc<Household>, Group), Error> {
    if let Some((household, _)) = known(player) {
        match household.refresh() {
            Ok(changed) => {
                if changed {
                    crate::signal::engine_changed().bump();
                }
                if let Ok(group) = household.group_of(player) {
                    return Ok((household, group));
                }
            }
            Err(e) => log::info!("sonos: could not read the groups again: {e}"),
        }
    }
    // The player is new, or the addresses of its household have changed. Read
    // one household at a time: two reads of the same household would overwrite
    // each other.
    static FINDING: Mutex<()> = Mutex::new(());
    let before = known(player).map(|(h, _)| h);
    let _one = FINDING.lock();
    if let Some((household, group)) = known(player)
        && before.is_none_or(|b| !Arc::ptr_eq(&b, &household))
    {
        return Ok((household, group));
    }
    let household = Arc::new(Household::at_with(location.as_str(), Arc::new(Http))?);
    let group = household.group_of(player)?;
    let mut households = HOUSEHOLDS.lock();
    let players: Vec<String> = household
        .groups()
        .into_iter()
        .flat_map(|g| g.players)
        .collect();
    households.retain(|h| !players.iter().any(|p| h.group_of(p).is_ok()));
    households.push(household.clone());
    drop(households);
    crate::signal::engine_changed().bump();
    Ok((household, group))
}

/// Like `read`, but returns an error if `renderer` is not a Sonos speaker.
fn group_with(renderer: &Renderer) -> Result<(&Sonos, Arc<Household>, Group), String> {
    let sonos = renderer
        .sonos
        .as_ref()
        .ok_or_else(|| format!("{} is not a Sonos speaker", renderer.name))?;
    let (household, group) = read(&sonos.player, &renderer.location).map_err(|e| e.to_string())?;
    Ok((sonos, household, group))
}

/// List `renderers` with their rooms, giving each Sonos group one output
/// named for its audible rooms. Omit groups with no audible rooms and list
/// non-Sonos renderers and players with unknown groups individually.
///
/// Until discovery finds the coordinator, another member represents the
/// group. Selecting that member calls `resolve` to find the coordinator.
pub fn outputs(renderers: Vec<Renderer>) -> Vec<(Renderer, Vec<Room>)> {
    let mut listed = Vec::new();
    // Read the groups only once: if a room moved between two reads, it could be
    // listed twice.
    let known: Vec<Group> = HOUSEHOLDS.lock().iter().flat_map(|h| h.groups()).collect();
    let mut groups: HashMap<String, (Renderer, Group)> = HashMap::new();
    for renderer in renderers {
        let group = renderer.sonos.as_ref().and_then(|s| {
            let group = known.iter().find(|g| g.has(&s.player))?;
            Some((s.player.clone(), group.clone()))
        });
        let Some((player, group)) = group else {
            listed.push((renderer, Vec::new()));
            continue;
        };
        let better = groups.get(&group.coordinator).is_none_or(|(held, _)| {
            player == group.coordinator
                || held
                    .sonos
                    .as_ref()
                    .is_some_and(|h| h.player != group.coordinator)
                    && renderer.udn < held.udn
        });
        if better && !group.rooms.is_empty() {
            groups.insert(group.coordinator.clone(), (renderer, group));
        }
    }
    listed.extend(groups.into_values().map(|(mut renderer, group)| {
        renderer.name = group.name();
        (renderer, group.rooms)
    }));
    listed
}

/// Fetch the coordinator of `group`. Register it with discovery as if it had
/// announced itself so it represents the group.
fn leader(group: &Group) -> Result<Renderer, String> {
    let mut lead = super::discovery::fetch(&group.location)?
        .ok_or_else(|| format!("{} is not a speaker", group.name()))?;
    super::discovery::found(lead.clone());
    lead.name = group.name();
    Ok(lead)
}

/// For each group with no discovered speaker, fetch the description of one of
/// its speakers. On a network that blocks announcements, kōan knows some rooms
/// only through their group. Without this, a room that leaves the group would
/// disappear from the list.
fn find_missing(household: &Household) {
    let present = super::discovery::present();
    let present = |player: &String| {
        let sonos = present.iter().filter_map(|r| r.sonos.as_ref());
        sonos.into_iter().any(|s| s.player == *player)
    };
    for group in household.groups() {
        if group.rooms.is_empty() || group.players.iter().any(present) {
            continue;
        }
        match leader(&group) {
            Ok(lead) => super::discovery::ask_busy(&lead),
            Err(e) => log::info!("sonos: {} not found: {e}", group.name()),
        }
    }
}

/// Return the current coordinator for Sonos or `renderer` itself otherwise.
/// Groups can change after discovery, so check again before opening a session.
/// Call this off the player thread as it can take several round trips.
pub fn resolve(renderer: Renderer) -> Result<Renderer, String> {
    let Some(sonos) = &renderer.sonos else {
        return Ok(renderer);
    };
    let group = match read(&sonos.player, &renderer.location) {
        Ok((_, group)) => group,
        Err(e @ Error::Unreachable { sent: false, .. }) => {
            return Err(format!("{} is not answering: {e}", renderer.name));
        }
        // Sonos returns 501 if the household won't fit in the reply.
        // Try the player anyway. Followers refuse tracks.
        Err(e) => {
            log::warn!("sonos: could not read groups from {}: {e}", renderer.name);
            return Ok(renderer);
        }
    };
    if group.coordinator != sonos.player {
        log::info!(
            "sonos: {} follows {}; playing there",
            renderer.name,
            group.name()
        );
        return leader(&group);
    }
    // The household reply may come from another member, so check that the
    // coordinator itself answers.
    super::discovery::fetch(&renderer.location)
        .map_err(|e| format!("{} is not answering: {e}", renderer.name))?;
    let mut lead = renderer;
    if !group.rooms.is_empty() {
        lead.name = group.name();
    }
    Ok(lead)
}

/// The group after a room joins or leaves.
#[derive(Debug, PartialEq)]
pub struct Regrouped {
    /// The combined room names.
    pub name: String,
    /// The new coordinator's renderer if the coordinator changed.
    pub lead: Option<Renderer>,
}

impl Regrouped {
    fn since(before: &Group, now: &Group) -> Result<Self, String> {
        let lead = (now.coordinator != before.coordinator)
            .then(|| leader(now))
            .transpose()?;
        Ok(Self {
            name: now.name(),
            lead,
        })
    }
}

/// Have `room` (a player ID) join or leave `renderer`'s group. This blocks
/// for several round trips until the household confirms the change.
pub fn regroup(renderer: &Renderer, room: &str, join: bool) -> Result<Regrouped, String> {
    let (sonos, household, before) = group_with(renderer)?;
    if before.has(room) == join {
        return Regrouped::since(&before, &before);
    }
    let now = if join {
        household.join(room, &sonos.player)
    } else {
        household.leave(room, &before.coordinator)
    };
    crate::signal::engine_changed().bump();
    let now = now.map_err(|e| e.to_string())?;
    find_missing(&household);
    if !join {
        super::discovery::left_group(room);
    }
    Regrouped::since(&before, &now)
}

/// Keep only `room` (a player ID) in the group `renderer` leads. If the
/// coordinator must leave, it goes last and delegates to `room` so playback
/// can continue. Blocks like `regroup`.
pub fn alone(renderer: &Renderer, room: &str) -> Result<Regrouped, String> {
    let (_, household, before) = group_with(renderer)?;
    if !before.has(room) {
        return Err("That room has left the group.".into());
    }
    let now = household.keep_only(room, &before.coordinator);
    crate::signal::engine_changed().bump();
    let now = now.map_err(|e| e.to_string())?;
    find_missing(&household);
    for other in before.rooms.iter().filter(|r| r.player != room) {
        super::discovery::left_group(&other.player);
    }
    Regrouped::since(&before, &now)
}

/// Return the cached renderer for `player` or fetch it from `location`.
fn speaker(player: &str, location: &Url) -> Result<Renderer, String> {
    match super::discovery::sonos_player(player) {
        Some(renderer) => Ok(renderer),
        None => super::discovery::fetch(location)?
            .inspect(|r| super::discovery::found(r.clone()))
            .ok_or_else(|| "That room is not a speaker.".to_string()),
    }
}

/// Refresh the group membership and return `player`'s own renderer.
pub fn room(player: &str) -> Result<Renderer, String> {
    let location = rooms_with(player)
        .into_iter()
        .find(|r| r.player == player)
        .map(|r| r.location)
        .ok_or("Sonos cannot find that room.")?;
    let speaker = speaker(player, &location)?;
    resolve(speaker.clone())?;
    Ok(speaker)
}

/// How long to look for the music on another speaker after a speaker stops. The
/// stop can arrive before the topology change.
const LOOK: Duration = Duration::from_secs(1);

/// How long to wait for a new coordinator to describe itself.
const TAKEN_OVER: Duration = Duration::from_secs(10);

/// Follow external changes to the group `renderer` led, such as changes
/// in the Sonos app. `rooms` lists its previous members. `ours` recognises
/// the URIs koan supplied. `stopped` is true if `renderer` has stopped.
///
/// A departing follower falls silent. When the coordinator leaves, another
/// member takes over at the same URI. An error means that kōan could not find
/// out.
pub fn follow(
    renderer: &Renderer,
    rooms: &[String],
    stopped: bool,
    ours: impl Fn(&str) -> bool,
) -> Result<Regrouped, String> {
    let (sonos, household, _) = group_with(renderer)?;
    let wait = if stopped { LOOK } else { Duration::ZERO };
    let followed = household.follow(&sonos.player, rooms, wait, ours);
    crate::signal::engine_changed().bump();
    let own = match followed.map_err(|e| e.to_string())? {
        Followed::Moved(group) => {
            let until = Instant::now() + TAKEN_OVER;
            let lead = loop {
                match leader(&group) {
                    Err(_) if Instant::now() < until => {
                        thread::sleep(Duration::from_millis(300));
                    }
                    lead => break lead?,
                }
            };
            log::info!("sonos: {} leads the group now; following it", lead.name);
            super::discovery::left_group(&sonos.player);
            return Ok(Regrouped {
                name: group.name(),
                lead: Some(lead),
            });
        }
        Followed::Stayed(own) => own,
    };
    find_missing(&household);
    // A room removed from the group no longer plays anything, so mark it as
    // free.
    for room in rooms.iter().filter(|r| !own.has(r)) {
        if known(room).is_some_and(|(_, g)| g.players.len() == 1) {
            super::discovery::left_group(room);
        }
    }
    let leads = own.coordinator == sonos.player && !own.rooms.is_empty();
    Ok(Regrouped {
        name: if leads {
            own.name()
        } else {
            renderer.name.clone()
        },
        lead: None,
    })
}

/// The rooms in the group of `player`, including `player`.
fn rooms_with(player: &str) -> Vec<Room> {
    known(player).map(|(_, g)| g.rooms).unwrap_or_default()
}

/// Last known audible room IDs in `player`'s group.
pub fn players_with(player: &str) -> Vec<String> {
    rooms_with(player).into_iter().map(|r| r.player).collect()
}

/// The volume of each player, 0–100, as last read or set.
static VOLUMES: Mutex<Option<HashMap<String, u8>>> = Mutex::new(None);

/// The volume of the room `player`, or `None` until `refresh_volumes` has read
/// it.
pub fn room_volume(player: &str) -> Option<u8> {
    VOLUMES.lock().as_ref()?.get(player).copied()
}

/// Record the volume of `player`. Returns whether it changed.
fn note_volume(player: &str, volume: u8) -> bool {
    let mut volumes = VOLUMES.lock();
    volumes
        .get_or_insert_default()
        .insert(player.to_owned(), volume)
        != Some(volume)
}

/// Players whose group needs a volume refresh. A refresh in progress also
/// handles the players added while it runs.
static UNREAD: Mutex<Vec<String>> = Mutex::new(Vec::new());

static VOLUME_REFRESH: Mutex<Refresh> = Mutex::new(Refresh {
    running: false,
    again: false,
});

/// Read the volume of each room in the group of `player` again, on a background
/// thread. Sonos sends events for the volume of a group, but not for the volume
/// of each room.
pub fn refresh_volumes(player: &str) {
    {
        let mut unread = UNREAD.lock();
        if !unread.iter().any(|p| p == player) {
            unread.push(player.to_owned());
        }
    }
    refresh_with(&VOLUME_REFRESH, "koan-sonos-volume", || {
        let players = std::mem::take(&mut *UNREAD.lock());
        let mut changed = false;
        for (household, group) in players.iter().filter_map(|p| known(p)) {
            for room in &group.rooms {
                match household.volume(&room.player) {
                    Ok(volume) => changed |= note_volume(&room.player, volume),
                    Err(e) => log::info!("sonos: could not read the volume of {}: {e}", room.name),
                }
            }
        }
        changed
    });
}

/// The last requested volume of each room, removed when `apply_room_volume`
/// sets it. A slider sends requests faster than a speaker answers, so only the
/// last request counts.
static WANTED: Mutex<Option<HashMap<String, u8>>> = Mutex::new(None);

/// Record `volume` as the requested volume of the room `player`.
/// `apply_room_volume` then sends it to the speaker.
pub fn want_room_volume(player: &str, volume: u8) {
    WANTED
        .lock()
        .get_or_insert_default()
        .insert(player.to_owned(), volume.min(100));
}

/// Set the room `player` to its last requested volume. The room must be in the
/// group of `renderer`. Only one room is set at a time, so this call can wait
/// for another room, then blocks for one round trip.
pub fn apply_room_volume(renderer: &Renderer, player: &str) -> Result<(), String> {
    static ONE: Mutex<()> = Mutex::new(());
    let _one = ONE.lock();
    let Some(volume) = WANTED.lock().as_mut().and_then(|w| w.remove(player)) else {
        // Another call has already set the last requested volume.
        return Ok(());
    };
    let (household, room) = renderer
        .sonos
        .as_ref()
        .and_then(|s| known(&s.player))
        .and_then(|(h, g)| Some((h, g.rooms.into_iter().find(|r| r.player == player)?)))
        .ok_or("That room is not in this group.")?;
    household
        .set_volume(player, volume)
        .map_err(|e| format!("{}: {e}", room.name))?;
    if note_volume(player, volume) {
        crate::signal::engine_changed().bump();
    }
    Ok(())
}

/// A volume to set, and the callback to run afterwards.
type Wanted = (u8, Box<dyn FnOnce() + Send>);

/// Group volumes that wait to be set or are being set.
struct GroupVolumes {
    /// The last requested volume of each group, by coordinator.
    wanted: Vec<(String, Wanted)>,
    /// The coordinator of the group whose volume is being set.
    setting: Option<String>,
}

static GROUP_VOLUMES: Mutex<GroupVolumes> = Mutex::new(GroupVolumes {
    wanted: Vec::new(),
    setting: None,
});

static GROUP_VOLUME: Mutex<Refresh> = Mutex::new(Refresh {
    running: false,
    again: false,
});

/// Set the volume of the group that `player` leads. The rooms keep their
/// balance. This takes a few round trips for each room, so it runs on a
/// background thread. If several volumes are requested meanwhile, only the last
/// one is set. `done` then runs, even if the change failed.
pub fn set_group_volume(player: &str, volume: u8, done: impl FnOnce() + Send + 'static) {
    {
        let mut volumes = GROUP_VOLUMES.lock();
        volumes.wanted.retain(|(p, _)| p != player);
        let wanted: Wanted = (volume, Box::new(done));
        volumes.wanted.push((player.to_owned(), wanted));
    }
    refresh_with(&GROUP_VOLUME, "koan-sonos-group-volume", || {
        loop {
            let (player, (volume, done)) = {
                let mut volumes = GROUP_VOLUMES.lock();
                if volumes.wanted.is_empty() {
                    return false;
                }
                let next = volumes.wanted.remove(0);
                volumes.setting = Some(next.0.clone());
                next
            };
            if let Some((household, group)) = known(&player)
                && let Err(e) = household.set_group_volume(&player, volume)
            {
                log::warn!("sonos: could not set the volume of {}: {e}", group.name());
            }
            GROUP_VOLUMES.lock().setting = None;
            refresh_volumes(&player);
            if !is_setting_volume(&player) {
                done();
            }
        }
    });
}

/// Whether a volume change is waiting or in progress for the group that
/// `player` leads. Until the change ends, the speakers report intermediate
/// volumes.
pub fn is_setting_volume(player: &str) -> bool {
    let volumes = GROUP_VOLUMES.lock();
    volumes.setting.as_deref() == Some(player) || volumes.wanted.iter().any(|(p, _)| p == player)
}

/// Whether a refresh is running and whether another pass is needed.
#[derive(Default)]
struct Refresh {
    running: bool,
    again: bool,
}

static REFRESH: Mutex<Refresh> = Mutex::new(Refresh {
    running: false,
    again: false,
});

/// Refresh each household's groups on a background thread. The Sonos app
/// can regroup players at any time without an SSDP announcement.
pub fn refresh(renderers: impl Fn() -> Vec<Renderer> + Send + 'static) {
    refresh_with(&REFRESH, "koan-sonos-groups", move || {
        read_each_household(&renderers());
        false
    });
}

/// Run `ask` on a thread named `name`. If another refresh is requested while
/// `ask` runs, run it once more. Announce a change of the outputs if `ask`
/// returns `true`.
fn refresh_with(
    gate: &'static Mutex<Refresh>,
    name: &str,
    ask: impl Fn() -> bool + Send + 'static,
) {
    {
        let mut refresh = gate.lock();
        if refresh.running {
            refresh.again = true;
            return;
        }
        refresh.running = true;
    }
    let spawned = thread::Builder::new().name(name.into()).spawn(move || {
        loop {
            if ask() {
                crate::signal::engine_changed().bump();
            }
            let mut refresh = gate.lock();
            if !std::mem::take(&mut refresh.again) {
                refresh.running = false;
                return;
            }
        }
    });
    if let Err(e) = spawned {
        log::warn!("sonos: could not start the {name} thread: {e}");
        *gate.lock() = Refresh::default();
    }
}

/// Read each household once. Any player can describe its whole household, so
/// skip the players that an earlier reply already covers.
fn read_each_household(renderers: &[Renderer]) {
    let mut described: Vec<String> = Vec::new();
    for renderer in renderers {
        let Some(sonos) = &renderer.sonos else {
            continue;
        };
        if described.contains(&sonos.player) {
            continue;
        }
        match read(&sonos.player, &renderer.location) {
            Ok((household, _)) => {
                find_missing(&household);
                described.extend(household.groups().into_iter().flat_map(|g| g.players));
            }
            Err(e) => log::info!("sonos: could not read groups from {}: {e}", renderer.name),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::upnp::fake::FakeRenderer;

    #[test]
    fn a_players_udn_leads_to_its_renderer() {
        let mr = |s: &str| renderer_udn(s.to_string());
        assert_eq!(mr("uuid:RINCON_A01400"), "uuid:RINCON_A01400_MR");
        assert_eq!(mr("uuid:RINCON_A01400_MR"), "uuid:RINCON_A01400_MR");
        assert_eq!(mr("uuid:RINCON_A01400_MS"), "uuid:RINCON_A01400_MS");
        assert_eq!(mr("uuid:amp"), "uuid:amp");
    }

    #[test]
    fn files_past_its_limits_are_refused_with_a_reason() {
        let fake = FakeRenderer::start("", true, false);
        let s2 = fake.sonos("RINCON_LIMITS", true).sonos.unwrap();
        let s1 = Sonos {
            generation: Generation::S1,
            ..s2.clone()
        };
        assert_eq!(s2.refuses("flac", 44_100, 2, Some(24)), None);
        assert_eq!(s2.refuses("mp3", 48_000, 2, None), None);
        assert!(s2.refuses("wav", 44_100, 2, Some(24)).is_some());
        assert!(s1.refuses("flac", 44_100, 2, Some(24)).is_some());
        assert!(s2.refuses("flac", 44_100, 6, Some(16)).is_some());
        let reason = s2.refuses("flac", 88_200, 2, Some(24)).unwrap();
        assert!(reason.contains("88.2 kHz"), "{reason}");
        assert_eq!(mime_for("flac"), Some("audio/flac"));
        assert_eq!(mime_for("opus"), None);
        // This must be the MIME type that the server sends. Otherwise kōan
        // would not let the speaker fetch the file from the server.
        assert_eq!(mime_for("ogg"), Some("audio/ogg"));
        assert!(mime_for("alac").is_some() && s2.limits("alac").is_some());
    }

    /// A follower stands in for a missing coordinator. Selecting the
    /// follower resolves the coordinator under the group name.
    #[test]
    fn a_follower_leads_to_its_coordinator() {
        let lead = FakeRenderer::start("", true, false);
        let follower = FakeRenderer::start("", true, false);
        let lead_renderer = lead.sonos("RINCON_LEAD", true);
        let follower_renderer = follower.sonos("RINCON_FOLLOW", true);
        // Before kōan reads the groups, each player has its own entry.
        assert_eq!(
            outputs(vec![follower_renderer.clone()]),
            [(follower_renderer.clone(), vec![])]
        );

        let state = format!(
            r#"<ZoneGroupState><ZoneGroups><ZoneGroup Coordinator="RINCON_LEAD" ID="1"><ZoneGroupMember UUID="RINCON_LEAD" Location="{}" ZoneName="Den"/><ZoneGroupMember UUID="RINCON_FOLLOW" Location="{}" ZoneName="Attic"/></ZoneGroup></ZoneGroups></ZoneGroupState>"#,
            lead_renderer.location, follower_renderer.location,
        );
        lead.set_groups(&state);
        follower.set_groups(&state);

        let resolved = resolve(follower_renderer.clone()).unwrap();
        assert_eq!(resolved.udn, lead_renderer.udn);
        assert_eq!(resolved.name, "Den + Attic");
        let both = outputs(vec![follower_renderer.clone(), lead_renderer.clone()]);
        assert_eq!(both.len(), 1, "one output for the group");
        assert_eq!(both[0].0.udn, lead_renderer.udn);
        assert_eq!(both[0].0.name, "Den + Attic");
        // The follower stands in for the missing coordinator.
        let alone = outputs(vec![follower_renderer.clone()]);
        assert_eq!(alone[0].0.udn, follower_renderer.udn);
        assert_eq!(alone[0].0.name, "Den + Attic");
        // Selecting the follower registered the coordinator.
        assert!(super::super::discovery::find(&lead_renderer.udn).is_some());
    }

    /// A fake household of `players`. The speakers join and leave groups when
    /// kōan asks.
    fn household(players: &[&str], groups: &[&[usize]]) -> Vec<(Arc<FakeRenderer>, Renderer)> {
        let fakes: Vec<_> = players
            .iter()
            .map(|p| {
                let fake = FakeRenderer::start("", true, false);
                let renderer = fake.sonos(p, true);
                (fake, renderer)
            })
            .collect();
        let shared = Arc::new(Mutex::new(
            groups
                .iter()
                .map(|g| {
                    g.iter()
                        .map(|i| (players[*i].to_string(), fakes[*i].1.location.to_string()))
                        .collect()
                })
                .collect(),
        ));
        for (fake, _) in &fakes {
            fake.live_in(shared.clone());
        }
        fakes
    }

    fn names(renderer: &Renderer) -> Vec<String> {
        outputs(vec![renderer.clone()])
            .into_iter()
            .flat_map(|(_, rooms)| rooms)
            .map(|r| r.name)
            .collect()
    }

    fn still_led(name: &str) -> Result<Regrouped, String> {
        Ok(Regrouped {
            name: name.into(),
            lead: None,
        })
    }

    #[test]
    fn a_room_joins_and_leaves_a_group() {
        let h = household(&["RINCON_J1", "RINCON_J2", "RINCON_J3"], &[&[0], &[1, 2]]);
        // RINCON_J2 leads the group but must leave RINCON_J3 behind.
        assert_eq!(
            regroup(&h[0].1, "RINCON_J2", true),
            still_led("RINCON_J1 + RINCON_J2")
        );
        assert_eq!(names(&h[0].1), ["RINCON_J1", "RINCON_J2"]);
        assert_eq!(names(&h[2].1), ["RINCON_J3"]);
        // The room is already in the group, so kōan sends nothing.
        let sent = h[1].0.actions().len();
        assert_eq!(
            regroup(&h[0].1, "RINCON_J2", true),
            still_led("RINCON_J1 + RINCON_J2")
        );
        assert_eq!(h[1].0.actions().len(), sent);

        // kōan knew this room only through its group. The room stays in the
        // list after it leaves the group.
        let found = || {
            let present = super::super::discovery::present();
            present.iter().any(|r| r.udn == "uuid:RINCON_J2_MR")
        };
        assert!(!found());
        assert_eq!(regroup(&h[0].1, "RINCON_J2", false), still_led("RINCON_J1"));
        assert!(found());
        assert_eq!(names(&h[0].1), ["RINCON_J1"]);
        let alone = regroup(&h[0].1, "RINCON_J1", false).unwrap_err();
        assert!(alone.contains("only room"), "{alone}");
    }

    /// Setting the volume of one room leaves the others unchanged. If several
    /// volumes are requested, only the last one is set.
    #[test]
    fn one_rooms_volume_is_set_alone() {
        let h = household(&["RINCON_V1", "RINCON_V2", "RINCON_V3"], &[&[0, 1], &[2]]);
        for (_, renderer) in &h {
            super::super::discovery::found(renderer.clone());
        }
        resolve(h[0].1.clone()).unwrap();
        h[0].0.state.lock().volume = 30;
        for volume in [10, 20, 45] {
            want_room_volume("RINCON_V2", volume);
        }
        for _ in 0..3 {
            apply_room_volume(&h[0].1, "RINCON_V2").unwrap();
        }
        assert_eq!(h[1].0.state.lock().volume, 45);
        assert_eq!(h[0].0.state.lock().volume, 30);
        let set = |i: usize| {
            h[i].0
                .actions()
                .iter()
                .filter(|a| *a == "SetVolume")
                .count()
        };
        assert_eq!((set(0), set(1)), (0, 1));
        assert_eq!(room_volume("RINCON_V2"), Some(45));

        want_room_volume("RINCON_V3", 90);
        assert!(
            apply_room_volume(&h[0].1, "RINCON_V3").is_err(),
            "another group's"
        );
        assert_eq!(set(2), 0);
    }

    #[test]
    fn a_groups_rooms_say_their_volumes() {
        let h = household(&["RINCON_W1", "RINCON_W2"], &[&[0, 1]]);
        for (i, (fake, renderer)) in h.iter().enumerate() {
            super::super::discovery::found(renderer.clone());
            fake.state.lock().volume = 20 + i as u32 as u8;
        }
        resolve(h[0].1.clone()).unwrap();
        refresh_volumes("RINCON_W1");
        let changed = crate::signal::engine_changed();
        let mut seen = changed.generation();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while (room_volume("RINCON_W1"), room_volume("RINCON_W2")) != (Some(20), Some(21)) {
            assert!(std::time::Instant::now() < deadline, "never read");
            seen = changed.wait_until(seen, Duration::from_millis(100));
        }
    }

    #[test]
    fn a_group_its_leader_leaves_is_led_by_another() {
        let h = household(&["RINCON_L1", "RINCON_L2"], &[&[0, 1]]);
        let lead = regroup(&h[0].1, "RINCON_L1", false).unwrap().lead.unwrap();
        assert_eq!(lead.udn, "uuid:RINCON_L2_MR");
        assert_eq!(lead.name, "RINCON_L2");
    }
}
