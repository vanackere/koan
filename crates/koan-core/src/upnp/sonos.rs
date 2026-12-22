//! Sonos groups and format limits.
//!
//! Each player announces a MediaRenderer, but only the coordinator accepts
//! tracks for the players that follow it. koan uses the household's
//! `ZoneGroupTopology` to list each group once by room name and open
//! sessions on its coordinator. koan changes groups only on request through
//! `regroup`.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use url::Url;

use super::description::{Renderer, Service};
use super::soap::{self, SoapError, arg};
use super::xml::{self, Element};

/// The part of a Sonos player's description a plain renderer lacks.
#[derive(Debug, Clone, PartialEq)]
pub struct Sonos {
    /// The topology's `RINCON_…` player ID.
    pub player: String,
    pub topology: Service,
    /// The coordinator's volume service for the whole group.
    pub group_volume: Option<Service>,
    /// Runs S2, which plays 24-bit files. S1 stops at 16.
    pub s2: bool,
}

/// The highest rate any Sonos player takes.
const MAX_RATE: u32 = 48_000;

impl Sonos {
    /// The Sonos limit a file or stream exceeds, or `None` if it passes.
    /// Protocol info lists containers but omits rates and bit depths, and
    /// Sonos gives no reason when a file exceeds those limits.
    pub fn refuses(
        &self,
        extension: &str,
        rate: u32,
        channels: u16,
        bits: Option<u16>,
    ) -> Option<String> {
        if rate > MAX_RATE {
            return Some(format!(
                "Sonos plays up to 48 kHz, and this is {} kHz",
                f64::from(rate) / 1000.0
            ));
        }
        if channels > 2 {
            return Some(format!(
                "Sonos plays stereo files, and this has {channels} channels"
            ));
        }
        let deepest = if self.s2 && !matches!(extension, "wav" | "aif" | "aiff" | "aifc") {
            24
        } else {
            16
        };
        bits.filter(|bits| *bits > deepest)
            .map(|bits| format!("Sonos plays this format up to {deepest}-bit, and this is {bits}"))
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

/// A room and its player. A stereo pair or a home theatre counts as one room.
#[derive(Debug, Clone, PartialEq)]
pub struct Room {
    pub player: String,
    pub name: String,
    pub location: Url,
}

/// One group of players, as the household describes it.
#[derive(Debug, Clone, PartialEq)]
pub struct Group {
    /// The player the others follow.
    pub coordinator: String,
    pub location: Url,
    /// Audible rooms, with the coordinator's first. A group with only a
    /// Boost has none.
    pub rooms: Vec<Room>,
    /// Every player in it, the hidden ones included.
    pub players: Vec<String>,
}

impl Group {
    pub fn name(&self) -> String {
        let names: Vec<&str> = self.rooms.iter().map(|r| r.name.as_str()).collect();
        names.join(" + ")
    }

    fn has(&self, player: &str) -> bool {
        self.players.iter().any(|p| p == player)
    }
}

/// Player limit per reply, well above Sonos's 32 per household. The cap
/// limits how many players an untrusted reply can add to the cache.
const MAX_PLAYERS: usize = 256;

/// Read a `ZoneGroupState` document.
pub fn parse_groups(doc: &str) -> Result<Vec<Group>, String> {
    let root = xml::parse(doc.trim())?;
    // Older firmware leaves out the outer `ZoneGroupState`.
    let groups = if root.name == "ZoneGroups" {
        &root
    } else {
        root.child("ZoneGroups").ok_or("no ZoneGroups")?
    };
    let groups: Vec<Group> = groups
        .children_named("ZoneGroup")
        .filter_map(group)
        .collect();
    let players: usize = groups.iter().map(|g| g.players.len()).sum();
    if players > MAX_PLAYERS {
        return Err(format!("{players} players in one household"));
    }
    Ok(groups)
}

fn group(el: &Element) -> Option<Group> {
    let coordinator = el.attr("Coordinator")?.to_string();
    let members: Vec<&Element> = el.children_named("ZoneGroupMember").collect();
    let lead = members
        .iter()
        .find(|m| m.attr("UUID") == Some(coordinator.as_str()))?;
    // A stereo pair's right speaker and a Sub share a room with another
    // player, while a Boost makes no sound.
    let heard =
        |m: &&Element| m.attr("Invisible") != Some("1") && m.attr("IsZoneBridge") != Some("1");
    let mut rooms: Vec<Room> = members
        .iter()
        .copied()
        .filter(heard)
        .filter_map(|m| {
            Some(Room {
                player: m.attr("UUID")?.to_string(),
                name: m.attr("ZoneName")?.to_string(),
                location: Url::parse(m.attr("Location")?).ok()?,
            })
        })
        .collect();
    rooms.sort_by_key(|r| (r.player != coordinator, r.name.to_lowercase()));
    Some(Group {
        location: Url::parse(lead.attr("Location")?).ok()?,
        rooms,
        players: members
            .iter()
            .flat_map(|m| std::iter::once(*m).chain(m.children_named("Satellite")))
            .filter_map(|m| m.attr("UUID").map(str::to_string))
            .collect(),
        coordinator,
    })
}

/// A player's report of its household's groups.
struct Answer {
    /// The request number. Later requests take precedence even when replies
    /// arrive out of order.
    asked: u64,
    groups: Vec<Group>,
}

static QUESTIONS: AtomicU64 = AtomicU64::new(0);

/// Ask `sonos` how its household is grouped.
fn ask(sonos: &Sonos) -> Result<Answer, SoapError> {
    let action = "GetZoneGroupState";
    let asked = QUESTIONS.fetch_add(1, Ordering::Relaxed) + 1;
    let args = soap::call(&soap::client(), &sonos.topology, action, &[])?;
    let groups = parse_groups(arg(&args, "ZoneGroupState").unwrap_or_default());
    groups
        .map(|groups| Answer { asked, groups })
        .map_err(|reason| SoapError::Malformed {
            action: action.into(),
            reason,
        })
}

/// A player's last known group.
#[derive(Clone)]
struct Known {
    /// The request number for this reply.
    asked: u64,
    /// The first reply's request number identifies the household. Each
    /// reply covers the household, so omitted players have left.
    household: u64,
    group: Arc<Group>,
}

/// What is known of each player.
type Groups = HashMap<String, Known>;

static GROUPS: Mutex<Option<Groups>> = Mutex::new(None);

/// Update the household's groups from `answer` unless the cache has a
/// newer reply. Return whether the groups changed.
fn remember(answer: &Answer) -> bool {
    remember_in(GROUPS.lock().get_or_insert_default(), answer)
}

fn remember_in(known: &mut Groups, answer: &Answer) -> bool {
    let named = |player: &str| answer.groups.iter().any(|g| g.has(player));
    let held = || known.iter().filter(|(p, _)| named(p)).map(|(_, k)| k);
    if held().any(|k| k.asked > answer.asked) {
        return false;
    }
    let households: Vec<u64> = held().map(|k| k.household).collect();
    let household = households.iter().copied().min().unwrap_or(answer.asked);
    let before = known.len();
    known.retain(|player, k| named(player) || !households.contains(&k.household));
    let mut changed = known.len() != before;
    for group in &answer.groups {
        let group = Arc::new(group.clone());
        for player in &group.players {
            let now = Known {
                asked: answer.asked,
                household,
                group: group.clone(),
            };
            let was = known.insert(player.clone(), now);
            changed |= was.is_none_or(|was| was.group != group);
        }
    }
    changed
}

/// List `renderers` with their rooms, giving each Sonos group one output
/// named for its audible rooms. Omit groups with no audible rooms and list
/// non-Sonos renderers and players with unknown groups individually.
///
/// Until discovery finds the coordinator, another member represents the
/// group. Selecting that member calls `resolve` to find the coordinator.
pub fn outputs(renderers: Vec<Renderer>) -> Vec<(Renderer, Vec<Room>)> {
    let known = GROUPS.lock();
    let mut listed = Vec::new();
    let mut groups: HashMap<String, (Renderer, Arc<Group>)> = HashMap::new();
    for renderer in renderers {
        let group = renderer.sonos.as_ref().and_then(|s| {
            Some((
                s.player.clone(),
                known.as_ref()?.get(&s.player)?.group.clone(),
            ))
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
        (renderer, group.rooms.clone())
    }));
    listed
}

/// Fetch the coordinator at `location` for group `name`. Register it with
/// discovery as if it had announced itself so it represents the group.
fn leader(location: &Url, name: String) -> Result<Renderer, String> {
    let mut lead =
        super::discovery::fetch(location)?.ok_or_else(|| format!("{name} is not a speaker"))?;
    super::discovery::found(lead.clone());
    lead.name = name;
    Ok(lead)
}

/// Return the current coordinator for Sonos or `renderer` itself otherwise.
/// Groups can change after discovery, so check again before opening a session.
/// Call this off the player thread as it can take several round trips.
pub fn resolve(renderer: Renderer) -> Result<Renderer, String> {
    let Some(sonos) = &renderer.sonos else {
        return Ok(renderer);
    };
    let answer = match ask(sonos) {
        Ok(answer) => answer,
        Err(SoapError::Unreachable(e)) => {
            return Err(format!("{} is not answering: {e}", renderer.name));
        }
        // Sonos returns 501 if the household won't fit in the reply.
        // Try the player anyway. Followers refuse tracks.
        Err(e) => {
            log::warn!("sonos: could not read groups from {}: {e}", renderer.name);
            return Ok(renderer);
        }
    };
    if remember(&answer) {
        crate::signal::engine_changed().bump();
    }
    let Some(group) = answer.groups.iter().find(|g| g.has(&sonos.player)) else {
        return Ok(renderer);
    };
    if group.coordinator != sonos.player {
        log::info!(
            "sonos: {} follows {}; playing there",
            renderer.name,
            group.name()
        );
        return leader(&group.location, group.name());
    }
    let mut lead = renderer;
    if !group.rooms.is_empty() {
        lead.name = group.name();
    }
    Ok(lead)
}

/// Time to wait for the household to confirm regrouping, since the speaker
/// acknowledges the command first.
const REGROUPED: Duration = Duration::from_secs(8);
const ASK_AGAIN: Duration = Duration::from_millis(300);

/// The group after a room joins or leaves.
#[derive(Debug, PartialEq)]
pub struct Regrouped {
    /// The combined room names.
    pub name: String,
    /// The new coordinator's renderer if the coordinator changed.
    pub lead: Option<Renderer>,
}

/// Have `room` (a player ID) join or leave `renderer`'s group. This blocks
/// for several round trips until the household confirms the change.
pub fn regroup(renderer: &Renderer, room: &str, join: bool) -> Result<Regrouped, String> {
    let said = |e: SoapError| e.to_string();
    let sonos = renderer
        .sonos
        .as_ref()
        .ok_or_else(|| format!("{} is not a Sonos speaker", renderer.name))?;
    let before = ask(sonos).map_err(said)?;
    let group = before
        .groups
        .iter()
        .find(|g| g.has(&sonos.player))
        .ok_or("That speaker is in no group.")?;
    if group.has(room) == join {
        if remember(&before) {
            crate::signal::engine_changed().bump();
        }
        return Ok(Regrouped {
            name: group.name(),
            lead: None,
        });
    }
    let from = before
        .groups
        .iter()
        .find(|g| g.rooms.iter().any(|r| r.player == room))
        .ok_or("Sonos cannot find that room.")?;
    let player = from
        .rooms
        .iter()
        .find(|r| r.player == room)
        .expect("found by it above");
    if !join && group.rooms.len() < 2 {
        return Err(format!("{} is the only room in its group.", player.name));
    }
    let transport = super::discovery::fetch(&player.location)?
        .ok_or_else(|| format!("{} is not a speaker", player.name))?
        .av_transport;
    let tell = |action: &str, args: &[(&str, &str)]| {
        let mut all = vec![("InstanceID", "0")];
        all.extend_from_slice(args);
        soap::call(&soap::client(), &transport, action, &all).map_err(said)
    };
    // Leave first, even when joining another group, so a remaining room can
    // take over as coordinator.
    if from.rooms.len() > 1 {
        tell("BecomeCoordinatorOfStandaloneGroup", &[])?;
    }
    if join {
        tell(
            "SetAVTransportURI",
            &[
                ("CurrentURI", &format!("x-rincon:{}", group.coordinator)),
                ("CurrentURIMetaData", ""),
            ],
        )?;
    }
    log::info!(
        "sonos: {} {} {}",
        player.name,
        if join { "joins" } else { "leaves" },
        group.name()
    );

    // The group is known from here by a room that stays in it.
    let stays = group
        .rooms
        .iter()
        .find(|r| r.player != room)
        .map_or(sonos.player.as_str(), |r| r.player.as_str());
    let deadline = Instant::now() + REGROUPED;
    loop {
        // Retry because the speaker may briefly stop answering while it
        // changes groups.
        if let Ok(now) = ask(sonos)
            && let Some(after) = now.groups.iter().find(|g| g.has(stays))
            && after.has(room) == join
        {
            if remember(&now) {
                crate::signal::engine_changed().bump();
            }
            let lead = (after.coordinator != group.coordinator)
                .then(|| leader(&after.location, after.name()))
                .transpose()?;
            return Ok(Regrouped {
                name: after.name(),
                lead,
            });
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "Sonos did not confirm the group change for {}.",
                player.name
            ));
        }
        thread::sleep(ASK_AGAIN);
    }
}

/// Whether a refresh is running and whether new discoveries need another pass.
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
pub fn refresh(players: impl Fn() -> Vec<Sonos> + Send + 'static) {
    {
        let mut refresh = REFRESH.lock();
        if refresh.running {
            refresh.again = true;
            return;
        }
        refresh.running = true;
    }
    let spawned = thread::Builder::new()
        .name("koan-sonos-groups".into())
        .spawn(move || {
            loop {
                if ask_each_household(&players()) {
                    crate::signal::engine_changed().bump();
                }
                let mut refresh = REFRESH.lock();
                if !std::mem::take(&mut refresh.again) {
                    refresh.running = false;
                    return;
                }
            }
        });
    if let Err(e) = spawned {
        log::warn!("sonos: could not ask for groups: {e}");
        *REFRESH.lock() = Refresh::default();
    }
}

/// Skip players covered by an earlier reply, since any player can describe
/// its whole household.
fn ask_each_household(players: &[Sonos]) -> bool {
    let mut described: Vec<String> = Vec::new();
    let mut changed = false;
    for sonos in players {
        if described.contains(&sonos.player) {
            continue;
        }
        match ask(sonos) {
            Ok(answer) => {
                changed |= remember(&answer);
                described.extend(answer.groups.into_iter().flat_map(|g| g.players));
            }
            Err(e) => log::info!("sonos: could not read groups from {}: {e}", sonos.player),
        }
    }
    changed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::upnp::fake::FakeRenderer;

    const GROUPED: &str = include_str!("fixtures/sonos-groups.xml");

    #[test]
    fn groups_name_the_rooms_heard_and_hold_every_player() {
        let groups = parse_groups(GROUPED).unwrap();
        let names: Vec<String> = groups.iter().map(Group::name).collect();
        // A group of two rooms, a stereo pair, a home theatre, and a Boost.
        assert_eq!(names, ["Kitchen + Bathroom", "Office", "Living Room", ""]);
        assert_eq!(groups[0].coordinator, "RINCON_KITCHEN01400");
        assert_eq!(
            groups[1].players,
            ["RINCON_OFFICEL01400", "RINCON_OFFICER01400"]
        );
        assert_eq!(
            groups[2].players,
            ["RINCON_ARC01400", "RINCON_SUB01400"],
            "satellites belong to the room"
        );
    }

    #[test]
    fn older_firmware_leaves_out_the_outer_element() {
        let bare = GROUPED
            .replace("<ZoneGroupState>", "")
            .replace("<VanishedDevices/>", "")
            .replace("</ZoneGroupState>", "");
        assert_eq!(parse_groups(&bare), parse_groups(GROUPED));
        assert!(parse_groups("<nothing/>").is_err());
    }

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
            s2: false,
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
    }

    /// A follower stands in for a missing coordinator. Selecting the
    /// follower resolves the coordinator under the group name.
    #[test]
    fn a_follower_leads_to_its_coordinator() {
        let lead = FakeRenderer::start("", true, false);
        let follower = FakeRenderer::start("", true, false);
        let lead_renderer = lead.sonos("RINCON_LEAD", true);
        let follower_renderer = follower.sonos("RINCON_FOLLOW", true);
        // Each player starts with its own entry.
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
    /// A household of `players` whose speakers regroup as they are told.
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
        // There already: nothing is sent.
        let sent = h[1].0.actions().len();
        assert_eq!(
            regroup(&h[0].1, "RINCON_J2", true),
            still_led("RINCON_J1 + RINCON_J2")
        );
        assert_eq!(h[1].0.actions().len(), sent);

        assert_eq!(regroup(&h[0].1, "RINCON_J2", false), still_led("RINCON_J1"));
        assert_eq!(names(&h[0].1), ["RINCON_J1"]);
        let alone = regroup(&h[0].1, "RINCON_J1", false).unwrap_err();
        assert!(alone.contains("only room"), "{alone}");
    }

    #[test]
    fn a_group_its_leader_leaves_is_led_by_another() {
        let h = household(&["RINCON_L1", "RINCON_L2"], &[&[0, 1]]);
        let lead = regroup(&h[0].1, "RINCON_L1", false).unwrap().lead.unwrap();
        assert_eq!(lead.udn, "uuid:RINCON_L2_MR");
        assert_eq!(lead.name, "RINCON_L2");
    }
    fn group_of(players: &[&str]) -> Group {
        let location = Url::parse("http://192.0.2.1:1400/d.xml").unwrap();
        Group {
            coordinator: players[0].into(),
            location: location.clone(),
            rooms: players
                .iter()
                .map(|p| Room {
                    player: (*p).into(),
                    name: (*p).into(),
                    location: location.clone(),
                })
                .collect(),
            players: players.iter().map(|p| (*p).into()).collect(),
        }
    }

    /// Concurrent requests can receive replies in reverse order.
    #[test]
    fn an_answer_to_an_earlier_question_changes_nothing() {
        let mut known = Groups::new();
        let answer = |asked, groups| Answer { asked, groups };
        let apart = vec![group_of(&["A"]), group_of(&["B"])];
        assert!(remember_in(&mut known, &answer(2, apart.clone())));
        assert!(!remember_in(
            &mut known,
            &answer(1, vec![group_of(&["A", "B"])])
        ));
        assert_eq!(known["B"].group.coordinator, "B");
        assert!(!remember_in(&mut known, &answer(3, apart)), "nothing moved");
        // A player no longer in the household is forgotten.
        assert!(remember_in(&mut known, &answer(4, vec![group_of(&["A"])])));
        assert_eq!(known.len(), 1);
    }

    #[test]
    fn a_household_past_all_reason_is_refused() {
        let member = |n| {
            format!(r#"<ZoneGroupMember UUID="P{n}" Location="http://192.0.2.1/" ZoneName="R"/>"#)
        };
        let members: String = (0..=MAX_PLAYERS).map(member).collect();
        let doc = format!(
            r#"<ZoneGroups><ZoneGroup Coordinator="P0">{members}</ZoneGroup></ZoneGroups>"#
        );
        assert!(parse_groups(&doc).unwrap_err().contains("players"));
    }
}
