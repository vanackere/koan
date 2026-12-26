//! `remote.streaming_quality` can select Opus copies on metered networks
//! or on every network to reduce data use.
//!
//! The cache stores copies as `opus/<uid>.opus`, using the track's uid.
//! The database records only originals in `cached_path`. An Opus copy alone
//! leaves the track undownloaded, so the player still fetches the original
//! for offline use or when the setting calls for originals again.
//!
//! Copies have a separate limit (`remote.opus_cache_limit`) and do not
//! count against `remote.cache_limit`. When the cache exceeds its limit,
//! `trim` removes the least recently used eligible copies first.

use std::collections::HashSet;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::SystemTime;

use crate::config::{
    Config, OPUS_CACHE_LIMIT_DEFAULT, OPUS_KBPS_RANGE, StreamingQuality, parse_size_bytes,
};
use crate::db::queries::TrackRow;
use crate::db::queries::uids::is_uid;
use crate::remote::client::SubsonicAuth;
use crate::remote::profile;

const DIRECTORY: &str = "opus";

const UNKNOWN: u8 = 0;
const FREE: u8 = 1;
const METERED: u8 = 2;

/// The last metering status the app reported.
static NETWORK: AtomicU8 = AtomicU8::new(UNKNOWN);

/// Record whether the app considers the current network metered.
pub fn set_metered(metered: bool) {
    let now = if metered { METERED } else { FREE };
    if NETWORK.swap(now, Ordering::Relaxed) != now {
        super::queue::quality_changed();
    }
}

/// Android starts fetching the restored queue before it may know whether
/// the network is metered. Assume it is metered until the first report so
/// `auto` avoids fetching originals on mobile data. Other apps never report
/// metering status and treat an unknown network as unmetered.
fn is_metered(network: u8) -> bool {
    match network {
        UNKNOWN => cfg!(target_os = "android"),
        network => network == METERED,
    }
}

/// Whether the current setting and network favour Opus copies.
pub fn wanted(cfg: &Config) -> bool {
    wanted_on(
        cfg.remote.streaming_quality,
        NETWORK.load(Ordering::Relaxed),
    )
}

fn wanted_on(quality: StreamingQuality, network: u8) -> bool {
    match quality {
        StreamingQuality::Original => false,
        StreamingQuality::Auto => is_metered(network),
        StreamingQuality::Opus => true,
    }
}

/// Return the requested Opus bitrate for `track`, or `None` to fetch the
/// original.
pub(crate) fn kbps_for(cfg: &Config, track: &TrackRow, auth: &SubsonicAuth) -> Option<u32> {
    // Ask a server that has not said what it offers. If it does not transcode,
    // it sends the original. The download refuses an original that is not Ogg
    // audio, and the original is then fetched as a normal download.
    let offered = || profile::probed(auth).is_none_or(|p| p.offers(profile::TRANSCODE));
    let kbps = kbps(cfg);
    (wanted(cfg) && saves_enough(track.bitrate, kbps) && offered()).then_some(kbps)
}

fn kbps(cfg: &Config) -> u32 {
    cfg.remote
        .opus_kbps
        .clamp(*OPUS_KBPS_RANGE.start(), *OPUS_KBPS_RANGE.end())
}

/// Fetch an Opus copy if the original's bitrate exceeds 1.5 times `kbps`
/// or is unknown.
fn saves_enough(original_kbps: Option<i32>, kbps: u32) -> bool {
    original_kbps
        .and_then(|k| u32::try_from(k).ok())
        .filter(|&k| k > 0)
        .is_none_or(|original| original * 2 > kbps * 3)
}

fn directory(cfg: &Config) -> PathBuf {
    cfg.cache_dir().join(DIRECTORY)
}

/// Where the copy of the track with this uid is kept.
pub(crate) fn path_for(cfg: &Config, uid: &str) -> Option<PathBuf> {
    is_uid(uid).then(|| directory(cfg).join(format!("{uid}.opus")))
}

/// Whether `path` is a copy rather than a track's own file.
pub(crate) fn is_copy(path: &Path) -> bool {
    path.extension().is_some_and(|e| e == "opus")
        && path
            .file_stem()
            .and_then(|s| s.to_str())
            .is_some_and(is_uid)
        && path.parent().and_then(Path::file_name) == Some(DIRECTORY.as_ref())
}

/// Return the cached copy for this uid, if present. [`trim`] counts this
/// lookup as a play.
pub(crate) fn held(cfg: &Config, uid: &str) -> Option<PathBuf> {
    let path = path_for(cfg, uid)?;
    let file = std::fs::File::open(&path).ok()?;
    // If the timestamp update fails, eviction may remove this copy sooner.
    let _ = file.set_modified(SystemTime::now());
    Some(path)
}

/// Check the last Ogg page header for the end-of-stream flag. The server
/// sends no length for this transcode, so a stopped encoder can leave a
/// short file without a transfer error.
pub(crate) fn is_whole(path: &Path) -> bool {
    /// Read enough to include the last page's header even at the maximum
    /// page size of 282 header bytes plus 255 segments of 255 bytes each.
    const TAIL: u64 = 282 + 255 * 255;
    const LAST_PAGE: u8 = 0x04;
    let tail = || -> std::io::Result<Vec<u8>> {
        let mut file = std::fs::File::open(path)?;
        let length = file.metadata()?.len();
        file.seek(SeekFrom::Start(length.saturating_sub(TAIL)))?;
        let mut tail = Vec::new();
        file.read_to_end(&mut tail)?;
        Ok(tail)
    };
    tail().is_ok_and(|tail| {
        tail.windows(6)
            .rfind(|w| w.starts_with(b"OggS\0"))
            .is_some_and(|w| w[5] & LAST_PAGE != 0)
    })
}

/// List cached copies with their sizes and modification times.
fn all(cfg: &Config) -> Vec<(PathBuf, u64, SystemTime)> {
    let Ok(entries) = std::fs::read_dir(directory(cfg)) else {
        return Vec::new();
    };
    entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| is_copy(path))
        .filter_map(|path| {
            let meta = std::fs::metadata(&path).ok()?;
            let played = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
            Some((path, meta.len(), played))
        })
        .collect()
}

/// Bytes the copies take.
#[cfg(test)]
pub(crate) fn bytes(cfg: &Config) -> u64 {
    all(cfg).iter().map(|(_, size, _)| size).sum()
}

/// If the cache exceeds its limit, call `keep` to get the protected paths.
/// Delete unprotected copies in order of oldest modification time until
/// the cache fits or no eligible copies remain. Return the bytes freed.
pub(crate) fn trim(cfg: &Config, keep: impl FnOnce() -> HashSet<PathBuf>) -> u64 {
    let limit = match cfg.cache_limit_bytes() {
        // No cache at all: a copy goes once it has played.
        Some(0) => 0,
        _ => cfg
            .remote
            .opus_cache_limit
            .as_deref()
            .and_then(parse_size_bytes)
            .unwrap_or(OPUS_CACHE_LIMIT_DEFAULT),
    };
    let mut copies = all(cfg);
    let mut total: u64 = copies.iter().map(|(_, size, _)| size).sum();
    if total <= limit {
        return 0;
    }
    let keep = keep();
    copies.sort_by_key(|(_, _, played)| *played);
    let mut freed = 0;
    for (path, size, _) in copies {
        if total <= limit {
            break;
        }
        if !keep.contains(&path) && remove(&path) {
            total -= size;
            freed += size;
        }
    }
    if freed > 0 {
        log::info!("deleted {freed} bytes of Opus copies because the cache exceeded its limit");
        crate::helpers::cache_shrank(freed);
    }
    freed
}

/// Delete all Opus copies and return the number of files and bytes removed.
pub(crate) fn clear(cfg: &Config) -> (u64, u64) {
    delete(all(cfg).into_iter().map(|(path, size, _)| (path, size)))
}

/// Delete the copies of the tracks with these uids.
pub(crate) fn clear_for<'a>(cfg: &Config, uids: impl Iterator<Item = &'a str>) -> (u64, u64) {
    delete(uids.filter_map(|uid| {
        let path = path_for(cfg, uid)?;
        let size = std::fs::metadata(&path).ok()?.len();
        Some((path, size))
    }))
}

fn delete(copies: impl Iterator<Item = (PathBuf, u64)>) -> (u64, u64) {
    copies
        .filter(|(path, _)| remove(path))
        .fold((0, 0), |(files, bytes), (_, size)| {
            (files + 1, bytes + size)
        })
}

fn remove(path: &Path) -> bool {
    match std::fs::remove_file(path) {
        Ok(()) => true,
        Err(e) => {
            log::warn!("could not delete the Opus copy {}: {e}", path.display());
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    const UID: &str = "0190a5d0-7a5c-7000-8000-000000000001";

    fn uid(n: u32) -> String {
        format!("0190a5d0-7a5c-7000-8000-{n:012}")
    }

    fn config(dir: &Path) -> Config {
        let mut cfg = Config::default();
        cfg.remote.cache_dir = Some(dir.to_path_buf());
        cfg
    }

    /// A copy of `size` bytes, last played `ago` seconds ago.
    fn copy(cfg: &Config, n: u32, size: usize, ago: u64) -> PathBuf {
        let path = path_for(cfg, &uid(n)).unwrap();
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, vec![0; size]).unwrap();
        std::fs::File::open(&path)
            .unwrap()
            .set_modified(SystemTime::now() - Duration::from_secs(ago))
            .unwrap();
        path
    }

    #[test]
    fn auto_wants_copies_on_a_metered_network_only() {
        use StreamingQuality::*;
        assert!(wanted_on(Auto, METERED) && !wanted_on(Auto, FREE));
        assert!(!wanted_on(Original, METERED));
        assert!(wanted_on(Opus, FREE));
        // Android may be on mobile data before the first network report.
        assert_eq!(wanted_on(Auto, UNKNOWN), cfg!(target_os = "android"));
    }

    #[test]
    fn a_lossy_track_is_encoded_again_only_where_it_saves() {
        assert!(saves_enough(Some(900), 128));
        assert!(saves_enough(Some(320), 128));
        assert!(!saves_enough(Some(192), 128));
        assert!(!saves_enough(Some(96), 128));
        assert!(saves_enough(None, 128) && saves_enough(Some(0), 128));
    }

    #[test]
    fn a_copy_is_known_from_a_track_that_is_opus_itself() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(dir.path());
        assert!(is_copy(&path_for(&cfg, UID).unwrap()));
        assert!(!is_copy(&dir.path().join("Artist/Album/01 Song.opus")));
        assert!(!is_copy(
            &dir.path().join(format!("Artist/Album/{UID}.opus"))
        ));
        // An id that is not a uid could name a path outside the directory.
        assert!(path_for(&cfg, "../../secret").is_none());
    }

    #[test]
    fn past_the_limit_the_copies_played_longest_ago_go_first() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(dir.path());
        cfg.remote.opus_cache_limit = Some("250B".into());
        let oldest = copy(&cfg, 1, 100, 300);
        let older = copy(&cfg, 2, 100, 200);
        let newest = copy(&cfg, 3, 100, 100);
        // The oldest is in the queue: the next oldest goes in its place.
        assert_eq!(trim(&cfg, || HashSet::from([oldest.clone()])), 100);
        assert!(oldest.exists() && !older.exists() && newest.exists());
        assert_eq!(trim(&cfg, || unreachable!("within the limit")), 0);
    }

    #[test]
    fn playing_a_copy_makes_it_the_last_to_go() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(dir.path());
        cfg.remote.opus_cache_limit = Some("100B".into());
        let played = copy(&cfg, 1, 100, 300);
        let other = copy(&cfg, 2, 100, 200);
        assert_eq!(held(&cfg, &uid(1)), Some(played.clone()));
        trim(&cfg, HashSet::new);
        assert!(played.exists() && !other.exists());
    }

    #[test]
    fn with_no_cache_only_what_the_queue_needs_stays() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(dir.path());
        cfg.remote.cache_limit = Some("0".into());
        let queued = copy(&cfg, 1, 100, 300);
        let played = copy(&cfg, 2, 100, 0);
        trim(&cfg, || HashSet::from([queued.clone()]));
        assert!(queued.exists() && !played.exists());
    }

    #[test]
    fn a_copy_cut_short_is_told_from_a_whole_one() {
        let dir = tempfile::tempdir().unwrap();
        let wav = dir.path().join("tone.wav");
        crate::test_utils::generate_wav_tone(&wav, 48_000, 440.0, 3.0);
        let mut encoded = Vec::new();
        crate::audio::opus_encode::encode_ogg_opus(&wav, 128, 0, &mut encoded).unwrap();
        let path = dir.path().join("copy.opus");
        std::fs::write(&path, &encoded).unwrap();
        assert!(is_whole(&path));
        std::fs::write(&path, &encoded[..encoded.len() / 2]).unwrap();
        assert!(!is_whole(&path));
        std::fs::write(&path, b"").unwrap();
        assert!(!is_whole(&path));
    }
}
