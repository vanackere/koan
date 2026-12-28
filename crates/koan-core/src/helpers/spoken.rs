//! Match voice requests such as "Keane", "Hopes and Fears by Keane" and
//! "my Running playlist" to a single selection.
//!
//! The assistant supplies the spoken words and any fields it recognised.
//! Artist, record and track searches use the same queries as the search
//! page. A voice request needs one result because the listener cannot
//! choose from a list.

use rusqlite::Connection;
use unicode_normalization::UnicodeNormalization;
use unicode_normalization::char::is_combining_mark;

use crate::db::connection::DbError;
use crate::db::queries::{self, AlbumRow, ArtistRow, PlaylistRow, RandomFilter, TrackRow};
use crate::shelves::{self, Shelf, Sizes};

/// All fields are optional. The assistant can supply just the spoken words
/// in `query`. An empty request means "play some music".
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Spoken {
    /// The words as heard.
    pub query: Option<String>,
    pub title: Option<String>,
    pub album: Option<String>,
    pub artist: Option<String>,
    pub playlist: Option<String>,
    pub genre: Option<String>,
}

/// The library selection that best matches the voice request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Heard {
    Playlist(i64),
    Artist(i64),
    Album(i64),
    /// The selected track and its record, if known.
    Track {
        id: i64,
        album: Option<i64>,
    },
    Genre(String),
}

/// Maximum number of search results to compare in each category.
const WEIGHED: Sizes = Sizes {
    artists: 20,
    albums: 20,
    tracks: 50,
};

impl Spoken {
    /// Treat blank fields as absent.
    fn said(field: &Option<String>) -> Option<&str> {
        field.as_deref().map(str::trim).filter(|s| !s.is_empty())
    }

    /// Whether every field is absent or blank.
    pub fn is_empty(&self) -> bool {
        [
            &self.query,
            &self.title,
            &self.album,
            &self.artist,
            &self.playlist,
            &self.genre,
        ]
        .into_iter()
        .all(|f| Self::said(f).is_none())
    }

    /// Describe an unsuccessful request using the original query or the recognised fields.
    pub fn words(&self) -> String {
        if let Some(query) = Self::said(&self.query) {
            return query.to_owned();
        }
        [
            &self.title,
            &self.album,
            &self.artist,
            &self.playlist,
            &self.genre,
        ]
        .into_iter()
        .filter_map(Self::said)
        .collect::<Vec<_>>()
        .join(", ")
    }
}

/// Match quality, from weakest to strongest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Closeness {
    /// The candidate failed the stronger name and word checks.
    Loose,
    /// Every requested word appears in the name, artist or record title.
    Words,
    /// The name starts with the requested words in order.
    Begins,
    /// The names match after normalisation, allowing for differences in spacing.
    Same,
}

/// Ignore case, accents and punctuation when comparing names. Drop a
/// leading "the" when another word follows because speakers often omit it.
fn sounded(s: &str) -> String {
    let plain: String = s
        .nfkd()
        .filter(|c| !is_combining_mark(*c) && !matches!(c, '\'' | '’'))
        .map(|c| if c.is_alphanumeric() { c } else { ' ' })
        .collect::<String>()
        .to_lowercase();
    let words: Vec<&str> = plain.split_whitespace().collect();
    match words.as_slice() {
        ["the", rest @ ..] if !rest.is_empty() => rest.join(" "),
        all => all.join(" "),
    }
}

/// Score `name` against `asked`. Related names in `around` can supply missing words.
fn closeness(asked: &str, name: &str, around: &[&str]) -> Closeness {
    let asked = sounded(asked);
    let name = sounded(name);
    // Punctuation alone, as in "!!!", leaves no words to compare.
    // Two empty normalised names must not count as an exact match.
    if asked.is_empty() {
        return Closeness::Loose;
    }
    // Ignore spaces too so "acdc" matches "AC/DC".
    if name == asked || name.replace(' ', "") == asked.replace(' ', "") {
        return Closeness::Same;
    }
    if name
        .strip_prefix(asked.as_str())
        .is_some_and(|rest| rest.starts_with(' '))
    {
        return Closeness::Begins;
    }
    let around: Vec<String> = around.iter().map(|s| sounded(s)).collect();
    let held = |word: &str| {
        name.split(' ')
            .chain(around.iter().flat_map(|s| s.split(' ')))
            .any(|w| w == word)
    };
    if asked.split(' ').all(held) {
        Closeness::Words
    } else {
        Closeness::Loose
    }
}

/// Keep the first result on a tie to preserve the search ranking.
fn closest<T, C: PartialOrd + Copy>(
    rows: impl IntoIterator<Item = T>,
    score: impl Fn(&T) -> C,
) -> Option<(C, T)> {
    rows.into_iter().fold(None, |best, row| {
        let here = score(&row);
        match best {
            Some((held, _)) if held >= here => best,
            _ => Some((here, row)),
        }
    })
}

/// Compare the recognised artist with the library credit. Either name can
/// contain extra words, so "Queen" matches "Queen and David Bowie" in either
/// direction. Return `None` if neither name contains all the other's words
/// and the names differ even without spaces.
fn fit(asked: &str, name: &str) -> Option<Closeness> {
    let here = closeness(asked, name, &[]).max(closeness(name, asked, &[]).min(Closeness::Words));
    (here > Closeness::Loose).then_some(here)
}

/// Search `user`'s library at `now`. Offline, restrict artist, record and
/// track searches to music on this device.
struct Library<'a> {
    conn: &'a Connection,
    user: i64,
    now: i64,
    on_device: bool,
}

impl Library<'_> {
    fn artists(&self, words: &str) -> Result<Vec<ArtistRow>, DbError> {
        let shelf = Shelf::Search(words);
        shelves::artists_of(
            self.conn,
            shelf,
            self.user,
            self.now,
            self.on_device,
            WEIGHED.artists,
        )
        .map(|s| s.preview)
    }

    fn albums(&self, words: &str) -> Result<Vec<AlbumRow>, DbError> {
        let shelf = Shelf::Search(words);
        shelves::albums_of(
            self.conn,
            shelf,
            self.user,
            self.now,
            self.on_device,
            WEIGHED.albums,
        )
        .map(|s| s.preview)
    }

    fn tracks(&self, words: &str) -> Result<Vec<TrackRow>, DbError> {
        let shelf = Shelf::Search(words);
        shelves::tracks_of(
            self.conn,
            shelf,
            self.user,
            self.now,
            self.on_device,
            WEIGHED.tracks,
        )
        .map(|s| s.preview)
    }

    /// There are few playlists and no playlist search index. Compare all
    /// their names and reject matches based on scattered letters alone.
    fn playlist(&self, words: &str) -> Result<Option<(Closeness, PlaylistRow)>, DbError> {
        let rows = queries::list_playlists(self.conn, self.user)?;
        Ok(
            closest(rows, |p| closeness(words, &p.name, &[]))
                .filter(|(c, _)| *c > Closeness::Loose),
        )
    }

    fn has_genre(&self, genre: &str) -> Result<bool, DbError> {
        genre_tracks(self.conn, genre, 1, self.on_device).map(|t| !t.is_empty())
    }
}

fn track(row: TrackRow) -> Heard {
    Heard::Track {
        id: row.id,
        album: row.album_id,
    }
}

/// Return the best library match for `spoken`, or `None` if no search succeeds.
///
/// Try the recognised fields in order of specificity, from track title to
/// genre. If none matches, search for the spoken words among artists,
/// records, playlists, genres and tracks.
pub fn hear(
    conn: &Connection,
    spoken: &Spoken,
    user: i64,
    now: i64,
    on_device: bool,
) -> Result<Option<Heard>, DbError> {
    let library = Library {
        conn,
        user,
        now,
        on_device,
    };
    let artist = Spoken::said(&spoken.artist);
    // If the assistant identified an artist, exclude unrelated credits
    // and prefer the closest artist name.
    let by = |name: &str| match artist {
        Some(asked) => fit(asked, name),
        None => Some(Closeness::Same),
    };
    let on_album = |name: &str| {
        Spoken::said(&spoken.album).map_or(Closeness::Same, |a| closeness(a, name, &[]))
    };

    if let Some(title) = Spoken::said(&spoken.title) {
        let mut rows = library.tracks(title)?;
        if let Some(artist) = artist {
            rows.extend(library.tracks(&format!("{artist} {title}"))?);
        }
        let rows = rows.into_iter().filter_map(|t| {
            let by = by(&t.artist_name).max(by(&t.album_artist_name))?;
            Some((by, t))
        });
        let found = closest(rows, |(by, t)| {
            (
                closeness(title, &t.title, &[]),
                *by,
                on_album(&t.album_title),
            )
        });
        if let Some((_, (_, row))) = found {
            return Ok(Some(track(row)));
        }
    }
    if let Some(album) = Spoken::said(&spoken.album) {
        let mut rows = library.albums(album)?;
        if let Some(artist) = artist {
            rows.extend(library.albums(&format!("{artist} {album}"))?);
        }
        let rows = rows
            .into_iter()
            .filter_map(|a| Some((by(&a.artist_name)?, a)));
        let found = closest(rows, |(by, a)| (closeness(album, &a.title, &[]), *by));
        if let Some((_, (_, row))) = found {
            return Ok(Some(Heard::Album(row.id)));
        }
    }
    if let Some(name) = Spoken::said(&spoken.playlist)
        && let Some((_, row)) = library.playlist(name)?
    {
        return Ok(Some(Heard::Playlist(row.id)));
    }
    if let Some(name) = artist {
        let found = closest(library.artists(name)?, |a| closeness(name, &a.name, &[]));
        if let Some((_, row)) = found {
            return Ok(Some(Heard::Artist(row.id)));
        }
    }
    if let Some(genre) = Spoken::said(&spoken.genre)
        && library.has_genre(genre)?
    {
        return Ok(Some(Heard::Genre(genre.to_owned())));
    }
    match Spoken::said(&spoken.query) {
        Some(words) => anything(&library, words),
        None => Ok(None),
    }
}

/// Draw up to `count` tracks at random from `genre`.
/// With `on_device`, draw only tracks that can play offline.
pub fn genre_tracks(
    conn: &Connection,
    genre: &str,
    count: u32,
    on_device: bool,
) -> Result<Vec<i64>, DbError> {
    let filter = RandomFilter {
        genre: Some(genre),
        on_device,
        ..Default::default()
    };
    let rows = queries::random_tracks_where(conn, count, &filter)?;
    Ok(rows.into_iter().map(|t| t.id).collect())
}

/// Match the spoken words without using the assistant's recognised fields.
/// Break ties in favour of artists, then records, playlists, genres and tracks.
/// "Weezer" usually means the band rather than its first record.
fn anything(library: &Library, words: &str) -> Result<Option<Heard>, DbError> {
    let artist = closest(library.artists(words)?, |a| closeness(words, &a.name, &[]))
        .map(|(c, a)| (c, Heard::Artist(a.id)));
    let album = closest(library.albums(words)?, |a| {
        closeness(words, &a.title, &[&a.artist_name])
    })
    .map(|(c, a)| (c, Heard::Album(a.id)));
    let playlist = library
        .playlist(words)?
        .map(|(c, p)| (c, Heard::Playlist(p.id)));
    // Require the full genre name because many track titles mention a genre.
    let genre = library
        .has_genre(words)?
        .then(|| (Closeness::Same, Heard::Genre(words.to_owned())));
    let track = closest(library.tracks(words)?, |t| {
        closeness(words, &t.title, &[&t.artist_name, &t.album_title])
    })
    .map(|(c, t)| (c, track(t)));
    let found = [artist, album, playlist, genre, track]
        .into_iter()
        .flatten();
    Ok(closest(found, |(c, _)| *c).map(|(_, (_, heard))| heard))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::connection::Database;
    use crate::db::queries::{
        LOCAL_USER, create_playlist, get_album, get_artist, get_playlist, get_track_row,
        sample_meta, upsert_track,
    };

    fn library() -> Database {
        let conn = Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "foreign_keys", "on").unwrap();
        crate::db::schema::create_tables(&conn).unwrap();
        let db = Database { conn };
        for (title, artist, album) in [
            ("Everybody's Changing", "Keane", "Hopes and Fears"),
            ("Bedshaped", "Keane", "Hopes and Fears"),
            ("Changes", "David Bowie", "Hunky Dory"),
            ("Changes", "Black Sabbath", "Vol. 4"),
            ("Eple", "Röyksopp", "Melody A.M."),
            ("Thunderstruck", "AC/DC", "The Razors Edge"),
            ("Keane", "Bryn", "Tide"),
            ("Come Together", "The Beatles", "Abbey Road"),
            ("Wild Things", "Alice Kate", "Blue"),
            ("Running Late", "Kate", "Blue"),
            ("Running Late", "Kate", "Blue (Live)"),
            ("Mist", "Kate", "Kate Blue"),
        ] {
            upsert_track(&db.conn, &sample_meta(title, artist, album)).unwrap();
        }
        create_playlist(&db.conn, LOCAL_USER, "Running", None).unwrap();
        db
    }

    fn ask(db: &Database, spoken: Spoken) -> Option<Heard> {
        hear(&db.conn, &spoken, LOCAL_USER, 1_800_000_000, false).unwrap()
    }

    /// What was heard, by name.
    fn named(db: &Database, heard: Option<Heard>) -> String {
        let conn = &db.conn;
        match heard {
            None => "nothing".into(),
            Some(Heard::Artist(id)) => {
                format!("artist {}", get_artist(conn, id).unwrap().unwrap().name)
            }
            Some(Heard::Album(id)) => {
                let album = get_album(conn, id).unwrap().unwrap();
                format!("album {} - {}", album.artist_name, album.title)
            }
            Some(Heard::Playlist(id)) => {
                format!("playlist {}", get_playlist(conn, id).unwrap().unwrap().name)
            }
            Some(Heard::Track { id, .. }) => {
                let track = get_track_row(conn, id).unwrap().unwrap();
                format!("track {} - {}", track.artist_name, track.title)
            }
            Some(Heard::Genre(genre)) => format!("genre {genre}"),
        }
    }

    fn words(db: &Database, query: &str) -> String {
        let spoken = Spoken {
            query: Some(query.into()),
            ..Default::default()
        };
        named(db, ask(db, spoken))
    }

    #[test]
    fn words_alone_find_what_they_name() {
        let db = library();
        assert_eq!(words(&db, "keane"), "artist Keane");
        assert_eq!(
            words(&db, "hopes and fears"),
            "album Keane - Hopes and Fears"
        );
        assert_eq!(words(&db, "running"), "playlist Running");
        assert_eq!(words(&db, "bedshaped"), "track Keane - Bedshaped");
        assert_eq!(
            words(&db, "everybody's changing keane"),
            "track Keane - Everybody's Changing"
        );
    }

    #[test]
    fn a_name_is_matched_as_it_sounds() {
        let db = library();
        assert_eq!(words(&db, "royksopp"), "artist Röyksopp");
        assert_eq!(words(&db, "ac dc"), "artist AC/DC");
        assert_eq!(words(&db, "beatles"), "artist The Beatles");
        assert_eq!(words(&db, "zzzz"), "nothing");
    }

    #[test]
    fn what_the_assistant_understood_comes_before_the_words() {
        let db = library();
        let title = |artist: &str| Spoken {
            query: Some(format!("changes by {artist}")),
            title: Some("Changes".into()),
            artist: Some(artist.into()),
            ..Default::default()
        };
        assert_eq!(
            named(&db, ask(&db, title("Black Sabbath"))),
            "track Black Sabbath - Changes"
        );
        assert_eq!(
            named(&db, ask(&db, title("David Bowie"))),
            "track David Bowie - Changes"
        );
        let album = Spoken {
            album: Some("Hunky Dory".into()),
            artist: Some("David Bowie".into()),
            ..Default::default()
        };
        assert_eq!(
            named(&db, ask(&db, album)),
            "album David Bowie - Hunky Dory"
        );
        let genre = |genre: &str| Spoken {
            query: Some("keane".into()),
            genre: Some(genre.into()),
            ..Default::default()
        };
        assert_eq!(
            named(&db, ask(&db, genre("electronic"))),
            "genre electronic"
        );
        // If the genre has no tracks, fall back to the spoken words.
        assert_eq!(named(&db, ask(&db, genre("Jazz"))), "artist Keane");
    }

    #[test]
    fn the_artist_asked_for_is_the_one_who_plays() {
        let db = library();
        let by = |artist: &str| Spoken {
            album: Some("Blue".into()),
            artist: Some(artist.into()),
            ..Default::default()
        };
        assert_eq!(named(&db, ask(&db, by("Kate"))), "album Kate - Blue");
        assert_eq!(
            named(&db, ask(&db, by("Alice Kate"))),
            "album Alice Kate - Blue"
        );
        // Keane has no record called Blue. Fall back to the requested artist.
        assert_eq!(named(&db, ask(&db, by("Keane"))), "artist Keane");
        let live = Spoken {
            title: Some("Running Late".into()),
            album: Some("Blue (Live)".into()),
            artist: Some("Kate and Friends".into()),
            ..Default::default()
        };
        let Some(Heard::Track { album, .. }) = ask(&db, live) else {
            panic!("no track");
        };
        assert_eq!(
            named(&db, album.map(Heard::Album)),
            "album Kate - Blue (Live)"
        );
    }

    #[test]
    fn a_genre_plays_only_what_can_play() {
        let db = library();
        assert_eq!(words(&db, "electronic"), "genre electronic");
        assert!(
            !genre_tracks(&db.conn, "electronic", 5, false)
                .unwrap()
                .is_empty()
        );
        // The sample tracks are files on this device.
        let all = genre_tracks(&db.conn, "Electronic", 100, false)
            .unwrap()
            .len();
        let here = genre_tracks(&db.conn, "Electronic", 100, true)
            .unwrap()
            .len();
        assert_eq!(here, all);
        let away = crate::db::queries::TrackMeta {
            path: None,
            source: "remote".into(),
            remote_id: Some("r-1".into()),
            ..sample_meta("Far", "Bryn", "Away")
        };
        upsert_track(&db.conn, &away).unwrap();
        let ids = |on_device| {
            genre_tracks(&db.conn, "Electronic", 100, on_device)
                .unwrap()
                .len()
        };
        assert_eq!((ids(false), ids(true)), (all + 1, here));
    }

    #[test]
    fn saying_nothing_names_nothing() {
        let db = library();
        let blank = Spoken {
            query: Some("  ".into()),
            ..Default::default()
        };
        assert!(blank.is_empty());
        assert_eq!(ask(&db, blank), None);
    }
}
