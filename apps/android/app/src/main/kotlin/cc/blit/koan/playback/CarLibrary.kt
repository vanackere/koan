package cc.blit.koan.playback

import android.net.Uri
import android.os.Bundle
import android.provider.MediaStore
import androidx.annotation.DrawableRes
import androidx.annotation.OptIn
import androidx.media3.common.MediaItem
import androidx.media3.common.MediaMetadata
import androidx.media3.common.util.UnstableApi
import androidx.media3.session.MediaConstants
import cc.blit.koan.R
import cc.blit.koan.ffi.Album
import cc.blit.koan.ffi.AlbumSort
import cc.blit.koan.ffi.Artist
import cc.blit.koan.ffi.ArtistSort
import cc.blit.koan.ffi.KoanEngineInterface
import cc.blit.koan.ffi.LibraryPick
import cc.blit.koan.ffi.Playlist
import cc.blit.koan.ffi.ShelfKind
import cc.blit.koan.ffi.Spoken
import cc.blit.koan.ffi.Track
import cc.blit.koan.ffi.TrackSet
import cc.blit.koan.ui.library.NoFilter
import cc.blit.koan.ui.library.text

/**
 * The Media3 library tree for Android Auto and other authorised browsers.
 *
 * Android Auto shows up to four tabs. Tapping a record or playlist starts
 * playback. Its tracks appear in the queue beside Now Playing. Long lists
 * under Albums and Artists are grouped by initial.
 *
 * A tap can return just the media ID, even after the app restarts. Each ID
 * is a path that names records, artists, playlists and tracks by UID because
 * a sync can reassign database row IDs. An entry without a UID is not listed.
 */
@OptIn(UnstableApi::class)
class CarLibrary(
    private val packageName: String,
    /** The content provider authority for artwork URIs. */
    val artAuthority: String,
    /** The engine's `nameInitial`. */
    private val initial: (String) -> String,
) {
    /** The children of `id`, or `null` if the ID does not identify a folder or artist. */
    suspend fun children(engine: KoanEngineInterface, id: String): List<MediaItem>? {
        val path = path(id)
        return when (path.firstOrNull()) {
            null -> tabs()
            RECENT -> engine.recentlyPlayed(null).run {
                albums(albums.take(SHELF), "Records") + artists(engine, artists.take(SHELF), "Artists")
            }
            PLAYLISTS -> playlists(engine)
            FAVOURITES -> shelf(engine, ShelfKind.Favourites, listOf(FAVOURITES))
            LIBRARY -> listOf(
                folder(ALBUMS, "Albums", R.drawable.koan_album, MediaMetadata.MEDIA_TYPE_FOLDER_ALBUMS),
                folder(ARTISTS, "Artists", R.drawable.koan_artist, MediaMetadata.MEDIA_TYPE_FOLDER_ARTISTS),
                folder(ADDED, "Recently Added", R.drawable.koan_clock, MediaMetadata.MEDIA_TYPE_FOLDER_ALBUMS),
                folder(DOWNLOADED, "Downloaded", R.drawable.koan_disk, MediaMetadata.MEDIA_TYPE_FOLDER_ALBUMS),
            )
            ALBUMS -> byInitial(path, engine.albums(null, AlbumSort.TITLE, 0, null, NoFilter).filter { it.uid != null }, { it.title }) { albums(it) }
            ARTISTS -> byInitial(path, uids(engine, engine.artistListing(null, NoFilter, ArtistSort.NAME)), { it.first.name }) {
                it.map { (artist, uid) -> artist(artist, uid) }
            }
            ADDED -> albums(engine.albums(null, AlbumSort.RECENTLY_ADDED, 0, null, NoFilter).take(SPLIT_ABOVE))
            DOWNLOADED ->
                albums(engine.albums(null, AlbumSort.DOWNLOADED, 0, null, NoFilter.copy(downloaded = true)).take(SPLIT_ABOVE))
            ARTIST -> path.getOrNull(1)?.let { artistPage(engine, it) }
            else -> null
        }
    }

    /** Rebuild an item by ID so a client can ask for it after the cache is cleared. */
    suspend fun item(engine: KoanEngineInterface, id: String): MediaItem? {
        val path = path(id)
        val first = path.firstOrNull() ?: return root()
        tabs().firstOrNull { it.mediaId == id }?.let { return it }
        if (first == ARTIST) {
            val uid = path.getOrNull(1) ?: return null
            return engine.artistForUid(uid)?.let { engine.artist(it) }?.let { artist(it, uid) }
        }
        val listing = when (first) {
            PLAY_ALBUM -> path.getOrNull(1)?.let { engine.albumForUid(it) }?.let { engine.album(it) }.let { albums(listOfNotNull(it)) }
            PLAY_ARTIST -> path.getOrNull(1)?.let { artistPage(engine, it) }
            PLAY_PLAYLIST -> playlists(engine)
            TRACK -> pick(path).let { it as? LibraryPick.Track }?.shelf?.let { shelf(engine, it, path.drop(1).dropLast(1)) }
            else -> null
        }
        if (listing != null) return listing.firstOrNull { it.mediaId == id }
        val folder = children(engine, id(LIBRARY)).orEmpty().firstOrNull { it.mediaId == id(first) } ?: return null
        return path.getOrNull(1)?.let { folder(path, it, null, MediaMetadata.MEDIA_TYPE_FOLDER_MIXED) } ?: folder
    }

    /** Search the same artists, records and tracks as the app's search page. */
    suspend fun search(engine: KoanEngineInterface, query: String): List<MediaItem> =
        if (query.isBlank()) emptyList() else shelf(engine, ShelfKind.Search(query.trim()), listOf(SEARCH, query.trim()))

    /**
     * Play the selection. An item without a media ID carries a voice request.
     * Return the new queue item IDs, or an empty list when resuming the queue.
     */
    suspend fun play(engine: KoanEngineInterface, item: MediaItem, positionMs: ULong = 0u): List<String> {
        val asked = item.requestMetadata
        val path = path(item.mediaId)
        return when {
            item.mediaId.isEmpty() || item.mediaId == MediaItem.DEFAULT_MEDIA_ID ->
                engine.playSpoken(spoken(asked.searchQuery, asked.extras))
            path.firstOrNull() == RESUME -> {
                engine.resume()
                emptyList()
            }
            else -> engine.playPick(pick(path) ?: throw NothingThere(), positionMs)
        }
    }

    /**
     * The track ID includes the list it came from. As on the phone, playback
     * continues with the following tracks in that list.
     */
    private fun pick(path: List<String>): LibraryPick? {
        val uid = path.drop(1).lastOrNull() ?: return null
        return when (path.first()) {
            PLAY_ALBUM -> LibraryPick.Album(uid)
            PLAY_ARTIST -> LibraryPick.Artist(uid)
            PLAY_PLAYLIST -> LibraryPick.Playlist(uid)
            TRACK -> LibraryPick.Track(
                uid,
                when (path[1]) {
                    FAVOURITES -> ShelfKind.Favourites
                    SEARCH -> path.getOrNull(2)?.let { ShelfKind.Search(it) }
                    else -> null
                },
                SPLIT_ABOVE.toUInt(),
            )
            else -> null
        }
    }

    private suspend fun shelf(engine: KoanEngineInterface, kind: ShelfKind, list: List<String>): List<MediaItem> {
        val shelf = engine.shelfSummarySized(kind, SHELF.toUInt(), SHELF.toUInt(), SPLIT_ABOVE.toUInt())
        return artists(engine, shelf.artists, "Artists") +
            albums(shelf.albums, "Records") +
            shelf.tracks.mapNotNull { track -> track.uid?.let { track(track, listOf(TRACK) + list + it) } }
    }

    private suspend fun artistPage(engine: KoanEngineInterface, uid: String): List<MediaItem> {
        val albums = engine.artistForUid(uid)?.let { engine.albums(it, AlbumSort.YEAR, 0, null, NoFilter) }.orEmpty()
        if (albums.isEmpty()) return emptyList()
        val all = item(
            listOf(PLAY_ARTIST, uid),
            "Play all",
            art = resource(R.drawable.koan_play),
            type = MediaMetadata.MEDIA_TYPE_ARTIST,
        )
        return listOf(all) + albums(albums, named = false)
    }

    private fun albums(albums: List<Album>, group: String? = null, named: Boolean = true) =
        albums.mapNotNull { album -> album.uid?.let { album(album, it, group, named) } }

    private suspend fun artists(engine: KoanEngineInterface, artists: List<Artist>, group: String) =
        uids(engine, artists).map { (artist, uid) -> artist(artist, uid, group) }

    /** The artists that have a UID, each with its own. */
    private suspend fun uids(engine: KoanEngineInterface, artists: List<Artist>): List<Pair<Artist, String>> =
        artists.zip(engine.uidsOf(artists.map { TrackSet.Artist(it.id) })).mapNotNull { (artist, uid) -> uid?.let { artist to it } }

    private suspend fun playlists(engine: KoanEngineInterface): List<MediaItem> {
        val playlists = engine.playlists()
        val uids = engine.uidsOf(playlists.map { TrackSet.Playlist(it.id) })
        return playlists.zip(uids).mapNotNull { (playlist, uid) ->
            uid?.let { playlist(playlist, it, engine.playlistCoverAlbumIds(playlist.id).firstOrNull()) }
        }
    }

    /** Group long lists by initial. Inside a folder, show only entries with that initial. */
    private fun <T> byInitial(
        path: List<String>,
        all: List<T>,
        name: (T) -> String,
        items: (List<T>) -> List<MediaItem>,
    ): List<MediaItem> {
        val within = path.getOrNull(1)
        return when {
            within != null -> items(all.filter { initial(name(it)) == within })
            all.size <= SPLIT_ABOVE -> items(all)
            else -> all.groupBy { initial(name(it)) }.map { (letter, held) ->
                folder(listOf(path.first(), letter), letter, null, MediaMetadata.MEDIA_TYPE_FOLDER_MIXED, "${held.size}")
            }
        }
    }

    fun root() = folder(emptyList(), "kōan", null, MediaMetadata.MEDIA_TYPE_FOLDER_MIXED)

    private fun tabs() = listOf(
        folder(RECENT, "Recent", R.drawable.koan_history, MediaMetadata.MEDIA_TYPE_FOLDER_MIXED),
        folder(PLAYLISTS, "Playlists", R.drawable.koan_playlist, MediaMetadata.MEDIA_TYPE_FOLDER_PLAYLISTS),
        folder(FAVOURITES, "Favourites", R.drawable.koan_heart, MediaMetadata.MEDIA_TYPE_FOLDER_MIXED),
        folder(LIBRARY, "Library", R.drawable.koan_library, MediaMetadata.MEDIA_TYPE_FOLDER_MIXED),
    )

    private fun album(album: Album, uid: String, group: String?, named: Boolean) = item(
        listOf(PLAY_ALBUM, uid),
        album.title,
        listOfNotNull(album.artistCredit.text.ifEmpty { album.artistName }.takeIf { named }, album.year?.toString()).joinToString(" · "),
        ArtProvider.uri(artAuthority, album.id, null),
        MediaMetadata.MEDIA_TYPE_ALBUM,
        group,
    )

    private fun artist(artist: Artist, uid: String, group: String? = null) = item(
        listOf(ARTIST, uid),
        artist.name,
        type = MediaMetadata.MEDIA_TYPE_ARTIST,
        group = group,
        opens = true,
    )

    private fun playlist(playlist: Playlist, uid: String, cover: Long?) = item(
        listOf(PLAY_PLAYLIST, uid),
        playlist.name,
        if (playlist.trackCount == 1u) "1 track" else "${playlist.trackCount} tracks",
        ArtProvider.uri(artAuthority, cover, null) ?: resource(R.drawable.koan_playlist),
        MediaMetadata.MEDIA_TYPE_PLAYLIST,
    )

    private fun track(track: Track, path: List<String>) = item(
        path,
        track.title,
        track.artistCredit.text.ifEmpty { track.artistName },
        ArtProvider.uri(artAuthority, track.albumId, track.id),
        MediaMetadata.MEDIA_TYPE_MUSIC,
        "Tracks",
    )

    private fun folder(name: String, title: String, @DrawableRes icon: Int, type: Int) = folder(listOf(name), title, icon, type)

    /** Browsable children use rows. Playable children use tiles except in Favourites and Search. */
    private fun folder(path: List<String>, title: String, @DrawableRes icon: Int?, type: Int, subtitle: String? = null) =
        item(path, title, subtitle, icon?.let(::resource), type, opens = true)

    private fun item(
        path: List<String>,
        title: String,
        subtitle: String? = null,
        art: Uri? = null,
        type: Int,
        group: String? = null,
        opens: Boolean = false,
    ): MediaItem {
        val extras = Bundle()
        group?.let { extras.putString(MediaConstants.EXTRAS_KEY_CONTENT_STYLE_GROUP_TITLE, it) }
        if (opens) {
            val tiled = path.firstOrNull() !in listOf(FAVOURITES, SEARCH)
            extras.putInt(
                MediaConstants.EXTRAS_KEY_CONTENT_STYLE_PLAYABLE,
                if (tiled) MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_GRID_ITEM else MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_LIST_ITEM,
            )
            extras.putInt(MediaConstants.EXTRAS_KEY_CONTENT_STYLE_BROWSABLE, MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_LIST_ITEM)
        }
        return MediaItem.Builder()
            .setMediaId(id(path))
            .setMediaMetadata(
                MediaMetadata.Builder()
                    .setTitle(title)
                    .setArtist(subtitle?.ifEmpty { null })
                    .setArtworkUri(art)
                    .setMediaType(type)
                    .setIsBrowsable(opens)
                    .setIsPlayable(!opens)
                    .setExtras(extras)
                    .build(),
            )
            .build()
    }

    /** The car tints the app's white icons on transparent backgrounds. */
    private fun resource(@DrawableRes id: Int): Uri =
        Uri.Builder().scheme("android.resource").authority(packageName).appendPath("$id").build()

    /** The media ID no longer identifies a playable item. */
    class NothingThere : Exception("It is no longer in the library")

    companion object {
        const val ROOT = "/"

        /** A request to resume the existing queue. */
        const val RESUME_ID = "/resume"

        private const val RECENT = "recent"
        private const val PLAYLISTS = "playlists"
        private const val FAVOURITES = "favourites"
        private const val LIBRARY = "library"
        private const val ALBUMS = "albums"
        private const val ARTISTS = "artists"
        private const val ADDED = "added"
        private const val DOWNLOADED = "downloaded"
        private const val ARTIST = "artist"
        private const val SEARCH = "search"
        private const val TRACK = "track"
        private const val PLAY_ALBUM = "play-album"
        private const val PLAY_ARTIST = "play-artist"
        private const val PLAY_PLAYLIST = "play-playlist"
        private const val RESUME = "resume"

        /** Maximum number of artists and of records on a mixed shelf. */
        private const val SHELF = 30

        /** Group longer album and artist lists by initial. Cap other previews at this size. */
        const val SPLIT_ABOVE = 100

        private fun id(vararg path: String) = id(path.asList())

        private fun id(path: List<String>): String =
            if (path.isEmpty()) ROOT else path.fold(Uri.Builder()) { uri, part -> uri.appendPath(part) }.build().toString()

        private fun path(id: String): List<String> = Uri.parse(id).pathSegments

        /** Pass the spoken words and the fields the assistant recognised to the engine. */
        fun spoken(query: String?, extras: Bundle?) = Spoken(
            query = query,
            title = extras?.getString(MediaStore.EXTRA_MEDIA_TITLE),
            album = extras?.getString(MediaStore.EXTRA_MEDIA_ALBUM),
            artist = extras?.getString(MediaStore.EXTRA_MEDIA_ARTIST),
            playlist = extras?.getString(@Suppress("DEPRECATION") MediaStore.EXTRA_MEDIA_PLAYLIST),
            genre = extras?.getString(MediaStore.EXTRA_MEDIA_GENRE),
        )
    }
}
