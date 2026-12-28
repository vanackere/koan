package cc.blit.koan.playback

import android.app.Application
import android.os.Bundle
import android.provider.MediaStore
import androidx.media3.common.MediaItem
import cc.blit.koan.ffi.Album
import cc.blit.koan.ffi.AlbumSort
import cc.blit.koan.ffi.Artist
import cc.blit.koan.ffi.ArtistSort
import cc.blit.koan.ffi.BrowseFilter
import cc.blit.koan.ffi.KoanEngineInterface
import cc.blit.koan.ffi.LibraryPick
import cc.blit.koan.ffi.Playlist
import cc.blit.koan.ffi.RecentlyPlayed
import cc.blit.koan.ffi.ReleaseSection
import cc.blit.koan.ffi.ShelfKind
import cc.blit.koan.ffi.ShelfSummary
import cc.blit.koan.ffi.Spoken
import cc.blit.koan.ffi.Track
import cc.blit.koan.ffi.TrackSet
import java.lang.reflect.Proxy
import kotlinx.coroutines.test.runTest
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config

@RunWith(RobolectricTestRunner::class)
@Config(application = Application::class, sdk = [35])
class CarLibraryTest {
    private fun album(id: Long, title: String = "Album $id", uid: String? = "a-$id") =
        Album(id, uid, title, 1, "Artist", emptyList(), 2004, null, null, null, null, null, null, null, ReleaseSection.ALBUMS)

    private fun artist(id: Long, name: String) = Artist(id, name, null, 1, 10)

    private fun track(id: Long, uid: String? = "t-$id") = Track(
        id = id, uid = uid, title = "Track $id", artistName = "Artist", artistCredit = emptyList(), albumArtistName = "Artist",
        albumArtistId = 1, albumArtistCredit = emptyList(), creditDiffers = false, albumTitle = "Album", albumId = 1, artistId = 1,
        disc = null, trackNumber = null, durationMs = null, codec = null, sampleRate = null, bitDepth = null, channels = null,
        bitrate = null, genre = null, source = "remote", onServer = true, onDisk = false, path = null, isFavourite = false,
    )

    private fun playlist(id: Long, name: String) = Playlist(
        id, name, null, null, false, null, 3u, 0, "", "", null, false, false, false,
    )

    /** A test engine that supplies the given rows, records playback requests and rejects unexpected calls. */
    private inner class Engine(
        var albums: List<Album> = emptyList(),
        var artists: List<Artist> = emptyList(),
        var tracks: List<Track> = emptyList(),
        val stub: KoanEngineInterface = Proxy.newProxyInstance(
            KoanEngineInterface::class.java.classLoader,
            arrayOf(KoanEngineInterface::class.java),
        ) { _, method, _ -> error("not expected: ${method.name}") } as KoanEngineInterface,
    ) : KoanEngineInterface by stub {
        val told = mutableListOf<Any>()

        override suspend fun albums(artistId: Long?, sort: AlbumSort, seed: Long, search: String?, filter: BrowseFilter) = albums
        override suspend fun artistListing(search: String?, filter: BrowseFilter, sort: ArtistSort?) = artists
        override suspend fun artist(artistId: Long) = artists.firstOrNull { it.id == artistId }
        override suspend fun album(albumId: Long) = albums.firstOrNull { it.id == albumId }
        override suspend fun albumForUid(uid: String) = albums.firstOrNull { it.uid == uid }?.id
        override suspend fun artistForUid(uid: String) = artists.firstOrNull { "r-${it.id}" == uid }?.id

        /** Row 13 has no UID. */
        override suspend fun uidsOf(sources: List<TrackSet>) = sources.map {
            when (it) {
                is TrackSet.Artist -> "r-${it.id}"
                is TrackSet.Playlist -> "p-${it.id}"
                else -> null
            }?.takeIf { uid -> !uid.endsWith("-13") }
        }

        override suspend fun playlists() = listOf(playlist(7, "Running"), playlist(13, "Unnamed"))
        override suspend fun playlistCoverAlbumIds(playlistId: Long) = listOf(3L)
        override suspend fun recentlyPlayed(search: String?) = RecentlyPlayed(albums, artists, tracks)
        override suspend fun shelfSummarySized(shelf: ShelfKind, artists: UInt, albums: UInt, tracks: UInt) =
            ShelfSummary(this.artists, 0u, this.albums, 0u, this.tracks, 0u)

        override suspend fun playPick(pick: LibraryPick, positionMs: ULong): List<String> {
            told.add(pick)
            return listOf("q")
        }

        override suspend fun playSpoken(spoken: Spoken): List<String> {
            told.add(spoken)
            return listOf("q")
        }

        override suspend fun resume() {
            told.add("resume")
        }
    }

    private val library = CarLibrary("cc.blit.koan", "cc.blit.koan.art") { it.take(1).uppercase() }

    private suspend fun Engine.list(id: String) = library.children(this, id)!!

    private fun List<MediaItem>.named(title: String) = first { it.mediaMetadata.title == title }

    @Test
    fun aCarGetsFourTabsThatOpen() = runTest {
        val tabs = Engine().list(CarLibrary.ROOT)
        assertEquals(listOf("Recent", "Playlists", "Favourites", "Library"), tabs.map { it.mediaMetadata.title })
        assertTrue(tabs.all { it.mediaMetadata.isBrowsable == true && it.mediaMetadata.isPlayable == false })
        assertTrue(tabs.all { it.mediaMetadata.artworkUri?.scheme == "android.resource" })
    }

    /** Media3 checks that an item is browsable before accepting a subscription. */
    @Test
    fun everythingListedCanBeAskedForByItsId() = runTest {
        val engine = Engine(List(120) { album(it.toLong(), "Name $it") }, listOf(artist(1, "Keane")), listOf(track(1)))
        suspend fun walk(id: String) {
            assertNotNull(id, library.item(engine, id))
            engine.list(id).filter { it.mediaMetadata.isPlayable == true }.distinctBy { it.mediaId.substringBeforeLast('/') }
                .forEach { assertEquals(it.mediaMetadata.title, library.item(engine, it.mediaId)?.mediaMetadata?.title) }
            engine.list(id).filter { it.mediaMetadata.isBrowsable == true }.forEach { walk(it.mediaId) }
        }
        walk(CarLibrary.ROOT)
        assertNull(library.item(engine, "/nothing"))
        assertNull(library.children(engine, "/nothing"))
    }

    @Test
    fun aLongListingIsSplitByInitial() = runTest {
        val albums = List(60) { album(it.toLong(), "Aube $it") } + List(60) { album(100L + it, "Brume $it") }
        val engine = Engine(albums)
        val at = engine.list("/library").named("Albums").mediaId
        val letters = engine.list(at)
        assertEquals(listOf("A", "B"), letters.map { it.mediaMetadata.title })
        assertEquals("60", letters[0].mediaMetadata.artist)
        assertEquals(List(60) { "Brume $it" }, engine.list(letters[1].mediaId).map { it.mediaMetadata.title })
        // The last one has no UID, so it neither splits the list nor counts.
        engine.albums = albums.take(CarLibrary.SPLIT_ABOVE) + album(999, "Cime", uid = null)
        assertEquals(CarLibrary.SPLIT_ABOVE, engine.list(at).size)
    }

    @Test
    fun aTapNamesWhatToPlayByUid() = runTest {
        val engine = Engine(listOf(album(1, "Moss")), listOf(artist(5, "Keane")))
        val listed = engine.list("/recent")
        library.play(engine, listed.named("Moss"))
        library.play(engine, engine.list(listed.named("Keane").mediaId).named("Play all"))
        library.play(engine, engine.list("/playlists").named("Running"))
        assertEquals(listOf(LibraryPick.Album("a-1"), LibraryPick.Artist("r-5"), LibraryPick.Playlist("p-7")), engine.told)
    }

    /** A sync can reassign a row ID between listing an item and tapping it. */
    @Test
    fun whatHasNoUidIsNotListed() = runTest {
        val engine = Engine(listOf(album(1, uid = null)), listOf(artist(13, "Keane")), listOf(track(1, uid = null)))
        assertEquals(emptyList<MediaItem>(), engine.list("/recent"))
        assertEquals(emptyList<MediaItem>(), engine.list("/favourites"))
        assertEquals(listOf("Running"), engine.list("/playlists").map { it.mediaMetadata.title })
    }

    @Test
    fun aTrackNamesTheListingItWasTappedIn() = runTest {
        val engine = Engine(tracks = listOf(track(1), track(2)))
        library.play(engine, engine.list("/favourites").named("Track 2"))
        library.play(engine, library.search(engine, "tra/ck é?").named("Track 1"))
        val listed = CarLibrary.SPLIT_ABOVE.toUInt()
        assertEquals(
            listOf(
                LibraryPick.Track("t-2", ShelfKind.Favourites, listed),
                LibraryPick.Track("t-1", ShelfKind.Search("tra/ck é?"), listed),
            ),
            engine.told,
        )
        assertEquals(emptyList<MediaItem>(), library.search(engine, "  "))
    }

    @Test
    fun aVoiceRequestIsHandedOnAsHeard() = runTest {
        val engine = Engine()
        val extras = Bundle().apply {
            putString(MediaStore.EXTRA_MEDIA_ARTIST, "Keane")
            putString(MediaStore.EXTRA_MEDIA_ALBUM, "Hopes and Fears")
        }
        fun asked(query: String?, extras: Bundle?) = MediaItem.Builder()
            .setRequestMetadata(MediaItem.RequestMetadata.Builder().setSearchQuery(query).setExtras(extras).build())
            .build()
        library.play(engine, asked("hopes and fears by keane", extras))
        library.play(engine, asked("", null))
        library.play(engine, MediaItem.Builder().setMediaId(CarLibrary.RESUME_ID).build())
        assertEquals(
            listOf(
                Spoken("hopes and fears by keane", null, "Hopes and Fears", "Keane", null, null),
                Spoken("", null, null, null, null, null),
                "resume",
            ),
            engine.told,
        )
    }
}
