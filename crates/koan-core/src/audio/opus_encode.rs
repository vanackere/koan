//! Encode a track to Ogg Opus for clients that request a lower bitrate or
//! a different format.
//!
//! [`OpusBridge`] decodes Opus tracks. Symphonia decodes other formats.
//! `rubato` resamples the audio to 48 kHz if needed. `opus-rs` encodes it.
//! This module writes the two headers required by RFC 7845 on separate Ogg
//! pages and keeps each audio packet on a single page.

use std::fs::File;
use std::io::Write;
use std::path::Path;

use opus_rs::{Application, OpusEncoder};
use rubato::audioadapter_buffers::direct::InterleavedSlice;
use rubato::{Fft, FixedSync, Indexing, Resampler};
use symphonia::core::codecs::audio::well_known::CODEC_ID_OPUS;
use symphonia::core::codecs::audio::{AudioDecoder, AudioDecoderOptions};
use symphonia::core::formats::probe::Hint;
use symphonia::core::formats::{FormatOptions, FormatReader, SeekMode, SeekTo, TrackType};
use symphonia::core::io::MediaSourceStream;
use symphonia::core::meta::MetadataOptions;
use symphonia::core::units::Time;

use super::buffer::OPUS_PREROLL_MS;
use super::opus::OpusBridge;
use super::replaygain::{self, ReplayGainInfo};

/// Sample rate for full-band Opus audio and Ogg Opus positions, in Hz.
const RATE: u32 = 48_000;

/// Samples per channel in one packet: 20 ms, Opus's usual frame.
const FRAME: usize = 960;

/// At most one second of audio per Ogg page (50 packets of 20 ms each).
const PACKETS_PER_PAGE: usize = 50;

/// Room for a 1275-byte Opus frame plus the one-byte packet header.
const MAX_PACKET: usize = 1500;

#[derive(Debug, thiserror::Error)]
pub enum EncodeError {
    #[error("could not read the track: {0}")]
    Source(String),
    #[error("could not encode the track to Opus: {0}")]
    Encoder(String),
    /// The reader disconnected or the output rejected a write.
    #[error("could not write the encoded audio: {0}")]
    Output(#[from] std::io::Error),
}

fn source_error(e: impl std::fmt::Display) -> EncodeError {
    EncodeError::Source(e.to_string())
}

/// Encode the track at `path` to Ogg Opus at about `kbps`, starting at
/// `start_ms`. Mix decoded audio with more than two channels down to stereo.
/// Write the headers to `out` first. Write each audio page when the next
/// packet won't fit or the track ends.
///
/// Copy available ReplayGain tags so players can apply the same volume
/// levelling as for the original.
pub fn encode_ogg_opus(
    path: &Path,
    kbps: u32,
    start_ms: u64,
    out: &mut dyn Write,
) -> Result<(), EncodeError> {
    let mut source = Source::open(path, start_ms)?;
    let decoded = source.channels;
    let channels = decoded.min(2);
    let gain = replaygain::read_tags(path).unwrap_or_default();
    let mut resample = Resample::to_opus_rate(source.rate, channels)?;
    let mut sink = Sink::new(channels, kbps, &gain, out)?;

    let mut mixed = Vec::new();
    let mut resampled = Vec::new();
    while let Some(samples) = source.next()? {
        mixed.clear();
        mix_down(samples, decoded, &mut mixed);
        match &mut resample {
            Some(r) => {
                resampled.clear();
                r.push(&mixed, &mut resampled)?;
                sink.push(&resampled)?;
            }
            None => sink.push(&mixed)?,
        }
    }
    if let Some(r) = &mut resample {
        resampled.clear();
        r.finish(&mut resampled)?;
        sink.push(&resampled)?;
    }
    sink.finish()
}

enum Decoder {
    Symphonia(Box<dyn AudioDecoder>),
    Opus(Box<OpusBridge>),
}

/// A track, decoded packet by packet.
struct Source {
    reader: Box<dyn FormatReader>,
    decoder: Decoder,
    track_id: u32,
    rate: u32,
    channels: usize,
    /// Interleaved samples to discard between the start of the packet
    /// where the seek landed and the requested position.
    discard: usize,
    samples: Vec<f32>,
}

impl Source {
    fn open(path: &Path, start_ms: u64) -> Result<Self, EncodeError> {
        let file = File::open(path).map_err(source_error)?;
        let mut hint = Hint::new();
        if let Some(ext) = path.extension().and_then(|e| e.to_str()) {
            hint.with_extension(ext);
        }
        let mut reader = symphonia::default::get_probe()
            .probe(
                &hint,
                MediaSourceStream::new(Box::new(file), Default::default()),
                FormatOptions::default(),
                MetadataOptions::default(),
            )
            .map_err(source_error)?;
        let track = reader
            .default_track(TrackType::Audio)
            .ok_or_else(|| source_error("no audio track"))?;
        let (track_id, time_base) = (track.id, track.time_base);
        let params = track
            .codec_params
            .as_ref()
            .and_then(|p| p.audio())
            .ok_or_else(|| source_error("the audio track has no audio codec parameters"))?;
        let (mut decoder, rate, channels) = if params.codec == CODEC_ID_OPUS {
            let opus = OpusBridge::new(params).map_err(source_error)?;
            let channels = opus.channels();
            (Decoder::Opus(Box::new(opus)), RATE, channels)
        } else {
            let decoder = symphonia::default::get_codecs()
                .make_audio_decoder(params, &AudioDecoderOptions::default())
                .map_err(source_error)?;
            let channels = params.channels.as_ref().map_or(2, |c| c.count());
            (
                Decoder::Symphonia(decoder),
                params.sample_rate.unwrap_or(44_100),
                channels,
            )
        };
        if channels == 0 || rate == 0 {
            return Err(source_error(
                "the track reports a sample rate or channel count of zero",
            ));
        }

        let mut discard = 0;
        if start_ms > 0 {
            // An Opus decoder needs a moment to converge after a seek.
            let early = match decoder {
                Decoder::Opus(_) => OPUS_PREROLL_MS,
                Decoder::Symphonia(_) => 0,
            };
            let landed = reader
                .seek(
                    SeekMode::Accurate,
                    SeekTo::Time {
                        time: Time::from_millis_u64(start_ms.saturating_sub(early)),
                        track_id: Some(track_id),
                    },
                )
                .map_err(source_error)?;
            let wanted = start_ms * u64::from(rate) / 1000;
            let landed_ts = u64::try_from(landed.actual_ts.get()).unwrap_or(0);
            let mut position = time_base.map_or(wanted, |base| {
                landed_ts * u64::from(base.numer.get()) * u64::from(rate)
                    / u64::from(base.denom.get())
            });
            match &mut decoder {
                Decoder::Symphonia(d) => d.reset(),
                Decoder::Opus(d) => {
                    d.reset(landed_ts == 0);
                    // Opus timestamps count the samples dropped at the start.
                    position = position.saturating_sub(u64::from(d.pre_skip()));
                }
            }
            discard = wanted.saturating_sub(position) as usize * channels;
        }
        Ok(Self {
            reader,
            decoder,
            track_id,
            rate,
            channels,
            discard,
            samples: Vec::new(),
        })
    }

    /// Return the next interleaved samples or `None` at the end of the track.
    /// Like playback, skip packets on Opus errors or Symphonia's
    /// `DecodeError`. Propagate other errors.
    fn next(&mut self) -> Result<Option<&[f32]>, EncodeError> {
        loop {
            let Some(packet) = self.reader.next_packet().map_err(source_error)? else {
                return Ok(None);
            };
            if packet.track_id != self.track_id {
                continue;
            }
            match &mut self.decoder {
                Decoder::Opus(opus) => match opus.decode_packet(&packet) {
                    Ok(decoded) => {
                        self.samples.clear();
                        self.samples.extend_from_slice(decoded);
                    }
                    Err(e) => {
                        log::warn!("opus decode error (skipping packet): {e}");
                        continue;
                    }
                },
                Decoder::Symphonia(decoder) => match decoder.decode(&packet) {
                    Ok(decoded) => {
                        let spec = decoded.spec();
                        if (spec.rate(), spec.channels().count()) != (self.rate, self.channels) {
                            return Err(source_error(
                                "the decoded sample rate or channel count differs from the expected format",
                            ));
                        }
                        decoded.copy_to_vec_interleaved(&mut self.samples);
                    }
                    Err(symphonia::core::errors::Error::DecodeError(e)) => {
                        log::warn!("decode error (skipping packet): {e}");
                        continue;
                    }
                    Err(e) => return Err(source_error(e)),
                },
            }
            let dropped = self.discard.min(self.samples.len());
            self.discard -= dropped;
            if dropped < self.samples.len() {
                return Ok(Some(&self.samples[dropped..]));
            }
        }
    }
}

/// Append interleaved `samples` to `out`. Copy mono and stereo unchanged.
///
/// For surround sound, treat the first two channels as front left and
/// right. With six or more channels (5.1 or larger), omit the fourth
/// channel as the low-frequency effects channel. Mix the remaining
/// channels into both sides at −3 dB and scale the sum to avoid clipping.
fn mix_down(samples: &[f32], channels: usize, out: &mut Vec<f32>) {
    if channels <= 2 {
        out.extend_from_slice(samples);
        return;
    }
    const SHARED: f32 = std::f32::consts::FRAC_1_SQRT_2;
    let is_shared = |channel: usize| channel >= 2 && !(channels >= 6 && channel == 3);
    let shared = (0..channels).filter(|&c| is_shared(c)).count();
    let scale = 1.0 / (1.0 + SHARED * shared as f32);
    for frame in samples.chunks_exact(channels) {
        let both: f32 = frame
            .iter()
            .enumerate()
            .filter(|(c, _)| is_shared(*c))
            .map(|(_, s)| s * SHARED)
            .sum();
        out.extend([(frame[0] + both) * scale, (frame[1] + both) * scale]);
    }
}

/// Resamples the track to 48 kHz for Opus.
struct Resample {
    inner: Fft<f32>,
    channels: usize,
    /// Interleaved input that does not fill a chunk yet.
    pending: Vec<f32>,
    scratch: Vec<f32>,
    /// Output frames to drop: the resampler's own delay.
    skip: usize,
    rate: u32,
    taken: u64,
    given: u64,
}

impl Resample {
    /// Return `None` for tracks already at 48 kHz.
    fn to_opus_rate(rate: u32, channels: usize) -> Result<Option<Self>, EncodeError> {
        if rate == RATE {
            return Ok(None);
        }
        let inner = Fft::<f32>::new(
            rate as usize,
            RATE as usize,
            1024,
            channels,
            FixedSync::Input,
        )
        .map_err(|e| EncodeError::Encoder(e.to_string()))?;
        Ok(Some(Self {
            skip: inner.output_delay(),
            scratch: vec![0.0; inner.output_frames_max() * channels],
            inner,
            channels,
            pending: Vec::new(),
            rate,
            taken: 0,
            given: 0,
        }))
    }

    fn push(&mut self, samples: &[f32], out: &mut Vec<f32>) -> Result<(), EncodeError> {
        self.taken += (samples.len() / self.channels) as u64;
        self.pending.extend_from_slice(samples);
        while self.pending.len() >= self.inner.input_frames_next() * self.channels {
            self.convert(None, out)?;
        }
        Ok(())
    }

    /// Flush the resampler and trim the output to the input duration,
    /// rounded up to a whole 48 kHz frame.
    fn finish(&mut self, out: &mut Vec<f32>) -> Result<(), EncodeError> {
        let length = (self.taken * u64::from(RATE)).div_ceil(u64::from(self.rate));
        while self.given < length {
            let left = self.pending.len() / self.channels;
            let chunk = self.inner.input_frames_next();
            self.pending.resize(chunk * self.channels, 0.0);
            self.convert(Some(left), out)?;
        }
        let extra = (self.given - length) as usize * self.channels;
        out.truncate(out.len().saturating_sub(extra));
        Ok(())
    }

    fn convert(&mut self, partial: Option<usize>, out: &mut Vec<f32>) -> Result<(), EncodeError> {
        let ch = self.channels;
        let need = self.inner.input_frames_next();
        let room = self.scratch.len() / ch;
        let failed = |e: &dyn std::fmt::Display| EncodeError::Encoder(e.to_string());
        let input =
            InterleavedSlice::new(&self.pending[..need * ch], ch, need).map_err(|e| failed(&e))?;
        let mut output =
            InterleavedSlice::new_mut(&mut self.scratch, ch, room).map_err(|e| failed(&e))?;
        let indexing = partial.map(|frames| Indexing::new().partial_len(frames));
        let (_, produced) = self
            .inner
            .process_into_buffer(&input, &mut output, indexing.as_ref())
            .map_err(|e| failed(&e))?;
        let drop = self.skip.min(produced);
        self.skip -= drop;
        out.extend_from_slice(&self.scratch[drop * ch..produced * ch]);
        self.given += (produced - drop) as u64;
        self.pending.drain(..need * ch);
        Ok(())
    }
}

/// The encoder and the Ogg file it fills.
struct Sink<'a> {
    encoder: Box<OpusEncoder>,
    channels: usize,
    /// Interleaved samples that do not fill a frame yet.
    pending: Vec<f32>,
    packet: Vec<u8>,
    page: Vec<Vec<u8>>,
    /// Number of bytes the current packets occupy in the Ogg segment table.
    page_laces: usize,
    ogg: OggWriter<'a>,
    /// Encoder delay in samples per channel. The Opus header tells players
    /// to skip these samples at the start.
    pre_skip: u64,
    taken: u64,
    encoded: u64,
}

impl<'a> Sink<'a> {
    fn new(
        channels: usize,
        kbps: u32,
        gain: &ReplayGainInfo,
        out: &'a mut dyn Write,
    ) -> Result<Self, EncodeError> {
        let mut encoder = Box::new(
            OpusEncoder::new(RATE as i32, channels, Application::Audio)
                .map_err(|e| EncodeError::Encoder(e.to_string()))?,
        );
        encoder.bitrate_bps = (kbps * 1000) as i32;
        encoder.use_cbr = false;
        encoder.set_vbr_constraint(false);
        let pre_skip = encoder.lookahead();
        let mut ogg = OggWriter::new(out);
        ogg.page(&[opus_head(channels, pre_skip)], 0, FIRST_PAGE)?;
        ogg.page(&[opus_tags(gain)], 0, 0)?;
        Ok(Self {
            encoder,
            channels,
            pending: Vec::new(),
            packet: vec![0; MAX_PACKET],
            page: Vec::with_capacity(PACKETS_PER_PAGE),
            page_laces: 0,
            ogg,
            pre_skip: pre_skip as u64,
            taken: 0,
            encoded: 0,
        })
    }

    fn push(&mut self, samples: &[f32]) -> Result<(), EncodeError> {
        self.taken += (samples.len() / self.channels) as u64;
        self.pending.extend_from_slice(samples);
        let frame = FRAME * self.channels;
        let whole = self.pending.len() / frame * frame;
        for start in (0..whole).step_by(frame) {
            let size = self
                .encoder
                .encode(&self.pending[start..start + frame], FRAME, &mut self.packet)
                .map_err(|e| EncodeError::Encoder(e.to_string()))?;
            // Wait for the next packet before writing a full page so
            // `finish` can mark the last page even when it fills exactly.
            let laces = laces(size);
            if self.page.len() == PACKETS_PER_PAGE || self.page_laces + laces > MAX_LACES {
                self.ogg.page(&self.page, self.encoded, 0)?;
                self.page.clear();
                self.page_laces = 0;
            }
            self.page.push(self.packet[..size].to_vec());
            self.page_laces += laces;
            self.encoded += FRAME as u64;
        }
        self.pending.drain(..whole);
        Ok(())
    }

    /// Append silence to flush the encoder. Mark the exact end of the audio
    /// on the last page so players discard the padding.
    fn finish(mut self) -> Result<(), EncodeError> {
        let end = self.pre_skip + self.taken;
        let missing = end.div_ceil(FRAME as u64) * FRAME as u64 - self.taken;
        self.push(&vec![0.0; missing as usize * self.channels])?;
        self.ogg.page(&self.page, end, LAST_PAGE)?;
        Ok(())
    }
}

/// The identification header (RFC 7845 §5.1).
fn opus_head(channels: usize, pre_skip: usize) -> Vec<u8> {
    let mut head = b"OpusHead\x01".to_vec();
    head.push(channels as u8);
    head.extend((pre_skip as u16).to_le_bytes());
    head.extend(RATE.to_le_bytes());
    // No output gain, and the channel mapping of mono and stereo.
    head.extend([0, 0, 0]);
    head
}

/// The comment header (RFC 7845 §5.2), with the track's ReplayGain.
fn opus_tags(gain: &ReplayGainInfo) -> Vec<u8> {
    let comments: Vec<String> = [
        ("REPLAYGAIN_TRACK_GAIN", gain.track_gain_db, " dB"),
        ("REPLAYGAIN_TRACK_PEAK", gain.track_peak, ""),
        ("REPLAYGAIN_ALBUM_GAIN", gain.album_gain_db, " dB"),
        ("REPLAYGAIN_ALBUM_PEAK", gain.album_peak, ""),
    ]
    .into_iter()
    .filter_map(|(name, value, unit)| Some(format!("{name}={:.6}{unit}", value?)))
    .collect();
    let mut tags = b"OpusTags".to_vec();
    const VENDOR: &str = "koan";
    tags.extend((VENDOR.len() as u32).to_le_bytes());
    tags.extend(VENDOR.as_bytes());
    tags.extend((comments.len() as u32).to_le_bytes());
    for comment in &comments {
        tags.extend((comment.len() as u32).to_le_bytes());
        tags.extend(comment.as_bytes());
    }
    tags
}

/// Maximum number of bytes in an Ogg page's segment table.
const MAX_LACES: usize = 255;

/// Count one length byte for every 255 bytes in the packet and one for
/// the remainder, even when the remainder is zero.
fn laces(size: usize) -> usize {
    size / 255 + 1
}

const FIRST_PAGE: u8 = 0x02;
const LAST_PAGE: u8 = 0x04;

/// Writes Ogg pages (RFC 3533) of one logical stream. A packet never spans
/// two pages.
struct OggWriter<'a> {
    out: &'a mut dyn Write,
    sequence: u32,
}

impl<'a> OggWriter<'a> {
    fn new(out: &'a mut dyn Write) -> Self {
        Self { out, sequence: 0 }
    }

    fn page(&mut self, packets: &[Vec<u8>], position: u64, flags: u8) -> std::io::Result<()> {
        let mut lengths = Vec::new();
        for packet in packets {
            lengths.extend(std::iter::repeat_n(255u8, packet.len() / 255));
            lengths.push((packet.len() % 255) as u8);
        }
        let count = u8::try_from(lengths.len()).map_err(|_| {
            std::io::Error::other("the Ogg page needs more than 255 segment table entries")
        })?;
        let mut page = b"OggS\0".to_vec();
        page.push(flags);
        page.extend(position.to_le_bytes());
        // Serial numbers distinguish streams in the same file. This file
        // has only one stream, so a fixed serial number suffices.
        page.extend(1u32.to_le_bytes());
        page.extend(self.sequence.to_le_bytes());
        page.extend([0; 4]);
        page.push(count);
        page.extend(lengths);
        page.extend(packets.iter().flatten());
        let crc = ogg_crc(&page);
        page[22..26].copy_from_slice(&crc.to_le_bytes());
        self.sequence += 1;
        self.out.write_all(&page)
    }
}

/// Ogg's checksum: CRC-32 with polynomial 0x04c11db7, not reflected, from 0.
fn ogg_crc(page: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0; 256];
        let mut i = 0;
        while i < 256 {
            let mut r = (i as u32) << 24;
            let mut bit = 0;
            while bit < 8 {
                r = if r & 0x8000_0000 != 0 {
                    (r << 1) ^ 0x04c1_1db7
                } else {
                    r << 1
                };
                bit += 1;
            }
            table[i] = r;
            i += 1;
        }
        table
    };
    page.iter().fold(0, |crc, byte| {
        (crc << 8) ^ TABLE[usize::from((crc >> 24) as u8 ^ byte)]
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audio::buffer::probe_file;

    fn encode(path: &Path, kbps: u32, start_ms: u64) -> Vec<u8> {
        let mut out = Vec::new();
        encode_ogg_opus(path, kbps, start_ms, &mut out).unwrap();
        out
    }

    /// Every sample of a file, interleaved, with its channel count.
    fn decode(path: &Path) -> (Vec<f32>, usize) {
        let mut source = Source::open(path, 0).unwrap();
        let mut all = Vec::new();
        while let Some(samples) = source.next().unwrap() {
            all.extend_from_slice(samples);
        }
        (all, source.channels)
    }

    /// Playback length in samples per channel.
    fn length(path: &Path) -> usize {
        let (samples, channels) = decode(path);
        samples.len() / channels
    }

    fn tone(dir: &Path, rate: u32, secs: f32) -> std::path::PathBuf {
        let path = dir.join(format!("tone-{rate}.wav"));
        crate::test_utils::generate_wav_tone(&path, rate, 440.0, secs);
        path
    }

    /// Fraction of the signal's energy at `hz` for 48 kHz input.
    fn share_at(samples: &[f32], hz: f32) -> f32 {
        let step = std::f32::consts::TAU * hz / RATE as f32;
        let (mut re, mut im, mut all) = (0.0f32, 0.0f32, 0.0f32);
        for (n, s) in samples.iter().enumerate() {
            let (sin, cos) = (step * n as f32).sin_cos();
            re += s * cos;
            im += s * sin;
            all += s * s;
        }
        2.0 * (re * re + im * im) / (samples.len() as f32 * all)
    }

    #[test]
    fn a_tone_comes_back_at_its_pitch_and_length() {
        let dir = tempfile::tempdir().unwrap();
        for rate in [44_100, 48_000, 96_000] {
            let encoded = dir.path().join(format!("{rate}.opus"));
            std::fs::write(&encoded, encode(&tone(dir.path(), rate, 2.0), 128, 0)).unwrap();
            assert_eq!(probe_file(&encoded).unwrap().codec, "Opus");
            let (samples, channels) = decode(&encoded);
            assert_eq!(
                samples.len(),
                2 * RATE as usize * channels,
                "from {rate} Hz"
            );
            // Use the middle second to avoid encoder transients at both ends.
            let middle: Vec<f32> = samples
                .iter()
                .step_by(channels)
                .copied()
                .skip(RATE as usize / 2)
                .take(RATE as usize)
                .collect();
            let share = share_at(&middle, 440.0);
            assert!(share > 0.99, "{share} from {rate} Hz");
        }
    }

    #[test]
    fn an_offset_leaves_out_what_is_before_it() {
        let dir = tempfile::tempdir().unwrap();
        let encoded = dir.path().join("late.opus");
        std::fs::write(&encoded, encode(&tone(dir.path(), 44_100, 3.0), 96, 1250)).unwrap();
        assert_eq!(length(&encoded), 84_000, "1.75 s");
    }

    #[test]
    fn an_opus_track_is_encoded_again_at_the_lower_rate() {
        let dir = tempfile::tempdir().unwrap();
        let first = dir.path().join("first.opus");
        let tone = tone(dir.path(), 48_000, 2.0);
        std::fs::write(&first, encode(&tone, 256, 0)).unwrap();
        let second = dir.path().join("second.opus");
        std::fs::write(&second, encode(&first, 32, 500)).unwrap();
        assert_eq!(length(&second), 72_000, "1.5 s");
    }

    #[test]
    fn the_replaygain_of_the_track_is_kept() {
        let gain = ReplayGainInfo {
            track_gain_db: Some(-7.25),
            track_peak: Some(0.98),
            album_gain_db: Some(-6.5),
            album_peak: None,
        };
        let mut out = Vec::new();
        let mut sink = Sink::new(2, 128, &gain, &mut out).unwrap();
        sink.push(&vec![0.0; RATE as usize * 2]).unwrap();
        sink.finish().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.opus");
        std::fs::write(&path, out).unwrap();
        let read = replaygain::read_tags(&path).unwrap();
        assert_eq!(read.track_gain_db, Some(-7.25));
        assert_eq!(read.track_peak, Some(0.98));
        assert_eq!(read.album_gain_db, Some(-6.5));
        assert_eq!(read.album_peak, None);
    }

    /// At 510 kbps, a second of noise can need more than the 255 length
    /// bytes available on one Ogg page.
    #[test]
    fn noise_at_the_highest_rate_fits_its_pages() {
        let mut out = Vec::new();
        let mut sink = Sink::new(2, 510, &ReplayGainInfo::default(), &mut out).unwrap();
        let mut seed = 1u32;
        let noise: Vec<f32> = (0..RATE as usize * 4)
            .map(|_| {
                seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                (seed >> 8) as f32 / (1 << 24) as f32 - 0.5
            })
            .collect();
        sink.push(&noise).unwrap();
        sink.finish().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("noise.opus");
        std::fs::write(&path, out).unwrap();
        assert_eq!(length(&path), 2 * RATE as usize);
    }

    #[test]
    fn surround_is_mixed_to_stereo_without_its_low_effects() {
        let mut out = Vec::new();
        // Front left, front right, centre, low effects, back left and right.
        mix_down(&[1.0, 1.0, 1.0, 1.0, 1.0, 1.0], 6, &mut out);
        assert_eq!(out.len(), 2);
        assert!(out.iter().all(|s| (s - 1.0).abs() < 1e-6), "{out:?}");
        out.clear();
        mix_down(&[0.0, 0.0, 0.0, 1.0, 0.0, 0.0], 6, &mut out);
        assert_eq!(out, [0.0, 0.0]);
    }

    #[test]
    fn a_file_that_is_not_audio_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("junk.flac");
        std::fs::write(&path, b"not audio").unwrap();
        let mut out = Vec::new();
        assert!(encode_ogg_opus(&path, 128, 0, &mut out).is_err());
        assert!(out.is_empty());
    }

    #[test]
    fn a_reader_that_goes_away_ends_the_encoding() {
        struct Gone;
        impl Write for Gone {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::ErrorKind::BrokenPipe.into())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let result = encode_ogg_opus(&tone(dir.path(), 48_000, 1.0), 128, 0, &mut Gone);
        assert!(matches!(result, Err(EncodeError::Output(_))));
    }
}
