//! Ogg Opus files, decoded in-process.
//!
//! Symphonia reads the container but has no Opus decoder; `rusty-opus`, which
//! carries the audio on the wire, has no containers. This joins the two.
//!
//! WebM and Matroska are left to `ffmpeg`: Symphonia does not tell how much to
//! cut from their end, and may lose all that follows a damaged spot. So are
//! files strung together (see `strung_together`).

use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Result;
use rusty_opus::{OpusDecoder, repacketizer};
use symphonia::core::codecs::audio::well_known::CODEC_ID_OPUS;
use symphonia::core::errors::Error as SymphError;
use symphonia::core::formats::well_known::FORMAT_ID_OGG;
use symphonia::core::formats::{FormatReader, Track, TrackType};
use symphonia::core::packet::Packet;

use crate::proto::{FRAME, RATE};
use crate::source::to_s16;

/// The longest an Opus packet can be: 120 ms.
const MAX_FRAMES: usize = RATE as usize * 120 / 1000;

/// How much audio to hand over at a time (100 ms).
const CHUNK_BYTES: usize = RATE as usize / 10 * FRAME;

/// Errors in a row before giving up on a damaged container.
const MAX_ERRORS: usize = 100;

/// One Opus stream of a file: its decoder and what its header says about playing it.
pub struct Stream {
    track_id: u32,
    /// Frames still to drop from the start (the encoder's pre-skip).
    skip: usize,
    gain: f32,
    /// Whether the last page is there to tell where the file ends.
    ends: bool,
    /// How long the stream plays for, going by its first and last page.
    pub frames: Option<u64>,
    /// Always stereo, for what goes to `out` is, and packets may be either
    /// whatever the header says: mono ones come out the same on both sides.
    decoder: OpusDecoder,
    /// The frame being decoded, as a packet of its own.
    frame: Vec<u8>,
    out: Vec<[f32; 2]>,
    /// Audio beyond what its page claims to hold. On the last page that is
    /// padding; on any other, the muxer got the page's position wrong.
    held: Vec<u8>,
    /// Where the next packet starts if it is on the same page.
    next: i64,
}

impl Stream {
    /// `None` if the audio in `format` is not something this module gets right.
    pub fn open(format: &dyn FormatReader) -> Option<Stream> {
        if format.format_info().format != FORMAT_ID_OGG {
            return None;
        }
        // Tracks come in no telling order, and the first in the file is wanted.
        let audio = |track: &&Track| track.track_type() == Some(TrackType::Audio);
        if format.tracks().iter().filter(audio).count() > 1 {
            return None;
        }
        let track = format.default_track(TrackType::Audio)?;
        let params = track.codec_params.as_ref()?.audio()?;
        let head: &[u8; 19] = params.extra_data.as_deref()?.first_chunk()?;
        // Mapping family 0 is plain mono or stereo; ffmpeg downmixes the others.
        if params.codec != CODEC_ID_OPUS || head[18] != 0 || !(1..=2).contains(&head[9]) {
            return None;
        }
        let pre_skip = u16::from_le_bytes([head[10], head[11]]);
        let gain = i16::from_le_bytes([head[16], head[17]]);
        // The decoder clips at full scale, which is too early for peaks that
        // are to be turned down.
        if gain < 0 {
            return None;
        }
        let end = track.num_frames.and_then(|end| i64::try_from(end).ok());
        let frames = end
            .and_then(|end| end.checked_sub(track.start_ts.get()))
            .and_then(|frames| frames.checked_sub(pre_skip.into()))
            .and_then(|frames| u64::try_from(frames).ok());
        Some(Stream {
            track_id: track.id,
            skip: pre_skip.into(),
            gain: 10f32.powf(gain as f32 / (20.0 * 256.0)),
            ends: end.is_some(),
            frames,
            decoder: OpusDecoder::new(RATE as i32, 2).ok()?,
            frame: Vec::new(),
            out: vec![[0.0; 2]; MAX_FRAMES],
            held: Vec::new(),
            next: 0,
        })
    }

    /// Append what `packet` holds to `pcm` as 48 kHz stereo s16le.
    fn decode(&mut self, packet: &Packet, pcm: &mut Vec<u8>) {
        let Some(frames) = self.decode_frames(&packet.data) else {
            return;
        };
        let start = self.skip.min(frames);
        self.skip -= start;
        // Another page starts where the last one claimed to end, which is not
        // where its packets did if any audio is held.
        if packet.pts.get() != self.next {
            pcm.append(&mut self.held);
        }
        let trim = packet.trim_end.get();
        self.next = (packet.pts.get())
            .saturating_add_unsigned(packet.dur.get())
            .saturating_add_unsigned(trim);
        let end = frames.saturating_sub(trim as usize).max(start);
        for (range, to) in [(start..end, pcm), (end..frames, &mut self.held)] {
            let samples = self.out[range].as_flattened();
            let at = to.len();
            to.resize(at + samples.len() * 2, 0);
            for (out, &sample) in to[at..].as_chunks_mut().0.iter_mut().zip(samples) {
                *out = to_s16(sample * self.gain).to_le_bytes();
            }
        }
    }

    /// Decode into `out` and return how much, or `None` if `packet` does not
    /// even say how long it is. What cannot be decoded is concealed.
    ///
    /// This takes packets apart because `rusty-opus` decodes empty frames (sent
    /// for silence, and by an encoder that ran out of bits) as if they held
    /// something, which can derail it for good. They mean: conceal this.
    fn decode_frames(&mut self, packet: &[u8]) -> Option<usize> {
        let Ok((toc, parts, _)) = repacketizer::parse_packet(packet, false) else {
            let frames = duration(packet)?;
            self.conceal(0, frames);
            return Some(frames);
        };
        let size = repacketizer::samples_per_frame(toc, RATE as i32) as usize;
        for (i, &(at, len)) in parts.iter().enumerate() {
            let out = self.out[i * size..][..size].as_flattened_mut();
            self.frame.clear();
            self.frame.push(toc & !0b11);
            self.frame.extend_from_slice(&packet[at..at + len]);
            if len <= 1 || self.decoder.decode(&self.frame, size, out) != Ok(size) {
                self.conceal(i * size, size);
            }
        }
        Some(parts.len() * size)
    }

    fn conceal(&mut self, at: usize, frames: usize) {
        let out = self.out[at..][..frames].as_flattened_mut();
        if self.decoder.decode(&[], frames, out).is_err() {
            out.fill(0.0);
        }
    }
}

/// Decode the rest of `format`, starting with `stream`, handing it to `sink`
/// as 48 kHz stereo s16le.
pub fn decode(
    format: &mut dyn FormatReader,
    stream: Stream,
    cancel: &AtomicBool,
    mut sink: impl FnMut(&[u8]),
) -> Result<()> {
    let mut stream = Some(stream);
    let mut pcm = Vec::with_capacity(CHUNK_BYTES + MAX_FRAMES * FRAME);
    let mut errors = 0;
    while !cancel.load(Ordering::Acquire) {
        let packet = match format.next_packet() {
            Ok(Some(packet)) => packet,
            Ok(None) | Err(SymphError::IoError(_)) => break,
            // The next of several files strung together.
            Err(SymphError::ResetRequired) => {
                stream = Stream::open(format);
                continue;
            }
            Err(e) => {
                errors += 1;
                if errors == MAX_ERRORS {
                    return Err(e.into());
                }
                continue;
            }
        };
        errors = 0;
        if let Some(stream) = &mut stream
            && stream.track_id == packet.track_id
        {
            stream.decode(&packet, &mut pcm);
        }
        if pcm.len() >= CHUNK_BYTES {
            sink(&pcm);
            pcm.clear();
        }
    }
    if let Some(stream) = &mut stream
        && !stream.ends
    {
        pcm.append(&mut stream.held);
    }
    sink(&pcm);
    Ok(())
}

/// Whether `file` holds several Ogg files one after another (`tracks` being those
/// of the first), going by the stream its last page belongs to. Symphonia cannot
/// always tell where one ends, and may lose the next if its start is empty or
/// damaged.
pub fn strung_together(file: &File, tracks: &[Track]) -> bool {
    let Ok(len) = file.metadata().map(|m| m.len()) else {
        return false;
    };
    // The most a page can hold, and as much again for junk behind the last.
    let mut tail = vec![0; len.min(1 << 17) as usize];
    let at = len - tail.len() as u64;
    // Pipes cannot be read out of order.
    if file.read_exact_at(&mut tail, at).is_err() {
        return false;
    }
    let last = (tail.windows(18)).rfind(|w| w.starts_with(b"OggS\0"));
    last.is_some_and(|page| {
        let serial = u32::from_le_bytes([page[14], page[15], page[16], page[17]]);
        tracks.iter().all(|track| track.id != serial)
    })
}

/// Frames in an Opus packet, unless its header makes no sense.
fn duration(packet: &[u8]) -> Option<usize> {
    let count = repacketizer::nb_frames(packet).ok()?;
    let frames = (count * repacketizer::samples_per_frame(packet[0], RATE as i32)) as usize;
    (1..=MAX_FRAMES).contains(&frames).then_some(frames)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::ops::Range;

    use rusty_opus::repacketizer::{Repacketizer, pad_packet};
    use rusty_opus::{Application, OpusEncoder};
    use symphonia::core::checksum::Crc32;
    use symphonia::core::io::{MediaSourceStream, Monitor};

    use super::*;
    use crate::proto::{OPUS_FRAME, OPUS_LOOKAHEAD, new_opus_encoder};

    const SERIAL: u32 = 7;

    /// A 440 Hz tone on the left and 880 Hz on the right, interleaved.
    fn tone(frames: usize) -> Vec<f32> {
        let wave = |i: usize, hz: f32| (i as f32 / 48_000.0 * hz * std::f32::consts::TAU).sin();
        (0..frames)
            .flat_map(|i| [0.5 * wave(i, 440.0), 0.5 * wave(i, 880.0)])
            .collect()
    }

    fn encode(mut encoder: OpusEncoder, pcm: &[f32], channels: usize) -> Vec<Vec<u8>> {
        let mut buf = [0; 4000];
        pcm.chunks_exact(OPUS_FRAME * channels)
            .map(|frame| {
                let len = encoder.encode(frame, OPUS_FRAME, &mut buf).unwrap();
                buf[..len].to_vec()
            })
            .collect()
    }

    fn head(channels: u8, pre_skip: usize, gain: i16, family: u8) -> Vec<u8> {
        let mut head = b"OpusHead\x01".to_vec();
        head.push(channels);
        head.extend((pre_skip as u16).to_le_bytes());
        head.extend(RATE.to_le_bytes());
        head.extend(gain.to_le_bytes());
        head.push(family);
        head
    }

    fn page(serial: u32, seq: usize, flags: u8, granule: i64, packets: &[Vec<u8>]) -> Vec<u8> {
        let mut page = b"OggS\0".to_vec();
        page.push(flags);
        page.extend(granule.to_le_bytes());
        page.extend(serial.to_le_bytes());
        page.extend((seq as u32).to_le_bytes());
        page.extend([0; 4]);
        let mut lacing = Vec::new();
        for packet in packets {
            lacing.extend(std::iter::repeat_n(255, packet.len() / 255));
            lacing.push((packet.len() % 255) as u8);
        }
        page.push(lacing.len() as u8);
        page.extend(lacing);
        page.extend(packets.concat());
        checksum(&mut page);
        page
    }

    fn checksum(page: &mut [u8]) {
        page[22..26].fill(0);
        let mut crc = Crc32::new(0);
        crc.process_buf_bytes(page);
        page[22..26].copy_from_slice(&crc.crc().to_le_bytes());
    }

    /// Where the pages of `file` are.
    fn pages(file: &[u8]) -> Vec<Range<usize>> {
        let starts = (0..file.len()).filter(|&i| file[i..].starts_with(b"OggS"));
        let ends: Vec<_> = starts.chain([file.len()]).collect();
        ends.windows(2).map(|w| w[0]..w[1]).collect()
    }

    /// An Ogg stream of `packets`, ending at granule position `end`.
    fn ogg(serial: u32, head: Vec<u8>, packets: &[Vec<u8>], end: usize) -> Vec<u8> {
        let tags = b"OpusTags\0\0\0\0\0\0\0\0".to_vec();
        let mut file = page(serial, 0, 2, 0, &[head]);
        file.extend(page(serial, 1, 0, 0, &[tags]));
        let pages = packets.chunks(12);
        let last = pages.len() - 1;
        let mut granule = 0;
        for (i, packets) in pages.enumerate() {
            granule += packets.iter().filter_map(|p| duration(p)).sum::<usize>();
            let (flags, granule) = if i == last { (4, end) } else { (0, granule) };
            file.extend(page(serial, i + 2, flags, granule as i64, packets));
        }
        file
    }

    fn open(file: Vec<u8>) -> (Box<dyn FormatReader>, Option<Stream>) {
        let source = MediaSourceStream::new(Box::new(Cursor::new(file)), Default::default());
        let format = symphonia::default::get_probe()
            .probe(
                &Default::default(),
                source,
                Default::default(),
                Default::default(),
            )
            .unwrap();
        let stream = Stream::open(&*format);
        (format, stream)
    }

    /// The length announced and the samples decoded.
    fn play(file: Vec<u8>) -> (Option<u64>, Vec<[i16; 2]>) {
        let (mut format, stream) = open(file);
        let stream = stream.expect("handled in-process");
        let frames = stream.frames;
        let mut pcm = Vec::new();
        decode(&mut *format, stream, &AtomicBool::new(false), |chunk| {
            pcm.extend_from_slice(chunk)
        })
        .unwrap();
        let samples = |f: &[u8; 4]| {
            [
                i16::from_le_bytes([f[0], f[1]]),
                i16::from_le_bytes([f[2], f[3]]),
            ]
        };
        (frames, pcm.as_chunks().0.iter().map(samples).collect())
    }

    /// Decibels by which `reference` is louder than what `pcm` differs from it.
    fn snr(pcm: &[[i16; 2]], reference: &[f32]) -> f64 {
        assert_eq!(pcm.len() * 2, reference.len());
        let (mut signal, mut noise) = (0.0, 1e-9);
        for (&got, &want) in pcm.as_flattened().iter().zip(reference) {
            signal += (want as f64).powi(2);
            noise += (got as f64 / 32768.0 - want as f64).powi(2);
        }
        10.0 * (signal / noise).log10()
    }

    #[test]
    fn plays_exactly_what_was_encoded() {
        let pcm = tone(48_000);
        let packets = encode(new_opus_encoder(), &pcm, 2);
        // Leave out more than a packet at either end.
        let skip = OPUS_LOOKAHEAD + 1000;
        let end = 48_000 - 1500;
        let file = ogg(SERIAL, head(2, skip, 0, 0), &packets, end);
        let (frames, got) = play(file.clone());
        assert_eq!(frames, Some((end - skip) as u64));
        let snr = snr(&got, &pcm[1000 * 2..(end - OPUS_LOOKAHEAD) * 2]);
        assert!(snr > 35.0, "misaligned or distorted: {snr:.1} dB");

        // The player gets the same samples, so not by way of ffmpeg.
        let path = std::env::temp_dir().join(format!("sshound-{}.opus", std::process::id()));
        std::fs::write(&path, file).unwrap();
        let timeout = std::time::Duration::from_secs(5);
        let track = crate::decode::start(&path).recv_timeout(timeout);
        let track = track.unwrap().unwrap();
        while !track.is_complete() {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let mut bytes = Vec::new();
        track.copy_frames(0, usize::MAX, &mut bytes);
        let want: Vec<u8> = got
            .as_flattened()
            .iter()
            .flat_map(|s| s.to_le_bytes())
            .collect();
        assert!(bytes == want);
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn packets_may_hold_several_frames_and_padding() {
        let packets = encode(new_opus_encoder(), &tone(48_000), 2);
        let end = packets.len() * OPUS_FRAME;
        let packed: Vec<_> = packets
            .chunks(6)
            .map(|frames| {
                let mut packer = Repacketizer::new();
                frames.iter().for_each(|f| packer.cat(f).unwrap());
                let mut packet = packer.out().unwrap();
                let padded = packet.len() + 300;
                pad_packet(&mut packet, padded).unwrap();
                packet
            })
            .collect();
        let head = head(2, OPUS_LOOKAHEAD, 0, 0);
        assert_eq!(
            play(ogg(SERIAL, head.clone(), &packed, end)),
            play(ogg(SERIAL, head, &packets, end)),
        );
    }

    #[test]
    fn empty_and_broken_packets_take_their_time_and_pass() {
        // Speech coding at a low rate, where the decoder has the most to lose.
        let mono: Vec<f32> = tone(96_000).iter().step_by(2).copied().collect();
        let mut encoder = OpusEncoder::new(RATE as i32, 1, Application::Voip).unwrap();
        encoder.bitrate_bps = 12_000;
        let mut packets = encode(encoder, &mono, 1);
        let end = packets.len() * OPUS_FRAME;
        let head = head(1, 0, 0, 0);
        let (_, whole) = play(ogg(SERIAL, head.clone(), &packets, end));

        let toc = packets[0][0];
        packets[20] = vec![toc]; // nothing to say, or no bits left to say it
        packets[21] = vec![toc | 3, 0x41, 1, 0]; // the same, in a padded packet
        packets[40] = vec![toc | 1, 1, 2, 3, 4]; // two frames of 1.5 bytes?
        packets[41].truncate(9);
        packets.insert(60, vec![]); // of no length at all
        packets.insert(61, vec![toc | 3, 0]);
        let (_, damaged) = play(ogg(SERIAL, head, &packets, end + OPUS_FRAME));
        assert_eq!(damaged.len(), whole.len() + OPUS_FRAME); // packet 40 said 40 ms

        let loudest = |pcm: &[[i16; 2]]| {
            let samples = pcm[..40 * OPUS_FRAME].as_flattened().iter();
            samples.map(|s| s.unsigned_abs()).max().unwrap()
        };
        assert!(loudest(&damaged) < loudest(&whole) + 5000);
        // Long after, all is as if nothing had happened.
        let (whole, damaged) = (&whole[48_000..], &damaged[48_000 + OPUS_FRAME..]);
        let off = whole.as_flattened().iter().zip(damaged.as_flattened());
        assert!(off.map(|(a, b)| a.abs_diff(*b)).max().unwrap() < 200);
    }

    #[test]
    fn header_gain_is_applied() {
        let packets = encode(new_opus_encoder(), &tone(9600), 2);
        let play = |gain| play(ogg(SERIAL, head(2, 0, gain, 0), &packets, 9600)).1;
        let (plain, louder) = (play(0), play(6 * 256));
        for (&a, &b) in plain.as_flattened().iter().zip(louder.as_flattened()) {
            let want = (a as f32 * 1.995_262_3).clamp(-32768.0, 32767.0);
            assert!((b as f32 - want).abs() <= 2.0, "{a} became {b}");
        }
    }

    #[test]
    fn leaves_surround_and_attenuation_to_ffmpeg() {
        let packets = encode(new_opus_encoder(), &tone(9600), 2);
        let handled = |head| open(ogg(SERIAL, head, &packets, 9600)).1.is_some();
        assert!(handled(head(2, 0, 0, 0)));
        assert!(!handled(head(2, 0, 0, 1)));
        assert!(!handled(head(2, 0, -256, 0)));
        let mut surround = head(6, 0, 0, 1);
        surround.extend([4, 2, 0, 4, 1, 2, 3, 5]);
        assert!(!handled(surround));
    }

    #[test]
    fn wrong_positions_cost_no_audio() {
        let packets = encode(new_opus_encoder(), &tone(96_000), 2);
        let good = ogg(SERIAL, head(2, 0, 0, 0), &packets, 96_000);
        let (_, whole) = play(good.clone());
        assert_eq!(whole.len(), 96_000);
        type Position = fn(i64) -> i64;
        let wrong: [(&str, Position); 5] = [
            ("nothing", |_| 0),
            ("the same everywhere", |_| 48_000),
            ("packets", |frames| frames / OPUS_FRAME as i64),
            ("milliseconds", |frames| frames / 48),
            ("starting over", |frames| frames % 60_000),
        ];
        for (name, position) in wrong {
            let mut file = good.clone();
            let pages = pages(&file);
            for page in &pages[2..] {
                let at = page.start + 6..page.start + 14;
                let frames = i64::from_le_bytes(file[at.clone()].try_into().unwrap());
                file[at].copy_from_slice(&position(frames).to_le_bytes());
                checksum(&mut file[page.clone()]);
            }
            // All but what looks like padding on the last page.
            let last = packets.len() % 12 * OPUS_FRAME;
            let (_, got) = play(file);
            assert!(got.len() >= whole.len() - last, "{name}: {}", got.len());
            assert!(got == whole[..got.len()], "{name}");
        }
    }

    #[test]
    fn files_strung_together_are_told_by_their_last_page() {
        let packets = encode(new_opus_encoder(), &tone(24_000), 2);
        let ogg = |serial| ogg(serial, head(2, OPUS_LOOKAHEAD, 0, 0), &packets, 24_000);
        let path = std::env::temp_dir().join(format!("sshound-chain-{}", std::process::id()));
        let strung_together = |file: Vec<u8>| {
            std::fs::write(&path, &file).unwrap();
            let (format, _) = open(file);
            strung_together(&File::open(&path).unwrap(), format.tracks())
        };
        assert!(!strung_together(ogg(SERIAL)));
        assert!(!strung_together([ogg(SERIAL), vec![0; 60_000]].concat()));
        assert!(strung_together([ogg(SERIAL), ogg(SERIAL + 1)].concat()));
        std::fs::remove_file(&path).unwrap();

        // The rest cannot be told, so they are played here.
        let (_, one) = play(ogg(SERIAL));
        assert_eq!(one.len(), 24_000 - OPUS_LOOKAHEAD);
        let (_, both) = play([ogg(SERIAL), ogg(SERIAL + 1)].concat());
        assert_eq!(both, [one.clone(), one].concat());
    }

    #[test]
    fn leaves_a_choice_of_tracks_to_ffmpeg() {
        let packets = encode(new_opus_encoder(), &tone(9600), 2);
        let ogg = |serial| ogg(serial, head(2, 0, 0, 0), &packets, 9600);
        let (one, other) = (ogg(SERIAL + 1), ogg(SERIAL));
        let headers = pages(&one)[0].end;
        let both = [
            &one[..headers],
            &other[..headers],
            &one[headers..],
            &other[headers..],
        ];
        let (format, stream) = open(both.concat());
        assert_eq!(format.tracks().len(), 2);
        assert!(stream.is_none());
    }

    #[test]
    fn mangled_files_do_no_harm() {
        let packets = encode(new_opus_encoder(), &tone(9600), 2);
        let good = ogg(SERIAL, head(2, 120, 0, 0), &packets, 9600);
        let mut state = 1u32;
        let mut random = |below: usize| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 8) as usize % below
        };
        for _ in 0..200 {
            let mut file = good.clone();
            // Past the headers, so that there is something to decode.
            for _ in 0..=random(20) {
                let at = 100 + random(file.len() - 100);
                file[at] = random(256) as u8;
            }
            for page in pages(&file).into_iter().filter(|p| p.len() > 27) {
                checksum(&mut file[page]);
            }
            let source = MediaSourceStream::new(Box::new(Cursor::new(file)), Default::default());
            let hint = Default::default();
            let probe = symphonia::default::get_probe();
            let Ok(mut format) = probe.probe(&hint, source, Default::default(), Default::default())
            else {
                continue;
            };
            if let Some(stream) = Stream::open(&*format) {
                let _ = decode(&mut *format, stream, &AtomicBool::new(false), |_| ());
            }
        }
    }
}
