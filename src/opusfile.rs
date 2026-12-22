//! Ogg Opus files, decoded in-process.
//!
//! Symphonia reads the container but has no Opus decoder; `rusty-opus`, which
//! carries the audio on the wire, has no containers. This joins the two.
//!
//! WebM and Matroska are left to `ffmpeg`: Symphonia does not tell how much to
//! cut from their end, and may lose all that follows a damaged spot.

use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Result;
use rusty_opus::{OpusDecoder, repacketizer};
use symphonia::core::codecs::audio::well_known::CODEC_ID_OPUS;
use symphonia::core::errors::Error as SymphError;
use symphonia::core::formats::well_known::FORMAT_ID_OGG;
use symphonia::core::formats::{FormatReader, TrackType};
use symphonia::core::packet::Packet;

use crate::proto::{FRAME, RATE};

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
    /// Granule position the file ends at, if its last page is there to tell.
    end: Option<i64>,
    /// How long the stream plays for, going by its first and last page.
    pub frames: Option<u64>,
    /// Always stereo, for what goes to `out` is, and packets may be either
    /// whatever the header says: mono ones come out the same on both sides.
    decoder: OpusDecoder,
    /// The frame being decoded, as a packet of its own.
    frame: Vec<u8>,
    out: Vec<[f32; 2]>,
}

impl Stream {
    /// `None` if the audio in `format` is not something this module gets right.
    pub fn open(format: &dyn FormatReader) -> Option<Stream> {
        if format.format_info().format != FORMAT_ID_OGG {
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
            end,
            frames,
            decoder: OpusDecoder::new(RATE as i32, 2).ok()?,
            frame: Vec::new(),
            out: vec![[0.0; 2]; MAX_FRAMES],
        })
    }

    /// Append what `packet` holds to `pcm` as 48 kHz stereo s16le.
    fn decode(&mut self, packet: &Packet, pcm: &mut Vec<u8>) {
        let Some(frames) = self.decode_frames(&packet.data) else {
            return;
        };
        let start = self.skip.min(frames);
        self.skip -= start;
        // Granule positions elsewhere than on the last page do not cut audio.
        let page_end = packet.pts.get().saturating_add_unsigned(packet.dur.get());
        let trim = match self.end {
            Some(end) if page_end >= end => packet.trim_end.get() as usize,
            _ => 0,
        };
        let end = frames.saturating_sub(trim).max(start);
        let samples = self.out[start..end].as_flattened();
        let at = pcm.len();
        pcm.resize(at + samples.len() * 2, 0);
        for (out, &sample) in pcm[at..].as_chunks_mut().0.iter_mut().zip(samples) {
            *out = to_s16(sample * self.gain);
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
    sink(&pcm);
    Ok(())
}

/// Frames in an Opus packet, unless its header makes no sense.
fn duration(packet: &[u8]) -> Option<usize> {
    let count = repacketizer::nb_frames(packet).ok()?;
    let frames = (count * repacketizer::samples_per_frame(packet[0], RATE as i32)) as usize;
    (1..=MAX_FRAMES).contains(&frames).then_some(frames)
}

/// Round to nearest and saturate, without the library calls that `round` or
/// `round_ties_even` are on x86-64: adding 1.5 * 2^23 leaves the integer in
/// the low bits.
fn to_s16(sample: f32) -> [u8; 2] {
    let scaled = (sample * 32768.0).clamp(-32768.0, 32767.0);
    ((scaled + 12_582_912.0).to_bits() as i16).to_le_bytes()
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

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
    fn files_may_be_strung_together() {
        let pcm = tone(24_000);
        let packets = encode(new_opus_encoder(), &pcm, 2);
        let head = head(2, OPUS_LOOKAHEAD, 0, 0);
        let one = ogg(SERIAL, head.clone(), &packets, 20_000);
        let other = ogg(SERIAL + 1, head, &packets, 24_000);
        let (_, first) = play(one.clone());
        let (_, second) = play(other.clone());
        assert_eq!(second.len(), 24_000 - OPUS_LOOKAHEAD);
        assert_eq!(play([one, other].concat()).1, [first, second].concat());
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
            let starts: Vec<_> = (0..file.len())
                .filter(|&i| file[i..].starts_with(b"OggS"))
                .chain([file.len()])
                .collect();
            for page in starts.windows(2).filter(|w| w[1] - w[0] > 27) {
                checksum(&mut file[page[0]..page[1]]);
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

    #[test]
    fn samples_round_to_nearest_and_saturate() {
        let s16 = |sample| i16::from_le_bytes(to_s16(sample));
        for v in [-32768, -32767, -12345, -1, 0, 1, 777, 32767] {
            assert_eq!(s16(v as f32 / 32768.0), v);
        }
        assert_eq!(s16(1.4 / 32768.0), 1);
        assert_eq!(s16(-1.6 / 32768.0), -2);
        assert_eq!((s16(2.0), s16(-2.0)), (32767, -32768));
        assert_eq!(s16(f32::NAN), 0);
    }
}
