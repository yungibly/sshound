//! Wire protocol between the player (on the remote machine) and the listener
//! (on the machine with the speakers).
//!
//! The player connects, both sides exchange a hello, then the player sends
//! framed commands while the listener streams back fixed-size position reports.
//! Audio is always 48 kHz stereo — Opus-compressed by default, or raw signed
//! 16-bit little-endian PCM when `--lossless` is requested.
//!
//! The hello names the protocol version, and both ends must speak the same one.

use std::io::{self, Read, Write};

use rusty_opus::{Application, Bandwidth, OpusDecoder, OpusEncoder};

pub const PORT: u16 = 7746;
pub const RATE: u32 = 48_000;
/// Bytes per audio frame (two s16 samples).
pub const FRAME: usize = 4;
/// Frames per Opus packet (20 ms at 48 kHz).
pub const OPUS_FRAME: usize = RATE as usize / 50;
/// Target Opus bitrate in bits/sec (perceptually transparent fullband stereo, ~7.5× smaller than PCM).
pub const OPUS_BITRATE_BPS: i32 = 192_000;
/// Algorithmic lookahead of CELT Opus at 48 kHz (2.5 ms, verified by unit tests).
pub const OPUS_LOOKAHEAD: usize = 120;

/// "sshound" and the protocol version.
const MAGIC: &[u8; 8] = b"sshound3";
const MAX_PAYLOAD: usize = 1 << 20;

const T_AUDIO: u8 = 1;
const T_FLUSH: u8 = 2;
const T_PAUSE: u8 = 3;
const T_VOLUME: u8 = 4;
const T_PING: u8 = 5;
const T_OPUS: u8 = 6;

pub fn new_opus_encoder() -> OpusEncoder {
    // RestrictedLowDelay stays in fullband CELT with a fixed 120-sample (2.5 ms)
    // lookahead and no SILK/CELT mode transitions; at 192 kbps CELT is
    // perceptually transparent for both music and speech.
    let mut enc = OpusEncoder::new(RATE as i32, 2, Application::RestrictedLowDelay)
        .expect("48 kHz stereo Opus encoder parameters are valid");
    enc.bitrate_bps = OPUS_BITRATE_BPS;
    enc.complexity = 8;
    enc.lsb_depth = 16;
    enc.max_bandwidth = Bandwidth::Fullband;
    enc
}

pub fn new_opus_decoder() -> OpusDecoder {
    OpusDecoder::new(RATE as i32, 2).expect("48 kHz stereo Opus decoder parameters are valid")
}

fn bad(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_string())
}

pub fn write_hello(w: &mut impl Write, name: &str) -> io::Result<()> {
    let name = &name.as_bytes()[..name.len().min(255)];
    let mut buf = Vec::with_capacity(MAGIC.len() + 1 + name.len());
    buf.extend_from_slice(MAGIC);
    buf.push(name.len() as u8);
    buf.extend_from_slice(name);
    w.write_all(&buf)
}

pub fn read_hello(r: &mut impl Read) -> io::Result<String> {
    let mut head = [0u8; 9];
    r.read_exact(&mut head)?;
    if &head[..8] != MAGIC {
        return Err(bad(if head[..7] == MAGIC[..7] {
            "the other end runs a different version of sshound; update both"
        } else {
            "not an sshound peer"
        }));
    }
    let mut name = vec![0u8; head[8] as usize];
    r.read_exact(&mut name)?;
    // The name is shown on the other side's terminal: keep it short and printable.
    Ok(String::from_utf8_lossy(&name)
        .chars()
        .filter(|c| !c.is_control())
        .take(40)
        .collect())
}

/// Borrowed view of a decoded command backed by a reusable caller buffer.
#[derive(Debug, PartialEq)]
pub enum WireCmd<'a> {
    Audio(&'a [u8]),
    /// Opus-encoded 20 ms stereo packet; the listener decodes `OPUS_FRAME`
    /// frames and pushes `decoded[skip..skip + keep]` into the queue.
    Opus {
        skip: u16,
        keep: u16,
        data: &'a [u8],
    },
    Flush(u32),
    Pause(bool),
    Volume(u8),
    Ping,
}

impl<'a> WireCmd<'a> {
    /// Read the next framed command into `buf`, reusing its capacity across reads.
    pub fn read(r: &mut impl Read, buf: &'a mut Vec<u8>) -> io::Result<WireCmd<'a>> {
        let mut head = [0u8; 5];
        r.read_exact(&mut head)?;
        let len = u32::from_le_bytes([head[1], head[2], head[3], head[4]]) as usize;
        if len > MAX_PAYLOAD {
            return Err(bad("oversized message"));
        }
        buf.resize(len, 0);
        r.read_exact(buf)?;
        match (head[0], len) {
            (T_AUDIO, n) if n % FRAME == 0 => Ok(WireCmd::Audio(&buf[..n])),
            (T_OPUS, n) if n > 4 => {
                let skip = u16::from_le_bytes([buf[0], buf[1]]);
                let keep = u16::from_le_bytes([buf[2], buf[3]]);
                if skip as usize + keep as usize > OPUS_FRAME {
                    return Err(bad("invalid opus trim range"));
                }
                Ok(WireCmd::Opus {
                    skip,
                    keep,
                    data: &buf[4..n],
                })
            }
            (T_FLUSH, 4) => Ok(WireCmd::Flush(u32::from_le_bytes([
                buf[0], buf[1], buf[2], buf[3],
            ]))),
            (T_PAUSE, 1) => Ok(WireCmd::Pause(buf[0] != 0)),
            (T_VOLUME, 1) => Ok(WireCmd::Volume(buf[0].min(100))),
            (T_PING, 0) => Ok(WireCmd::Ping),
            _ => Err(bad("malformed message")),
        }
    }
}

/// Player → listener.
#[derive(Debug, PartialEq)]
pub enum Cmd {
    /// Raw PCM to append to the listener's queue (`--lossless`).
    #[allow(dead_code)]
    Audio(Vec<u8>),
    /// Opus-compressed 20 ms packet with sample-accurate trim bounds.
    #[allow(dead_code)]
    Opus {
        skip: u16,
        keep: u16,
        data: Vec<u8>,
    },
    /// Drop everything queued and start a new epoch (sent on seek).
    Flush(u32),
    Pause(bool),
    /// Volume in percent, 0..=100.
    Volume(u8),
    Ping,
}

fn header(out: &mut Vec<u8>, tag: u8, len: usize) {
    out.push(tag);
    out.extend_from_slice(&(len as u32).to_le_bytes());
}

/// Append a raw PCM audio command without allocating an intermediate `Cmd`.
pub fn encode_audio(out: &mut Vec<u8>, pcm: &[u8]) {
    header(out, T_AUDIO, pcm.len());
    out.extend_from_slice(pcm);
}

/// Append an Opus audio command without allocating an intermediate `Cmd`.
pub fn encode_opus(out: &mut Vec<u8>, skip: u16, keep: u16, data: &[u8]) {
    header(out, T_OPUS, 4 + data.len());
    out.extend_from_slice(&skip.to_le_bytes());
    out.extend_from_slice(&keep.to_le_bytes());
    out.extend_from_slice(data);
}

impl Cmd {
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Cmd::Audio(pcm) => encode_audio(out, pcm),
            Cmd::Opus { skip, keep, data } => encode_opus(out, *skip, *keep, data),
            Cmd::Flush(epoch) => {
                header(out, T_FLUSH, 4);
                out.extend_from_slice(&epoch.to_le_bytes());
            }
            Cmd::Pause(on) => {
                header(out, T_PAUSE, 1);
                out.push(*on as u8);
            }
            Cmd::Volume(v) => {
                header(out, T_VOLUME, 1);
                out.push(*v);
            }
            Cmd::Ping => header(out, T_PING, 0),
        }
    }

    #[cfg(test)]
    pub fn read(r: &mut impl Read) -> io::Result<Cmd> {
        let mut buf = Vec::new();
        Ok(match WireCmd::read(r, &mut buf)? {
            WireCmd::Audio(pcm) => Cmd::Audio(pcm.to_vec()),
            WireCmd::Opus { skip, keep, data } => Cmd::Opus {
                skip,
                keep,
                data: data.to_vec(),
            },
            WireCmd::Flush(epoch) => Cmd::Flush(epoch),
            WireCmd::Pause(on) => Cmd::Pause(on),
            WireCmd::Volume(v) => Cmd::Volume(v),
            WireCmd::Ping => Cmd::Ping,
        })
    }
}

/// Listener → player: where playback actually is, and how loud.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Report {
    /// Epoch these counters belong to (they restart at zero on every flush).
    pub epoch: u32,
    /// Frames taken off the queue so far. Drives flow control.
    pub consumed: u64,
    /// Frames that have reached the speakers. Drives the playhead.
    pub played: u64,
    /// Volume in percent. The listener keeps it, so that it is the same
    /// whichever player is playing through it.
    pub volume: u8,
}

impl Report {
    pub const SIZE: usize = 21;

    pub fn to_bytes(self) -> [u8; Self::SIZE] {
        let mut b = [0u8; Self::SIZE];
        b[..4].copy_from_slice(&self.epoch.to_le_bytes());
        b[4..12].copy_from_slice(&self.consumed.to_le_bytes());
        b[12..20].copy_from_slice(&self.played.to_le_bytes());
        b[20] = self.volume;
        b
    }

    pub fn read(r: &mut impl Read) -> io::Result<Report> {
        let mut b = [0u8; Self::SIZE];
        r.read_exact(&mut b)?;
        Ok(Report {
            epoch: u32::from_le_bytes(b[..4].try_into().unwrap()),
            consumed: u64::from_le_bytes(b[4..12].try_into().unwrap()),
            played: u64::from_le_bytes(b[12..20].try_into().unwrap()),
            volume: b[20].min(100),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commands_round_trip() {
        let cmds = [
            Cmd::Audio(vec![1, 2, 3, 4, 5, 6, 7, 8]),
            Cmd::Opus {
                skip: 312,
                keep: 648,
                data: vec![0xfc, 0x01, 0x02, 0x03],
            },
            Cmd::Flush(7),
            Cmd::Pause(true),
            Cmd::Volume(25),
            Cmd::Ping,
        ];
        let mut buf = Vec::new();
        for c in &cmds {
            c.encode(&mut buf);
        }
        let mut r = &buf[..];
        for c in &cmds {
            assert_eq!(&Cmd::read(&mut r).unwrap(), c);
        }
        assert!(r.is_empty());
    }

    #[test]
    fn rejects_garbage() {
        // Audio that is not a whole number of frames.
        let mut buf = Vec::new();
        encode_audio(&mut buf, &[0, 0, 0]);
        assert!(Cmd::read(&mut &buf[..]).is_err());
        // Opus trim past OPUS_FRAME.
        buf.clear();
        encode_opus(&mut buf, 500, 500, &[0xfc, 1]);
        assert!(Cmd::read(&mut &buf[..]).is_err());
        // Empty Opus payload.
        buf.clear();
        encode_opus(&mut buf, 0, 960, &[]);
        assert!(Cmd::read(&mut &buf[..]).is_err());
        // Unknown tag.
        assert!(Cmd::read(&mut &[99u8, 0, 0, 0, 0][..]).is_err());
        // A length that would make us allocate gigabytes.
        assert!(Cmd::read(&mut &[T_AUDIO, 0xff, 0xff, 0xff, 0x7f][..]).is_err());
        // Wrong greeting.
        let e = read_hello(&mut &b"GET / HTTP/1.1\r\n"[..]).unwrap_err();
        assert_eq!(e.to_string(), "not an sshound peer");
        // Another version of us.
        let e = read_hello(&mut &b"sshound2\x03box"[..]).unwrap_err();
        assert!(e.to_string().contains("different version"), "{e}");
    }

    #[test]
    fn hello_and_report_round_trip() {
        let mut buf = Vec::new();
        write_hello(&mut buf, "workbox").unwrap();
        assert_eq!(read_hello(&mut &buf[..]).unwrap(), "workbox");

        buf.clear();
        write_hello(&mut buf, "evil\x1b[2J\nname").unwrap();
        assert_eq!(read_hello(&mut &buf[..]).unwrap(), "evil[2Jname");

        let r = Report {
            epoch: 3,
            consumed: 1 << 40,
            played: 12345,
            volume: 64,
        };
        assert_eq!(Report::read(&mut &r.to_bytes()[..]).unwrap(), r);
    }

    #[test]
    fn opus_round_trip_preserves_stereo_alignment_and_fidelity() {
        let mut enc = new_opus_encoder();
        let mut dec = new_opus_decoder();
        // 1 second of distinct L/R frequencies (440 Hz left, 880 Hz right).
        let frames = RATE as usize;
        let mut input = vec![0.0f32; frames * 2];
        for i in 0..frames {
            let t = i as f32 / RATE as f32;
            input[i * 2] = 0.5 * (t * 440.0 * std::f32::consts::TAU).sin();
            input[i * 2 + 1] = 0.5 * (t * 880.0 * std::f32::consts::TAU).sin();
        }
        let mut pkt = [0u8; 4000];
        let mut dec_buf = [0.0f32; OPUS_FRAME * 2];
        let mut decoded = Vec::with_capacity((frames + OPUS_FRAME) * 2);
        let mut total_bytes = 0usize;

        for chunk in input.chunks(OPUS_FRAME * 2) {
            let n = enc.encode(chunk, OPUS_FRAME, &mut pkt).unwrap();
            total_bytes += n;
            let got = dec.decode(&pkt[..n], OPUS_FRAME, &mut dec_buf).unwrap();
            assert_eq!(got, OPUS_FRAME);
            decoded.extend_from_slice(&dec_buf);
        }
        // Flush lookahead with one trailing zero frame.
        let zeros = [0.0f32; OPUS_FRAME * 2];
        let n = enc.encode(&zeros, OPUS_FRAME, &mut pkt).unwrap();
        dec.decode(&pkt[..n], OPUS_FRAME, &mut dec_buf).unwrap();
        decoded.extend_from_slice(&dec_buf);

        // Find exact alignment delay (should match OPUS_LOOKAHEAD).
        let probe_start = 10_000usize;
        let probe_len = 20_000usize;
        let mut best_delay = 0usize;
        let mut best_err = f64::INFINITY;
        for delay in 0..=480 {
            let mut err = 0.0f64;
            for i in 0..probe_len {
                let s0 = input[(probe_start + i) * 2] as f64;
                let s1 = decoded[(probe_start + i + delay) * 2] as f64;
                let d = s0 - s1;
                err += d * d;
            }
            if err < best_err {
                best_err = err;
                best_delay = delay;
            }
        }
        let sig_pow: f64 = (0..probe_len)
            .map(|i| {
                let s = input[(probe_start + i) * 2] as f64;
                s * s
            })
            .sum();
        let snr_db = 10.0 * (sig_pow / best_err.max(1e-18)).log10();
        eprintln!(
            "Opus measured delay={best_delay} (const={OPUS_LOOKAHEAD}), SNR={snr_db:.1} dB, bytes/s={total_bytes} ({:.1} kbps)",
            total_bytes as f64 * 8.0 / 1000.0
        );
        assert_eq!(
            best_delay, OPUS_LOOKAHEAD,
            "measured Opus lookahead {best_delay} != OPUS_LOOKAHEAD ({OPUS_LOOKAHEAD})"
        );
        assert!(snr_db > 35.0, "unexpectedly low Opus SNR: {snr_db:.1} dB");
        // Verify massive bandwidth reduction vs raw PCM (192,000 bytes/s).
        assert!(
            total_bytes < 40_000,
            "expected compressed size < 40 KB/s, got {total_bytes}"
        );
    }
}
