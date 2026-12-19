//! The listener's audio source: a lock-free ring buffer of frames received
//! from the player, pulled by the audio device.
//!
//! It also keeps track of what has actually been heard. Frames leave the queue
//! some milliseconds before they reach the speakers, so the playhead reported
//! back to the player is the queue position as of `latency` frames of output ago.
//!
//! The audio callback (`fill`) never blocks on a mutex and never allocates:
//! audio frames flow through a pre-allocated single-producer single-consumer
//! atomic ring buffer, telemetry is published via a single-writer seqlock, and
//! `fill` enters consumer state via `try_lock` (falling back to silence during
//! the nanosecond window of a seek flush).

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering, fence};

use crate::proto::{RATE, Report};

/// Fade length for pause, resume and seek, to avoid clicks.
const FADE_SECS: f32 = 0.006;

/// How much queued audio the listener accepts before it stops reading.
pub const MAX_QUEUE: usize = RATE as usize * 2;

/// Power-of-two ring capacity strictly larger than `MAX_QUEUE` (~2.73 s at 48 kHz).
const RING_CAP: usize = 1 << 17;
const RING_MASK: usize = RING_CAP - 1;

/// Fixed capacity for latency marks (enough for >8 s even at 2 ms callbacks).
const MARKS_CAP: usize = 4096;
const MARKS_MASK: usize = MARKS_CAP - 1;

#[derive(Clone, Copy, Default)]
struct Mark {
    /// Device frames produced up to and including this fill.
    out_end: u64,
    epoch: u32,
    consumed: u64,
}

/// Fixed-capacity ring buffer of latency marks, allocated once so `fill` never allocates.
struct Marks {
    buf: Box<[Mark]>,
    head: usize,
    len: usize,
}

impl Marks {
    fn new() -> Self {
        Marks {
            buf: vec![Mark::default(); MARKS_CAP].into_boxed_slice(),
            head: 0,
            len: 0,
        }
    }

    fn clear(&mut self) {
        self.head = 0;
        self.len = 0;
    }

    fn push(&mut self, mark: Mark) {
        if self.len == MARKS_CAP {
            self.head = (self.head + 1) & MARKS_MASK;
            self.len -= 1;
        }
        let tail = (self.head + self.len) & MARKS_MASK;
        self.buf[tail] = mark;
        self.len += 1;
    }

    fn prune(&mut self, heard: u64) {
        // Keep only the newest mark that has already been heard, plus everything after it.
        while self.len > 1 && self.buf[(self.head + 1) & MARKS_MASK].out_end <= heard {
            self.head = (self.head + 1) & MARKS_MASK;
            self.len -= 1;
        }
    }

    fn played(&self, heard: u64, epoch: u32) -> u64 {
        let mut latest = None;
        for i in 0..self.len {
            let m = self.buf[(self.head + i) & MARKS_MASK];
            if m.out_end <= heard {
                latest = Some(m);
            } else {
                break;
            }
        }
        latest
            .filter(|m| m.epoch == epoch)
            .map_or(0, |m| m.consumed)
    }
}

/// Consumer-side DSP and playhead state. Only touched by `fill` (via non-blocking
/// `try_lock`) and `flush` (briefly on seek/track switch).
struct Consumer {
    epoch: u32,
    consumed: u64,
    gain: f32,
    // Resampler state, used only when the device does not run at 48 kHz.
    hist: [[f32; 2]; 4],
    phase: f64,
    // Heard-position bookkeeping.
    out_total: u64,
    marks: Marks,
}

impl Consumer {
    fn new() -> Self {
        Consumer {
            epoch: 0,
            consumed: 0,
            gain: 0.0,
            hist: [[0.0; 2]; 4],
            phase: 0.0,
            out_total: 0,
            marks: Marks::new(),
        }
    }
}

pub struct Source {
    // SPSC lock-free ring buffer: each `[i16; 2]` stereo frame packs into one `AtomicU32`.
    ring: Box<[AtomicU32]>,
    write_idx: AtomicUsize,
    read_idx: AtomicUsize,

    // Lock-free playback controls.
    paused: AtomicBool,
    /// Percent, as the listener keeps it and the player shows it.
    level: AtomicU8,
    /// The gain `level` stands for, stored as `f32::to_bits`.
    volume_bits: AtomicU32,
    /// True while the consumer's fade gain is above zero.
    gain_nonzero: AtomicBool,

    // Single-writer seqlock for consistent `Report` snapshots without locking the audio thread.
    snap_seq: AtomicU64,
    snap_epoch: AtomicU32,
    snap_consumed: AtomicU64,
    snap_played: AtomicU64,

    // Guarded so `flush` can atomically reset consumer state while `fill` stays non-blocking.
    consumer: Mutex<Consumer>,
}

#[inline]
fn pack_frame(frame: [i16; 2]) -> u32 {
    (frame[0] as u16 as u32) | ((frame[1] as u16 as u32) << 16)
}

#[inline]
fn unpack_frame(packed: u32) -> [i16; 2] {
    [packed as u16 as i16, (packed >> 16) as u16 as i16]
}

impl Source {
    pub fn new() -> Source {
        let ring = (0..RING_CAP)
            .map(|_| AtomicU32::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Source {
            ring,
            write_idx: AtomicUsize::new(0),
            read_idx: AtomicUsize::new(0),
            paused: AtomicBool::new(true),
            level: AtomicU8::new(100),
            volume_bits: AtomicU32::new(1.0f32.to_bits()),
            gain_nonzero: AtomicBool::new(false),
            snap_seq: AtomicU64::new(0),
            snap_epoch: AtomicU32::new(0),
            snap_consumed: AtomicU64::new(0),
            snap_played: AtomicU64::new(0),
            consumer: Mutex::new(Consumer::new()),
        }
    }

    /// Append s16le stereo PCM frames. Returns the number of frames accepted.
    pub fn push(&self, pcm: &[u8]) -> usize {
        let chunks = pcm.as_chunks::<4>().0;
        let w = self.write_idx.load(Ordering::Relaxed);
        let r = self.read_idx.load(Ordering::Acquire);
        let free = RING_CAP.saturating_sub(w.wrapping_sub(r));
        let n = chunks.len().min(free);
        for (i, f) in chunks[..n].iter().enumerate() {
            let frame = [
                i16::from_le_bytes([f[0], f[1]]),
                i16::from_le_bytes([f[2], f[3]]),
            ];
            self.ring[w.wrapping_add(i) & RING_MASK].store(pack_frame(frame), Ordering::Relaxed);
        }
        self.write_idx.store(w.wrapping_add(n), Ordering::Release);
        n
    }

    /// Append stereo `i16` PCM frames directly. Returns the number of frames accepted.
    #[allow(dead_code)]
    pub fn push_frames(&self, frames: &[[i16; 2]]) -> usize {
        let w = self.write_idx.load(Ordering::Relaxed);
        let r = self.read_idx.load(Ordering::Acquire);
        let free = RING_CAP.saturating_sub(w.wrapping_sub(r));
        let n = frames.len().min(free);
        for (i, &frame) in frames[..n].iter().enumerate() {
            self.ring[w.wrapping_add(i) & RING_MASK].store(pack_frame(frame), Ordering::Relaxed);
        }
        self.write_idx.store(w.wrapping_add(n), Ordering::Release);
        n
    }

    pub fn queued(&self) -> usize {
        let w = self.write_idx.load(Ordering::Acquire);
        let r = self.read_idx.load(Ordering::Acquire);
        w.wrapping_sub(r)
    }

    /// Drop everything queued and start a new epoch.
    pub fn flush(&self, epoch: u32) {
        let mut c = self.consumer.lock().unwrap_or_else(|e| e.into_inner());
        let w = self.write_idx.load(Ordering::Acquire);
        self.read_idx.store(w, Ordering::Release);
        c.epoch = epoch;
        c.consumed = 0;
        c.gain = 0.0;
        c.hist = [[0.0; 2]; 4];
        c.phase = 0.0;
        c.marks.clear();
        self.gain_nonzero.store(false, Ordering::Release);
        self.publish_snapshot(epoch, 0, 0);
    }

    pub fn set_paused(&self, paused: bool) {
        self.paused.store(paused, Ordering::Release);
    }

    /// Volume in percent. The gain is its square, so that equal steps
    /// sound like equal steps.
    pub fn set_volume(&self, percent: u8) {
        let level = percent.min(100);
        let fraction = level as f32 / 100.0;
        self.volume_bits
            .store((fraction * fraction).to_bits(), Ordering::Relaxed);
        self.level.store(level, Ordering::Release);
    }

    /// False once paused and fully faded out: the device can be stopped.
    pub fn wants_output(&self) -> bool {
        !self.paused.load(Ordering::Acquire) || self.gain_nonzero.load(Ordering::Acquire)
    }

    pub fn report(&self) -> Report {
        loop {
            let s1 = self.snap_seq.load(Ordering::Acquire);
            if s1 & 1 != 0 {
                std::hint::spin_loop();
                continue;
            }
            let epoch = self.snap_epoch.load(Ordering::Relaxed);
            let consumed = self.snap_consumed.load(Ordering::Relaxed);
            let played = self.snap_played.load(Ordering::Relaxed);
            let volume = self.level.load(Ordering::Acquire);
            fence(Ordering::Acquire);
            let s2 = self.snap_seq.load(Ordering::Relaxed);
            if s1 == s2 {
                return Report {
                    epoch,
                    consumed,
                    played,
                    volume,
                };
            }
        }
    }

    /// Publish a consistent `(epoch, consumed, played)` triple. Caller must hold
    /// `self.consumer`, guaranteeing a single writer.
    fn publish_snapshot(&self, epoch: u32, consumed: u64, played: u64) {
        let seq = self.snap_seq.load(Ordering::Relaxed);
        self.snap_seq.store(seq.wrapping_add(1), Ordering::Relaxed);
        fence(Ordering::Release);
        self.snap_epoch.store(epoch, Ordering::Relaxed);
        self.snap_consumed.store(consumed, Ordering::Relaxed);
        self.snap_played.store(played, Ordering::Relaxed);
        self.snap_seq.store(seq.wrapping_add(2), Ordering::Release);
    }

    /// Fill `out` (interleaved, `channels` wide, at `rate` Hz) with the next audio.
    /// `latency` is how many device frames lie between this buffer and the speakers.
    ///
    /// Never blocks and never allocates: safe to call from a real-time audio callback.
    pub fn fill(&self, out: &mut [f32], channels: usize, rate: u32, latency: u64) {
        let Ok(mut c) = self.consumer.try_lock() else {
            // A seek flush is resetting state (nanoseconds); silence matches its gain = 0.
            out.fill(0.0);
            return;
        };

        let channels = channels.max(1);
        let rate = rate.max(1);
        let paused = self.paused.load(Ordering::Acquire);
        let volume = f32::from_bits(self.volume_bits.load(Ordering::Relaxed));
        let target = if paused { 0.0 } else { volume };
        let step = RATE as f64 / rate as f64;
        let ramp = 1.0 / (FADE_SECS * rate as f32);

        let total_frames = out.len() / channels;
        let mut r = self.read_idx.load(Ordering::Relaxed);
        let w = self.write_idx.load(Ordering::Acquire);

        // Fast path: paused and already faded to zero.
        if paused && c.gain == 0.0 {
            out[..total_frames * channels].fill(0.0);
        } else if rate == RATE && channels == 2 && !paused && c.gain == target {
            // Steady-state 48 kHz stereo fast path (no gain ramp, no resampling).
            let avail = w.wrapping_sub(r).min(total_frames);
            let scale = c.gain / 32768.0;
            for i in 0..avail {
                let [l, rr] = unpack_frame(self.ring[r & RING_MASK].load(Ordering::Relaxed));
                r = r.wrapping_add(1);
                out[i * 2] = l as f32 * scale;
                out[i * 2 + 1] = rr as f32 * scale;
            }
            c.consumed += avail as u64;
            if avail < total_frames {
                // Underrun: play silence and fade back in when audio returns.
                out[avail * 2..total_frames * 2].fill(0.0);
                c.gain = 0.0;
            }
        } else {
            for frame in out.chunks_exact_mut(channels) {
                if paused && c.gain == 0.0 {
                    frame.fill(0.0);
                    continue;
                }
                c.gain = if c.gain < target {
                    (c.gain + ramp).min(target)
                } else {
                    (c.gain - ramp).max(target)
                };
                let [l, rr] = if rate == RATE {
                    if r != w {
                        let sample = unpack_frame(self.ring[r & RING_MASK].load(Ordering::Relaxed));
                        r = r.wrapping_add(1);
                        c.consumed += 1;
                        [sample[0] as f32 / 32768.0, sample[1] as f32 / 32768.0]
                    } else {
                        // Underrun: play silence and fade back in when audio returns.
                        c.gain = 0.0;
                        [0.0; 2]
                    }
                } else {
                    while c.phase >= 1.0 {
                        let next = if r != w {
                            let sample =
                                unpack_frame(self.ring[r & RING_MASK].load(Ordering::Relaxed));
                            r = r.wrapping_add(1);
                            c.consumed += 1;
                            [sample[0] as f32 / 32768.0, sample[1] as f32 / 32768.0]
                        } else {
                            [0.0; 2]
                        };
                        c.hist = [c.hist[1], c.hist[2], c.hist[3], next];
                        c.phase -= 1.0;
                    }
                    let t = c.phase as f32;
                    c.phase += step;
                    let h = &c.hist;
                    std::array::from_fn(|ch| {
                        let (y0, y1, y2, y3) = (h[0][ch], h[1][ch], h[2][ch], h[3][ch]);
                        let c1 = 0.5 * (y2 - y0);
                        let c2 = y0 - 2.5 * y1 + 2.0 * y2 - 0.5 * y3;
                        let c3 = 0.5 * (y3 - y0) + 1.5 * (y1 - y2);
                        ((c3 * t + c2) * t + c1) * t + y1
                    })
                };
                let (l, rr) = (l * c.gain, rr * c.gain);
                if channels == 1 {
                    frame[0] = (l + rr) * 0.5;
                } else {
                    frame[0] = l;
                    frame[1] = rr;
                    frame[2..].fill(0.0);
                }
            }
        }

        self.read_idx.store(r, Ordering::Release);
        self.gain_nonzero.store(c.gain > 0.0, Ordering::Release);

        c.out_total += total_frames as u64;
        let mark = Mark {
            out_end: c.out_total,
            epoch: c.epoch,
            consumed: c.consumed,
        };
        c.marks.push(mark);
        let heard = c.out_total.saturating_sub(latency);
        c.marks.prune(heard);
        let played = c.marks.played(heard, c.epoch);
        self.publish_snapshot(c.epoch, c.consumed, played);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pcm(frames: usize, value: i16) -> Vec<u8> {
        (0..frames * 2).flat_map(|_| value.to_le_bytes()).collect()
    }

    fn playing() -> Source {
        let s = Source::new();
        s.set_paused(false);
        s
    }

    #[test]
    fn plays_queue_in_order_and_counts_it() {
        let s = playing();
        s.push(&pcm(1000, 16384));
        let mut out = vec![0f32; 2 * 600];
        s.fill(&mut out, 2, RATE, 0);
        assert_eq!(s.report().consumed, 600);
        assert_eq!(s.queued(), 400);
        // Faded in to full level (16384 / 32768) by the end of the buffer.
        assert!((out[2 * 599] - 0.5).abs() < 1e-4);
        assert!(out[0] < 0.01, "starts from a fade, not a click");
        // Steady-state fast path on the next fill preserves exact sample values.
        let mut out2 = vec![0f32; 2 * 400];
        s.fill(&mut out2, 2, RATE, 0);
        assert_eq!(s.report().consumed, 1000);
        assert!((out2[0] - 0.5).abs() < 1e-4);
        assert!((out2[2 * 399 + 1] - 0.5).abs() < 1e-4);
    }

    #[test]
    fn pack_preserves_signed_stereo_extremes() {
        for frame in [
            [i16::MIN, i16::MAX],
            [i16::MAX, i16::MIN],
            [-1, 0],
            [0, -1],
            [-12345, 23456],
        ] {
            assert_eq!(unpack_frame(pack_frame(frame)), frame);
        }
    }

    #[test]
    fn underrun_is_silence_and_is_not_counted() {
        let s = playing();
        s.push(&pcm(100, 16384));
        let mut out = vec![1f32; 2 * 500];
        s.fill(&mut out, 2, RATE, 0);
        assert_eq!(s.report().consumed, 100);
        assert_eq!(out[2 * 499], 0.0);
    }

    #[test]
    fn pause_fades_out_then_stops_consuming() {
        let s = playing();
        s.push(&pcm(48_000, 16384));
        let mut out = vec![0f32; 2 * 1000];
        s.fill(&mut out, 2, RATE, 0);
        s.set_paused(true);
        assert!(s.wants_output(), "still fading");
        s.fill(&mut out, 2, RATE, 0);
        let after_fade = s.report().consumed;
        assert!(
            after_fade > 1000 && after_fade < 1000 + 400,
            "consumed {after_fade}"
        );
        assert!(!s.wants_output());
        s.fill(&mut out, 2, RATE, 0);
        assert_eq!(s.report().consumed, after_fade);
        assert!(out.iter().all(|&x| x == 0.0));
    }

    #[test]
    fn played_trails_consumed_by_the_device_latency() {
        let s = playing();
        s.push(&pcm(48_000, 1000));
        let mut out = vec![0f32; 2 * 480];
        // 960 frames of latency = two buffers.
        s.fill(&mut out, 2, RATE, 960);
        s.fill(&mut out, 2, RATE, 960);
        assert_eq!(
            s.report(),
            Report {
                epoch: 0,
                consumed: 960,
                played: 0,
                volume: 100
            }
        );
        s.fill(&mut out, 2, RATE, 960);
        assert_eq!(s.report().played, 480);
        s.fill(&mut out, 2, RATE, 960);
        assert_eq!(s.report().played, 960);
    }

    #[test]
    fn played_catches_up_once_the_queue_drains() {
        let s = playing();
        s.push(&pcm(480, 1000));
        let mut out = vec![0f32; 2 * 480];
        s.fill(&mut out, 2, RATE, 960);
        assert_eq!(s.report().played, 0);
        s.fill(&mut out, 2, RATE, 960);
        s.fill(&mut out, 2, RATE, 960);
        assert_eq!(
            s.report(),
            Report {
                epoch: 0,
                consumed: 480,
                played: 480,
                volume: 100
            }
        );
    }

    #[test]
    fn flush_starts_a_new_epoch_from_zero() {
        let s = playing();
        s.push(&pcm(2000, 1000));
        let mut out = vec![0f32; 2 * 480];
        s.fill(&mut out, 2, RATE, 480);
        s.fill(&mut out, 2, RATE, 480);
        assert_eq!(s.report().played, 480);
        s.flush(5);
        assert_eq!(s.queued(), 0);
        assert_eq!(
            s.report(),
            Report {
                epoch: 5,
                consumed: 0,
                played: 0,
                volume: 100
            }
        );
        s.push(&pcm(2000, 1000));
        s.fill(&mut out, 2, RATE, 480);
        // Audio from the old epoch is still in the device buffer.
        assert_eq!(
            s.report(),
            Report {
                epoch: 5,
                consumed: 480,
                played: 0,
                volume: 100
            }
        );
        s.fill(&mut out, 2, RATE, 480);
        assert_eq!(s.report().played, 480);
    }

    #[test]
    fn resamples_to_other_device_rates() {
        let s = playing();
        // One second of a 1 kHz sine at half scale.
        let sine: Vec<u8> = (0..48_000)
            .flat_map(|i| {
                let v =
                    ((i as f32 * 1000.0 * std::f32::consts::TAU / 48_000.0).sin() * 16384.0) as i16;
                [v.to_le_bytes(), v.to_le_bytes()].concat()
            })
            .collect();
        s.push(&sine);
        let mut out = vec![0f32; 2 * 22_050];
        s.fill(&mut out, 2, 44_100, 0);
        // Half a second of output uses half a second of input.
        let consumed = s.report().consumed as i64;
        assert!((consumed - 24_000).abs() <= 4, "consumed {consumed}");
        // Level is preserved and the tone is still 1 kHz: count zero crossings.
        let tail = &out[2 * 2000..];
        let peak = tail.iter().fold(0f32, |m, x| m.max(x.abs()));
        assert!((peak - 0.5).abs() < 0.01, "peak {peak}");
        let left: Vec<f32> = tail.as_chunks::<2>().0.iter().map(|f| f[0]).collect();
        let crossings = left
            .windows(2)
            .filter(|w| w[0] < 0.0 && w[1] >= 0.0)
            .count();
        let expected = left.len() as f32 / 44_100.0 * 1000.0;
        assert!(
            (crossings as f32 - expected).abs() <= 1.0,
            "{crossings} vs {expected}"
        );
    }

    #[test]
    fn volume_is_a_percentage_heard_on_a_square_law() {
        let s = playing();
        s.push(&pcm(48_000, 16384));
        s.set_volume(50);
        assert_eq!(s.report().volume, 50);
        let mut out = vec![0f32; 2 * 1000];
        s.fill(&mut out, 2, RATE, 0);
        assert!((out[2 * 999] - 0.5 * 0.25).abs() < 1e-4, "{}", out[2 * 999]);
        s.set_volume(250);
        assert_eq!(s.report().volume, 100);
    }

    #[test]
    fn downmixes_and_upmixes_channels() {
        let s = playing();
        s.push(&pcm(2000, 16384));
        let mut mono = vec![0f32; 1000];
        s.fill(&mut mono, 1, RATE, 0);
        assert!((mono[999] - 0.5).abs() < 1e-4);
        let mut surround = vec![9f32; 6 * 100];
        s.fill(&mut surround, 6, RATE, 0);
        assert!((surround[6 * 99] - 0.5).abs() < 1e-4);
        assert_eq!(surround[6 * 99 + 2..], [0.0; 4]);
    }

    #[test]
    fn concurrent_push_fill_flush_and_report_stay_consistent() {
        use std::sync::Arc;
        use std::thread;

        let s = Arc::new(playing());
        let done = Arc::new(AtomicBool::new(false));

        // Producer thread pushing chunks and periodically flushing.
        let s_prod = s.clone();
        let done_prod = done.clone();
        let prod = thread::spawn(move || {
            let chunk = pcm(960, 12000);
            for i in 0u32..500 {
                if i % 50 == 25 {
                    s_prod.flush(i);
                }
                while s_prod.queued() > MAX_QUEUE {
                    thread::yield_now();
                }
                s_prod.push(&chunk);
            }
            done_prod.store(true, Ordering::Release);
        });

        // Reader thread polling snapshots rapidly (verifies played <= consumed always).
        let s_rep = s.clone();
        let done_rep = done.clone();
        let rep = thread::spawn(move || {
            while !done_rep.load(Ordering::Acquire) {
                let r = s_rep.report();
                assert!(
                    r.played <= r.consumed,
                    "torn report: played {} > consumed {} (epoch {})",
                    r.played,
                    r.consumed,
                    r.epoch
                );
            }
        });

        // Consumer thread pulling buffers.
        let mut out = vec![0f32; 2 * 480];
        while !done.load(Ordering::Acquire) {
            s.fill(&mut out, 2, RATE, 480);
        }

        prod.join().unwrap();
        rep.join().unwrap();
    }
}
