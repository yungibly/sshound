//! Turning a file into something to play and something to draw.
//!
//! Decodes common formats (WAV, FLAC, MP3, OGG/Vorbis, AAC/MP4, ALAC, AIFF)
//! in-process with Symphonia and a high-quality FFT resampler, Ogg Opus with a
//! decoder of its own (see `opusfile`), and falls back to streaming `ffmpeg`
//! for anything else.
//!
//! Audio is stored in fixed-size 1-second blocks inside `Track` and made
//! available progressively: playback starts as soon as the first quarter-second
//! is decoded, while the rest of the file and its waveform fill in behind it.

use std::f64::consts::{PI, TAU};
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, Read};
use std::ops::Range;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock, mpsc};
use std::thread;

use anyhow::{Result, bail};
use rustfft::num_complex::Complex;
use rustfft::{Fft, FftPlanner};
use symphonia::core::audio::conv::{ConvertibleSample, FromSample, IntoSample};
use symphonia::core::audio::sample::Sample;
use symphonia::core::audio::{Audio, AudioBuffer, GenericAudioBufferRef};
use symphonia::core::codecs::audio::well_known::{CODEC_ID_OPUS, CODEC_ID_PCM_S16LE};
use symphonia::core::codecs::audio::{AudioCodecParameters, AudioDecoder, AudioDecoderOptions};
use symphonia::core::errors::Error as SymphError;
use symphonia::core::formats::probe::Hint;
use symphonia::core::formats::{FormatOptions, FormatReader, TrackType};
use symphonia::core::io::MediaSourceStream;
use symphonia::core::meta::MetadataOptions;

use crate::opusfile;
use crate::proto::{FRAME, RATE};

/// Frames per PCM storage block (1 second at 48 kHz = 192 KB).
/// Storing fixed-size blocks avoids `Vec` doubling spikes on long files.
const BLOCK_FRAMES: usize = RATE as usize;
const BLOCK_BYTES: usize = BLOCK_FRAMES * FRAME;

/// How much audio to decode before signalling the player to start playing (250 ms).
const READY_FRAMES: u64 = RATE as u64 / 4;

/// Maximum slices retained in an `Envelope` before adjacent buckets coalesce.
const ENVELOPE_SLICES: usize = 4096;

/// Handle to an in-flight decode. Dropping it before a `Track` is claimed
/// cancels background decoding and kills any `ffmpeg` child process.
pub struct DecodeJob {
    rx: mpsc::Receiver<Result<Arc<Track>>>,
    cancel: Arc<AtomicBool>,
    claimed: bool,
}

impl DecodeJob {
    /// Non-blocking poll for the initial ready `Track` (or decode error).
    /// Once `Ok(Ok(track))` is returned, ownership of cancellation transfers
    /// to the caller (`track.cancel()`).
    pub fn try_recv(&mut self) -> Result<Result<Arc<Track>>, mpsc::TryRecvError> {
        let res = self.rx.try_recv()?;
        if res.is_ok() {
            self.claimed = true;
        }
        Ok(res)
    }

    /// Like `try_recv`, but waits up to `timeout` for the decode to get there.
    pub fn recv_timeout(
        &mut self,
        timeout: std::time::Duration,
    ) -> Result<Result<Arc<Track>>, mpsc::RecvTimeoutError> {
        let res = self.rx.recv_timeout(timeout)?;
        if res.is_ok() {
            self.claimed = true;
        }
        Ok(res)
    }

    pub fn cancel(&self) {
        self.cancel.store(true, Ordering::Release);
    }
}

impl Drop for DecodeJob {
    fn drop(&mut self) {
        if !self.claimed {
            self.cancel();
        }
    }
}

/// Start decoding `path` in the background. Sends `Ok(track)` as soon as enough
/// audio is ready to begin playback (or EOF for short files), then continues
/// filling `track` until completion or cancellation.
pub fn start(path: &Path) -> DecodeJob {
    let path = path.to_path_buf();
    let cancel = Arc::new(AtomicBool::new(false));
    let cancel_worker = cancel.clone();
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || decode_worker(&path, cancel_worker, tx));
    DecodeJob {
        rx,
        cancel,
        claimed: false,
    }
}

/// Shared, progressively populated 48 kHz stereo s16le track and its waveform envelope.
pub struct Track {
    inner: RwLock<TrackInner>,
    /// Bumped on every append or completion so the UI knows when to refresh bars.
    version: std::sync::atomic::AtomicU64,
    /// Keeps the decode alive only while the `Track` (or its `DecodeJob`) exists.
    cancel: Arc<AtomicBool>,
}

struct TrackInner {
    blocks: Vec<Vec<u8>>,
    decoded_frames: u64,
    /// Expected total frames from container metadata, if known before EOF.
    estimated_frames: Option<u64>,
    complete: bool,
    envelope: StreamingEnvelope,
}

impl Track {
    fn new(estimated_frames: Option<u64>, cancel: Arc<AtomicBool>) -> Arc<Track> {
        Arc::new(Track {
            inner: RwLock::new(TrackInner {
                blocks: Vec::new(),
                decoded_frames: 0,
                estimated_frames,
                complete: false,
                envelope: StreamingEnvelope::new(estimated_frames),
            }),
            version: std::sync::atomic::AtomicU64::new(0),
            cancel,
        })
    }

    /// Construct a completed track from an existing 48 kHz stereo s16le buffer.
    #[cfg(test)]
    pub fn from_pcm(pcm: Vec<u8>) -> Arc<Track> {
        let frames = (pcm.len() / FRAME) as u64;
        let track = Track::new(Some(frames), Arc::new(AtomicBool::new(false)));
        track.push_pcm(&pcm[..frames as usize * FRAME]);
        track.finish();
        track
    }

    /// Append a slice of whole 48 kHz stereo s16le frames.
    fn push_pcm(&self, pcm: &[u8]) {
        let pcm = &pcm[..pcm.len() / FRAME * FRAME];
        if pcm.is_empty() {
            return;
        }
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let mut rest = pcm;
        while !rest.is_empty() {
            let need_new = inner.blocks.last().is_none_or(|b| b.len() >= BLOCK_BYTES);
            if need_new {
                inner.blocks.push(Vec::with_capacity(BLOCK_BYTES));
            }
            let block = inner.blocks.last_mut().unwrap();
            let take = (BLOCK_BYTES - block.len()).min(rest.len());
            block.extend_from_slice(&rest[..take]);
            rest = &rest[take..];
        }
        let frames = (pcm.len() / FRAME) as u64;
        inner.decoded_frames += frames;
        inner.envelope.push(pcm);
        drop(inner);
        self.version.fetch_add(1, Ordering::Release);
    }

    fn finish(&self) {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        inner.complete = true;
        inner.estimated_frames = Some(inner.decoded_frames);
        inner.envelope.finish();
        drop(inner);
        self.version.fetch_add(1, Ordering::Release);
    }

    /// Cancel any still-running background decode for this track.
    pub fn cancel(&self) {
        self.cancel.store(true, Ordering::Release);
    }

    /// Total frames (exact once complete, container estimate while still decoding).
    pub fn frames(&self) -> u64 {
        let inner = self.inner.read().unwrap_or_else(|e| e.into_inner());
        if inner.complete {
            inner.decoded_frames
        } else {
            inner
                .decoded_frames
                .max(inner.estimated_frames.unwrap_or(0))
        }
    }

    /// Frames decoded and immediately readable.
    pub fn decoded_frames(&self) -> u64 {
        self.inner
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .decoded_frames
    }

    pub fn is_complete(&self) -> bool {
        self.inner
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .complete
    }

    pub fn version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    /// Append up to `max_frames` frames starting at `start_frame` into `dst`.
    /// Returns the number of frames copied (0 if `start_frame` is not decoded yet).
    pub fn copy_frames(&self, start_frame: u64, max_frames: usize, dst: &mut Vec<u8>) -> usize {
        let inner = self.inner.read().unwrap_or_else(|e| e.into_inner());
        let avail = inner.decoded_frames.saturating_sub(start_frame) as usize;
        let to_copy = avail.min(max_frames);
        if to_copy == 0 {
            return 0;
        }
        dst.reserve(to_copy * FRAME);
        let mut copied = 0usize;
        while copied < to_copy {
            let abs = start_frame as usize + copied;
            let block_idx = abs / BLOCK_FRAMES;
            let offset_frames = abs % BLOCK_FRAMES;
            let block = &inner.blocks[block_idx];
            let block_frames = block.len() / FRAME;
            let n = (to_copy - copied).min(block_frames - offset_frames);
            let from = offset_frames * FRAME;
            let to = (offset_frames + n) * FRAME;
            dst.extend_from_slice(&block[from..to]);
            copied += n;
        }
        copied
    }

    /// `n` waveform bar heights in 0..=1. While decoding with a known duration,
    /// undecoded tail bars stay at 0 and fill in progressively left-to-right.
    pub fn bars(&self, n: usize) -> Vec<f32> {
        let inner = self.inner.read().unwrap_or_else(|e| e.into_inner());
        let total = if inner.complete {
            inner.decoded_frames
        } else {
            inner
                .decoded_frames
                .max(inner.estimated_frames.unwrap_or(0))
        };
        inner.envelope.bars(n, total)
    }
}

/// Manages one-shot delivery of the `Track` to the UI once `READY_FRAMES` are available.
struct Emitter {
    track: Arc<Track>,
    tx: Option<mpsc::Sender<Result<Arc<Track>>>>,
}

impl Emitter {
    fn new(track: Arc<Track>, tx: mpsc::Sender<Result<Arc<Track>>>) -> Self {
        Emitter {
            track,
            tx: Some(tx),
        }
    }

    fn push(&mut self, pcm: &[u8]) {
        self.track.push_pcm(pcm);
        if self.tx.is_some()
            && self.track.decoded_frames() >= READY_FRAMES
            && let Some(tx) = self.tx.take()
        {
            let _ = tx.send(Ok(self.track.clone()));
        }
    }

    fn finish(mut self) -> Result<(), mpsc::Sender<Result<Arc<Track>>>> {
        self.track.finish();
        if self.track.decoded_frames() == 0 {
            return Err(self.tx.take().expect("emitter still holds sender"));
        }
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Ok(self.track.clone()));
        }
        Ok(())
    }

    fn has_sent(&self) -> bool {
        self.tx.is_none()
    }

    fn into_sender(self) -> Option<mpsc::Sender<Result<Arc<Track>>>> {
        self.tx
    }
}

fn decode_worker(path: &Path, cancel: Arc<AtomicBool>, tx: mpsc::Sender<Result<Arc<Track>>>) {
    // Try fast in-process Symphonia decoding first; if the format/codec isn't
    // handled (or fails before producing audio), fall back to streaming ffmpeg.
    let tx = match try_symphonia(path, &cancel, tx) {
        Ok(()) => return,
        Err(Some(tx)) => tx,
        Err(None) => return, // already started streaming or cancelled
    };
    if cancel.load(Ordering::Acquire) {
        return;
    }
    decode_ffmpeg(path, cancel, tx);
}

/// Attempt in-process decoding with Symphonia (plus `Resampler` if not at 48 kHz).
/// Returns `Ok(())` on success (or cancellation after starting), `Err(Some(tx))`
/// to hand `tx` over to the `ffmpeg` fallback, or `Err(None)` if already emitted.
fn try_symphonia(
    path: &Path,
    cancel: &Arc<AtomicBool>,
    tx: mpsc::Sender<Result<Arc<Track>>>,
) -> Result<(), Option<mpsc::Sender<Result<Arc<Track>>>>> {
    let Ok(file) = File::open(path) else {
        return Err(Some(tx));
    };
    let mss = MediaSourceStream::new(Box::new(file), Default::default());
    let mut hint = Hint::new();
    if let Some(ext) = path.extension().and_then(|e| e.to_str()) {
        hint.with_extension(ext);
    }
    let Ok(mut format) = symphonia::default::get_probe().probe(
        &hint,
        mss,
        FormatOptions::default(),
        MetadataOptions::default(),
    ) else {
        return Err(Some(tx));
    };

    let Some(track_info) = format.default_track(TrackType::Audio).or_else(|| {
        format
            .tracks()
            .iter()
            .find(|t| t.codec_params.as_ref().is_some_and(|p| p.is_audio()))
    }) else {
        return Err(Some(tx));
    };
    let track_id = track_info.id;
    let Some(audio_params) = track_info
        .codec_params
        .as_ref()
        .and_then(|p| p.audio())
        .cloned()
    else {
        return Err(Some(tx));
    };
    if audio_params.codec == CODEC_ID_OPUS {
        let Some(stream) = opusfile::Stream::open(&*format) else {
            return Err(Some(tx));
        };
        let track = Track::new(stream.frames, cancel.clone());
        let mut emitter = Emitter::new(track, tx);
        let result = opusfile::decode(&mut *format, stream, cancel, |pcm| emitter.push(pcm));
        return conclude(result, emitter, cancel);
    }
    let Some(src_rate) = audio_params.sample_rate.filter(|&r| r > 0) else {
        return Err(Some(tx));
    };
    let num_channels = audio_params.channels.as_ref().map(|c| c.count());
    // Let ffmpeg apply standard surround downmix coefficients for >2 channels.
    if num_channels.is_some_and(|c| c == 0 || c > 2) {
        return Err(Some(tx));
    }
    let Ok(mut decoder) = symphonia::default::get_codecs()
        .make_audio_decoder(&audio_params, &AudioDecoderOptions::default())
    else {
        return Err(Some(tx));
    };

    let estimated = track_info.num_frames.map(|n| frames_at_48k(n, src_rate));

    let track = Track::new(estimated, cancel.clone());
    let mut emitter = Emitter::new(track, tx);

    let result = if src_rate == RATE {
        decode_symphonia_direct(&mut *format, track_id, &mut *decoder, cancel, &mut emitter)
    } else {
        decode_symphonia_resampled(
            &mut *format,
            track_id,
            &mut *decoder,
            src_rate,
            cancel,
            &mut emitter,
        )
    };
    conclude(result, emitter, cancel)
}

/// Settle what became of an in-process decode, handing `tx` back if there is
/// still a chance for `ffmpeg` (see `try_symphonia`).
fn conclude(
    result: Result<()>,
    emitter: Emitter,
    cancel: &AtomicBool,
) -> Result<(), Option<mpsc::Sender<Result<Arc<Track>>>>> {
    if cancel.load(Ordering::Acquire) {
        return Ok(());
    }
    match result {
        Ok(()) => match emitter.finish() {
            Ok(()) => Ok(()),
            Err(tx) => Err(Some(tx)),
        },
        Err(_) => {
            if emitter.has_sent() {
                emitter.track.finish();
                Err(None)
            } else {
                Err(emitter.into_sender())
            }
        }
    }
}

/// One packet's audio, before conversion to stereo frames.
enum Samples<'a> {
    /// 16-bit little-endian PCM exactly as it sits in the file.
    S16le { data: &'a [u8], mono: bool },
    /// Decoder output, one plane per channel, in the codec's own sample format.
    Planar(GenericAudioBufferRef<'a>),
}

impl Samples<'_> {
    /// Append every frame to `out` as `frame(left, right)`. Mono plays on both sides.
    /// Spelling out the sample formats here lets each conversion loop vectorise,
    /// which Symphonia's own any-channel-count copies do not.
    fn append_to<T: ConvertibleSample, F>(&self, out: &mut Vec<F>, frame: impl Fn(T, T) -> F) {
        match self {
            Samples::S16le { data, mono: true } => {
                out.extend(data.as_chunks().0.iter().map(|&s| {
                    let s: T = i16::from_le_bytes(s).into_sample();
                    frame(s, s)
                }))
            }
            Samples::S16le { data, mono: false } => {
                out.extend(data.as_chunks().0.iter().map(|&[l0, l1, r0, r1]| {
                    let (l, r) = (i16::from_le_bytes([l0, l1]), i16::from_le_bytes([r0, r1]));
                    frame(l.into_sample(), r.into_sample())
                }))
            }
            Samples::Planar(buf) => match buf {
                GenericAudioBufferRef::U8(buf) => append_planes(buf, out, frame),
                GenericAudioBufferRef::U16(buf) => append_planes(buf, out, frame),
                GenericAudioBufferRef::U24(buf) => append_planes(buf, out, frame),
                GenericAudioBufferRef::U32(buf) => append_planes(buf, out, frame),
                GenericAudioBufferRef::S8(buf) => append_planes(buf, out, frame),
                GenericAudioBufferRef::S16(buf) => append_planes(buf, out, frame),
                GenericAudioBufferRef::S24(buf) => append_planes(buf, out, frame),
                GenericAudioBufferRef::S32(buf) => append_planes(buf, out, frame),
                GenericAudioBufferRef::F32(buf) => append_planes(buf, out, frame),
                GenericAudioBufferRef::F64(buf) => append_planes(buf, out, frame),
            },
        }
    }
}

fn append_planes<S: Sample, T: FromSample<S>, F>(
    buf: &AudioBuffer<S>,
    out: &mut Vec<F>,
    frame: impl Fn(T, T) -> F,
) {
    let Some(left) = buf.plane(0) else { return };
    let right = buf.plane(1).unwrap_or(left);
    out.extend(
        left.iter()
            .zip(right)
            .map(|(&l, &r)| frame(l.into_sample(), r.into_sample())),
    );
}

fn s16le_frame(l: i16, r: i16) -> [u8; FRAME] {
    let ([l0, l1], [r0, r1]) = (l.to_le_bytes(), r.to_le_bytes());
    [l0, l1, r0, r1]
}

/// Whether packets of this codec hold plain s16le samples, ready to use undecoded.
fn is_s16le(params: &AudioCodecParameters) -> bool {
    let width = params.bits_per_sample.unwrap_or(16);
    // Narrower samples in 16-bit words (e.g. 12-bit WAV) still need the decoder to scale them.
    params.codec == CODEC_ID_PCM_S16LE && params.bits_per_coded_sample.unwrap_or(width) == width
}

/// Hand every packet of `track_id` to `sink`, until the end of the file or cancellation.
fn decode_packets(
    format: &mut dyn FormatReader,
    track_id: u32,
    decoder: &mut dyn AudioDecoder,
    cancel: &AtomicBool,
    mut sink: impl FnMut(Samples) -> Result<()>,
) -> Result<()> {
    let params = decoder.codec_params();
    let raw = is_s16le(params);
    let mono = params.channels.as_ref().is_some_and(|c| c.count() == 1);
    while !cancel.load(Ordering::Acquire) {
        let packet = match format.next_packet() {
            Ok(Some(packet)) => packet,
            Ok(None) => break,
            Err(SymphError::ResetRequired) => {
                decoder.reset();
                continue;
            }
            Err(SymphError::IoError(e)) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e.into()),
        };
        if packet.track_id != track_id {
            continue;
        }
        if raw {
            sink(Samples::S16le {
                data: &packet.data,
                mono,
            })?;
            continue;
        }
        let buf = match decoder.decode(&packet) {
            Ok(buf) => buf,
            Err(SymphError::DecodeError(_)) => continue,
            Err(e) => return Err(e.into()),
        };
        if buf.num_planes() > 2 && !buf.is_empty() {
            bail!("multi-channel audio handled by ffmpeg");
        }
        sink(Samples::Planar(buf))?;
    }
    Ok(())
}

fn decode_symphonia_direct(
    format: &mut dyn FormatReader,
    track_id: u32,
    decoder: &mut dyn AudioDecoder,
    cancel: &AtomicBool,
    emitter: &mut Emitter,
) -> Result<()> {
    let mut pcm: Vec<[u8; FRAME]> = Vec::new();
    decode_packets(format, track_id, decoder, cancel, |samples| {
        if let Samples::S16le { data, mono: false } = samples {
            emitter.push(data); // Already the format `Track` stores.
        } else {
            pcm.clear();
            samples.append_to(&mut pcm, s16le_frame);
            emitter.push(pcm.as_flattened());
        }
        Ok(())
    })
}

fn decode_symphonia_resampled(
    format: &mut dyn FormatReader,
    track_id: u32,
    decoder: &mut dyn AudioDecoder,
    src_rate: u32,
    cancel: &AtomicBool,
    emitter: &mut Emitter,
) -> Result<()> {
    let mut resampler = Resampler::new(src_rate)?;
    let mut pcm: Vec<[u8; FRAME]> = Vec::new();
    let mut total_in = 0u64;
    let mut total_out = 0u64;

    decode_packets(format, track_id, decoder, cancel, |samples| {
        let waiting = resampler.pending.len();
        samples.append_to(&mut resampler.pending, Complex::new);
        total_in += (resampler.pending.len() - waiting) as u64;
        pcm.clear();
        resampler.run(&mut pcm);
        total_out += pcm.len() as u64;
        emitter.push(pcm.as_flattened());
        Ok(())
    })?;

    // Flush the leftover input with silence, stopping at the exact length of the source.
    let expected_out = frames_at_48k(total_in, src_rate);
    while total_out < expected_out && !cancel.load(Ordering::Acquire) {
        let window = resampler.spectrum.len();
        resampler.pending.resize(window, Complex::ZERO);
        pcm.clear();
        resampler.run(&mut pcm);
        pcm.truncate((expected_out - total_out) as usize);
        total_out += pcm.len() as u64;
        emitter.push(pcm.as_flattened());
    }
    Ok(())
}

/// Streaming conversion to 48 kHz by overlap-save: transform a window of input, keep
/// what lies below the lower of the two Nyquist frequencies, transform back at the
/// output length, and keep the part of the result clear of the window's edges.
///
/// Left and right are the real and imaginary parts of one complex signal. The filter
/// is symmetric in time, so its spectrum is real and scales both without mixing them.
struct Resampler {
    forward: Arc<dyn Fft<f32>>,
    inverse: Arc<dyn Fft<f32>>,
    /// Low-pass gain for each bin of `spectrum`, with the transforms' scaling folded in.
    gain: Vec<f32>,
    spectrum: Vec<Complex<f32>>,
    output: Vec<Complex<f32>>,
    scratch: Vec<Complex<f32>>,
    /// Input not consumed yet. A window is read once it is all here.
    pending: Vec<Complex<f32>>,
    /// Input frames between the starts of consecutive windows.
    hop: usize,
    /// The part of `output` to keep.
    keep: Range<usize>,
    /// Output frames still to drop because they precede the start of the file.
    lead: usize,
}

impl Resampler {
    fn new(src_rate: u32) -> Result<Resampler> {
        // `unit_in` input frames last exactly as long as `unit_out` output frames, so
        // windows and hops are whole units and output stays aligned for any length.
        let (mut gcd, mut rest) = (src_rate, RATE);
        while rest != 0 {
            (gcd, rest) = (rest, gcd % rest);
        }
        let (unit_in, unit_out) = ((src_rate / gcd) as usize, (RATE / gcd) as usize);
        let low = unit_in.min(unit_out);
        // At the lower rate: a filter of 256 taps or a little more, in windows four times
        // as long. 44.1 kHz gets 294 taps, and windows of 1176 in and 1280 out.
        let window = 1024usize.div_ceil(low).next_power_of_two().max(2);
        let margin = 256usize.div_ceil(low);
        if unit_in.max(unit_out) > (1 << 20) / window {
            bail!("no practical block size for {src_rate} Hz"); // ffmpeg can have it.
        }
        let (len_in, len_out) = (unit_in * window, unit_out * window);

        // Windowed sinc centred on zero, wrapping around. The cutoff puts the end of the
        // transition band at Nyquist for a squared Blackman-Harris window.
        let taps = margin * unit_in;
        let n = (margin * low) as f64;
        let cutoff = low as f64
            / unit_in as f64
            / (1.0 + 13.745 / n + 121.74 / n.powi(2) + 5964.2 / n.powi(3));
        let mut kernel = vec![Complex::ZERO; len_in];
        for i in 0..taps.div_ceil(2) {
            let phase = TAU * i as f64 / taps as f64;
            let taper = 0.35875
                + 0.48829 * phase.cos()
                + 0.14128 * (2.0 * phase).cos()
                + 0.01168 * (3.0 * phase).cos();
            let x = PI * cutoff * i as f64;
            let sinc = if i == 0 { 1.0 } else { x.sin() / x };
            let tap = Complex::from((taper * taper * sinc) as f32);
            kernel[i] = tap;
            kernel[(len_in - i) % len_in] = tap;
        }

        let mut planner = FftPlanner::new();
        let forward = planner.plan_fft_forward(len_in);
        let inverse = planner.plan_fft_inverse(len_out);
        forward.process(&mut kernel);
        let unity = kernel[0].re * len_in as f32;
        let scratch = forward
            .get_immutable_scratch_len()
            .max(inverse.get_inplace_scratch_len());
        // The first window starts early enough for the file to begin inside `keep`.
        let early = margin.div_ceil(2);
        let edge = margin * unit_out / 2;
        Ok(Resampler {
            forward,
            inverse,
            gain: kernel.iter().map(|bin| bin.re / unity).collect(),
            spectrum: kernel,
            output: vec![Complex::ZERO; len_out],
            scratch: vec![Complex::ZERO; scratch],
            pending: vec![Complex::ZERO; early * unit_in],
            hop: (window - margin) * unit_in,
            keep: edge..edge + (window - margin) * unit_out,
            lead: early * unit_out - edge,
        })
    }

    /// Convert every window `pending` holds in full, appending the result to `pcm`.
    fn run(&mut self, pcm: &mut Vec<[u8; FRAME]>) {
        let (len_in, len_out) = (self.spectrum.len(), self.output.len());
        // Bins on each side of zero; negative frequencies sit at the top end.
        let bins = len_in.min(len_out) / 2;
        let mut start = 0;
        while let Some(input) = self.pending.get(start..start + len_in) {
            self.forward.process_immutable_with_scratch(
                input,
                &mut self.spectrum,
                &mut self.scratch,
            );
            self.output[bins..=len_out - bins].fill(Complex::ZERO);
            for (to, from) in [
                (0..bins, 0..bins),
                (len_out - bins + 1..len_out, len_in - bins + 1..len_in),
            ] {
                let input = self.spectrum[from.clone()].iter().zip(&self.gain[from]);
                for (out, (&bin, &gain)) in self.output[to].iter_mut().zip(input) {
                    *out = bin * gain;
                }
            }
            self.inverse
                .process_with_scratch(&mut self.output, &mut self.scratch);
            let keep = self.keep.start + std::mem::take(&mut self.lead)..self.keep.end;
            pcm.extend(
                self.output[keep]
                    .iter()
                    .map(|out| s16le_frame(to_i16(out.re), to_i16(out.im))),
            );
            start += self.hop;
        }
        self.pending.drain(..start);
    }
}

/// Length of `frames` at `src_rate` once converted to 48 kHz, to the nearest frame.
fn frames_at_48k(frames: u64, src_rate: u32) -> u64 {
    let src_rate = src_rate as u128;
    ((frames as u128 * RATE as u128 + src_rate / 2) / src_rate) as u64
}

/// Round a ±1.0 sample to 16 bits. Adding 1.5 * 2^23 leaves the nearest integer in the
/// low mantissa bits, so loops over this vectorise on any CPU (`f32::round` is a
/// function call on baseline x86-64). NaN becomes silence.
fn to_i16(sample: f32) -> i16 {
    (sample.clamp(-1.0, 1.0) * 32767.0 + 12_582_912.0).to_bits() as i16
}

/// Fallback streaming decode via `ffmpeg`, handling any container/codec Symphonia does not.
fn decode_ffmpeg(path: &Path, cancel: Arc<AtomicBool>, tx: mpsc::Sender<Result<Arc<Track>>>) {
    let mut child = match Command::new("ffmpeg")
        .args(["-v", "error", "-nostdin", "-i"])
        .arg(url(path))
        .args(["-map", "0:a:0", "-f", "s16le", "-ac", "2", "-ar"])
        .arg(RATE.to_string())
        .arg("pipe:1")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
    {
        Ok(child) => child,
        Err(e) => {
            let err: anyhow::Error = match e.kind() {
                io::ErrorKind::NotFound => {
                    anyhow::anyhow!("ffmpeg is not installed on this machine")
                }
                _ => e.into(),
            };
            let _ = tx.send(Err(err.context("cannot run ffmpeg")));
            return;
        }
    };

    let mut stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    let stderr_buf = Arc::new(Mutex::new(Vec::new()));
    let stderr_dst = stderr_buf.clone();
    let stderr_thread = thread::spawn(move || {
        let mut s = stderr;
        let mut buf = Vec::new();
        let _ = s.read_to_end(&mut buf);
        *stderr_dst.lock().unwrap_or_else(|e| e.into_inner()) = buf;
    });

    let track = Track::new(None, cancel.clone());
    let mut emitter = Emitter::new(track, tx);

    let mut read_buf = vec![0u8; 32 * 1024];
    let mut carry = [0u8; FRAME];
    let mut carry_len = 0usize;
    let mut chunk = Vec::with_capacity(32 * 1024 + FRAME);

    loop {
        if cancel.load(Ordering::Acquire) {
            let _ = child.kill();
            let _ = child.wait();
            let _ = stderr_thread.join();
            return;
        }
        match stdout.read(&mut read_buf) {
            Ok(0) => break,
            Ok(n) => {
                chunk.clear();
                if carry_len > 0 {
                    chunk.extend_from_slice(&carry[..carry_len]);
                    carry_len = 0;
                }
                chunk.extend_from_slice(&read_buf[..n]);
                let whole = chunk.len() / FRAME * FRAME;
                let rem = chunk.len() - whole;
                if rem > 0 {
                    carry[..rem].copy_from_slice(&chunk[whole..]);
                    carry_len = rem;
                }
                if whole > 0 {
                    emitter.push(&chunk[..whole]);
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
    }

    let _ = child.wait();
    let _ = stderr_thread.join();

    if cancel.load(Ordering::Acquire) {
        return;
    }

    if let Err(tx) = emitter.finish() {
        let stderr_bytes = stderr_buf.lock().unwrap_or_else(|e| e.into_inner());
        let stderr_text = String::from_utf8_lossy(&stderr_bytes);
        // ffmpeg's last line is the summary; drop the "file:…: " it prefixes.
        let reason = stderr_text
            .lines()
            .rev()
            .find(|l| !l.trim().is_empty())
            .unwrap_or("no audio found");
        let reason = reason.rsplit(": ").next().unwrap_or(reason);
        let _ = tx.send(Err(anyhow::anyhow!("{}", reason.trim())));
    }
}

/// Paths go to ffmpeg as `file:` URLs so names with colons or leading dashes are safe.
fn url(path: &Path) -> OsString {
    let mut url = OsString::from("file:");
    url.push(path);
    url
}

/// Incremental loudness envelope computed with SIMD-friendly integer arithmetic.
/// Buckets coalesce in pairs whenever the bucket count exceeds `2 * ENVELOPE_SLICES`,
/// bounding memory to <= 32 KB for tracks of any length.
struct StreamingEnvelope {
    power: Vec<f32>,
    bucket_frames: usize,
    cur_frames: usize,
    cur_sum_sq: u64,
}

impl StreamingEnvelope {
    fn new(estimated_frames: Option<u64>) -> Self {
        let bucket_frames = estimated_frames
            .map(|f| (f as usize).div_ceil(ENVELOPE_SLICES).max(1))
            .unwrap_or(256);
        StreamingEnvelope {
            power: Vec::with_capacity(ENVELOPE_SLICES),
            bucket_frames,
            cur_frames: 0,
            cur_sum_sq: 0,
        }
    }

    fn push(&mut self, pcm: &[u8]) {
        let mut frames = pcm.as_chunks::<FRAME>().0;
        while !frames.is_empty() {
            let need = self.bucket_frames - self.cur_frames;
            let take = need.min(frames.len());
            self.cur_sum_sq += sum_sq_frames(&frames[..take]);
            self.cur_frames += take;
            frames = &frames[take..];

            if self.cur_frames == self.bucket_frames {
                let mean_sq =
                    self.cur_sum_sq as f64 / ((self.cur_frames * 2) as f64 * (32768.0 * 32768.0));
                self.power.push(mean_sq as f32);
                self.cur_frames = 0;
                self.cur_sum_sq = 0;
                self.maybe_coalesce();
            }
        }
    }

    fn finish(&mut self) {
        if self.cur_frames > 0 {
            let mean_sq =
                self.cur_sum_sq as f64 / ((self.cur_frames * 2) as f64 * (32768.0 * 32768.0));
            self.power.push(mean_sq as f32);
            self.cur_frames = 0;
            self.cur_sum_sq = 0;
        }
    }

    fn maybe_coalesce(&mut self) {
        if self.power.len() < ENVELOPE_SLICES * 2 {
            return;
        }
        let pairs = self.power.len() / 2;
        for i in 0..pairs {
            self.power[i] = 0.5 * (self.power[2 * i] + self.power[2 * i + 1]);
        }
        self.power.truncate(pairs);
        self.bucket_frames *= 2;
    }

    fn bars(&self, n: usize, total_frames: u64) -> Vec<f32> {
        if n == 0 {
            return Vec::new();
        }
        let total_buckets = if total_frames > 0 {
            ((total_frames as usize).div_ceil(self.bucket_frames)).max(self.power.len())
        } else {
            self.power.len()
        };
        if self.power.is_empty() || total_buckets == 0 {
            return vec![0.0; n];
        }
        let mut bars: Vec<f32> = (0..n)
            .map(|i| {
                let lo = (i * total_buckets / n).min(total_buckets - 1);
                let hi = ((i + 1) * total_buckets / n).clamp(lo + 1, total_buckets);
                let avail_hi = hi.min(self.power.len());
                if lo >= avail_hi {
                    return 0.0;
                }
                let mean = self.power[lo..avail_hi].iter().sum::<f32>() / (hi - lo) as f32;
                mean.sqrt()
            })
            .collect();
        let loudest = bars.iter().copied().fold(0.0, f32::max);
        for bar in &mut bars {
            // A gentle curve keeps quiet passages visible next to loud ones.
            *bar = if loudest > 1e-4 {
                (*bar / loudest).powf(0.7)
            } else {
                0.0
            };
        }
        bars
    }
}

/// Sum of squared `i16` samples across stereo `s16le` frames using integer math
/// (no floating-point reductions inside the inner loop). One frame's squares fit
/// a `u32` even at full scale; only the running sum needs 64 bits.
fn sum_sq_frames(frames: &[[u8; FRAME]]) -> u64 {
    let mut sum = 0u64;
    for f in frames {
        let l = i16::from_le_bytes([f[0], f[1]]) as i32;
        let r = i16::from_le_bytes([f[2], f[3]]) as i32;
        sum += ((l * l) as u32 + (r * r) as u32) as u64;
    }
    sum
}

/// Loudness over time at a fixed resolution, from which bars of any count are cut.
#[cfg(test)]
pub struct Envelope {
    inner: StreamingEnvelope,
    frames: u64,
}

#[cfg(test)]
impl Envelope {
    pub fn of(pcm: &[u8]) -> Envelope {
        let frames = (pcm.len() / FRAME) as u64;
        let mut inner = StreamingEnvelope::new(Some(frames));
        inner.push(pcm);
        inner.finish();
        Envelope { inner, frames }
    }

    pub fn bars(&self, n: usize) -> Vec<f32> {
        self.inner.bars(n, self.frames)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    fn pcm(levels: &[i16], frames_each: usize) -> Vec<u8> {
        levels
            .iter()
            .flat_map(|&v| std::iter::repeat_n(v, frames_each * 2))
            .flat_map(i16::to_le_bytes)
            .collect()
    }

    #[test]
    fn bars_follow_loudness() {
        let env = Envelope::of(&pcm(&[0, 8000, 16000, 0], 10_000));
        let bars = env.bars(4);
        assert_eq!(bars[0], 0.0);
        assert!(bars[1] > 0.3 && bars[1] < bars[2]);
        assert_eq!(bars[2], 1.0);
        assert_eq!(bars[3], 0.0);
    }

    #[test]
    fn any_bar_count_works_even_for_tiny_files() {
        let env = Envelope::of(&pcm(&[1000], 3));
        for n in [1, 2, 3, 50, 500] {
            let bars = env.bars(n);
            assert_eq!(bars.len(), n);
            assert!(bars.iter().all(|&b| (b - 1.0).abs() < 1e-6), "{bars:?}");
        }
        assert_eq!(Envelope::of(&[]).bars(10), vec![0.0; 10]);
        assert_eq!(Envelope::of(&pcm(&[0], 100)).bars(3), vec![0.0; 3]);
    }

    #[test]
    fn symphonia_decodes_and_resamples_44100_wav_cleanly() {
        // Generate a 1-second 44.1 kHz stereo 1 kHz sine WAV file.
        let dir = std::env::temp_dir().join(format!("sshound-decode-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let wav = dir.join("tone441.wav");
        let rate = 44_100u32;
        let frames = rate as usize;
        let data_bytes = (frames * 4) as u32;
        let mut file = Vec::with_capacity(44 + data_bytes as usize);
        file.extend_from_slice(b"RIFF");
        file.extend_from_slice(&(36 + data_bytes).to_le_bytes());
        file.extend_from_slice(b"WAVEfmt ");
        file.extend_from_slice(&16u32.to_le_bytes());
        file.extend_from_slice(&1u16.to_le_bytes()); // PCM
        file.extend_from_slice(&2u16.to_le_bytes()); // stereo
        file.extend_from_slice(&rate.to_le_bytes());
        file.extend_from_slice(&(rate * 4).to_le_bytes());
        file.extend_from_slice(&4u16.to_le_bytes());
        file.extend_from_slice(&16u16.to_le_bytes());
        file.extend_from_slice(b"data");
        file.extend_from_slice(&data_bytes.to_le_bytes());
        for i in 0..frames {
            let v =
                ((i as f32 * 1000.0 * std::f32::consts::TAU / rate as f32).sin() * 16384.0) as i16;
            file.extend_from_slice(&v.to_le_bytes());
            file.extend_from_slice(&(-v).to_le_bytes());
        }
        std::fs::write(&wav, &file).unwrap();

        let mut job = start(&wav);
        let track = job.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !track.is_complete() {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(5));
        }

        // Exact 48 kHz length after resampling 1.0 s of 44.1 kHz audio.
        assert_eq!(track.frames(), RATE as u64);

        // Verify pitch (1 kHz) and stereo channel polarity (L == -R) after resampling.
        let mut out = Vec::new();
        assert_eq!(track.copy_frames(4800, 38400, &mut out), 38400);
        let samples: Vec<[i16; 2]> = out
            .as_chunks::<4>()
            .0
            .iter()
            .map(|f| {
                [
                    i16::from_le_bytes([f[0], f[1]]),
                    i16::from_le_bytes([f[2], f[3]]),
                ]
            })
            .collect();
        let peak = samples.iter().map(|f| f[0].abs()).max().unwrap();
        assert!((peak - 16384).abs() < 300, "peak {peak}");
        let max_stereo_err = samples
            .iter()
            .map(|f| (f[0] as i32 + f[1] as i32).abs())
            .max()
            .unwrap();
        assert!(max_stereo_err <= 2, "stereo polarity err {max_stereo_err}");

        let crossings = samples
            .windows(2)
            .filter(|w| w[0][0] < 0 && w[1][0] >= 0)
            .count();
        let expected = 38400.0 / RATE as f32 * 1000.0;
        assert!(
            (crossings as f32 - expected).abs() <= 2.0,
            "{crossings} vs {expected}"
        );

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn symphonia_decodes_48khz_mono_wav_directly_to_stereo() {
        let dir = std::env::temp_dir().join(format!("sshound-decode-mono-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let wav = dir.join("mono48.wav");
        let frames = 4800usize;
        let data_bytes = (frames * 2) as u32;
        let mut file = Vec::with_capacity(44 + data_bytes as usize);
        file.extend_from_slice(b"RIFF");
        file.extend_from_slice(&(36 + data_bytes).to_le_bytes());
        file.extend_from_slice(b"WAVEfmt ");
        file.extend_from_slice(&16u32.to_le_bytes());
        file.extend_from_slice(&1u16.to_le_bytes()); // PCM
        file.extend_from_slice(&1u16.to_le_bytes()); // mono
        file.extend_from_slice(&RATE.to_le_bytes());
        file.extend_from_slice(&(RATE * 2).to_le_bytes());
        file.extend_from_slice(&2u16.to_le_bytes());
        file.extend_from_slice(&16u16.to_le_bytes());
        file.extend_from_slice(b"data");
        file.extend_from_slice(&data_bytes.to_le_bytes());
        for i in 0..frames {
            file.extend_from_slice(&((i as i16).wrapping_mul(7)).to_le_bytes());
        }
        std::fs::write(&wav, &file).unwrap();

        let mut job = start(&wav);
        let track = job.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !track.is_complete() {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(track.frames(), frames as u64);
        let mut out = Vec::new();
        assert_eq!(track.copy_frames(0, frames, &mut out), frames);
        for (i, chunk) in out.as_chunks::<4>().0.iter().enumerate() {
            let expected = (i as i16).wrapping_mul(7);
            assert_eq!(i16::from_le_bytes([chunk[0], chunk[1]]), expected);
            assert_eq!(i16::from_le_bytes([chunk[2], chunk[3]]), expected);
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn non_audio_falls_back_to_ffmpeg_and_errors_cleanly() {
        let dir = std::env::temp_dir().join(format!("sshound-decode-bad-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let bad = dir.join("notes.txt");
        std::fs::write(&bad, "not audio\n").unwrap();
        let mut job = start(&bad);
        let res = job.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(res.is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn copy_frames_spans_multiple_blocks_accurately() {
        // 2.5 seconds spans 3 internal 1-second blocks.
        let frames = BLOCK_FRAMES * 2 + 1234;
        let data: Vec<u8> = (0..frames)
            .flat_map(|i| {
                let l = (i & 0x7fff) as i16;
                let r = -(l);
                [l.to_le_bytes(), r.to_le_bytes()].concat()
            })
            .collect();
        let track = Track::from_pcm(data.clone());
        assert_eq!(track.frames(), frames as u64);

        // Read across the block 0 -> block 1 -> block 2 boundaries.
        let start = (BLOCK_FRAMES - 100) as u64;
        let len = BLOCK_FRAMES + 200;
        let mut out = Vec::new();
        assert_eq!(track.copy_frames(start, len, &mut out), len);
        assert_eq!(
            out,
            data[start as usize * FRAME..(start as usize + len) * FRAME]
        );
    }

    /// `format` is 1 for integer PCM, 3 for float.
    fn wav_header(format: u16, bits: u16, ch: u16, rate: u32, data_len: u32) -> Vec<u8> {
        let align = ch * bits / 8;
        let mut head = Vec::with_capacity(44);
        head.extend_from_slice(b"RIFF");
        head.extend_from_slice(&(36 + data_len).to_le_bytes());
        head.extend_from_slice(b"WAVEfmt ");
        head.extend_from_slice(&16u32.to_le_bytes());
        head.extend_from_slice(&format.to_le_bytes());
        head.extend_from_slice(&ch.to_le_bytes());
        head.extend_from_slice(&rate.to_le_bytes());
        head.extend_from_slice(&(rate * align as u32).to_le_bytes());
        head.extend_from_slice(&align.to_le_bytes());
        head.extend_from_slice(&bits.to_le_bytes());
        head.extend_from_slice(b"data");
        head.extend_from_slice(&data_len.to_le_bytes());
        head
    }

    /// Write a WAV of `data`, decode it in full and return the track's PCM.
    fn decode_wav(name: &str, format: u16, bits: u16, ch: u16, rate: u32, data: &[u8]) -> Vec<u8> {
        let mut file = wav_header(format, bits, ch, rate, data.len() as u32);
        file.extend_from_slice(data);
        let path = std::env::temp_dir().join(format!("sshound-{}-{name}.wav", std::process::id()));
        std::fs::write(&path, &file).unwrap();

        let mut job = start(&path);
        let track = job.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !track.is_complete() {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(1));
        }
        std::fs::remove_file(&path).unwrap();
        let mut out = Vec::new();
        track.copy_frames(0, track.frames() as usize, &mut out);
        out
    }

    #[test]
    fn every_48khz_sample_format_keeps_its_top_16_bits() {
        // Extremes included, and enough frames for several packets.
        let want: Vec<i16> = (0..10_000)
            .map(|i: i32| (i * 7919 - 32768) as i16)
            .chain([i16::MIN, i16::MAX])
            .collect();
        let bytes =
            |f: &dyn Fn(i16) -> Vec<u8>| want.iter().flat_map(|&s| f(s)).collect::<Vec<_>>();
        let s16 = bytes(&|s| s.to_le_bytes().to_vec());
        let s24 = bytes(&|s| [&[0x7f][..], &s.to_le_bytes()].concat());
        let s32 = bytes(&|s| [&[0xff, 0x7f][..], &s.to_le_bytes()].concat());
        let f32 = bytes(&|s| (s as f32 / 32768.0).to_le_bytes().to_vec());
        for (format, bits, data) in [(1, 16, &s16), (1, 24, &s24), (1, 32, &s32), (3, 32, &f32)] {
            let name = format!("top16-{format}-{bits}");
            assert_eq!(decode_wav(&name, format, bits, 2, RATE, data), s16);
        }
        // 8-bit samples are unsigned, and mono plays on both sides.
        let u8 = bytes(&|s| vec![(s >> 8) as u8 ^ 0x80]);
        let both = bytes(&|s| (s & !0xff).to_le_bytes().repeat(2));
        assert_eq!(decode_wav("top16-u8", 1, 8, 1, RATE, &u8), both);
    }

    #[test]
    fn to_i16_rounds_to_nearest_and_clips() {
        for i in -400_000..=400_000 {
            let s = i as f32 / 390_000.0;
            let exact = s.clamp(-1.0, 1.0) as f64 * 32767.0;
            // f32 leaves the product within 1/1024 of exact.
            assert!((to_i16(s) as f64 - exact).abs() <= 0.501, "{s}");
        }
        assert_eq!(to_i16(f32::INFINITY), 32767);
        assert_eq!(to_i16(f32::NEG_INFINITY), -32767);
        assert_eq!(to_i16(f32::NAN), 0);
    }

    #[test]
    fn sum_of_squares_survives_full_scale() {
        let loudest = [i16::MIN.to_le_bytes(), i16::MIN.to_le_bytes()].concat();
        let frames = loudest.repeat(100_000);
        assert_eq!(sum_sq_frames(frames.as_chunks().0), 100_000u64 << 31);
        assert_eq!(sum_sq_frames(&[s16le_frame(3, -4)]), 25);
    }

    #[test]
    fn cancelling_stops_a_decode_part_way() {
        // An hour takes far longer to decode than the first quarter second.
        for rate in [RATE, 44_100] {
            let path =
                std::env::temp_dir().join(format!("sshound-{}-stop{rate}.wav", std::process::id()));
            let data_len = rate * 3600 * FRAME as u32;
            std::fs::write(&path, wav_header(1, 16, 2, rate, data_len)).unwrap();
            // The samples are a hole in the file: silence that takes no disk space.
            let file = File::options().write(true).open(&path).unwrap();
            file.set_len(44 + data_len as u64).unwrap();

            let mut job = start(&path);
            let track = job.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
            track.cancel();
            // The worker drops its handle on the track once it has stopped.
            let deadline = Instant::now() + Duration::from_secs(5);
            while Arc::strong_count(&track) > 1 {
                assert!(Instant::now() < deadline);
                thread::sleep(Duration::from_millis(1));
            }
            assert!(!track.is_complete());
            assert_eq!(track.frames(), RATE as u64 * 3600);
            std::fs::remove_file(&path).unwrap();
        }
    }

    /// Run `input` through a `Resampler` in packets, as the decoder does, to its exact length.
    fn resample(rate: u32, input: &[Complex<f32>]) -> Vec<[i16; 2]> {
        let mut resampler = Resampler::new(rate).unwrap();
        let mut pcm = Vec::new();
        for packet in input.chunks(1152) {
            resampler.pending.extend_from_slice(packet);
            resampler.run(&mut pcm);
        }
        let len = frames_at_48k(input.len() as u64, rate) as usize;
        while pcm.len() < len {
            let window = resampler.spectrum.len();
            resampler.pending.resize(window, Complex::ZERO);
            resampler.run(&mut pcm);
        }
        pcm[..len]
            .iter()
            .map(|&[l0, l1, r0, r1]| [i16::from_le_bytes([l0, l1]), i16::from_le_bytes([r0, r1])])
            .collect()
    }

    fn tone(hz: f64, rate: u32, frames: usize) -> impl Iterator<Item = f64> {
        (0..frames).map(move |i| (TAU * hz * i as f64 / rate as f64).sin())
    }

    #[test]
    fn resampling_keeps_level_timing_and_channel_separation() {
        // Common rates, and ones sharing almost no factors with 48 kHz.
        for rate in [
            8000, 11_025, 11_127, 22_050, 32_000, 37_800, 44_056, 44_100, 47_999, 88_200, 96_000,
            176_400, 192_000, 384_000,
        ] {
            let hz = rate.min(RATE) as f64 * 0.4;
            let input: Vec<_> = tone(hz, rate, rate as usize)
                .map(|s| Complex::new(s as f32 * 0.9, 0.0))
                .collect();
            let out = resample(rate, &input);
            assert_eq!(out.len(), RATE as usize);
            // Away from the ends, where the tone starts and stops abruptly.
            let want = tone(hz, RATE, out.len()).map(|s| s * 0.9 * 32767.0);
            for (i, (got, want)) in out.iter().zip(want).enumerate().skip(12_000).take(24_000) {
                let err = (got[0] as f64 - want).abs();
                assert!(err < 0.6, "{rate} Hz, frame {i}: {err}");
            }
            assert!(
                out.iter().all(|f| f[1] == 0),
                "{rate} Hz leaks into silence"
            );
        }
    }

    #[test]
    fn downsampling_removes_what_48khz_cannot_carry() {
        for (rate, hz) in [(96_000, 25_000.0), (96_000, 40_000.0), (192_000, 70_000.0)] {
            let input: Vec<_> = tone(hz, rate, rate as usize)
                .map(|s| Complex::new(s as f32, -s as f32))
                .collect();
            let out = resample(rate, &input);
            let inner = &out[2000..out.len() - 2000];
            assert!(inner.iter().all(|&f| f == [0, 0]), "{hz} Hz at {rate} Hz");
        }
    }

    #[test]
    fn resampled_length_is_exact_for_tiny_files() {
        for rate in [44_100, 96_000, 11_127] {
            for frames in [1, 2, 146, 147, 148, 881, 882, 883, 1175, 1176, 1177] {
                let data = 8000i16.to_le_bytes().repeat(frames * 2);
                let out = decode_wav(&format!("tiny-{rate}-{frames}"), 1, 16, 2, rate, &data);
                let want = frames_at_48k(frames as u64, rate) as usize;
                assert_eq!(out.len(), want * FRAME, "{frames} frames at {rate}");
            }
        }
    }

    #[test]
    fn bad_float_samples_only_silence_their_surroundings() {
        for bad in [f32::NAN, f32::INFINITY, -f32::INFINITY] {
            let mut input = vec![Complex::new(0.25, -0.25); 44_100];
            input[22_050].re = bad;
            let out = resample(44_100, &input);
            // Two overlapping windows of 1280 frames at most.
            for f in out[1000..22_000].iter().chain(&out[26_000..47_000]) {
                assert_eq!(*f, [8192, -8192]);
            }
        }
    }

    #[test]
    fn absurd_sample_rates_are_left_to_ffmpeg() {
        for rate in [1, 1_000_003, u32::MAX] {
            assert!(Resampler::new(rate).is_err(), "{rate}");
        }
    }
}
