//! Turning a file into something to play and something to draw.
//!
//! Decodes common formats (WAV, FLAC, MP3, OGG/Vorbis, AAC/MP4, ALAC, AIFF)
//! in-process with Symphonia and a high-quality FFT resampler (Rubato), and
//! falls back to streaming `ffmpeg` for anything else.
//!
//! Audio is stored in fixed-size 1-second blocks inside `Track` and made
//! available progressively: playback starts as soon as the first quarter-second
//! is decoded, while the rest of the file and its waveform fill in behind it.

use std::ffi::OsString;
use std::fs::File;
use std::io::{self, Read};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock, mpsc};
use std::thread;

use anyhow::{Context, Result, bail};
use audioadapter_buffers::direct::SequentialSliceOfVecs;
use rubato::{Fft, FixedSync, Resampler};
use symphonia::core::codecs::audio::AudioDecoderOptions;
use symphonia::core::errors::Error as SymphError;
use symphonia::core::formats::probe::Hint;
use symphonia::core::formats::{FormatOptions, TrackType};
use symphonia::core::io::MediaSourceStream;
use symphonia::core::meta::MetadataOptions;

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

/// Attempt in-process decoding with Symphonia (+ Rubato when resampling).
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

    let estimated = track_info
        .num_frames
        .map(|n| ((n as u128 * RATE as u128) + (src_rate as u128 / 2)) / src_rate as u128)
        .map(|n| n as u64);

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

fn decode_symphonia_direct(
    format: &mut dyn symphonia::core::formats::FormatReader,
    track_id: u32,
    decoder: &mut dyn symphonia::core::codecs::audio::AudioDecoder,
    cancel: &AtomicBool,
    emitter: &mut Emitter,
) -> Result<()> {
    let mut interleaved: Vec<i16> = Vec::new();
    let mut pcm: Vec<u8> = Vec::new();

    loop {
        if cancel.load(Ordering::Acquire) {
            return Ok(());
        }
        let packet = match format.next_packet() {
            Ok(Some(packet)) => packet,
            Ok(None) => return Ok(()),
            Err(SymphError::ResetRequired) => {
                decoder.reset();
                continue;
            }
            Err(SymphError::IoError(e)) if e.kind() == io::ErrorKind::UnexpectedEof => {
                return Ok(());
            }
            Err(e) => return Err(e.into()),
        };
        if packet.track_id != track_id {
            continue;
        }
        let buf = match decoder.decode(&packet) {
            Ok(buf) => buf,
            Err(SymphError::DecodeError(_)) => continue,
            Err(e) => return Err(e.into()),
        };
        let planes = buf.num_planes();
        if planes == 0 || buf.is_empty() {
            continue;
        }
        if planes > 2 {
            bail!("multi-channel audio handled by ffmpeg");
        }
        interleaved.clear();
        buf.copy_to_vec_interleaved(&mut interleaved);
        pcm.clear();
        if planes == 1 {
            pcm.reserve(interleaved.len() * 4);
            for &s in &interleaved {
                let b = s.to_le_bytes();
                pcm.extend_from_slice(&b);
                pcm.extend_from_slice(&b);
            }
        } else {
            pcm.reserve(interleaved.len() * 2);
            for &s in &interleaved {
                pcm.extend_from_slice(&s.to_le_bytes());
            }
        }
        emitter.push(&pcm);
    }
}

fn decode_symphonia_resampled(
    format: &mut dyn symphonia::core::formats::FormatReader,
    track_id: u32,
    decoder: &mut dyn symphonia::core::codecs::audio::AudioDecoder,
    src_rate: u32,
    cancel: &AtomicBool,
    emitter: &mut Emitter,
) -> Result<()> {
    let mut resampler =
        Fft::<f32>::new(src_rate as usize, RATE as usize, 1024, 2, FixedSync::Input)
            .context("cannot initialize resampler")?;
    let chunk_in = resampler.input_frames_next();
    let max_out = resampler.output_frames_max();
    let mut trim_delay = resampler.output_delay();

    let mut planar_scratch: Vec<Vec<f32>> = Vec::new();
    let mut in_buf: [Vec<f32>; 2] = [
        Vec::with_capacity(chunk_in * 2),
        Vec::with_capacity(chunk_in * 2),
    ];
    let mut out_buf: [Vec<f32>; 2] = [vec![0.0f32; max_out], vec![0.0f32; max_out]];
    let mut pcm: Vec<u8> = Vec::with_capacity(max_out * FRAME);
    let mut total_in: u64 = 0;
    let mut emitted_out: u64 = 0;

    let emit_resampled = |out_buf: &[Vec<f32>; 2],
                          produced: usize,
                          trim_delay: &mut usize,
                          emitted_out: &mut u64,
                          cap_total: Option<u64>,
                          pcm: &mut Vec<u8>,
                          emitter: &mut Emitter| {
        let skip = (*trim_delay).min(produced);
        *trim_delay -= skip;
        let mut keep = produced - skip;
        if let Some(cap) = cap_total {
            let room = cap.saturating_sub(*emitted_out) as usize;
            keep = keep.min(room);
        }
        if keep == 0 {
            return;
        }
        pcm.clear();
        let left = &out_buf[0][skip..skip + keep];
        let right = &out_buf[1][skip..skip + keep];
        for (&l, &r) in left.iter().zip(right.iter()) {
            let li = (l.clamp(-1.0, 1.0) * 32767.0).round() as i16;
            let ri = (r.clamp(-1.0, 1.0) * 32767.0).round() as i16;
            pcm.extend_from_slice(&li.to_le_bytes());
            pcm.extend_from_slice(&ri.to_le_bytes());
        }
        *emitted_out += keep as u64;
        emitter.push(pcm);
    };

    loop {
        if cancel.load(Ordering::Acquire) {
            return Ok(());
        }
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
        let buf = match decoder.decode(&packet) {
            Ok(buf) => buf,
            Err(SymphError::DecodeError(_)) => continue,
            Err(e) => return Err(e.into()),
        };
        let planes = buf.num_planes();
        if planes == 0 || buf.is_empty() {
            continue;
        }
        if planes > 2 {
            bail!("multi-channel audio handled by ffmpeg");
        }
        buf.copy_to_vecs_planar(&mut planar_scratch);
        let frames = planar_scratch[0].len();
        total_in += frames as u64;
        if planes == 1 {
            in_buf[0].extend_from_slice(&planar_scratch[0]);
            in_buf[1].extend_from_slice(&planar_scratch[0]);
        } else {
            in_buf[0].extend_from_slice(&planar_scratch[0]);
            in_buf[1].extend_from_slice(&planar_scratch[1]);
        }

        while in_buf[0].len() >= chunk_in {
            let in_adapter = SequentialSliceOfVecs::new(&in_buf[..], 2, chunk_in)
                .map_err(|e| anyhow::anyhow!("resampler input: {e:?}"))?;
            let mut out_adapter = SequentialSliceOfVecs::new_mut(&mut out_buf[..], 2, max_out)
                .map_err(|e| anyhow::anyhow!("resampler output: {e:?}"))?;
            let (used, produced) = resampler
                .process_into_buffer(&in_adapter, &mut out_adapter, None)
                .context("resample failed")?;
            in_buf[0].drain(..used);
            in_buf[1].drain(..used);
            emit_resampled(
                &out_buf,
                produced,
                &mut trim_delay,
                &mut emitted_out,
                None,
                &mut pcm,
                emitter,
            );
        }
    }

    if total_in == 0 || cancel.load(Ordering::Acquire) {
        return Ok(());
    }

    // Flush any leftover input samples and the resampler's internal delay.
    let expected_out =
        (((total_in as u128 * RATE as u128) + (src_rate as u128 / 2)) / src_rate as u128) as u64;
    while emitted_out < expected_out && !cancel.load(Ordering::Acquire) {
        if in_buf[0].len() < chunk_in {
            let pad = chunk_in - in_buf[0].len();
            in_buf[0].resize(in_buf[0].len() + pad, 0.0);
            in_buf[1].resize(in_buf[1].len() + pad, 0.0);
        }
        let in_adapter = SequentialSliceOfVecs::new(&in_buf[..], 2, chunk_in)
            .map_err(|e| anyhow::anyhow!("resampler flush input: {e:?}"))?;
        let mut out_adapter = SequentialSliceOfVecs::new_mut(&mut out_buf[..], 2, max_out)
            .map_err(|e| anyhow::anyhow!("resampler flush output: {e:?}"))?;
        let (used, produced) = resampler
            .process_into_buffer(&in_adapter, &mut out_adapter, None)
            .context("resample flush failed")?;
        in_buf[0].drain(..used);
        in_buf[1].drain(..used);
        emit_resampled(
            &out_buf,
            produced,
            &mut trim_delay,
            &mut emitted_out,
            Some(expected_out),
            &mut pcm,
            emitter,
        );
    }
    Ok(())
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
/// (no floating-point reductions inside the inner loop).
fn sum_sq_frames(frames: &[[u8; FRAME]]) -> u64 {
    let mut sum = 0u64;
    for f in frames {
        let l = i16::from_le_bytes([f[0], f[1]]) as i64;
        let r = i16::from_le_bytes([f[2], f[3]]) as i64;
        sum += (l * l) as u64 + (r * r) as u64;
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
}
