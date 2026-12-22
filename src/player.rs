//! The playback engine: holds the decoded track and feeds audio a little ahead
//! of the playhead — either over TCP to a remote `sshound listen`, or directly
//! into an in-process `LocalSink` when playing on this machine.
//!
//! The audio device is the clock. It reports how much it has taken and how
//! much has been heard; we top its queue up to `WINDOW` and show the heard
//! position. Pause, volume and seek are commands, so they act at once however
//! much audio is queued.
//!
//! The volume belongs to the output end, which remembers it: we show what it
//! reports and ask it for changes.

use std::io::{self, BufReader, Write};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::decode::Track;
use crate::listen::LocalSink;
use crate::proto::{self, Cmd, FRAME, OPUS_FRAME, OPUS_LOOKAHEAD, RATE, Report};

/// How much audio to queue at the listener.
const WINDOW: u64 = RATE as u64 * 58 / 100;
/// How much of that to let it play before sending more. Encoding and sending
/// several packets at a time takes less work and fewer wakeups at both ends.
const TOP_UP: u64 = RATE as u64 / 10;
/// Frames per audio message (20 ms).
const CHUNK: u64 = RATE as u64 / 50;

const CONNECT_TIMEOUT: Duration = Duration::from_millis(1500);
/// Head start given to earlier targets before racing the next one (e.g. direct
/// SSH client IP vs `ssh -R` localhost tunnel).
const TARGET_STAGGER: Duration = Duration::from_millis(75);
/// The listener reports at least twice a second; this long without one means it is gone.
const SILENCE_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone, Debug, PartialEq)]
pub enum Link {
    /// Not connected; trying this address.
    Waiting(String),
    /// Something at this address took the connection and hung up without a
    /// greeting, as a listener running another version of sshound does.
    HungUp(String),
    /// Connected to the named machine.
    Connected(String),
}

#[derive(Clone, Debug)]
pub struct Status {
    /// Playhead, in frames.
    pub pos: u64,
    /// Whether playback is wanted (it only progresses while connected).
    pub playing: bool,
    /// The playhead has reached the end of the track.
    pub ended: bool,
    pub link: Link,
    /// Volume in percent, once a listener has said what it is.
    pub volume: Option<u8>,
}

pub struct Player {
    shared: Arc<Shared>,
    /// Joined on drop for local playback so pending volume saves flush cleanly.
    local_worker: Option<JoinHandle<()>>,
}

struct Shared {
    state: Mutex<State>,
    wake: Condvar,
}

struct State {
    track: Option<Arc<Track>>,
    playing: bool,
    /// Volume in percent, as the listener last reported it.
    volume: Option<u8>,
    /// A volume asked for that the listener has not confirmed yet.
    volume_wanted: Option<u8>,
    /// Counters below are relative to `base` and restart with each epoch.
    base: u64,
    epoch: u32,
    sent: u64,
    consumed: u64,
    played: u64,
    /// Identifies the live connection; 0 when there is none.
    conn: u64,
    link: Link,
    /// Bumped on every change so the sender thread never sleeps through one.
    seq: u64,
    quit: bool,
}

impl State {
    fn total(&self) -> u64 {
        self.track.as_ref().map_or(0, |t| t.frames())
    }

    fn pos(&self) -> u64 {
        (self.base + self.played.min(self.sent)).min(self.total())
    }

    fn ended(&self) -> bool {
        self.track.as_ref().is_some_and(|t| {
            t.is_complete() && self.base + self.sent >= t.frames() && self.played >= self.sent
        })
    }

    /// Whether the listener has room for enough audio to be worth sending.
    fn top_up_due(&self) -> bool {
        self.sent == 0 || self.sent.saturating_sub(self.consumed) + TOP_UP <= WINDOW
    }

    /// Restart the stream from `at`: everything in flight belongs to a dead epoch.
    fn rebase(&mut self, at: u64) {
        self.base = at.min(self.total());
        self.epoch = self.epoch.wrapping_add(1);
        self.sent = 0;
        self.consumed = 0;
        self.played = 0;
    }
}

impl Player {
    /// `targets` are `host:port` addresses to try until one answers.
    #[cfg(test)]
    pub fn new(targets: Vec<String>) -> Player {
        Self::with_initial(targets, None, false)
    }

    /// Connect to `targets`, reusing `initial` (an already-open TCP connection
    /// from discovery) for the first attempt before falling back to `targets`.
    /// When `lossless` is false (default), audio is Opus-compressed on the wire.
    pub fn with_initial(
        targets: Vec<String>,
        initial: Option<TcpStream>,
        lossless: bool,
    ) -> Player {
        let first = targets.first().cloned().unwrap_or_default();
        let shared = Arc::new(Shared::new(Link::Waiting(first), None));
        let worker = shared.clone();
        thread::spawn(move || run_remote(&worker, &targets, initial, lossless));
        Player {
            shared,
            local_worker: None,
        }
    }

    /// Play directly through a local `LocalSink` in-process, with no TCP loopback.
    pub fn local(sink: LocalSink) -> Player {
        let volume = Some(sink.source.report().volume);
        let shared = Arc::new(Shared::new(Link::Connected("this machine".into()), volume));
        let worker = shared.clone();
        let handle = thread::spawn(move || run_local(&worker, sink));
        Player {
            shared,
            local_worker: Some(handle),
        }
    }

    fn update(&self, change: impl FnOnce(&mut State)) {
        let mut state = self.shared.lock();
        change(&mut state);
        state.seq += 1;
        self.shared.wake.notify_all();
    }

    /// Start playing a new track from the beginning.
    pub fn load(&self, track: Arc<Track>) {
        self.update(|s| {
            s.track = Some(track);
            s.rebase(0);
            s.playing = true;
        });
    }

    pub fn unload(&self) {
        self.update(|s| {
            s.track = None;
            s.rebase(0);
        });
    }

    pub fn set_playing(&self, on: bool) {
        self.update(|s| s.playing = on);
    }

    pub fn seek(&self, frame: u64) {
        self.update(|s| s.rebase(frame));
    }

    /// Ask the listener for a volume, in percent.
    pub fn set_volume(&self, percent: u8) {
        self.update(|s| s.volume_wanted = Some(percent.min(100)));
    }

    /// Monotonic counter bumped whenever player state changes.
    pub fn seq(&self) -> u64 {
        self.shared.lock().seq
    }

    pub fn status(&self) -> Status {
        let s = self.shared.lock();
        Status {
            pos: s.pos(),
            playing: s.playing,
            ended: s.ended(),
            link: s.link.clone(),
            volume: s.volume_wanted.or(s.volume),
        }
    }
}

impl Drop for Player {
    fn drop(&mut self) {
        self.update(|s| s.quit = true);
        if let Some(handle) = self.local_worker.take() {
            let _ = handle.join();
        }
    }
}

impl Shared {
    fn new(link: Link, volume: Option<u8>) -> Shared {
        Shared {
            state: Mutex::new(State {
                track: None,
                playing: false,
                volume,
                volume_wanted: None,
                base: 0,
                epoch: 0,
                sent: 0,
                consumed: 0,
                played: 0,
                conn: 0,
                link,
                seq: 0,
                quit: false,
            }),
            wake: Condvar::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Sleep until something changes, `timeout` passes, or it is time to quit.
    fn wait(&self, seen: u64, timeout: Duration) {
        let guard = self.lock();
        let _ = self
            .wake
            .wait_timeout_while(guard, timeout, |s| s.seq == seen && !s.quit);
    }
}

fn run_local(shared: &Shared, mut sink: LocalSink) {
    let mut epoch = None;
    let mut paused = None;
    let mut scratch = Vec::with_capacity(WINDOW as usize * FRAME);

    loop {
        // Pull the latest playback progress from the local audio source.
        let r = sink.source.report();
        let (seen, flush_epoch, new_volume, new_paused, feed, waiting_decode) = {
            let mut s = shared.lock();
            if s.quit {
                if let Some(v) = s.volume_wanted.take() {
                    sink.set_volume(v);
                }
                return;
            }
            if r.epoch == s.epoch && (s.consumed != r.consumed || s.played != r.played) {
                s.consumed = r.consumed;
                s.played = r.played;
                s.seq += 1;
            }
            let flush_epoch = (epoch != Some(s.epoch)).then_some(s.epoch);
            let new_volume = s.volume_wanted.take();
            if let Some(v) = new_volume {
                s.volume = Some(v);
            }
            let want_paused = !(s.playing && s.track.is_some());
            let new_paused = (paused != Some(want_paused)).then_some(want_paused);

            let mut waiting_decode = false;
            let feed = s.track.clone().and_then(|track| {
                let at = s.base + s.sent;
                let decoded = track.decoded_frames();
                let left = decoded.saturating_sub(at);
                let room = WINDOW.saturating_sub(s.sent.saturating_sub(s.consumed));
                let n = left.min(room);
                if n > 0 {
                    s.sent += n;
                    Some((track, at, n))
                } else {
                    if !track.is_complete() && room > 0 {
                        waiting_decode = true;
                    }
                    None
                }
            });
            (
                s.seq,
                flush_epoch,
                new_volume,
                new_paused,
                feed,
                waiting_decode,
            )
        };

        if let Some(ep) = flush_epoch {
            epoch = Some(ep);
            sink.source.flush(ep);
        }
        if let Some(v) = new_volume {
            sink.set_volume(v);
        }
        if let Some(p) = new_paused {
            paused = Some(p);
            sink.source.set_paused(p);
        }
        if let Some((track, at, n)) = feed {
            scratch.clear();
            track.copy_frames(at, n as usize, &mut scratch);
            let mut slice = scratch.as_slice();
            while !slice.is_empty() {
                let pushed = sink.source.push(slice);
                if pushed == 0 {
                    break;
                }
                slice = &slice[pushed * FRAME..];
            }
        }

        let mut wait = sink.maintain().unwrap_or(Duration::from_secs(60));
        if waiting_decode {
            wait = wait.min(Duration::from_millis(15));
        }
        shared.wait(seen, wait);
    }
}

fn run_remote(shared: &Shared, targets: &[String], initial: Option<TcpStream>, lossless: bool) {
    let me = crate::hostname();
    // A connection to use before looking for one.
    let mut ready = initial.filter(|s| greet(s, &me).is_ok()).map(|s| (s, None));
    let mut conn = 0u64;
    // Whether to take whatever accepts a connection for a listener and start
    // sending without waiting for its greeting, which saves a round trip.
    let mut eager = true;
    loop {
        if shared.lock().quit {
            return;
        }
        let connected = match ready.take() {
            Some(found) => Ok(found),
            None => connect(targets, &me, eager),
        };
        let (stream, name) = match connected {
            Ok(found) => found,
            Err(hung_up) => {
                let seen = {
                    let mut s = shared.lock();
                    s.link = match hung_up {
                        Some(addr) => Link::HungUp(addr),
                        None => Link::Waiting(targets.first().cloned().unwrap_or_default()),
                    };
                    s.seq += 1;
                    s.seq
                };
                shared.wait(seen, Duration::from_secs(1));
                continue;
            }
        };

        conn += 1;
        let since = Instant::now();
        let greeted = name.is_some();
        {
            let mut s = shared.lock();
            let at = s.pos();
            s.rebase(at);
            s.conn = conn;
            if let Some(name) = name {
                s.link = Link::Connected(name);
            }
            s.seq += 1;
        }
        if let Ok(reader) = stream.try_clone() {
            thread::scope(|scope| {
                scope.spawn(|| {
                    if greeted || await_greeting(shared, &reader, conn) {
                        read_reports(shared, reader, conn);
                    }
                    // `send` may be stuck writing to a peer that is gone.
                    let _ = stream.shutdown(Shutdown::Both);
                });
                let scout = (!greeted && targets.len() > 1)
                    .then(|| scope.spawn(|| scout(shared, &targets[1..], &me, &stream, conn)));
                send(shared, &stream, conn, lossless);
                // Also stops the reader.
                let _ = stream.shutdown(Shutdown::Both);
                ready = scout.and_then(|found| found.join().ok().flatten());
            });
        }

        let mut s = shared.lock();
        // If that was no listener after all, look for one more carefully: only
        // a full handshake tells which target to blame or to use instead.
        eager = matches!(s.link, Link::Connected(_));
        // Hold the playhead where it got to until we are connected again.
        let at = s.pos();
        s.rebase(at);
        s.conn = 0;
        s.link = Link::Waiting(targets.first().cloned().unwrap_or_default());
        // Nothing to say about the volume until a listener does.
        s.volume = None;
        s.seq += 1;
        let seen = s.seq;
        drop(s);
        // Do not hammer a listener that greets us only to drop us again.
        if eager && since.elapsed() < Duration::from_secs(1) {
            shared.wait(seen, Duration::from_millis(250));
        }
    }
}

/// An open connection, and the listener's name if it has greeted us yet.
type Found = (TcpStream, Option<String>);

enum ConnectErr {
    HungUp,
    Other,
}

/// Set up a new connection and say hello on it.
fn greet(mut stream: &TcpStream, me: &str) -> io::Result<()> {
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(SILENCE_TIMEOUT))?;
    stream.set_write_timeout(Some(SILENCE_TIMEOUT))?;
    proto::write_hello(&mut stream, me)
}

fn handshake(mut stream: TcpStream, me: &str) -> Result<Found, ConnectErr> {
    let hello = greet(&stream, me).and_then(|()| proto::read_hello(&mut stream));
    match hello {
        Ok(name) => Ok((stream, Some(name))),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::UnexpectedEof
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::InvalidData
            ) =>
        {
            Err(ConnectErr::HungUp)
        }
        Err(_) => Err(ConnectErr::Other),
    }
}

/// Connect to `target`. If `eager` still says so once the connection is open,
/// return it without waiting for the other end to greet us.
fn connect_one(
    target: &str,
    me: &str,
    cancel: &AtomicBool,
    eager: impl Fn() -> bool,
) -> Result<Found, bool> {
    let mut hung_up = false;
    let Ok(addrs) = target.to_socket_addrs() else {
        return Err(false);
    };
    for addr in addrs {
        if cancel.load(Ordering::Acquire) {
            return Err(false);
        }
        let Ok(stream) = TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT) else {
            continue;
        };
        if cancel.load(Ordering::Acquire) {
            return Err(false);
        }
        if eager() && greet(&stream, me).is_ok() {
            return Ok((stream, None));
        }
        match handshake(stream, me) {
            Ok(found) => return Ok(found),
            Err(ConnectErr::HungUp) => hung_up = true,
            Err(ConnectErr::Other) => {}
        }
    }
    Err(hung_up)
}

/// The first of `targets` to greet us, racing multiple targets with a brief
/// stagger so preferred targets win on fast links while fallbacks (like
/// `ssh -R` on localhost) do not wait out a full timeout.
///
/// With `eager`, a connection that opens while it is the only one being tried
/// wins without waiting for its greeting. Once targets race, only a greeting
/// decides, so that audio is not sent to several listeners at once.
fn connect(targets: &[String], me: &str, eager: bool) -> Result<Found, Option<String>> {
    if targets.len() <= 1 {
        let Some(target) = targets.first() else {
            return Err(None);
        };
        let cancel = AtomicBool::new(false);
        return connect_one(target, me, &cancel, || eager)
            .map_err(|hung_up| hung_up.then(|| target.clone()));
    }

    let (tx, rx) = mpsc::channel();
    let found = Arc::new(AtomicBool::new(false));
    let racing = Arc::new(AtomicBool::new(false));
    for (i, target) in targets.iter().enumerate() {
        let target = target.clone();
        let me = me.to_string();
        let tx = tx.clone();
        let found = found.clone();
        let racing = racing.clone();
        thread::spawn(move || {
            if i > 0 {
                // Give earlier targets a brief head start before racing fallbacks.
                let delay = TARGET_STAGGER * i as u32;
                let start = Instant::now();
                while start.elapsed() < delay {
                    if found.load(Ordering::Acquire) {
                        return;
                    }
                    thread::sleep(Duration::from_millis(10).min(delay - start.elapsed()));
                }
            }
            if found.load(Ordering::Acquire) {
                return;
            }
            racing.fetch_or(i > 0, Ordering::AcqRel);
            let result = connect_one(&target, &me, &found, || {
                eager && i == 0 && !racing.load(Ordering::Acquire)
            });
            let _ = tx.send((target, result));
        });
    }
    drop(tx);

    let mut hung_up = None;
    while let Ok((target, result)) = rx.recv() {
        match result {
            Ok(conn) => {
                found.store(true, Ordering::Release);
                return Ok(conn);
            }
            Err(true) => {
                hung_up.get_or_insert(target);
            }
            Err(false) => {}
        }
    }
    Err(hung_up)
}

/// We are sending to the first target before it has greeted us. If it stays
/// silent, see whether one of the `others` does better, and if so give up on
/// the connection we have for that one.
fn scout(
    shared: &Shared,
    others: &[String],
    me: &str,
    stream: &TcpStream,
    conn: u64,
) -> Option<Found> {
    let greeted = |s: &State| matches!(s.link, Link::Connected(_));
    let (s, waited) = shared
        .wake
        .wait_timeout_while(shared.lock(), TARGET_STAGGER, |s| {
            s.conn == conn && !s.quit && !greeted(s)
        })
        .unwrap_or_else(|e| e.into_inner());
    drop(s);
    if !waited.timed_out() {
        return None;
    }

    // On a thread of its own, so that an unresponsive target does not hold us
    // up once the first one has greeted us.
    let (tx, rx) = mpsc::channel();
    let (others, me) = (others.to_vec(), me.to_string());
    thread::spawn(move || tx.send(connect(&others, &me, false)));
    let found = loop {
        let result = rx.recv_timeout(Duration::from_millis(20));
        let mut s = shared.lock();
        if s.quit || greeted(&s) {
            return None;
        }
        match result {
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Ok(Ok(found)) => {
                // Still worth having if the first connection has died meanwhile.
                if s.conn == conn {
                    s.conn = 0;
                    s.seq += 1;
                    shared.wake.notify_all();
                }
                break found;
            }
            Ok(Err(_)) | Err(mpsc::RecvTimeoutError::Disconnected) => return None,
        }
    };
    // `send` may be stuck writing to it.
    let _ = stream.shutdown(Shutdown::Both);
    Some(found)
}

/// Read the greeting of a listener we are already sending to. False if this
/// turns out not to be one.
fn await_greeting(shared: &Shared, mut stream: &TcpStream, conn: u64) -> bool {
    let greeting = proto::read_hello(&mut stream);
    let mut s = shared.lock();
    if s.conn != conn {
        return false;
    }
    let greeted = greeting.is_ok();
    match greeting {
        Ok(name) => s.link = Link::Connected(name),
        Err(_) => s.conn = 0,
    }
    s.seq += 1;
    shared.wake.notify_all();
    greeted
}

fn read_reports(shared: &Shared, stream: TcpStream, conn: u64) {
    let mut reader = BufReader::with_capacity(4096, stream);
    loop {
        let report = Report::read(&mut reader);
        let mut s = shared.lock();
        if s.conn != conn {
            return;
        }
        match report {
            Ok(r) => {
                match s.volume_wanted {
                    // Sent before our change reached the listener.
                    Some(wanted) if r.volume != wanted => {}
                    _ => {
                        s.volume_wanted = None;
                        s.volume = Some(r.volume);
                    }
                }
                if r.epoch != s.epoch {
                    continue; // about audio we have since flushed
                }
                s.consumed = r.consumed;
                s.played = r.played;
            }
            Err(_) => s.conn = 0,
        }
        s.seq += 1;
        // Most reports only move the playhead; leave `send` asleep for those.
        if s.conn != conn || s.top_up_due() {
            shared.wake.notify_all();
        }
        if s.conn != conn {
            return;
        }
    }
}

enum AudioBatch {
    Pcm {
        track: Arc<Track>,
        start: u64,
        frames: u64,
    },
    Opus {
        track: Arc<Track>,
        /// `(input_start_frame, input_len, trim_skip, trim_keep)` per 20 ms packet.
        packets: Vec<(u64, usize, u16, u16)>,
    },
}

/// Note that connection `conn` is of no more use.
fn lost(shared: &Shared, conn: u64) {
    let mut s = shared.lock();
    if s.conn == conn {
        s.conn = 0;
        s.seq += 1;
        shared.wake.notify_all();
    }
}

/// Push state and audio to the listener until the connection is lost.
fn send(shared: &Shared, mut stream: &TcpStream, conn: u64, lossless: bool) {
    let mut epoch = None;
    let mut volume_sent = None;
    let mut paused = None;
    let mut last_write = Instant::now();
    let mut out = Vec::with_capacity(if lossless {
        WINDOW as usize * FRAME + 256
    } else {
        32 * 1024
    });
    let mut scratch = Vec::with_capacity(WINDOW as usize * FRAME);

    // Opus streaming state (reset on every epoch flush).
    let mut opus_enc = None;
    let mut opus_in = vec![0.0f32; OPUS_FRAME * 2];
    let mut opus_pkt = [0u8; 4000];
    let mut enc_read = 0u64;
    let mut enc_skip = OPUS_LOOKAHEAD;

    loop {
        out.clear();
        let (seen, flush_cmd, vol_cmd, pause_cmd, audio_batch, waiting_decode) = {
            let mut s = shared.lock();
            if s.quit || s.conn != conn {
                return;
            }
            let flush_cmd = (epoch != Some(s.epoch)).then(|| {
                epoch = Some(s.epoch);
                enc_read = 0;
                enc_skip = OPUS_LOOKAHEAD;
                s.epoch
            });
            let vol_cmd = s
                .volume_wanted
                .filter(|&w| volume_sent != Some(w))
                .inspect(|&w| {
                    volume_sent = Some(w);
                });
            let want_paused = !(s.playing && s.track.is_some());
            let pause_cmd = (paused != Some(want_paused)).then(|| {
                paused = Some(want_paused);
                want_paused
            });
            // Reserve the frame range under the lock, then copy/encode outside it.
            // Audio is queued even while paused so resuming is instant.
            let mut waiting_decode = false;
            let due = s.top_up_due();
            let audio_batch = s.track.clone().filter(|_| due).and_then(|track| {
                let decoded = track.decoded_frames();
                let complete = track.is_complete();
                if lossless {
                    let start = s.base + s.sent;
                    let mut total_n = 0u64;
                    loop {
                        let at = s.base + s.sent;
                        let left = decoded.saturating_sub(at);
                        let room = WINDOW.saturating_sub(s.sent.saturating_sub(s.consumed));
                        let n = if complete {
                            left.min(CHUNK)
                        } else if left >= CHUNK {
                            CHUNK
                        } else {
                            if room >= CHUNK {
                                waiting_decode = true;
                            }
                            0
                        };
                        if n == 0 || n > room {
                            break;
                        }
                        s.sent += n;
                        total_n += n;
                    }
                    (total_n > 0).then_some(AudioBatch::Pcm {
                        track,
                        start,
                        frames: total_n,
                    })
                } else {
                    let total_out = decoded.saturating_sub(s.base);
                    let mut packets = Vec::new();
                    loop {
                        let room = WINDOW.saturating_sub(s.sent.saturating_sub(s.consumed));
                        let skip = enc_skip.min(OPUS_FRAME);
                        let max_keep = (OPUS_FRAME - skip) as u64;
                        if complete {
                            let remaining_out = total_out.saturating_sub(s.sent);
                            if remaining_out == 0 {
                                break;
                            }
                            let keep = max_keep.min(remaining_out);
                            if keep > room {
                                break;
                            }
                            let in_at = s.base + enc_read;
                            let in_len = decoded.saturating_sub(in_at).min(OPUS_FRAME as u64);
                            enc_read += in_len;
                            enc_skip -= skip;
                            s.sent += keep;
                            packets.push((in_at, in_len as usize, skip as u16, keep as u16));
                        } else {
                            let avail_in = decoded.saturating_sub(s.base + enc_read);
                            if avail_in < OPUS_FRAME as u64 {
                                if max_keep <= room {
                                    waiting_decode = true;
                                }
                                break;
                            }
                            if max_keep > room {
                                break;
                            }
                            let in_at = s.base + enc_read;
                            enc_read += OPUS_FRAME as u64;
                            enc_skip -= skip;
                            s.sent += max_keep;
                            packets.push((in_at, OPUS_FRAME, skip as u16, max_keep as u16));
                        }
                    }
                    (!packets.is_empty()).then_some(AudioBatch::Opus { track, packets })
                }
            });
            (
                s.seq,
                flush_cmd,
                vol_cmd,
                pause_cmd,
                audio_batch,
                waiting_decode,
            )
        };

        if let Some(ep) = flush_cmd {
            Cmd::Flush(ep).encode(&mut out);
            opus_enc = None;
        }
        if let Some(v) = vol_cmd {
            Cmd::Volume(v).encode(&mut out);
        }
        if let Some(p) = pause_cmd {
            Cmd::Pause(p).encode(&mut out);
        }
        match audio_batch {
            Some(AudioBatch::Pcm {
                track,
                start,
                frames,
            }) => {
                scratch.clear();
                let got = track.copy_frames(start, frames as usize, &mut scratch) as u64;
                let mut off = 0u64;
                while off < got {
                    let n = (got - off).min(CHUNK);
                    let (from, to) = (off as usize * FRAME, (off + n) as usize * FRAME);
                    proto::encode_audio(&mut out, &scratch[from..to]);
                    off += n;
                }
            }
            Some(AudioBatch::Opus { track, packets }) => {
                let enc = opus_enc.get_or_insert_with(proto::new_opus_encoder);
                // After a flush the listener has nothing to play: encoding the
                // whole window takes milliseconds, so send the first packet as
                // soon as it is ready and the rest in growing batches.
                let mut write_at = if flush_cmd.is_some() { 1 } else { usize::MAX };
                for (i, (in_at, in_len, skip, keep)) in packets.into_iter().enumerate() {
                    if i == write_at {
                        write_at *= 2;
                        if stream.write_all(&out).is_err() {
                            return lost(shared, conn);
                        }
                        out.clear();
                        // Another seek has made the rest of these pointless.
                        if Some(shared.lock().epoch) != epoch {
                            break;
                        }
                    }
                    scratch.clear();
                    let got = if in_len > 0 {
                        track.copy_frames(in_at, in_len, &mut scratch)
                    } else {
                        0
                    };
                    for (i, frame) in scratch.as_chunks::<FRAME>().0.iter().take(got).enumerate() {
                        let l = i16::from_le_bytes([frame[0], frame[1]]) as f32 / 32768.0;
                        let r = i16::from_le_bytes([frame[2], frame[3]]) as f32 / 32768.0;
                        opus_in[i * 2] = l;
                        opus_in[i * 2 + 1] = r;
                    }
                    if got < OPUS_FRAME {
                        opus_in[got * 2..OPUS_FRAME * 2].fill(0.0);
                    }
                    match enc.encode(&opus_in, OPUS_FRAME, &mut opus_pkt) {
                        Ok(n) => proto::encode_opus(&mut out, skip, keep, &opus_pkt[..n]),
                        Err(_) => return lost(shared, conn),
                    }
                }
            }
            None => {}
        }

        if out.is_empty() && last_write.elapsed() > Duration::from_secs(1) {
            Cmd::Ping.encode(&mut out);
        }
        if !out.is_empty() {
            if stream.write_all(&out).is_err() {
                return lost(shared, conn);
            }
            last_write = Instant::now();
        }
        let wait = if waiting_decode {
            Duration::from_millis(15)
        } else {
            Duration::from_millis(200)
        };
        shared.wait(seen, wait);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::listen;

    fn tone(seconds: f32) -> Arc<Track> {
        let frames = (seconds * RATE as f32) as usize;
        Track::from_pcm(
            (0..frames * 2)
                .flat_map(|i| ((i % 200) as i16 * 50).to_le_bytes())
                .collect(),
        )
    }

    fn wait_for(what: &str, timeout: Duration, mut done: impl FnMut() -> bool) {
        let start = Instant::now();
        while !done() {
            assert!(start.elapsed() < timeout, "timed out waiting for {what}");
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn connected() -> Player {
        connect_to(listen::spawn_local(true).unwrap())
    }

    fn connect_to(addr: std::net::SocketAddr) -> Player {
        let player = Player::new(vec![addr.to_string()]);
        wait_for("connection", Duration::from_secs(5), || {
            matches!(player.status().link, Link::Connected(_))
        });
        player
    }

    // These run against a real clock on machines that may be busy, so they
    // only assert what scheduling delays cannot break: playback never runs
    // ahead of real time, and a paused playhead does not move.

    fn seconds(frames: u64) -> f64 {
        frames as f64 / RATE as f64
    }

    #[test]
    fn plays_through_in_real_time() {
        let player = connected();
        let start = Instant::now();
        player.load(tone(1.0));
        wait_for("playback to start", Duration::from_secs(5), || {
            player.status().pos > 0
        });
        for _ in 0..20 {
            let status = player.status();
            let elapsed = start.elapsed().as_secs_f64();
            assert!(status.playing);
            assert!(
                seconds(status.pos) <= elapsed + 0.05,
                "playhead at {:.3}s after only {elapsed:.3}s",
                seconds(status.pos)
            );
            thread::sleep(Duration::from_millis(20));
        }

        wait_for("the end", Duration::from_secs(10), || player.status().ended);
        let took = start.elapsed().as_secs_f64();
        assert!(took >= 0.95, "a one-second track finished in {took:.2}s");
        assert_eq!(player.status().pos, RATE as u64);
    }

    #[test]
    fn pause_holds_the_playhead_and_seek_moves_it() {
        let player = connected();
        player.load(tone(10.0));
        wait_for("playback to start", Duration::from_secs(5), || {
            player.status().pos > 0
        });
        player.set_playing(false);
        // The pause reaches the listener a moment later; wait for it to bite.
        let mut held = player.status().pos;
        wait_for("the pause to take effect", Duration::from_secs(5), || {
            thread::sleep(Duration::from_millis(150));
            let now = player.status().pos;
            let still = now == held;
            held = now;
            still
        });
        thread::sleep(Duration::from_millis(300));
        assert_eq!(player.status().pos, held, "playhead moved while paused");

        // Seeking while paused lands exactly and stays there.
        let five = 5 * RATE as u64;
        player.seek(five);
        thread::sleep(Duration::from_millis(200));
        assert_eq!(player.status().pos, five);

        let resumed = Instant::now();
        player.set_playing(true);
        wait_for("playback to resume", Duration::from_secs(5), || {
            player.status().pos > five
        });
        let pos = player.status().pos;
        let elapsed = resumed.elapsed().as_secs_f64();
        assert!(
            seconds(pos - five) <= elapsed + 0.05,
            "moved {:.3}s in {elapsed:.3}s",
            seconds(pos - five)
        );

        // Seeking past the end clamps to it.
        player.seek(u64::MAX);
        let s = player.status();
        assert!(s.ended);
        assert_eq!(s.pos, 10 * RATE as u64);
    }

    #[test]
    fn waits_for_a_listener_and_survives_losing_it() {
        // Nothing is listening here yet.
        let port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let player = Player::new(vec![format!("127.0.0.1:{port}")]);
        player.load(tone(1.0));
        thread::sleep(Duration::from_millis(300));
        let s = player.status();
        assert_eq!(s.link, Link::Waiting(format!("127.0.0.1:{port}")));
        assert_eq!(s.pos, 0, "nothing plays without a listener");
        assert!(!s.ended);

        // A listener that greets us and then vanishes.
        let l = std::net::TcpListener::bind(("127.0.0.1", port)).unwrap();
        let (mut peer, _) = l.accept().unwrap();
        proto::read_hello(&mut peer).unwrap();
        proto::write_hello(&mut peer, "flaky").unwrap();
        wait_for("connection", Duration::from_secs(5), || {
            player.status().link == Link::Connected("flaky".into())
        });
        drop(peer);
        drop(l);
        wait_for("disconnect", Duration::from_secs(5), || {
            matches!(player.status().link, Link::Waiting(_))
        });
    }

    #[test]
    fn sends_audio_without_waiting_for_the_greeting() {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        // The second target would be raced once the first is slow to greet us,
        // but nobody is there.
        let nobody = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().to_string()
        };
        let player = Player::new(vec![l.local_addr().unwrap().to_string(), nobody]);
        player.load(tone(1.0));
        let (mut peer, _) = l.accept().unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        proto::read_hello(&mut peer).unwrap();
        let mut playing = false;
        let mut frames = 0;
        while frames < WINDOW - OPUS_FRAME as u64 {
            match Cmd::read(&mut peer).unwrap() {
                Cmd::Pause(on) => playing = !on,
                Cmd::Flush(_) => frames = 0,
                Cmd::Opus { keep, .. } => frames += keep as u64,
                other => panic!("unexpected {other:?}"),
            }
        }
        assert!(playing);
        assert!(matches!(player.status().link, Link::Waiting(_)));

        thread::sleep(TARGET_STAGGER * 2);
        proto::write_hello(&mut peer, "slow").unwrap();
        wait_for("connection", Duration::from_secs(5), || {
            player.status().link == Link::Connected("slow".into())
        });
        // The epoch carries on: progress on what was sent early counts.
        let epoch = player.shared.lock().epoch;
        let report = Report {
            epoch,
            consumed: 960,
            played: 480,
            volume: 70,
        };
        io::Write::write_all(&mut peer, &report.to_bytes()).unwrap();
        wait_for("the playhead", Duration::from_secs(5), || {
            player.status().pos == 480
        });
        assert_eq!(player.status().volume, Some(70));
    }

    #[test]
    fn tops_the_queue_up_several_packets_at_a_time() {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let player = Player::new(vec![l.local_addr().unwrap().to_string()]);
        let (mut peer, _) = l.accept().unwrap();
        proto::read_hello(&mut peer).unwrap();
        proto::write_hello(&mut peer, "slow").unwrap();
        player.load(tone(5.0));
        // Frames sent until nothing more comes for a while.
        let sent = |stream: &mut TcpStream| {
            let mut frames = 0;
            stream
                .set_read_timeout(Some(Duration::from_millis(400)))
                .unwrap();
            loop {
                match Cmd::read(stream) {
                    Ok(Cmd::Flush(_)) => frames = 0,
                    Ok(Cmd::Opus { keep, .. }) => frames += keep as u64,
                    Ok(_) => {}
                    Err(_) => return frames,
                }
            }
        };
        let queued = sent(&mut peer);
        assert!(queued <= WINDOW && queued + OPUS_FRAME as u64 > WINDOW);

        let epoch = player.shared.lock().epoch;
        let consume = |stream: &mut TcpStream, consumed: u64| {
            let report = Report {
                epoch,
                consumed,
                played: consumed,
                volume: 100,
            };
            io::Write::write_all(stream, &report.to_bytes()).unwrap();
        };
        let slack = WINDOW - queued;
        consume(&mut peer, TOP_UP - slack - 1);
        assert_eq!(sent(&mut peer), 0, "not worth it yet");
        consume(&mut peer, TOP_UP - slack);
        assert_eq!(
            sent(&mut peer),
            TOP_UP / OPUS_FRAME as u64 * OPUS_FRAME as u64
        );
    }

    /// A peer that accepts one connection, stays silent for `wait`, then
    /// greets it as `name` if given, holds it for `hold` and closes it.
    fn slow_peer(name: Option<&'static str>, wait: u64, hold: u64) -> String {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap().to_string();
        thread::spawn(move || {
            let (mut peer, _) = l.accept().unwrap();
            proto::read_hello(&mut peer).unwrap();
            thread::sleep(Duration::from_millis(wait));
            if let Some(name) = name {
                let _ = proto::write_hello(&mut peer, name);
            }
            thread::sleep(Duration::from_millis(hold));
        });
        addr
    }

    #[test]
    fn uses_the_second_target_when_the_first_dies_while_it_is_being_tried() {
        // The second greets only this one connection, so a player that drops
        // it to start over never gets through.
        let first = slow_peer(None, 150, 0);
        let second = slow_peer(Some("second"), 200, 5000);
        let player = Player::new(vec![first, second]);
        wait_for("the second target", Duration::from_secs(5), || {
            player.status().link == Link::Connected("second".into())
        });
    }

    #[test]
    fn a_silent_second_target_does_not_hide_the_loss_of_the_first() {
        let first = slow_peer(Some("first"), 150, 200);
        let second = slow_peer(None, 5000, 0);
        let player = Player::new(vec![first, second]);
        wait_for("the first target", Duration::from_secs(5), || {
            player.status().link == Link::Connected("first".into())
        });
        // Well before the second one's handshake times out.
        wait_for("its loss", Duration::from_millis(1500), || {
            !matches!(player.status().link, Link::Connected(_))
        });
    }

    #[test]
    fn a_seek_replaces_what_was_being_sent() {
        let player = connected();
        player.load(tone(60.0));
        for i in 0..200u64 {
            player.seek(i * 4801);
            thread::sleep(Duration::from_micros(i * 37 % 3000));
        }
        let at = 199 * 4801;
        wait_for(
            "playback from the last seek",
            Duration::from_secs(5),
            || player.status().pos > at,
        );
        assert!(player.status().pos < at + 5 * RATE as u64);
    }

    #[test]
    fn says_when_the_listener_hangs_up_without_a_word() {
        // What an older listener does with a hello it does not understand.
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap().to_string();
        thread::spawn(move || {
            for peer in l.incoming() {
                drop(peer);
            }
        });
        let player = Player::new(vec![addr.clone()]);
        wait_for("the hang-up", Duration::from_secs(5), || {
            player.status().link == Link::HungUp(addr.clone())
        });
    }

    #[test]
    fn volume_is_the_listeners_and_outlives_the_player() {
        let dir = std::env::temp_dir().join(format!("sshound-player-{}", std::process::id()));
        let file = dir.join("volume");
        let addr = listen::spawn_null_saving(file.clone()).unwrap();

        let first = connect_to(addr);
        wait_for("the listener's volume", Duration::from_secs(5), || {
            first.status().volume == Some(100)
        });
        first.set_volume(40);
        assert_eq!(first.status().volume, Some(40), "shown straight away");
        wait_for("the listener to save it", Duration::from_secs(5), || {
            std::fs::read_to_string(&file).is_ok_and(|text| text.trim() == "40")
        });
        thread::sleep(Duration::from_millis(600));
        assert_eq!(first.status().volume, Some(40), "confirmed, not undone");
        drop(first);

        // The next player hears it at the level the last one left.
        let second = connect_to(addr);
        wait_for("the saved volume", Duration::from_secs(5), || {
            second.status().volume == Some(40)
        });
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn races_fallback_target_without_waiting_out_stalled_first_target() {
        // First target accepts TCP but never responds (simulates silent drop/hang).
        let stalled = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let stalled_addr = stalled.local_addr().unwrap().to_string();
        let _hold = thread::spawn(move || {
            let _accepted = stalled.accept();
            thread::sleep(Duration::from_secs(5));
        });

        let good_addr = listen::spawn_local(true).unwrap().to_string();
        let start = Instant::now();
        let player = Player::new(vec![stalled_addr, good_addr]);
        wait_for("fallback connection", Duration::from_secs(5), || {
            matches!(player.status().link, Link::Connected(_))
        });
        // Must beat the 1500 ms per-target timeout by a wide margin.
        assert!(
            start.elapsed() < Duration::from_millis(800),
            "fallback took {:?} instead of racing",
            start.elapsed()
        );
    }

    #[test]
    fn local_sink_plays_seeks_and_flushes_volume_on_drop() {
        let dir = std::env::temp_dir().join(format!("sshound-local-{}", std::process::id()));
        let file = dir.join("volume");

        let sink = listen::LocalSink::open_null_saving(file.clone()).unwrap();
        let player = Player::local(sink);
        assert_eq!(player.status().volume, Some(100));
        player.load(tone(0.5));
        wait_for("local playback", Duration::from_secs(5), || {
            player.status().pos > 0
        });
        player.set_volume(55);
        // Dropping immediately inside the debounce window must still persist volume.
        drop(player);
        assert_eq!(std::fs::read_to_string(&file).unwrap().trim(), "55");

        let sink2 = listen::LocalSink::open_null_saving(file.clone()).unwrap();
        let player2 = Player::local(sink2);
        assert_eq!(player2.status().volume, Some(55));
        drop(player2);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_short_sound_after_another_plays_in_full_locally() {
        let dir = std::env::temp_dir().join(format!("sshound-short-{}", std::process::id()));
        let sink = listen::LocalSink::open_null_saving(dir.join("volume")).unwrap();
        let player = Player::local(sink);
        for _ in 0..3 {
            let start = Instant::now();
            player.load(tone(0.4));
            wait_for("track end", Duration::from_secs(5), || {
                player.status().ended
            });
            // Not where the sound before it ended, which took 10 ms to notice.
            // An output that fell behind may rush through 200 ms.
            let heard = start.elapsed().as_secs_f64();
            assert!(heard >= 0.15, "over after {heard:.3}s");
        }
        drop(player);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn opus_delivers_exact_frame_counts_for_tiny_and_odd_lengths() {
        let player = connected();
        for frames in [3usize, 900, 10_123] {
            let pcm: Vec<u8> = (0..frames * 2)
                .flat_map(|i| ((i % 200) as i16 * 40).to_le_bytes())
                .collect();
            player.load(Track::from_pcm(pcm));
            wait_for("track end", Duration::from_secs(5), || {
                player.status().ended
            });
            assert_eq!(
                player.status().pos,
                frames as u64,
                "exact frame count mismatch for {frames} frames"
            );
        }
    }

    #[test]
    fn lossless_mode_plays_through_in_real_time() {
        let addr = listen::spawn_local(true).unwrap();
        let player = Player::with_initial(vec![addr.to_string()], None, true);
        wait_for("lossless connection", Duration::from_secs(5), || {
            matches!(player.status().link, Link::Connected(_))
        });
        player.load(tone(0.5));
        wait_for("lossless end", Duration::from_secs(5), || {
            player.status().ended
        });
        assert_eq!(player.status().pos, RATE as u64 / 2);
    }
}
