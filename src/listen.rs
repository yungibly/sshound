//! `sshound listen`: accept players and play what they send.

use std::fs;
use std::io::{self, BufReader, Write};
use std::net::{IpAddr, Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};

use crate::output::{Output, Shared};
use crate::proto::{self, FRAME, OPUS_FRAME, RATE, Report, WireCmd};
use crate::source::{MAX_QUEUE, Source, to_s16};

const MAX_PLAYERS: usize = 8;
const TIMEOUT: Duration = Duration::from_secs(5);
/// Volume in percent until one has been set.
const DEFAULT_VOLUME: u8 = 100;

/// Position report interval during active playback (20 Hz).
const REPORT_INTERVAL: Duration = Duration::from_millis(50);
/// Keepalive report interval while nothing is changing.
const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(500);
/// Coalesce rapid volume adjustments before writing to disk.
const VOLUME_SAVE_DEBOUNCE: Duration = Duration::from_millis(200);

pub struct Opts {
    pub port: u16,
    pub bind: Vec<IpAddr>,
    pub null: bool,
}

#[derive(Clone)]
struct Server {
    name: String,
    null: bool,
    log: bool,
    players: Arc<AtomicUsize>,
    /// Where the volume is kept between players; none when discarding audio.
    volume_file: Option<PathBuf>,
    /// How often to report the playhead during playback.
    report_every: Duration,
}

/// What `receive` leaves for the keeper, which it unparks after each change.
#[derive(Default)]
struct Inbox {
    done: bool,
    pending_volume: Option<(u8, Instant)>,
}

fn lock(inbox: &Mutex<Inbox>) -> MutexGuard<'_, Inbox> {
    inbox.lock().unwrap_or_else(|e| e.into_inner())
}

/// Run the listener in the foreground until killed.
pub fn run(opts: Opts) -> Result<()> {
    let addrs = if opts.bind.is_empty() {
        let tailnet = crate::tailnet::addrs();
        if tailnet.is_empty() {
            eprintln!(
                "no Tailscale address found: listening on localhost only \
                 (reach it with `ssh -R {0}:localhost:{0} …`, or pass --bind)",
                opts.port
            );
        }
        let mut addrs = vec![IpAddr::V4(Ipv4Addr::LOCALHOST)];
        addrs.extend(tailnet);
        addrs
    } else {
        opts.bind
    };

    // Fail now, not on the first connection, if there is nothing to play through.
    Output::open(Arc::new(Source::new()), opts.null).context("cannot open audio output")?;

    let server = Server {
        name: crate::hostname(),
        null: opts.null,
        log: true,
        players: Arc::new(AtomicUsize::new(0)),
        volume_file: volume_file().filter(|_| !opts.null),
        report_every: REPORT_INTERVAL,
    };
    let mut threads = Vec::new();
    for ip in addrs {
        let addr = SocketAddr::new(ip, opts.port);
        let listener =
            TcpListener::bind(addr).with_context(|| format!("cannot listen on {addr}"))?;
        eprintln!("listening on {addr}");
        let server = server.clone();
        threads.push(thread::spawn(move || accept(listener, server)));
    }
    for t in threads {
        let _ = t.join();
    }
    Ok(())
}

/// Direct in-process audio sink for local playback (`--here` or fallback),
/// bypassing TCP framing and avoiding double-opening the audio output.
pub struct LocalSink {
    pub source: Shared,
    output: Output,
    null: bool,
    volume_file: Option<PathBuf>,
    idle_since: Option<Instant>,
    output_running: bool,
    last_reopen: Instant,
    pending_volume: Option<(u8, Instant)>,
}

impl LocalSink {
    /// Open local audio output once and load the saved volume.
    pub fn open(null: bool) -> Result<LocalSink> {
        Self::open_with_file(null, volume_file().filter(|_| !null))
    }

    #[cfg(test)]
    pub fn open_null_saving(file: PathBuf) -> Result<LocalSink> {
        Self::open_with_file(true, Some(file))
    }

    fn open_with_file(null: bool, volume_file: Option<PathBuf>) -> Result<LocalSink> {
        let source: Shared = Arc::new(Source::new());
        source.set_volume(load_volume(volume_file.as_deref()));
        let output = Output::open(source.clone(), null)?;
        Ok(LocalSink {
            source,
            output,
            null,
            volume_file,
            idle_since: None,
            output_running: false,
            last_reopen: Instant::now(),
            pending_volume: None,
        })
    }

    pub fn set_volume(&mut self, percent: u8) {
        self.source.set_volume(percent);
        self.pending_volume = Some((percent, Instant::now()));
    }

    /// Keep output device state and debounced volume saves up to date.
    /// Returns the max sleep duration before the next maintenance tick is needed.
    pub fn maintain(&mut self) -> Option<Duration> {
        let mut next_due: Option<Duration> = None;
        if let Some((percent, at)) = self.pending_volume {
            let elapsed = at.elapsed();
            if elapsed >= VOLUME_SAVE_DEBOUNCE {
                self.pending_volume = None;
                if let Some(path) = &self.volume_file {
                    let _ = save_volume(path, percent);
                }
            } else {
                next_due = Some(VOLUME_SAVE_DEBOUNCE - elapsed);
            }
        }

        let wanted = self.source.wants_output();
        let healthy = self.output.healthy();
        if !healthy && self.last_reopen.elapsed() > Duration::from_secs(1) {
            self.last_reopen = Instant::now();
            if let Ok(fresh) = Output::open(self.source.clone(), self.null) {
                self.output = fresh;
                self.output_running = false;
            }
        }
        if wanted {
            self.idle_since = None;
            self.output.set_running(true);
            self.output_running = true;
        } else if self.idle_since.get_or_insert_with(Instant::now).elapsed()
            > Duration::from_secs(1)
        {
            self.output.set_running(false);
            self.output_running = false;
        }

        if wanted || self.output_running || !healthy {
            // As often as the listener reports, but twice that when the player
            // is about to see playback start or a track end.
            let steady =
                self.source.report().played > 0 && self.source.queued() > RATE as usize / 10;
            let active = if steady {
                REPORT_INTERVAL
            } else {
                REPORT_INTERVAL / 2
            };
            next_due = Some(next_due.map_or(active, |d| d.min(active)));
        }
        next_due
    }

    pub fn flush_volume(&mut self) {
        if let Some((percent, _)) = self.pending_volume.take()
            && let Some(path) = &self.volume_file
        {
            let _ = save_volume(path, percent);
        }
    }
}

impl Drop for LocalSink {
    fn drop(&mut self) {
        self.flush_volume();
    }
}

/// Start a private listener on localhost for playing on this machine.
#[cfg(test)]
pub fn spawn_local(null: bool) -> Result<SocketAddr> {
    // The same volume as `sshound listen` keeps, so that playing here sounds
    // the same as playing from elsewhere.
    spawn_private(null, volume_file().filter(|_| !null))
}

/// A private listener that discards the audio but keeps its volume in `file`.
#[cfg(test)]
pub fn spawn_null_saving(file: PathBuf) -> Result<SocketAddr> {
    spawn_private(true, Some(file))
}

#[cfg(test)]
fn spawn_private(null: bool, volume_file: Option<PathBuf>) -> Result<SocketAddr> {
    Output::open(Arc::new(Source::new()), null)?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    let server = Server {
        name: "this machine".into(),
        null,
        log: false,
        players: Arc::new(AtomicUsize::new(0)),
        volume_file,
        report_every: REPORT_INTERVAL,
    };
    thread::spawn(move || accept(listener, server));
    Ok(addr)
}

fn accept(listener: TcpListener, server: Server) {
    for stream in listener.incoming() {
        let Ok(stream) = stream else {
            thread::sleep(Duration::from_millis(100));
            continue;
        };
        let server = server.clone();
        thread::spawn(move || {
            if server.players.fetch_add(1, Ordering::SeqCst) < MAX_PLAYERS {
                let peer = stream
                    .peer_addr()
                    .map(|a| a.ip().to_string())
                    .unwrap_or_default();
                if let Err(e) = serve(stream, &server)
                    && server.log
                {
                    eprintln!("{peer}: {e:#}");
                }
            }
            server.players.fetch_sub(1, Ordering::SeqCst);
        });
    }
}

fn serve(mut stream: TcpStream, server: &Server) -> Result<()> {
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(TIMEOUT))?;
    stream.set_write_timeout(Some(TIMEOUT))?;
    let peer = match proto::read_hello(&mut stream) {
        Ok(peer) => peer,
        // Gone without a word: a player checking that we are here.
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
        Err(e) => return Err(e.into()),
    };

    let source: Shared = Arc::new(Source::new());
    // Read afresh for every player: another process may have changed it.
    source.set_volume(load_volume(server.volume_file.as_deref()));
    let output = Output::open(source.clone(), server.null).context("cannot open audio output")?;
    proto::write_hello(&mut stream, &server.name)?;
    if server.log {
        eprintln!("+ {peer}");
    }

    let inbox = Arc::new(Mutex::new(Inbox::default()));
    let keeper = {
        let (stream, source, inbox, server) = (
            stream.try_clone()?,
            source.clone(),
            inbox.clone(),
            server.clone(),
        );
        thread::spawn(move || keep(stream, source, output, server, inbox))
    };
    source.set_keeper(keeper.thread().clone());
    let result = receive(&mut stream, &source, &inbox, keeper.thread());
    lock(&inbox).done = true;
    keeper.thread().unpark();
    let _ = keeper.join();
    if server.log {
        eprintln!("- {peer}");
    }
    result
}

/// Apply the player's commands until it goes away.
fn receive(
    stream: &mut TcpStream,
    source: &Shared,
    inbox: &Mutex<Inbox>,
    keeper: &Thread,
) -> Result<()> {
    let mut reader = BufReader::with_capacity(16 * 1024, stream);
    let mut scratch = Vec::with_capacity(4096);
    let mut opus_dec = None;
    let mut opus_f32 = vec![0.0f32; OPUS_FRAME * 2];
    let mut opus_frames = vec![[0i16; 2]; OPUS_FRAME];
    loop {
        let cmd = match WireCmd::read(&mut reader, &mut scratch) {
            Ok(cmd) => cmd,
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                anyhow::bail!("timed out")
            }
            Err(e) => return Err(e.into()),
        };
        match cmd {
            WireCmd::Audio(mut pcm) => {
                // A well-behaved player never gets close to this; just stop reading until
                // there is room.
                let waiting = Instant::now();
                while !pcm.is_empty() {
                    while source.queued() > MAX_QUEUE {
                        anyhow::ensure!(waiting.elapsed() < Duration::from_secs(60), "queue stuck");
                        thread::sleep(Duration::from_millis(5));
                    }
                    let pushed = source.push(pcm);
                    if pushed == 0 {
                        anyhow::ensure!(waiting.elapsed() < Duration::from_secs(60), "queue stuck");
                        thread::sleep(Duration::from_millis(5));
                    } else {
                        pcm = &pcm[pushed * FRAME..];
                    }
                }
            }
            WireCmd::Opus { skip, keep, data } => {
                let dec = opus_dec.get_or_insert_with(proto::new_opus_decoder);
                let decoded = dec
                    .decode(data, OPUS_FRAME, &mut opus_f32)
                    .map_err(|e| anyhow::anyhow!("opus decode failed: {e:?}"))?;
                let start = (skip as usize).min(decoded);
                let end = (start + keep as usize).min(decoded);
                let kept = &opus_f32.as_chunks::<2>().0[start..end];
                for (out, &[l, r]) in opus_frames.iter_mut().zip(kept) {
                    *out = [to_s16(l), to_s16(r)];
                }
                let waiting = Instant::now();
                let mut slice = &opus_frames[..kept.len()];
                while !slice.is_empty() {
                    while source.queued() > MAX_QUEUE {
                        anyhow::ensure!(waiting.elapsed() < Duration::from_secs(60), "queue stuck");
                        thread::sleep(Duration::from_millis(5));
                    }
                    let pushed = source.push_frames(slice);
                    if pushed == 0 {
                        anyhow::ensure!(waiting.elapsed() < Duration::from_secs(60), "queue stuck");
                        thread::sleep(Duration::from_millis(5));
                    } else {
                        slice = &slice[pushed..];
                    }
                }
            }
            WireCmd::Flush(epoch) => {
                source.flush(epoch);
                opus_dec = None;
                keeper.unpark();
            }
            WireCmd::Pause(on) => {
                source.set_paused(on);
                keeper.unpark();
            }
            WireCmd::Volume(v) => {
                source.set_volume(v);
                lock(inbox).pending_volume = Some((v, Instant::now()));
                keeper.unpark();
            }
            WireCmd::Ping => {}
        }
    }
}

/// Report the playhead back to the player, persist debounced volume changes,
/// and keep the output device in step with what is wanted: running while there
/// is something to play, stopped after a moment of pause, reopened if it breaks.
fn keep(
    mut stream: TcpStream,
    source: Shared,
    mut output: Output,
    server: Server,
    inbox: Arc<Mutex<Inbox>>,
) {
    let mut last = Report::default();
    let mut last_sent: Option<Instant> = None;
    let mut idle_since: Option<Instant> = None;
    let mut output_running = false;
    let mut last_reopen = Instant::now();
    let mut save_failed = false;

    let mut flush_volume = |percent: u8| {
        if let Some(path) = &server.volume_file
            && let Err(e) = save_volume(path, percent)
            && server.log
            && !save_failed
        {
            save_failed = true;
            eprintln!("cannot save the volume in {}: {e}", path.display());
        }
    };

    loop {
        let (done, pending_volume) = {
            let inbox = lock(&inbox);
            (inbox.done, inbox.pending_volume)
        };

        // Persist volume after a brief quiet period so rapid key repeats don't
        // hammer the filesystem, and always flush before exiting.
        let mut volume_due = None;
        if let Some((percent, at)) = pending_volume {
            let elapsed = at.elapsed();
            if done || elapsed >= VOLUME_SAVE_DEBOUNCE {
                lock(&inbox)
                    .pending_volume
                    .take_if(|pending| *pending == (percent, at));
                flush_volume(percent);
            } else {
                volume_due = Some(VOLUME_SAVE_DEBOUNCE - elapsed);
            }
        }

        if done {
            break;
        }

        let report = source.report();
        let wanted = source.wants_output();
        let healthy = output.healthy();

        if !healthy && last_reopen.elapsed() > Duration::from_secs(1) {
            last_reopen = Instant::now();
            if let Ok(fresh) = Output::open(source.clone(), server.null) {
                output = fresh;
                output_running = false;
            }
        }

        if wanted {
            idle_since = None;
            output.set_running(true);
            output_running = true;
        } else if idle_since.get_or_insert_with(Instant::now).elapsed() > Duration::from_secs(1) {
            output.set_running(false);
            output_running = false;
        }

        let now = Instant::now();
        let since_sent = last_sent.map(|t| now.saturating_duration_since(t));
        let urgent = last_sent.is_none()
            || report.epoch != last.epoch
            || report.volume != last.volume
            || (report.played > 0 && last.played == 0)
            || (report != last && source.queued() == 0 && report.played == report.consumed);
        let due_report = report != last && since_sent.is_none_or(|d| d >= server.report_every);
        let due_heartbeat = since_sent.is_none_or(|d| d >= HEARTBEAT_INTERVAL);

        if urgent || due_report || due_heartbeat {
            if stream.write_all(&report.to_bytes()).is_err() {
                break;
            }
            last = report;
            last_sent = Some(now);
        }

        // Compute the longest safe sleep: 50 ms while playing or draining,
        // up to 500 ms (heartbeat) once paused and stopped. `receive` unparks us
        // when it handles a command, and `source` when the first frame of an
        // epoch or the last one queued has been heard.
        let mut wait = match last_sent {
            Some(t) => HEARTBEAT_INTERVAL.saturating_sub(t.elapsed()),
            None => server.report_every,
        };
        if wanted || output_running || !healthy {
            wait = wait.min(server.report_every);
        }
        if let Some(due) = volume_due {
            wait = wait.min(due);
        }

        thread::park_timeout(wait);
    }
    // Flush any volume change that was still inside the debounce window when
    // the connection broke.
    let pending = lock(&inbox).pending_volume.take();
    if let Some((percent, _)) = pending {
        flush_volume(percent);
    }
    // Unblocks `receive` if we are the one giving up.
    let _ = stream.shutdown(Shutdown::Both);
}

/// Where the volume is kept, for `sshound listen` and for playing on this
/// machine alike.
fn volume_file() -> Option<PathBuf> {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .filter(|home| home.is_absolute());
    let dir = if cfg!(target_os = "macos") {
        home?.join("Library/Application Support")
    } else {
        match std::env::var_os("XDG_STATE_HOME").map(PathBuf::from) {
            Some(dir) if dir.is_absolute() => dir,
            _ => home?.join(".local/state"),
        }
    };
    Some(dir.join("sshound/volume"))
}

fn load_volume(path: Option<&Path>) -> u8 {
    path.and_then(|path| fs::read_to_string(path).ok())
        .and_then(|text| text.trim().parse::<u8>().ok())
        .map_or(DEFAULT_VOLUME, |percent| percent.min(100))
}

/// Replace the file in one step, so that a reader never sees half of it.
fn save_volume(path: &Path, percent: u8) -> io::Result<()> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    let partial = path.with_extension(format!("{}.partial", std::process::id()));
    fs::write(&partial, format!("{percent}\n"))?;
    fs::rename(&partial, path).inspect_err(|_| {
        let _ = fs::remove_file(&partial);
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::Cmd;

    fn send(stream: &mut TcpStream, cmds: &[Cmd]) {
        let mut out = Vec::new();
        for cmd in cmds {
            cmd.encode(&mut out);
        }
        stream.write_all(&out).unwrap();
    }

    /// Read reports until one satisfies `wanted`.
    fn report_when(stream: &mut TcpStream, wanted: impl Fn(&Report) -> bool) -> Report {
        let start = Instant::now();
        loop {
            let report = Report::read(stream).unwrap();
            if wanted(&report) {
                return report;
            }
            assert!(start.elapsed() < TIMEOUT, "still at {report:?}");
        }
    }

    #[test]
    fn plays_what_a_player_sends_before_it_has_been_greeted() {
        let mut stream = TcpStream::connect(spawn_local(true).unwrap()).unwrap();
        // All in one go, right behind the hello.
        let mut out = Vec::new();
        proto::write_hello(&mut out, "eager").unwrap();
        for cmd in [
            Cmd::Flush(7),
            Cmd::Volume(30),
            Cmd::Pause(false),
            Cmd::Audio(vec![1; 4800 * FRAME]),
        ] {
            cmd.encode(&mut out);
        }
        stream.write_all(&out).unwrap();

        assert_eq!(proto::read_hello(&mut stream).unwrap(), "this machine");
        let heard = report_when(&mut stream, |r| r.played == 4800);
        assert_eq!((heard.epoch, heard.consumed, heard.volume), (7, 4800, 30));
    }

    #[test]
    fn reports_the_first_frames_heard_after_a_seek_at_once() {
        // With no regular reports, the next one after a seek's own would be the
        // heartbeat, half a second in.
        let server = Server {
            name: "listener".into(),
            null: true,
            log: false,
            players: Arc::new(AtomicUsize::new(0)),
            volume_file: None,
            report_every: Duration::from_secs(60),
        };
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        thread::spawn(move || accept(listener, server));

        let mut stream = TcpStream::connect(addr).unwrap();
        proto::write_hello(&mut stream, "seeker").unwrap();
        proto::read_hello(&mut stream).unwrap();
        send(&mut stream, &[Cmd::Pause(false)]);
        let mut first: Vec<u64> = (1..=5)
            .map(|epoch| {
                let audio = Cmd::Audio(vec![0; 48_000 * FRAME]);
                send(&mut stream, &[Cmd::Flush(epoch), audio]);
                report_when(&mut stream, |r| r.epoch == epoch && r.played > 0).played
            })
            .collect();
        first.sort();
        // A few ms, but leave a busy machine plenty of time to get to it.
        assert!(first[2] <= 12_000, "first reported at {first:?} frames");
    }

    #[test]
    fn volume_survives_in_a_file() {
        let dir = std::env::temp_dir().join(format!("sshound-volume-{}", std::process::id()));
        let path = dir.join("state/sshound/volume");
        assert_eq!(
            load_volume(Some(&path)),
            DEFAULT_VOLUME,
            "nothing saved yet"
        );
        assert_eq!(load_volume(None), DEFAULT_VOLUME);

        save_volume(&path, 35).unwrap();
        assert_eq!(load_volume(Some(&path)), 35);
        save_volume(&path, 80).unwrap();
        assert_eq!(load_volume(Some(&path)), 80);
        assert_eq!(fs::read_dir(path.parent().unwrap()).unwrap().count(), 1);

        fs::write(&path, "loud\n").unwrap();
        assert_eq!(load_volume(Some(&path)), DEFAULT_VOLUME);
        fs::write(&path, "-3").unwrap();
        assert_eq!(load_volume(Some(&path)), DEFAULT_VOLUME);
        fs::remove_dir_all(&dir).unwrap();
    }
}
