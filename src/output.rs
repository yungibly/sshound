//! Where the listener's audio goes: the default output device on macOS, a
//! `pw-cat`/`aplay` child process elsewhere, or nowhere at all (`--null`).

use std::io::Write;
use std::iter;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use std::vec;

use anyhow::{Context, Result};

use crate::proto::{FRAME, RATE};
use crate::source::{Source, to_s16};

pub type Shared = Arc<Source>;

pub struct Output(Inner);

enum Inner {
    Pump(Pump),
    #[cfg(target_os = "macos")]
    Device(mac::Device),
}

impl Output {
    pub fn open(source: Shared, null: bool) -> Result<Output> {
        if null {
            return Ok(Output(Inner::Pump(Pump::start(source, None)?)));
        }
        #[cfg(target_os = "macos")]
        return Ok(Output(Inner::Device(mac::Device::open(source)?)));
        #[cfg(not(target_os = "macos"))]
        return Ok(Output(Inner::Pump(Pump::start(source, Some(&PLAYERS))?)));
    }

    /// Start or stop pulling audio. A stopped output lets the device (and the
    /// machine) go idle while playback is paused.
    pub fn set_running(&mut self, on: bool) {
        match &mut self.0 {
            Inner::Pump(p) => p.set_running(on),
            #[cfg(target_os = "macos")]
            Inner::Device(d) => d.set_running(on),
        }
    }

    /// False once the output has broken and needs to be reopened.
    pub fn healthy(&self) -> bool {
        match &self.0 {
            Inner::Pump(p) => !p.failed.load(Ordering::Relaxed),
            #[cfg(target_os = "macos")]
            Inner::Device(d) => d.healthy(),
        }
    }
}

/// Programs that play raw 48 kHz stereo s16le from their stdin.
struct Players {
    /// With their arguments, in order of preference. Which of them work here is
    /// not known before they are tried (see `Pipe`).
    list: &'static [(&'static str, &'static [&'static str])],
    /// The one that worked last.
    worked: Mutex<Option<usize>>,
}

#[cfg(not(target_os = "macos"))]
static PLAYERS: Players = Players {
    list: &[
        (
            "pw-cat",
            &[
                "--playback",
                "--raw",
                "--format",
                "s16",
                "--rate",
                "48000",
                "--channels",
                "2",
                "--latency",
                "30ms",
                "-",
            ],
        ),
        // Before PipeWire 1.4 there was no `--raw`: `-` alone implied it.
        (
            "pw-cat",
            &[
                "--playback",
                "--format",
                "s16",
                "--rate",
                "48000",
                "--channels",
                "2",
                "--latency",
                "30ms",
                "-",
            ],
        ),
        (
            "aplay",
            &[
                "-q", "-t", "raw", "-f", "S16_LE", "-r", "48000", "-c", "2", "-B", "60000", "-",
            ],
        ),
    ],
    worked: Mutex::new(None),
};
const _: () = assert!(RATE == 48_000, "what the players are told");

impl Players {
    /// Which to try, in what order. Once a program has worked, those after it are
    /// left alone: `aplay` could take the sound card while PipeWire restarts, and
    /// keep it.
    fn tries(&self) -> Vec<usize> {
        let all = 0..self.list.len();
        let Some(worked) = *self.worked.lock().unwrap_or_else(|e| e.into_inner()) else {
            return all.collect();
        };
        let others =
            all.filter(|&i| i != worked && (i < worked || self.list[i].0 == self.list[worked].0));
        iter::once(worked).chain(others).collect()
    }

    /// Start the first of `tries` that is installed, leaving those after it.
    fn start(&self, tries: &mut vec::IntoIter<usize>) -> Option<(usize, Child, ChildStdin)> {
        tries.find_map(|i| {
            let (program, args) = self.list[i];
            let mut child = Command::new(program)
                .args(args)
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .ok()?;
            let stdin = child.stdin.take()?;
            Some((i, child, stdin))
        })
    }
}

/// The way to a player. One that does not know its arguments, or finds no sound
/// server, quits soon after it is started. The next one then gets to play all that
/// was meant for it.
struct Pipe {
    players: &'static Players,
    playing: usize,
    /// Those left to try after it.
    tries: vec::IntoIter<usize>,
    stdin: ChildStdin,
    /// What the player has been given, until that is enough to say that it works.
    trial: Option<Vec<u8>>,
}

impl Pipe {
    /// How much audio a player takes only if it works (1 s): several times what
    /// fits in the pipe to it.
    const TRIAL: usize = RATE as usize * FRAME;

    fn open(players: &'static Players) -> Result<(Child, Pipe)> {
        let mut tries = players.tries().into_iter();
        let (playing, child, stdin) = players
            .start(&mut tries)
            .context("no audio player found (needs pw-cat or aplay)")?;
        let pipe = Pipe {
            players,
            playing,
            tries,
            stdin,
            trial: Some(Vec::new()),
        };
        Ok((child, pipe))
    }

    /// False if the player has quit.
    fn write(&mut self, bytes: &[u8]) -> bool {
        if let Some(trial) = &mut self.trial {
            trial.extend_from_slice(bytes);
        }
        if self.stdin.write_all(bytes).is_err() {
            return false;
        }
        if self.trial.as_ref().is_some_and(|t| t.len() >= Pipe::TRIAL) {
            self.trial = None;
            *(self.players.worked.lock()).unwrap_or_else(|e| e.into_inner()) = Some(self.playing);
        }
        true
    }

    /// Move on to the next player. Says when, and how much it was given at once to
    /// catch up on. `None` if there is none left, or the last one did work for a
    /// while.
    fn fall_back(&mut self, ctrl: &Mutex<PumpCtrl>) -> Option<(Instant, usize)> {
        let trial = self.trial.as_ref()?;
        loop {
            // Held until the new child is in place, for `drop` to find it.
            let mut state = lock(ctrl);
            if state.stop {
                return None;
            }
            state.end_child();
            let started = Instant::now();
            let (playing, child, stdin) = self.players.start(&mut self.tries)?;
            state.child = Some(child);
            drop(state);
            (self.playing, self.stdin) = (playing, stdin);
            if self.stdin.write_all(trial).is_ok() {
                return Some((started, trial.len()));
            }
        }
    }
}

struct PumpCtrl {
    run: bool,
    stop: bool,
    /// The player, if there is one.
    child: Option<Child>,
}

impl PumpCtrl {
    fn end_child(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn lock(ctrl: &Mutex<PumpCtrl>) -> MutexGuard<'_, PumpCtrl> {
    ctrl.lock().unwrap_or_else(|e| e.into_inner())
}

/// Pulls from the source in real time and writes s16le to a player, if any.
struct Pump {
    ctrl: Arc<(Mutex<PumpCtrl>, Condvar)>,
    failed: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Pump {
    fn start(source: Shared, players: Option<&'static Players>) -> Result<Pump> {
        let (child, mut pipe) = players.map(Pipe::open).transpose()?.unzip();
        let ctrl = Arc::new((
            Mutex::new(PumpCtrl {
                run: false,
                stop: false,
                child,
            }),
            Condvar::new(),
        ));
        let failed = Arc::new(AtomicBool::new(false));
        let (ctrl2, failed2) = (ctrl.clone(), failed.clone());

        let thread = thread::spawn(move || {
            const TICK: Duration = Duration::from_millis(10);
            let frames = RATE as usize / 100;
            // A rough figure for what sits between our pipe and the speakers.
            let latency = if pipe.is_some() {
                RATE as u64 * 60 / 1000
            } else {
                0
            };
            let mut samples = vec![0f32; frames * 2];
            let mut bytes = vec![0u8; frames * 4];
            let mut due = Instant::now();
            // Ticks for which a new player already has the audio.
            let mut backlog = 0;

            loop {
                {
                    let (ctrl, cv) = &*ctrl2;
                    let mut state = lock(ctrl);
                    if state.stop {
                        break;
                    }
                    if !state.run {
                        while !state.run && !state.stop {
                            state = cv.wait(state).unwrap_or_else(|e| e.into_inner());
                        }
                        if state.stop {
                            break;
                        }
                        due = Instant::now();
                    }
                }

                if backlog > 0 {
                    backlog -= 1;
                } else {
                    source.fill(&mut samples, 2, RATE, latency);
                    if let Some(pipe) = &mut pipe {
                        for (out, &s) in bytes.as_chunks_mut::<2>().0.iter_mut().zip(&samples) {
                            *out = to_s16(s).to_le_bytes();
                        }
                        if !pipe.write(&bytes) {
                            let Some((started, given)) = pipe.fall_back(&ctrl2.0) else {
                                failed2.store(true, Ordering::Relaxed);
                                break;
                            };
                            due = started;
                            // It starts at once on that much audio, so stay
                            // ahead by what it would have waited for.
                            let ahead = 1 + latency as usize / frames;
                            backlog = (given / bytes.len()).saturating_sub(ahead);
                        }
                    }
                }
                due += TICK;
                let now = Instant::now();
                if due > now {
                    thread::sleep(due - now);
                } else if backlog == 0 && now - due > Duration::from_millis(200) {
                    due = now; // fell far behind (machine was suspended): don't burst
                }
            }
        });

        Ok(Pump {
            ctrl,
            failed,
            thread: Some(thread),
        })
    }

    fn set_running(&self, on: bool) {
        let (ctrl, cv) = &*self.ctrl;
        let mut state = lock(ctrl);
        if state.run != on {
            state.run = on;
            if on {
                cv.notify_one();
            }
        }
    }
}

impl Drop for Pump {
    fn drop(&mut self) {
        {
            let (ctrl, cv) = &*self.ctrl;
            let mut state = lock(ctrl);
            state.stop = true;
            // Unblocks the thread if it is stuck writing to it.
            state.end_child();
            cv.notify_one();
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

#[cfg(target_os = "macos")]
mod mac {
    use super::*;
    use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};

    pub struct Device {
        stream: cpal::Stream,
        failed: Arc<AtomicBool>,
        running: bool,
    }

    impl Device {
        /// Open the system default output at whatever format it is already
        /// running, so nothing about the hardware is reconfigured.
        pub fn open(source: Shared) -> Result<Device> {
            let device = cpal::default_host()
                .default_output_device()
                .context("no audio output device")?;
            let config = device.default_output_config()?.config();
            let channels = config.channels as usize;
            let rate = config.sample_rate;

            let failed = Arc::new(AtomicBool::new(false));
            let flag = failed.clone();
            let stream = device.build_output_stream(
                config,
                move |data: &mut [f32], info: &cpal::OutputCallbackInfo| {
                    let ts = info.timestamp();
                    let ahead = ts.playback.saturating_duration_since(ts.callback);
                    let latency = (ahead.as_secs_f64() * rate as f64) as u64;
                    source.fill(data, channels, rate, latency);
                },
                move |err: cpal::Error| match err.kind() {
                    // The stream carries on through these (it follows the
                    // default device by itself).
                    cpal::ErrorKind::DeviceChanged
                    | cpal::ErrorKind::Xrun
                    | cpal::ErrorKind::RealtimeDenied => {}
                    _ => flag.store(true, Ordering::Relaxed),
                },
                None,
            )?;
            Ok(Device {
                stream,
                failed,
                running: false,
            })
        }

        pub fn set_running(&mut self, on: bool) {
            if on == self.running {
                return;
            }
            let result = if on {
                self.stream.play()
            } else {
                self.stream.pause()
            };
            match result {
                Ok(()) => self.running = on,
                Err(_) => self.failed.store(true, Ordering::Relaxed),
            }
        }

        pub fn healthy(&self) -> bool {
            !self.failed.load(Ordering::Relaxed)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two seconds of audio, ready to play.
    fn source() -> Shared {
        let source = Source::new();
        let pcm: Vec<u8> = (0..RATE as usize * 4)
            .flat_map(|i| ((i % 20_011) as i16).to_le_bytes())
            .collect();
        let mut rest = pcm.as_slice();
        while !rest.is_empty() {
            match source.push(rest) {
                0 => break,
                frames => rest = &rest[frames * FRAME..],
            }
        }
        source.set_paused(false);
        Arc::new(source)
    }

    fn sh(script: &str) -> (&'static str, &'static [&'static str]) {
        ("sh", vec!["-c", &*script.to_string().leak()].leak())
    }

    fn players(list: Vec<(&'static str, &'static [&'static str])>) -> &'static Players {
        Box::leak(Box::new(Players {
            list: list.leak(),
            worked: Mutex::new(None),
        }))
    }

    fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
        let start = Instant::now();
        while !done() {
            assert!(start.elapsed() < Duration::from_secs(10), "no {what}");
            thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn a_player_that_works_gets_all_that_others_failed_to_play() {
        let file = std::env::temp_dir().join(format!("sshound-output-{}", std::process::id()));
        let players = players(vec![
            ("sshound-has-no-such-player", &[]),
            sh("exit 1"),
            sh("head -c 5000 >/dev/null; exit 1"),
            sh(&format!("exec cat >'{}'", file.display())),
            sh("exit 1"),
        ]);
        let mut output = Output(Inner::Pump(Pump::start(source(), Some(players)).unwrap()));
        output.set_running(true);
        wait_for("working player", || {
            *players.worked.lock().unwrap() == Some(3)
        });
        assert!(output.healthy());
        drop(output);

        let heard = std::fs::read(&file).unwrap();
        std::fs::remove_file(&file).unwrap();
        assert!(heard.len() >= Pipe::TRIAL / 2, "{} bytes", heard.len());
        let (source, mut samples) = (source(), [0.0; 960]);
        for (i, tick) in heard.as_chunks::<{ 960 * 2 }>().0.iter().enumerate() {
            source.fill(&mut samples, 2, RATE, 2880);
            let want: Vec<u8> = (samples.iter())
                .flat_map(|&s| to_s16(s).to_le_bytes())
                .collect();
            assert!(want == tick, "tick {i} is not what was to be played");
        }
    }

    #[test]
    fn output_breaks_when_no_player_works() {
        let players = players(vec![sh("exit 1"), sh("read line; exit 1")]);
        let mut output = Output(Inner::Pump(Pump::start(source(), Some(players)).unwrap()));
        output.set_running(true);
        wait_for("failure", || !output.healthy());
        assert_eq!(*players.worked.lock().unwrap(), None);
    }

    #[test]
    fn a_player_that_has_worked_is_not_given_up_on() {
        let players = players(vec![
            sh("exit 1"),
            sh(&format!("head -c {} >/dev/null", Pipe::TRIAL + 20_000)),
            sh("cat >/dev/null"),
        ]);
        let mut output = Output(Inner::Pump(Pump::start(source(), Some(players)).unwrap()));
        output.set_running(true);
        // To be opened again, starting with the same one.
        wait_for("failure", || !output.healthy());
        assert_eq!(*players.worked.lock().unwrap(), Some(1));
    }

    #[test]
    fn programs_after_one_that_worked_are_left_alone() {
        let players = players(vec![("new", &[]), ("new", &["old way"]), ("last", &[])]);
        for (worked, tries) in [
            (None, vec![0, 1, 2]),
            (Some(0), vec![0, 1]),
            (Some(1), vec![1, 0]),
            (Some(2), vec![2, 0, 1]),
        ] {
            *players.worked.lock().unwrap() = worked;
            assert_eq!(players.tries(), tries);
        }
    }

    #[test]
    fn needs_some_player_to_be_installed() {
        let players = players(vec![("sshound-has-no-such-player", &[])]);
        assert!(Pump::start(source(), Some(players)).is_err());
    }
}
