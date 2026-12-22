//! The terminal interface: a bar waveform with transport controls under it,
//! and as little else as possible.

use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::mpsc::{RecvTimeoutError, TryRecvError};
use std::time::{Duration, Instant};

use anyhow::Result;
use ratatui::buffer::Buffer;
use ratatui::crossterm::event::{
    self, DisableMouseCapture, EnableMouseCapture, Event, KeyCode, KeyEvent, KeyEventKind,
    KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
};
use ratatui::crossterm::execute;
use ratatui::layout::{Alignment, Position, Rect, Size};
use ratatui::style::{Color, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Paragraph, Wrap};
use ratatui::{DefaultTerminal, Frame};

use crate::decode::{self, DecodeJob, Track};
use crate::player::{Link, Player, Status};
use crate::proto::RATE;

// Colours come from the 256-colour palette so they look the same in every
// terminal, including ones without truecolor. `Reset` is the terminal's own
// foreground, which stays readable on light and dark backgrounds alike.
const PLAYED: Color = Color::Indexed(208);
const HEAD: Color = Color::Reset;
const AHEAD: Color = Color::Indexed(240);
const DIM: Color = Color::Indexed(245);
const FAINT: Color = Color::Indexed(240);
const WARN: Color = Color::Indexed(179);
const BAD: Color = Color::Indexed(203);

const MAX_WIDTH: u16 = 160;
const MAX_WAVE_ROWS: u16 = 12;
/// How long the volume stays lit after a change.
const VOLUME_SHOWN: Duration = Duration::from_millis(1500);

/// One-eighth steps of a cell, filled from the bottom.
const EIGHTHS: [&str; 9] = [" ", "▁", "▂", "▃", "▄", "▅", "▆", "▇", "█"];

#[derive(Clone, Copy, PartialEq)]
enum Act {
    Prev,
    Back,
    Toggle,
    Forward,
    Next,
}

/// How long to wait for a decode at a time, between looks at the keyboard.
const LOADING_POLL: Duration = Duration::from_millis(16);

/// How often to redraw the waveform while a long track is still decoding.
const WAVE_REFRESH: Duration = Duration::from_millis(100);

/// What is on screen, as far as deciding whether to redraw goes.
#[derive(PartialEq)]
struct Picture {
    size: Size,
    file: usize,
    load: u64,
    view: std::mem::Discriminant<View>,
    clock: (u64, u8),
    total_clock: (u64, u8),
    wave_rev: u64,
    head: usize,
    playing: bool,
    link: Link,
    /// The level, and whether it is lit.
    volume: Option<(u8, bool)>,
}

/// Numeric key matching what `clock(frames, total)` renders, without allocating.
fn clock_key(frames: u64, total: u64) -> (u64, u8) {
    let rate = RATE as u64;
    let secs = frames / rate;
    if total > 0 && total < 10 * rate {
        (secs, (frames % rate * 10 / rate) as u8)
    } else {
        (secs, u8::MAX)
    }
}

enum View {
    Loading,
    Ready(Arc<Track>),
    Failed(String),
}

enum PrefetchState {
    Decoding(DecodeJob),
    Ready(Arc<Track>),
    Failed(String),
}

struct Prefetch {
    idx: usize,
    state: PrefetchState,
}

impl Drop for Prefetch {
    fn drop(&mut self) {
        if let PrefetchState::Ready(track) = &self.state {
            track.cancel();
        }
    }
}

struct App {
    files: Vec<PathBuf>,
    idx: usize,
    /// Which way we were moving through the files, to skip unplayable ones.
    direction: isize,
    view: View,
    player: Player,
    /// This machine's name, when the sound comes out of its own speakers
    /// rather than being sent to a listener.
    here: Option<String>,
    volume_changed: Option<Instant>,
    active_job: Option<DecodeJob>,
    prefetch: Option<Prefetch>,
    load_id: u64,
    bars: Vec<f32>,
    bars_version: u64,
    wave_rev: u64,
    last_wave_refresh: Instant,
    // Where things were last drawn, for the mouse.
    wave: Rect,
    buttons: Vec<(Rect, Act)>,
    scrubbing: bool,
    quit: bool,
}

/// `here` is this machine's name if `player` plays through its own speakers.
/// `first` is the decode of `files[0]`, already under way.
pub fn run(
    files: Vec<PathBuf>,
    player: Player,
    here: Option<String>,
    first: DecodeJob,
) -> Result<()> {
    let mut terminal = ratatui::init();
    // ratatui's panic hook restores the screen; make sure the mouse goes back too.
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let _ = execute!(io::stdout(), DisableMouseCapture);
        hook(info);
    }));
    let _ = execute!(io::stdout(), EnableMouseCapture);

    let mut app = App {
        files,
        idx: 0,
        direction: 1,
        view: View::Loading,
        player,
        here,
        volume_changed: None,
        active_job: Some(first),
        prefetch: None,
        load_id: 0,
        bars: Vec::new(),
        bars_version: 0,
        wave_rev: 0,
        last_wave_refresh: Instant::now(),
        wave: Rect::default(),
        buttons: Vec::new(),
        scrubbing: false,
        quit: false,
    };
    let result = app.run(&mut terminal);
    app.cancel_background();

    let _ = execute!(io::stdout(), DisableMouseCapture);
    ratatui::restore();
    result
}

impl App {
    fn cancel_background(&mut self) {
        self.active_job = None;
        self.prefetch = None;
        if let View::Ready(track) = &self.view {
            track.cancel();
        }
    }

    fn run(&mut self, terminal: &mut DefaultTerminal) -> Result<()> {
        let mut shown = None;
        let mut cached_seq = None;
        let mut cached_status = self.player.status();
        while !self.quit {
            self.tick();
            // Only clone Status (with its Link String) when Player state changed.
            let seq = self.player.seq();
            if cached_seq != Some(seq) {
                cached_status = self.player.status();
                cached_seq = Some(seq);
            }
            // Redraw only when the picture would differ, so that a paused or
            // slowly moving player sends nothing down the ssh connection.
            let picture = self.picture(terminal.size()?, &cached_status);
            if shown.as_ref() != Some(&picture) {
                terminal.draw(|frame| self.draw(frame, &cached_status))?;
                shown = Some(picture);
            }
            if event::poll(self.poll_interval(&cached_status))? {
                loop {
                    match event::read()? {
                        Event::Key(key) => self.on_key(key),
                        Event::Mouse(mouse) => self.on_mouse(mouse),
                        _ => {}
                    }
                    if !event::poll(Duration::ZERO)? {
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    fn poll_interval(&self, status: &Status) -> Duration {
        if self.active_job.is_some() {
            Duration::ZERO // `tick` does the waiting
        } else if self.volume_lit() {
            Duration::from_millis(16)
        } else if let View::Ready(track) = &self.view {
            let total = track.frames();
            // Look often when tenths are shown, and when the next file is due.
            let ending = total.saturating_sub(status.pos) < RATE as u64 / 4;
            if status.playing && total > 0 && (ending || total < 10 * RATE as u64) {
                Duration::from_millis(16)
            } else if status.playing || !track.is_complete() {
                Duration::from_millis(50)
            } else {
                Duration::from_millis(250)
            }
        } else {
            Duration::from_millis(250)
        }
    }

    fn open(&mut self, idx: usize) {
        if let View::Ready(old) = &self.view {
            old.cancel();
        }
        self.active_job = None;
        self.idx = idx;
        self.bars.clear();
        self.bars_version = 0;
        self.wave_rev = 0;
        self.last_wave_refresh = Instant::now();
        self.player.unload();
        self.load_id += 1;

        // Adopt a matching prefetched track or in-flight prefetch job if available;
        // any mismatched prefetch is dropped here, cancelling its background decode.
        if let Some(mut pref) = self.prefetch.take()
            && pref.idx == idx
        {
            match std::mem::replace(&mut pref.state, PrefetchState::Failed(String::new())) {
                PrefetchState::Ready(track) => {
                    self.player.load(track.clone());
                    self.view = View::Ready(track);
                    return;
                }
                PrefetchState::Decoding(job) => {
                    self.view = View::Loading;
                    self.active_job = Some(job);
                    return;
                }
                PrefetchState::Failed(why) => {
                    if !self.step_to(self.direction) {
                        self.view = View::Failed(why);
                    }
                    return;
                }
            }
        }

        self.view = View::Loading;
        self.active_job = Some(decode::start(&self.files[idx]));
    }

    fn neighbour(&self, step: isize) -> Option<usize> {
        self.idx
            .checked_add_signed(step)
            .filter(|&i| i < self.files.len())
    }

    fn step_to(&mut self, step: isize) -> bool {
        let Some(idx) = self.neighbour(step) else {
            return false;
        };
        self.direction = step;
        self.open(idx);
        true
    }

    fn tick(&mut self) {
        // Wait for the decode here rather than for input, so that playback
        // starts the moment there is something to play. Usually that is soon
        // enough for the waveform to be the first thing on screen.
        if let Some(job) = self.active_job.as_mut() {
            match job.recv_timeout(LOADING_POLL) {
                Ok(Ok(track)) => {
                    self.active_job = None;
                    self.player.load(track.clone());
                    self.view = View::Ready(track);
                    self.last_wave_refresh = Instant::now();
                }
                Ok(Err(e)) => {
                    self.active_job = None;
                    // Skip over things that are not audio when working through a list.
                    if !self.step_to(self.direction) {
                        self.view = View::Failed(format!("{e:#}"));
                    }
                }
                Err(RecvTimeoutError::Disconnected) => {
                    self.active_job = None;
                    if !self.step_to(self.direction) {
                        self.view = View::Failed("decode cancelled".into());
                    }
                }
                Err(RecvTimeoutError::Timeout) => {}
            }
        }

        // Advance any background prefetch of the next track.
        if let Some(pref) = self.prefetch.as_mut()
            && let PrefetchState::Decoding(job) = &mut pref.state
        {
            match job.try_recv() {
                Ok(Ok(track)) => pref.state = PrefetchState::Ready(track),
                Ok(Err(e)) => pref.state = PrefetchState::Failed(format!("{e:#}")),
                Err(TryRecvError::Disconnected) => {
                    pref.state = PrefetchState::Failed("decode cancelled".into());
                }
                Err(TryRecvError::Empty) => {}
            }
        }

        if let View::Ready(track) = &self.view {
            let ver = track.version();
            let complete = track.is_complete();
            if ver != self.wave_rev
                && (complete || self.last_wave_refresh.elapsed() >= WAVE_REFRESH)
            {
                self.wave_rev = ver;
                self.last_wave_refresh = Instant::now();
            }

            // Once the current track finishes decoding, pre-decode the next one
            // in the playlist so `n` and auto-advance are instant.
            if complete
                && self.prefetch.is_none()
                && let Some(next_idx) = self.neighbour(1)
            {
                self.prefetch = Some(Prefetch {
                    idx: next_idx,
                    state: PrefetchState::Decoding(decode::start(&self.files[next_idx])),
                });
            }

            let status = self.player.status();
            if status.ended && status.playing && !self.step_to(1) {
                self.player.set_playing(false);
            }
        }
    }

    /// Everything the next frame depends on.
    fn picture(&self, size: Size, status: &Status) -> Picture {
        let total = self.frames();
        Picture {
            size,
            file: self.idx,
            load: self.load_id,
            view: std::mem::discriminant(&self.view),
            clock: clock_key(status.pos, total),
            total_clock: clock_key(total, total),
            wave_rev: self.wave_rev,
            head: head(status, total, bar_count(wave_width(size.width))),
            playing: status.playing,
            link: status.link.clone(),
            volume: status.volume.map(|v| (v, self.volume_lit())),
        }
    }

    fn volume_lit(&self) -> bool {
        self.volume_changed
            .is_some_and(|at| at.elapsed() < VOLUME_SHOWN)
    }

    fn frames(&self) -> u64 {
        match &self.view {
            View::Ready(track) => track.frames(),
            _ => 0,
        }
    }

    fn act(&mut self, act: Act) {
        let total = self.frames();
        let status = self.player.status();
        // Short sounds get proportionally shorter skips.
        let skip = if total < 30 * RATE as u64 {
            (total / 10).max(1)
        } else {
            5 * RATE as u64
        };
        match act {
            Act::Toggle if total > 0 => {
                if status.ended {
                    self.player.seek(0);
                    self.player.set_playing(true);
                } else {
                    self.player.set_playing(!status.playing);
                }
            }
            Act::Back if total > 0 => self.player.seek(status.pos.saturating_sub(skip)),
            Act::Forward if total > 0 => self.player.seek(status.pos + skip),
            Act::Next => {
                self.step_to(1);
            }
            // From the first file, "previous" restarts it.
            Act::Prev if self.neighbour(-1).is_none() => self.player.seek(0),
            Act::Prev => {
                self.step_to(-1);
            }
            _ => {}
        }
    }

    /// Nudge the volume by `step` percent. Until a listener has said what it
    /// is, there is nothing to nudge.
    fn nudge_volume(&mut self, step: i16) {
        if let Some(volume) = self.player.status().volume {
            let volume = (volume as i16 + step).clamp(0, 100) as u8;
            self.player.set_volume(volume);
            self.volume_changed = Some(Instant::now());
        }
    }

    fn on_key(&mut self, key: KeyEvent) {
        if key.kind == KeyEventKind::Release {
            return;
        }
        match key.code {
            KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => self.quit = true,
            KeyCode::Char('q') => self.quit = true,
            KeyCode::Char(' ') | KeyCode::Enter => self.act(Act::Toggle),
            KeyCode::Left | KeyCode::Char('h') => self.act(Act::Back),
            KeyCode::Right | KeyCode::Char('l') => self.act(Act::Forward),
            KeyCode::Up | KeyCode::Char('k' | '+' | '=') => self.nudge_volume(5),
            KeyCode::Down | KeyCode::Char('j' | '-') => self.nudge_volume(-5),
            KeyCode::Home | KeyCode::Char('0') => self.player.seek(0),
            KeyCode::Char('n') => self.act(Act::Next),
            KeyCode::Char('p') => self.act(Act::Prev),
            _ => {}
        }
    }

    fn on_mouse(&mut self, mouse: MouseEvent) {
        let at = Position::new(mouse.column, mouse.row);
        match mouse.kind {
            MouseEventKind::Down(MouseButton::Left) => {
                if self.wave.contains(at) {
                    self.scrubbing = true;
                    self.seek_to_column(mouse.column);
                } else if let Some(&(_, act)) =
                    self.buttons.iter().find(|(rect, _)| rect.contains(at))
                {
                    self.act(act);
                }
            }
            MouseEventKind::Drag(MouseButton::Left) if self.scrubbing => {
                self.seek_to_column(mouse.column)
            }
            MouseEventKind::Up(_) => self.scrubbing = false,
            _ => {}
        }
    }

    fn seek_to_column(&mut self, column: u16) {
        if self.wave.width == 0 {
            return;
        }
        let column = column.clamp(self.wave.left(), self.wave.right() - 1) - self.wave.left();
        let fraction = (column as f64 + 0.5) / self.wave.width as f64;
        self.player.seek((fraction * self.frames() as f64) as u64);
    }

    fn draw(&mut self, frame: &mut Frame, status: &Status) {
        let area = frame.area();
        self.wave = Rect::default();
        self.buttons.clear();
        if area.width < 28 || area.height < 4 {
            frame.render_widget(Line::styled("window too small", DIM), area);
            return;
        }

        // title / waveform / transport, with blank rows between and around
        // them when there is height to spare.
        let gap = (area.height >= 10) as u16;
        let width = wave_width(area.width);
        let x = area.x + (area.width - width) / 2;
        let chrome = 2 + 2 * gap;
        let wave_rows = (area.height - chrome - 2 * gap).min(MAX_WAVE_ROWS) & !1;
        let mut y = area.y + (area.height - chrome - wave_rows) / 2;
        let row = |y: u16, height: u16| Rect::new(x, y, width, height);

        self.draw_title(frame, row(y, 1), status);
        y += 1 + gap;
        self.draw_wave(frame, row(y, wave_rows), status);
        y += wave_rows + gap;
        self.draw_transport(frame, row(y, 1), status);
    }

    fn draw_title(&self, frame: &mut Frame, area: Rect, status: &Status) {
        let path = &self.files[self.idx];
        let name = path
            .file_name()
            .unwrap_or(path.as_os_str())
            .to_string_lossy();

        let mut name_width = area.width;
        let count = (self.files.len() > 1).then_some((self.idx + 1, self.files.len()));
        if let Some(aside) = asides(&status.link, self.here.as_deref(), count)
            .into_iter()
            .find(|aside| aside.width() as u16 + 12 <= area.width)
        {
            name_width -= aside.width() as u16 + 2;
            flush_right(frame, area, aside);
        }
        frame.render_widget(
            Line::from(name).bold(),
            Rect {
                width: name_width,
                ..area
            },
        );
    }

    fn draw_wave(&mut self, frame: &mut Frame, area: Rect, status: &Status) {
        let track = match &self.view {
            View::Ready(track) => track,
            View::Loading => return centred(frame, area, "decoding…", DIM),
            View::Failed(why) => return centred(frame, area, why, BAD),
        };
        let count = bar_count(area.width);
        let ver = track.version();
        if self.bars.len() != count || self.bars_version != ver {
            self.bars = track.bars(count);
            self.bars_version = ver;
        }
        let head = head(status, track.frames(), count);
        bars(frame.buffer_mut(), area, &self.bars, head);
        self.wave = area;
    }

    fn draw_transport(&mut self, frame: &mut Frame, area: Rect, status: &Status) {
        let total = self.frames();
        let pos = if total > 0 { status.pos } else { 0 };
        let roomy = area.width >= 60;

        let mut time = vec![Span::raw(clock(pos, total))];
        if area.width >= 40 {
            time.push(Span::styled(format!(" / {}", clock(total, total)), DIM));
        }
        let time = Line::from(time);
        let after_time = time.width() as u16 + 2;
        frame.render_widget(time, area);

        // Centred, unless that would run into the time.
        let toggle = if status.playing && total > 0 {
            "▌▌"
        } else {
            "▶"
        };
        let buttons = [
            (Act::Back, "◀◀"),
            (Act::Toggle, toggle),
            (Act::Forward, "▶▶"),
        ];
        let button_width = if roomy { 6 } else { 4 };
        let span = button_width * buttons.len() as u16;
        let offset = (area.width.saturating_sub(span) / 2).max(after_time);
        let mut x = area.x + offset;
        for (act, label) in buttons {
            let rect = Rect::new(x, area.y, button_width, 1).intersection(area);
            let style = if act == Act::Toggle {
                Style::new().bold()
            } else {
                Style::new().fg(DIM)
            };
            frame.render_widget(
                Line::styled(label, style).alignment(Alignment::Center),
                rect,
            );
            self.buttons.push((rect, act));
            x += button_width;
        }

        // The volume, lit up for a moment when it changes. It is the
        // listener's, so it is missing until one has answered.
        if let Some(volume) = status.volume {
            let lit = if self.volume_lit() { HEAD } else { DIM };
            let room = area.width.saturating_sub(offset + span);
            let fits = [(20, true), (10, true), (10, false)]
                .into_iter()
                .map(|(steps, percent)| volume_bar(volume, steps, percent, lit))
                .find(|bar| bar.width() as u16 + 2 <= room);
            if let Some(bar) = fits {
                flush_right(frame, area, bar);
            }
        }
    }
}

/// The width the player occupies in a terminal `columns` wide.
fn wave_width(columns: u16) -> u16 {
    columns.saturating_sub(4).min(MAX_WIDTH)
}

/// One column of bar, one of space.
fn bar_count(width: u16) -> usize {
    (width as usize).div_ceil(2)
}

/// Index of the bar under the playhead; `count` once the track has ended.
fn head(status: &Status, frames: u64, count: usize) -> usize {
    if status.ended {
        count
    } else {
        (status.pos as u128 * count as u128 / frames.max(1) as u128) as usize
    }
}

/// `steps` cells of bar for a `volume` in percent, with the number after it
/// if `percent`.
fn volume_bar(volume: u8, steps: usize, percent: bool, lit: Color) -> Line<'static> {
    let on = (volume as usize * steps).div_ceil(100);
    let mut spans = vec![
        Span::styled("━".repeat(on), lit),
        Span::styled("─".repeat(steps - on), FAINT),
    ];
    if percent {
        spans.push(Span::styled(format!(" {volume:>3}%"), DIM));
    }
    Line::from(spans)
}

/// What goes on the right of the title, longest form first: that nothing can
/// be heard yet, or else that the sound is playing on this machine (`here`)
/// and where we are in a list of files (`count`).
fn asides(link: &Link, here: Option<&str>, count: Option<(usize, usize)>) -> Vec<Line<'static>> {
    let waiting =
        |text: String| Line::from(vec![Span::styled("○ ", WARN), Span::styled(text, DIM)]);
    match link {
        Link::Waiting(addr) => {
            return vec![
                waiting(format!("waiting for `sshound listen` on {addr}")),
                waiting("no listener".into()),
                Line::styled("○", WARN),
            ];
        }
        Link::HungUp(addr) => {
            return vec![
                waiting(format!(
                    "{addr} hung up: is it running this version of sshound?"
                )),
                waiting("listener hung up".into()),
                Line::styled("○", WARN),
            ];
        }
        Link::Connected(_) => {}
    }
    let places = match here {
        Some(host) => vec![
            Some(format!("playing on this machine ({host})")),
            Some(format!("playing on {host}")),
            Some("local".into()),
            None,
        ],
        None => vec![None],
    };
    let count = count.map(|(at, of)| format!("{at}/{of}"));
    places
        .into_iter()
        .filter_map(|place| match (place, &count) {
            (Some(place), Some(count)) => Some(format!("{place} · {count}")),
            (place, count) => place.or(count.clone()),
        })
        .map(|text| Line::styled(text, DIM))
        .collect()
}

/// Draw `line` against the right edge of `area`, touching only the cells it
/// covers (a `Line` restyles the whole of whatever area it is given).
fn flush_right(frame: &mut Frame, area: Rect, line: Line) {
    let width = (line.width() as u16).min(area.width);
    frame.render_widget(
        line,
        Rect {
            x: area.right() - width,
            width,
            ..area
        },
    );
}

fn centred(frame: &mut Frame, area: Rect, text: &str, color: Color) {
    let rows = area.height.min(2);
    let area = Rect {
        y: area.y + (area.height - rows) / 2,
        height: rows,
        ..area
    };
    let text = Paragraph::new(text)
        .style(color)
        .alignment(Alignment::Center)
        .wrap(Wrap { trim: true });
    frame.render_widget(text, area);
}

/// Draw `heights` (0..=1) as bars mirrored about the middle of `area`. Bars
/// before `head` are played, the one at `head` is the playhead.
///
/// The upper half has eighth-of-a-cell resolution. The lower half mirrors it as
/// closely as the glyphs that exist allow: there are blocks that fill a cell
/// from the bottom in eighths, but from the top only an eighth, a half, or all
/// of it. (Inverting the colours of the bottom-up glyphs would give exact
/// mirroring, but leaves slivers wherever a terminal draws those glyphs
/// shorter than its line height.)
fn bars(buf: &mut Buffer, area: Rect, heights: &[f32], head: usize) {
    let half = (area.height / 2) as usize;
    let levels = half * 8;
    for (i, &height) in heights.iter().enumerate() {
        let x = area.x + 2 * i as u16;
        if half == 0 || x >= area.right() {
            break;
        }
        let color = match i {
            _ if i < head => PLAYED,
            _ if i == head => HEAD,
            _ => AHEAD,
        };
        let style = Style::new().fg(color);
        // Even silence gets a sliver, so the track reads as a continuous line.
        let level = ((height * levels as f32).round() as usize).clamp(1, levels);
        for row in 0..half {
            // Above the middle: cells fill from the bottom up.
            let fill = level.saturating_sub((half - 1 - row) * 8).min(8);
            buf[(x, area.y + row as u16)]
                .set_symbol(EIGHTHS[fill])
                .set_style(style);
            // Below it: cells fill from the top down, to the nearest glyph.
            let symbol = match level.saturating_sub(row * 8).min(8) {
                0 => " ",
                1..=2 => "▔",
                3..=5 => "▀",
                _ => "█",
            };
            buf[(x, area.y + (half + row) as u16)]
                .set_symbol(symbol)
                .set_style(style);
        }
    }
}

/// `m:ss`, growing hours for long files and tenths for very short ones.
fn clock(frames: u64, total: u64) -> String {
    let rate = RATE as u64;
    let secs = frames / rate;
    if total > 0 && total < 10 * rate {
        format!(
            "{}:{:02}.{}",
            secs / 60,
            secs % 60,
            frames % rate * 10 / rate
        )
    } else if total < 3600 * rate {
        format!("{}:{:02}", secs / 60, secs % 60)
    } else {
        format!("{}:{:02}:{:02}", secs / 3600, secs / 60 % 60, secs % 60)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(buf: &Buffer) -> Vec<String> {
        let area = buf.area;
        (area.top()..area.bottom())
            .map(|y| {
                (area.left()..area.right())
                    .map(|x| buf[(x, y)].symbol())
                    .collect()
            })
            .collect()
    }

    #[test]
    fn bars_are_mirrored_about_the_middle() {
        let area = Rect::new(0, 0, 7, 4);
        let mut buf = Buffer::empty(area);
        // 16 levels per half: silent, 4/16, 12/16, full.
        bars(&mut buf, area, &[0.0, 0.25, 0.75, 1.0], 2);
        assert_eq!(rows(&buf), ["    ▄ █", "▁ ▄ █ █", "▔ ▀ █ █", "    ▀ █"]);

        // Played, playhead, not yet played.
        assert_eq!(buf[(0, 1)].fg, PLAYED);
        assert_eq!(buf[(2, 1)].fg, PLAYED);
        assert_eq!(buf[(4, 1)].fg, HEAD);
        assert_eq!(buf[(6, 1)].fg, AHEAD);
    }

    #[test]
    fn lower_half_rounds_to_the_glyphs_that_exist() {
        let area = Rect::new(0, 0, 9, 2);
        let mut buf = Buffer::empty(area);
        // Eighths of the single row on each side: 2, 3, 5, 6, 7.
        bars(&mut buf, area, &[0.25, 0.375, 0.625, 0.75, 0.875], 0);
        assert_eq!(rows(&buf), ["▂ ▃ ▅ ▆ ▇", "▔ ▀ ▀ █ █"]);
    }

    #[test]
    fn title_says_when_the_sound_stays_on_this_machine() {
        let text = |link: &Link, here, count| -> Vec<String> {
            asides(link, here, count)
                .iter()
                .map(|line| line.to_string())
                .collect()
        };
        let connected = Link::Connected("studio".into());
        assert!(text(&connected, None, None).is_empty());
        assert_eq!(text(&connected, None, Some((2, 5))), ["2/5"]);
        assert_eq!(
            text(&connected, Some("box"), None),
            ["playing on this machine (box)", "playing on box", "local"]
        );
        assert_eq!(
            text(&connected, Some("box"), Some((1, 3))),
            [
                "playing on this machine (box) · 1/3",
                "playing on box · 1/3",
                "local · 1/3",
                "1/3"
            ]
        );
        let hung_up = Link::HungUp("studio:7746".into());
        assert_eq!(
            text(&hung_up, None, None)[0],
            "○ studio:7746 hung up: is it running this version of sshound?"
        );
        // Nothing can be heard: that matters more than where it would be.
        let waiting = Link::Waiting("127.0.0.1:7746".into());
        assert_eq!(
            text(&waiting, Some("box"), Some((1, 3)))[1],
            "○ no listener"
        );
    }

    #[test]
    fn volume_bar_never_looks_silent_unless_it_is() {
        let bar = |volume, steps, percent| volume_bar(volume, steps, percent, DIM).to_string();
        assert_eq!(bar(100, 10, true), "━━━━━━━━━━ 100%");
        assert_eq!(bar(5, 10, false), "━─────────");
        assert_eq!(bar(0, 10, true), "──────────   0%");
        assert_eq!(bar(55, 20, true).chars().filter(|&c| c == '━').count(), 11);
    }

    #[test]
    fn clock_adapts_to_length() {
        let s = RATE as u64;
        assert_eq!(clock(s * 3 / 2, 4 * s), "0:01.5");
        assert_eq!(clock(83 * s, 200 * s), "1:23");
        assert_eq!(clock(3723 * s, 4000 * s), "1:02:03");
        assert_eq!(clock(0, 0), "0:00");
    }
}
