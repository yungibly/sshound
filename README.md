# sshound

Play audio files from a remote shell and hear them on your own machine.

You run `sshound some-file.flac` in an ssh session. The remote machine draws
the waveform and controls in your terminal and streams the audio straight back
to the machine you are sitting at, which plays it.

It is one binary with two roles:

| Where | Command | What it does |
|---|---|---|
| Remote machine | `sshound FILE...` | Decodes, draws the player, sends audio |
| Your machine | `sshound listen` | Receives audio and plays it |

## Install

On both machines:

```sh
brew install yungibly/tap/sshound
```

Without Homebrew, take the archive for your platform from the
[releases](https://github.com/yungibly/sshound/releases) and copy `bin/sshound`
onto your `PATH`, or build it with `cargo install --path .`.

- **Wherever the files are:** common formats (WAV, FLAC, MP3, OGG with Vorbis or
  Opus, AAC/MP4, ALAC, AIFF) decode built-in with nothing else to install. For
  other formats (such as WMA, WebM and other video containers, surround downmix,
  or several Opus files strung together), `sshound` falls back to `ffmpeg` on the
  `PATH` (`brew install ffmpeg`).
- **Wherever the sound comes out:** needs nothing else on macOS; it plays
  through the default output device. On Linux it plays through `pw-cat`
  (PipeWire) or `aplay` (ALSA), whichever works.

## Use

On your machine, leave this running:

```sh
sshound listen
```

Then ssh to the remote machine over Tailscale and play something:

```sh
sshound kick.wav
sshound album/*        # several files; things that are not audio are skipped
```

It is a plain terminal player too: run on the machine with the speakers,
`sshound FILE` plays right there, no listener needed.

## Controls

| Key | Action |
|---|---|
| `space` | Play / pause |
| `←` `→` | Seek (5 s, or a tenth of the file for short sounds) |
| `0` | Back to the start |
| `↑` `↓` | Volume |
| `n` `p` | Next / previous file |
| `q` | Quit |

Clicking or dragging on the waveform seeks; the buttons are clickable too.
`sshound --help` lists the keys.

The volume belongs to the machine with the speakers, which remembers it: the
next file you play there, from any machine or on that one, starts where you
left it. It lives in `~/Library/Application Support/sshound/volume` on macOS
and `~/.local/state/sshound/volume` (or under `$XDG_STATE_HOME`) on Linux.

## How the two ends find each other

The player connects to port 7746 on the address your ssh session came from
(`$SSH_CONNECTION`), so over Tailscale there is nothing to configure. The
listener only accepts connections on its Tailscale address and on localhost.

Some terminals start shells on the remote machine without going through ssh
(they run a server of their own there), and so leave no `$SSH_CONNECTION`. Then
the player asks `tailscale status` which devices this machine has been talking
to in the last few minutes, the one you are at among them, and tries port 7746
on each. If none answers, it plays on the machine it is on and says so next to
the file name.

If that does not fit your setup:

- `sshound --to HOST[:PORT] FILE` (or `$SSHOUND_TO`) names the listener explicitly.
- `sshound --here FILE` plays on the machine it is on, without looking.
- `sshound --lossless FILE` streams uncompressed 48 kHz stereo PCM instead of Opus.
- `sshound listen --bind ADDR` listens somewhere else, e.g. `--bind 0.0.0.0`
  if you ssh over the LAN rather than Tailscale.
- Without Tailscale, forward the port instead: `ssh -R 7746:localhost:7746 host`.
  The player falls back to localhost when the direct address does not answer.

If the player says it is waiting for `sshound listen`, the listener is not
running or not reachable at the address shown. On macOS, the firewall may ask
whether to allow incoming connections the first time; say yes.

## Good to know

- Audio travels Opus-compressed at 192 kbit/s (48 kHz stereo) by default, roughly
  8× smaller than raw PCM, so it holds up well over relayed Tailscale connections
  and `ssh -R` tunnels. Pass `--lossless` for uncompressed 1.5 Mbit/s PCM; local
  playback (`--here`) is always lossless and in-process.
- Decoding is progressive: playback starts as soon as the first quarter-second is
  ready while the rest of the track and waveform fill in behind it (~11 MB of
  memory per minute of decoded audio), and the next file in a list is pre-decoded
  in the background.
- There is no authentication beyond the network: anyone who can reach the
  listener's port (by default, devices on your tailnet) can play sound through it.
- Both ends need the same version of sshound. If they differ, the player says
  the listener hung up, and the listener says why.

## Development

```sh
cargo test
cargo build && python3 tools/tui-test/shots.py target/shots
```

The tests include a player and a listener talking over a loopback connection.
The second command is for looking at the interface: it runs the player in a
headless terminal ([tui-test](https://github.com/microsoft/tui-test), fetched
into `target/` and checksum-verified), puts it through its states, and writes a
PNG of each. It needs `ffmpeg`.

To release, set the version in `Cargo.toml`, add a `## vX.Y.Z` section to
`CHANGELOG.md`, and push the tag `vX.Y.Z`. The release workflow builds and
tests on macOS and Linux, publishes the archives, checks that Homebrew can
install them, and updates the formula in
[yungibly/homebrew-tap](https://github.com/yungibly/homebrew-tap) using the
`BREW_TAP_TOKEN` secret.
