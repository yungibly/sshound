# Changelog

## v0.3.0

- Remote audio is now compressed with Opus at 192 kbit/s (48 kHz stereo) by
  default, cutting wire bandwidth roughly 8× so playback and seeks stay smooth
  over relayed Tailscale connections and `ssh -R` tunnels. Pass `--lossless` to
  stream uncompressed 48 kHz PCM instead.
- Common formats (WAV, FLAC, MP3, OGG/Vorbis, AAC/MP4, ALAC, AIFF) now decode
  in-process with high-quality FFT resampling, falling back to `ffmpeg` only for
  other formats or multi-channel downmix.
- Decoding is progressive and cancellable: playback starts as soon as the first
  quarter-second is ready while the rest of the file and waveform fill in behind
  it, switching tracks cancels in-flight decodes immediately, and the next file
  in a list is pre-decoded in the background.
- Startup and local playback are faster: multiple listener targets race in
  parallel (eliminating the 1.5 s wait when falling back to `ssh -R`),
  Tailscale discovery runs concurrently with decoding and reuses the winning
  connection, and `--here` plays directly in-process without TCP loopback or
  double-opening the audio device.
- The listener's audio path is now lock-free and allocation-free on the audio
  callback thread, debounces volume file writes out of the receive loop, buffers
  and reuses command read memory, and parks idle threads to cut CPU wakeups
  while paused.
- The protocol has changed (`sshound3`), so update both ends together.

## v0.2.0

- Without an ssh session to go by, the player looks for `sshound listen` on the
  Tailscale devices this machine is talking to before it falls back to playing
  where it is. Terminals that start shells on the remote machine without going
  through ssh now send the sound to you, as an ssh session does.
- When the sound plays on the machine the player runs on, the player says so
  next to the file name.
- `--here` plays on this machine without looking for a listener.
- The volume is always on screen, and the machine with the speakers remembers
  it: playing there from anywhere, or on that machine itself, starts at the
  level you last left it.
- The listener no longer logs connections that close without a word.
- The protocol has changed, so update both ends together. A player that meets
  an older listener says the listener hung up instead of waiting in silence.

## v0.1.0

First release.

- `sshound FILE...` plays audio files from a remote shell: a bar waveform and
  transport controls in the terminal, sound on the machine you ssh'd in from.
- `sshound listen` receives and plays the audio, through the default output on
  macOS and through `pw-cat` or `aplay` on Linux.
- The player finds the listener from the ssh session, over Tailscale or an
  `ssh -R` tunnel, and reconnects by itself if the listener goes away.
- Keyboard and mouse control: play/pause, seek, volume, next/previous file,
  click or drag on the waveform.
