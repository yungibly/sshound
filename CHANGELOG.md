# Changelog

## v0.4.1

- On Linux, sound comes out where there was only silence: with PipeWire older
  than 1.4 (as in Ubuntu 24.04 and Debian 12), whose `pw-cat` rejected how it was
  called, and where `pw-cat` is installed but has no PipeWire to play through.
  The next way to play is now tried when one does not work, down to `aplay`.

## v0.4.0

- Playback starts sooner. The player no longer waits for a listener to answer
  before sending it audio, nor for half a second of audio before sending any: on
  Linux the first sound leaves about 6 ms after launch instead of 26 ms, and
  after a seek or a track change it leaves as soon as it is encoded.
- Decoding a whole track is about 1.3 to 1.8 times as fast for most formats, and
  over 3 times as fast for WAV.
- Ogg Opus files now decode in-process too, without `ffmpeg`. Mono ones play 3 dB
  louder than before, which is the level of mono files in every other format.
- The playhead follows a seek within about 10 ms of it being heard, down from
  over 50 ms. Both ends use less CPU and wake up less often during playback, and
  short network stalls are less likely to be heard.
- Sounds shorter than half a second are no longer skipped or cut off when played
  on the same machine after another one.
- Files above 48 kHz keep more of their highest frequencies when converted, and
  uncompressed audio played at 100% volume through `pw-cat` or `aplay` reaches
  it unaltered.
- When the first of several listeners stops responding, the player moves on to
  the next one more reliably, and it no longer hammers one that hangs up.
- A float WAV with invalid samples no longer stops the player from decoding it.
- The protocol is unchanged: this version works with v0.3.0 at the other end.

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
