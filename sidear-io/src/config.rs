use clap::{ArgAction, Parser};

pub const DEFAULT_SERVER: &str = "http://127.0.0.1:8765";
pub const DEFAULT_SESSION: &str = "default";
pub const DEFAULT_CHUNK_MS: u32 = 20;

const HOST_EXAMPLES: &str = if cfg!(windows) {
    r"Capture system sound and the microphone from PowerShell
  .\sidear-io-windows-x86_64.exe --sys --mic --no-play --no-ptt

List Windows audio devices for --mic-device or --sys-device
  Get-PnpDevice -PresentOnly -Class AudioEndpoint | Select-Object -ExpandProperty FriendlyName"
} else {
    "Capture system sound and the microphone on Linux\n  \
     ./sidear-io-linux-x86_64 --sys --mic --no-play --no-ptt\n\n\
     List PulseAudio or PipeWire-Pulse input and monitor names\n  \
     pactl list short sources"
};

pub fn default_ptt_key() -> String {
    if cfg!(target_os = "windows") {
        "F9".to_string()
    } else {
        "Enter".to_string()
    }
}

pub fn validate_duck(v: f32) -> Result<f32, String> {
    if !v.is_finite() || !(0.0..=1.0).contains(&v) {
        return Err(format!("duck ratio must be within 0.0..=1.0, got {v}"));
    }
    Ok(v)
}

pub fn validate_chunk_ms(v: u32) -> Result<u32, String> {
    if !(10..=200).contains(&v) {
        return Err(format!("chunk-ms must be within 10..=200, got {v}"));
    }
    Ok(v)
}

fn parse_duck(s: &str) -> Result<f32, String> {
    let v: f32 = s
        .parse()
        .map_err(|_| format!("invalid duck ratio {s:?}: expected float in 0.0..=1.0"))?;
    validate_duck(v)
}

fn parse_chunk_ms(s: &str) -> Result<u32, String> {
    let v: u32 = s
        .parse()
        .map_err(|_| format!("invalid chunk-ms {s:?}: expected integer in 10..=200"))?;
    validate_chunk_ms(v)
}

fn parse_non_empty(s: &str) -> Result<String, String> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Err("value must be non-empty".to_string());
    }
    Ok(trimmed.to_string())
}

#[derive(Debug, Parser)]
#[command(
    name = "sidear-io",
    version,
    about = "Stream host audio to a running Sidear session. Press Ctrl+C to stop.",
    after_help = format!(
        "Start the server and choose its transcription engine\n  \
         sidear serve --asr deepseek-diarized\n  \
         sidear serve --help\n\n{HOST_EXAMPLES}\n\n\
         Open the local session in your browser at http://127.0.0.1:8765/"
    )
)]
struct Cli {
    /// Sidear server base URL (http(s):// or ws(s)://).
    #[arg(long, env = "SIDEAR_SERVER", default_value = DEFAULT_SERVER, value_parser = parse_non_empty, help_heading = "Connection")]
    server: String,

    /// Target Sidear session ID.
    #[arg(long, env = "SIDEAR_SESSION", default_value = DEFAULT_SESSION, value_parser = parse_non_empty, help_heading = "Connection")]
    session: String,

    /// Capture system audio (on by default).
    #[arg(long, action = ArgAction::SetTrue, overrides_with = "no_sys", help_heading = "Audio capture")]
    sys: bool,
    /// Disable system loopback capture.
    #[arg(long = "no-sys", action = ArgAction::SetTrue, overrides_with = "sys", help_heading = "Audio capture")]
    no_sys: bool,

    /// Optional OS loopback device/monitor name (e.g. Linux PulseAudio monitor source).
    #[arg(long, help_heading = "Audio capture")]
    sys_device: Option<String>,

    /// Optional Windows per-process loopback PID (default excludes self process tree).
    #[arg(long, help_heading = "Audio capture")]
    include_pid: Option<u32>,

    /// Capture the microphone continuously (off by default).
    #[arg(long, action = ArgAction::SetTrue, overrides_with = "no_mic", help_heading = "Audio capture")]
    mic: bool,
    /// Disable continuous ambient microphone capture.
    #[arg(long = "no-mic", action = ArgAction::SetTrue, overrides_with = "mic", help_heading = "Audio capture")]
    no_mic: bool,

    /// Optional microphone device name.
    #[arg(long, help_heading = "Audio capture")]
    mic_device: Option<String>,

    /// Cancel loudspeaker echo in the microphone (on when --sys and --mic are active).
    #[arg(long, action = ArgAction::SetTrue, overrides_with = "no_aec", help_heading = "Audio capture")]
    aec: bool,
    /// Disable WebRTC AEC3 acoustic echo cancellation on `mic`.
    #[arg(long = "no-aec", action = ArgAction::SetTrue, overrides_with = "aec", help_heading = "Audio capture")]
    no_aec: bool,

    /// Play audio responses from the server (on by default).
    #[arg(long, action = ArgAction::SetTrue, overrides_with = "no_play", help_heading = "Playback and push-to-talk")]
    play: bool,
    /// Disable `media.out` playback.
    #[arg(long = "no-play", action = ArgAction::SetTrue, overrides_with = "play", help_heading = "Playback and push-to-talk")]
    no_play: bool,

    /// Send private push-to-talk queries (on by default).
    #[arg(long, action = ArgAction::SetTrue, overrides_with = "no_ptt", help_heading = "Playback and push-to-talk")]
    ptt: bool,
    /// Disable Push-to-Talk track.
    #[arg(long = "no-ptt", action = ArgAction::SetTrue, overrides_with = "ptt", help_heading = "Playback and push-to-talk")]
    no_ptt: bool,

    /// PTT trigger key (default: F9 on Windows, Enter toggle on Linux).
    #[arg(long, default_value_t = default_ptt_key(), value_parser = parse_non_empty, help_heading = "Playback and push-to-talk")]
    ptt_key: String,

    /// Optional OS audio ducking ratio (0.0..=1.0, e.g. 0.15) while sidecar is active.
    #[arg(long, value_parser = parse_duck, help_heading = "Playback and push-to-talk")]
    duck: Option<f32>,

    /// Capture PCM frame duration in milliseconds (default: 20 ms = 640 bytes @ 16kHz mono).
    #[arg(long, default_value_t = DEFAULT_CHUNK_MS, value_parser = parse_chunk_ms, help_heading = "Audio capture")]
    chunk_ms: u32,
}

/// Validated runtime configuration for `sidear-io`.
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    pub server: String,
    pub session: String,
    pub sys: bool,
    pub sys_device: Option<String>,
    pub include_pid: Option<u32>,
    pub mic: bool,
    pub mic_device: Option<String>,
    pub aec: bool,
    pub play: bool,
    pub ptt: bool,
    pub ptt_key: String,
    pub duck: Option<f32>,
    pub chunk_ms: u32,
}

impl From<Cli> for Config {
    fn from(cli: Cli) -> Self {
        Self {
            server: cli.server,
            session: cli.session,
            sys: !cli.no_sys,
            sys_device: cli.sys_device,
            include_pid: cli.include_pid,
            mic: cli.mic,
            mic_device: cli.mic_device,
            aec: !cli.no_aec,
            play: !cli.no_play,
            ptt: !cli.no_ptt,
            ptt_key: cli.ptt_key,
            duck: cli.duck,
            chunk_ms: cli.chunk_ms,
        }
    }
}

impl Config {
    pub fn parse_env() -> Self {
        Cli::parse().into()
    }

    #[cfg(test)]
    pub fn try_parse_from<I, T>(iter: I) -> Result<Self, clap::Error>
    where
        I: IntoIterator<Item = T>,
        T: Into<std::ffi::OsString> + Clone,
    {
        Cli::try_parse_from(iter).map(Into::into)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_package_version_without_starting_capture() {
        let result = Config::try_parse_from(["sidear-io", "--version"]).unwrap_err();
        assert_eq!(result.kind(), clap::error::ErrorKind::DisplayVersion);
        assert_eq!(
            result.to_string().trim(),
            concat!("sidear-io ", env!("CARGO_PKG_VERSION"))
        );
    }

    #[test]
    fn defaults_enforce_anti_loop_invariants() {
        let cfg = Config::try_parse_from(["sidear-io"]).unwrap();
        assert_eq!(cfg.server, DEFAULT_SERVER);
        assert_eq!(cfg.session, DEFAULT_SESSION);
        assert!(cfg.sys);
        assert!(!cfg.mic, "continuous ambient mic must default OFF");
        assert!(cfg.aec, "AEC3 must default ON for dual-track capture");
        assert!(cfg.play);
        assert!(cfg.ptt);
        assert_eq!(cfg.duck, None);
        assert_eq!(cfg.chunk_ms, 20);
        assert_eq!(
            cfg.ptt_key,
            if cfg!(target_os = "windows") {
                "F9"
            } else {
                "Enter"
            }
        );
    }

    #[test]
    fn paired_boolean_flags_override_cleanly() {
        let cfg = Config::try_parse_from([
            "sidear-io",
            "--no-sys",
            "--mic",
            "--no-aec",
            "--no-play",
            "--no-ptt",
            "--duck",
            "0.15",
            "--chunk-ms",
            "32",
            "--include-pid",
            "4242",
        ])
        .unwrap();
        assert!(!cfg.sys);
        assert!(cfg.mic);
        assert!(!cfg.aec);
        assert!(!cfg.play);
        assert!(!cfg.ptt);
        assert_eq!(cfg.duck, Some(0.15));
        assert_eq!(cfg.chunk_ms, 32);
        assert_eq!(cfg.include_pid, Some(4242));

        let toggled = Config::try_parse_from([
            "sidear-io",
            "--no-sys",
            "--sys",
            "--mic",
            "--no-mic",
            "--no-play",
            "--play",
            "--no-ptt",
            "--ptt",
        ])
        .unwrap();
        assert!(toggled.sys);
        assert!(!toggled.mic);
        assert!(toggled.play);
        assert!(toggled.ptt);
    }

    #[test]
    fn rejects_out_of_range_duck_and_chunk() {
        assert!(Config::try_parse_from(["sidear-io", "--duck", "1.5"]).is_err());
        assert!(Config::try_parse_from(["sidear-io", "--duck", "-0.1"]).is_err());
        assert!(Config::try_parse_from(["sidear-io", "--chunk-ms", "0"]).is_err());
        assert!(Config::try_parse_from(["sidear-io", "--chunk-ms", "500"]).is_err());
    }
}
