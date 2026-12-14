//! Persistent OS-native desktop configuration (`config.json`) with validation,
//! redacted `Debug`, `0600` Unix permissions, and atomic temp-file replacement.

use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};
use sidear_io::config::{
    default_ptt_key, validate_duck, DEFAULT_CHUNK_MS, DEFAULT_SERVER, DEFAULT_SESSION,
};
use sidear_io::protocol::ServerEndpoint;
use sidear_io::runtime::CaptureOptions;

static TEMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Persistent desktop client settings matching `web/src/hostBridge.ts` (`DesktopConfig`).
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DesktopConfig {
    pub server_url: String,
    pub session_id: String,
    pub auth_token: Option<String>,
    #[serde(default)]
    pub has_auth_token: bool,
    pub sys: bool,
    pub mic: bool,
    pub sys_device: Option<String>,
    pub mic_device: Option<String>,
    pub aec: bool,
    pub play: bool,
    pub ptt: bool,
    pub ptt_key: String,
    pub duck: Option<f32>,
}

impl Default for DesktopConfig {
    fn default() -> Self {
        Self {
            server_url: DEFAULT_SERVER.to_string(),
            session_id: DEFAULT_SESSION.to_string(),
            auth_token: None,
            has_auth_token: false,
            sys: true,
            mic: true,
            sys_device: None,
            mic_device: None,
            aec: true,
            play: false,
            ptt: false,
            ptt_key: default_ptt_key(),
            duck: None,
        }
    }
}

impl fmt::Debug for DesktopConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DesktopConfig")
            .field("server_url", &self.server_url)
            .field("session_id", &self.session_id)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "<redacted>"),
            )
            .field("has_auth_token", &self.has_auth_token)
            .field("sys", &self.sys)
            .field("mic", &self.mic)
            .field("sys_device", &self.sys_device)
            .field("mic_device", &self.mic_device)
            .field("aec", &self.aec)
            .field("play", &self.play)
            .field("ptt", &self.ptt)
            .field("ptt_key", &self.ptt_key)
            .field("duck", &self.duck)
            .finish()
    }
}

fn trim_optional(value: &Option<String>) -> Option<String> {
    value
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

fn validate_auth_token(token: &Option<String>) -> Result<Option<String>, String> {
    let Some(trimmed) = trim_optional(token) else {
        return Ok(None);
    };
    if trimmed.bytes().any(|b| !(0x20..0x7f).contains(&b)) {
        return Err("auth_token contains invalid characters".to_string());
    }
    Ok(Some(trimmed))
}

/// Resolve an effective Bearer auth token by preferring a non-empty `explicit` token
/// and falling back to `stored` when `explicit` is absent or whitespace-only.
pub fn resolve_auth_token(explicit: Option<String>, stored: Option<String>) -> Option<String> {
    trim_optional(&explicit).or_else(|| trim_optional(&stored))
}

/// Produce a WebView-safe copy of `persisted`: sets `has_auth_token` based on whether a
/// non-empty native token is stored and always strips the raw `auth_token` secret (`None`).
pub fn sanitize_for_webview(persisted: &DesktopConfig) -> DesktopConfig {
    let has_auth_token = persisted
        .auth_token
        .as_deref()
        .is_some_and(|t| !t.trim().is_empty());
    DesktopConfig {
        auth_token: None,
        has_auth_token,
        ..persisted.clone()
    }
}

/// Validate and normalize a [`DesktopConfig`], returning the sanitized value.
pub fn validate_config(config: &DesktopConfig) -> Result<DesktopConfig, String> {
    let endpoint = ServerEndpoint::new(&config.server_url, &config.session_id)?;
    let auth_token = validate_auth_token(&config.auth_token)?;
    let has_auth_token = auth_token.is_some();
    if let Some(duck) = config.duck {
        validate_duck(duck)?;
    }
    let ptt_key = {
        let trimmed = config.ptt_key.trim();
        if trimmed.is_empty() {
            default_ptt_key()
        } else {
            trimmed.to_string()
        }
    };
    Ok(DesktopConfig {
        server_url: endpoint.server_url().to_string(),
        session_id: endpoint.session_id().to_string(),
        auth_token,
        has_auth_token,
        sys: config.sys,
        mic: config.mic,
        sys_device: trim_optional(&config.sys_device),
        mic_device: trim_optional(&config.mic_device),
        aec: config.aec,
        play: config.play,
        ptt: config.ptt,
        ptt_key,
        duck: config.duck,
    })
}

impl DesktopConfig {
    /// Validate and normalize this config into a clean [`DesktopConfig`].
    pub fn validate(&self) -> Result<Self, String> {
        validate_config(self)
    }

    /// Convert into validated [`CaptureOptions`] ready for `sidear_io::runtime::CaptureRuntime::start`.
    pub fn to_capture_options(&self) -> Result<CaptureOptions, String> {
        let clean = validate_config(self)?;
        if !(clean.sys || clean.mic || clean.play || clean.ptt) {
            return Err(
                "enable at least one audio source (system audio or microphone) before starting capture"
                    .to_string(),
            );
        }
        Ok(CaptureOptions {
            server_url: clean.server_url,
            session_id: clean.session_id,
            auth_token: clean.auth_token,
            sys: clean.sys,
            sys_device: clean.sys_device,
            include_pid: None,
            mic: clean.mic,
            mic_device: clean.mic_device,
            aec: clean.aec,
            play: clean.play,
            ptt: clean.ptt,
            ptt_key: clean.ptt_key,
            duck: clean.duck,
            chunk_ms: DEFAULT_CHUNK_MS,
        })
    }
}

#[cfg(any(target_os = "windows", test))]
fn resolve_windows_config_path(
    appdata: Option<&str>,
    userprofile: Option<&str>,
) -> Result<PathBuf, String> {
    if let Some(dir) = appdata.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(PathBuf::from(dir).join("Sidear").join("config.json"));
    }
    if let Some(home) = userprofile.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(PathBuf::from(home)
            .join("AppData")
            .join("Roaming")
            .join("Sidear")
            .join("config.json"));
    }
    Err("unable to resolve Windows config directory (APPDATA and USERPROFILE unset)".to_string())
}

#[cfg(any(target_os = "macos", test))]
fn resolve_macos_config_path(home: Option<&str>) -> Result<PathBuf, String> {
    let home = home
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "unable to resolve macOS config directory (HOME unset)".to_string())?;
    Ok(PathBuf::from(home)
        .join("Library")
        .join("Application Support")
        .join("Sidear")
        .join("config.json"))
}

#[cfg(any(not(any(target_os = "windows", target_os = "macos")), test))]
fn resolve_linux_config_path(
    xdg_config_home: Option<&str>,
    home: Option<&str>,
) -> Result<PathBuf, String> {
    if let Some(xdg) = xdg_config_home.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(PathBuf::from(xdg).join("sidear").join("config.json"));
    }
    let home = home
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            "unable to resolve Linux config directory (XDG_CONFIG_HOME and HOME unset)".to_string()
        })?;
    Ok(PathBuf::from(home)
        .join(".config")
        .join("sidear")
        .join("config.json"))
}

/// Resolve the OS-native Sidear desktop configuration path:
/// - Windows: `%APPDATA%\Sidear\config.json`
/// - macOS: `~/Library/Application Support/Sidear/config.json`
/// - Linux: `$XDG_CONFIG_HOME/sidear/config.json` or `~/.config/sidear/config.json`
pub fn default_config_path() -> Result<PathBuf, String> {
    #[cfg(target_os = "windows")]
    {
        resolve_windows_config_path(
            std::env::var("APPDATA").ok().as_deref(),
            std::env::var("USERPROFILE").ok().as_deref(),
        )
    }
    #[cfg(target_os = "macos")]
    {
        resolve_macos_config_path(std::env::var("HOME").ok().as_deref())
    }
    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
    {
        resolve_linux_config_path(
            std::env::var("XDG_CONFIG_HOME").ok().as_deref(),
            std::env::var("HOME").ok().as_deref(),
        )
    }
}

/// Load [`DesktopConfig`] from the OS config path, returning defaults when no file exists yet.
pub fn load_config() -> Result<DesktopConfig, String> {
    let path = default_config_path()?;
    load_config_from(&path)
}

/// Best-effort read of the natively stored Bearer auth token from the OS config path.
pub fn load_stored_auth_token() -> Option<String> {
    load_config().ok().and_then(|cfg| cfg.auth_token)
}

/// Load [`DesktopConfig`] from `path`, returning defaults when the file does not exist.
pub fn load_config_from(path: &Path) -> Result<DesktopConfig, String> {
    let raw = match fs::read_to_string(path) {
        Ok(content) => content,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(DesktopConfig::default());
        }
        Err(err) => {
            return Err(format!("failed to read desktop config: {err}"));
        }
    };
    let parsed: DesktopConfig = serde_json::from_str(&raw)
        .map_err(|err| format!("failed to parse desktop config JSON: {err}"))?;
    validate_config(&parsed)
}

/// Validate and atomically save [`DesktopConfig`] to the OS config path.
pub fn save_config(config: &DesktopConfig) -> Result<DesktopConfig, String> {
    let path = default_config_path()?;
    save_config_to(&path, config)
}

/// Atomically save [`DesktopConfig`] to the OS config path, preserving any existing
/// natively stored `auth_token` when `config.auth_token` is `None` or blank.
pub fn save_config_preserving_auth(config: &DesktopConfig) -> Result<DesktopConfig, String> {
    let path = default_config_path()?;
    save_config_preserving_auth_to(&path, config)
}

/// Atomically save [`DesktopConfig`] to `path`, preserving any existing stored `auth_token`
/// when `config.auth_token` is `None` or whitespace-only.
pub fn save_config_preserving_auth_to(
    path: &Path,
    config: &DesktopConfig,
) -> Result<DesktopConfig, String> {
    let existing_token = load_config_from(path).ok().and_then(|cfg| cfg.auth_token);
    let merged = DesktopConfig {
        auth_token: resolve_auth_token(config.auth_token.clone(), existing_token),
        ..config.clone()
    };
    save_config_to(path, &merged)
}

/// Atomically persist paired `server_url` and `auth_token` into `path` (`0600` on Unix)
/// while keeping other saved desktop preferences intact.
pub fn save_paired_credentials_to(
    path: &Path,
    server_url: &str,
    token: &str,
) -> Result<DesktopConfig, String> {
    let mut cfg = load_config_from(path).unwrap_or_default();
    cfg.server_url = server_url.to_string();
    cfg.auth_token = Some(token.to_string());
    save_config_to(path, &cfg)
}

/// Clear any stored native `auth_token` in the OS config path atomically.
pub fn clear_auth_token() -> Result<DesktopConfig, String> {
    let path = default_config_path()?;
    clear_auth_token_at(&path)
}

/// Clear any stored native `auth_token` in `path` atomically (`0600` on Unix).
pub fn clear_auth_token_at(path: &Path) -> Result<DesktopConfig, String> {
    let mut cfg = load_config_from(path)?;
    cfg.auth_token = None;
    cfg.has_auth_token = false;
    save_config_to(path, &cfg)
}

/// Validate and atomically save [`DesktopConfig`] to `path` (temp file + rename; `0600` on Unix).
pub fn save_config_to(path: &Path, config: &DesktopConfig) -> Result<DesktopConfig, String> {
    let clean = validate_config(config)?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| "config path must have a parent directory".to_string())?;
    fs::create_dir_all(parent)
        .map_err(|err| format!("failed to create config directory: {err}"))?;

    let mut json = serde_json::to_string_pretty(&clean)
        .map_err(|err| format!("failed to serialize desktop config: {err}"))?;
    json.push('\n');

    let seq = TEMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("config.json");
    let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));

    let write_res = (|| -> Result<(), String> {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts
            .open(&tmp_path)
            .map_err(|err| format!("failed to create temporary config file: {err}"))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(0o600))
                .map_err(|err| format!("failed to set config file permissions: {err}"))?;
        }
        file.write_all(json.as_bytes())
            .map_err(|err| format!("failed to write desktop config: {err}"))?;
        file.sync_all()
            .map_err(|err| format!("failed to sync desktop config: {err}"))?;
        Ok(())
    })();

    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }

    if let Err(err) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!(
            "failed to replace desktop config atomically: {err}"
        ));
    }

    Ok(clean)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unique_temp_dir(label: &str) -> PathBuf {
        let seq = TEMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "sidear-desktop-{label}-{}-{seq}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn defaults_match_desktop_interview_ux_and_json_schema() {
        let cfg = DesktopConfig::default();
        assert_eq!(cfg.server_url, "http://127.0.0.1:8765");
        assert_eq!(cfg.session_id, "default");
        assert_eq!(cfg.auth_token, None);
        assert!(!cfg.has_auth_token);
        assert!(cfg.sys);
        assert!(cfg.mic);
        assert_eq!(cfg.sys_device, None);
        assert_eq!(cfg.mic_device, None);
        assert!(cfg.aec);
        assert!(!cfg.play);
        assert!(!cfg.ptt);
        assert_eq!(cfg.ptt_key, default_ptt_key());
        assert_eq!(cfg.duck, None);

        let val = serde_json::to_value(&cfg).unwrap();
        let obj = val.as_object().unwrap();
        let mut keys: Vec<&str> = obj.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            vec![
                "aec",
                "auth_token",
                "duck",
                "has_auth_token",
                "mic",
                "mic_device",
                "play",
                "ptt",
                "ptt_key",
                "server_url",
                "session_id",
                "sys",
                "sys_device",
            ]
        );
    }

    #[test]
    fn debug_redacts_auth_token() {
        let cfg = DesktopConfig {
            auth_token: Some("super-secret-bearer-token".to_string()),
            ..DesktopConfig::default()
        };
        let rendered = format!("{cfg:?}");
        assert!(!rendered.contains("super-secret-bearer-token"));
        assert!(rendered.contains("<redacted>"));
    }

    #[test]
    fn validate_config_sanitizes_and_rejects_invalid_values() {
        let dirty = DesktopConfig {
            server_url: "  https://sidear.example:8443/prefix/  ".into(),
            session_id: "  interview-1  ".into(),
            auth_token: Some("   tok-123   ".into()),
            sys_device: Some("   ".into()),
            mic_device: Some("  USB Mic  ".into()),
            ptt_key: "   ".into(),
            duck: Some(0.25),
            ..DesktopConfig::default()
        };
        let clean = validate_config(&dirty).unwrap();
        assert_eq!(clean.server_url, "https://sidear.example:8443/prefix");
        assert_eq!(clean.session_id, "interview-1");
        assert_eq!(clean.auth_token.as_deref(), Some("tok-123"));
        assert_eq!(clean.sys_device, None);
        assert_eq!(clean.mic_device.as_deref(), Some("USB Mic"));
        assert_eq!(clean.ptt_key, default_ptt_key());
        assert_eq!(clean.duck, Some(0.25));

        let blank_token = DesktopConfig {
            auth_token: Some("   ".into()),
            ..DesktopConfig::default()
        };
        assert_eq!(validate_config(&blank_token).unwrap().auth_token, None);

        // Invalid URLs, credentials in URL, empty session, bad duck, control chars in token.
        assert!(validate_config(&DesktopConfig {
            server_url: "not-a-url".into(),
            ..DesktopConfig::default()
        })
        .is_err());
        assert!(validate_config(&DesktopConfig {
            server_url: "http://user:pass@127.0.0.1:8765".into(),
            ..DesktopConfig::default()
        })
        .is_err());
        assert!(validate_config(&DesktopConfig {
            session_id: "   ".into(),
            ..DesktopConfig::default()
        })
        .is_err());
        assert!(validate_config(&DesktopConfig {
            duck: Some(1.5),
            ..DesktopConfig::default()
        })
        .is_err());
        assert!(validate_config(&DesktopConfig {
            duck: Some(f32::NAN),
            ..DesktopConfig::default()
        })
        .is_err());
        let bad_tok_err = validate_config(&DesktopConfig {
            auth_token: Some("bad\r\nsecret-token".into()),
            ..DesktopConfig::default()
        })
        .unwrap_err();
        assert!(!bad_tok_err.contains("secret-token"));
    }

    #[test]
    fn to_capture_options_maps_all_fields_and_checks_enabled_tracks() {
        let cfg = DesktopConfig {
            server_url: "http://127.0.0.1:8765/".into(),
            session_id: "room-7".into(),
            auth_token: Some("  tok-abc  ".into()),
            has_auth_token: false,
            sys: true,
            mic: true,
            sys_device: Some("monitor-1".into()),
            mic_device: Some("mic-1".into()),
            aec: true,
            play: false,
            ptt: true,
            ptt_key: "F9".into(),
            duck: Some(0.2),
        };
        let opts = cfg.to_capture_options().unwrap();
        assert_eq!(opts.server_url, "http://127.0.0.1:8765");
        assert_eq!(opts.session_id, "room-7");
        assert_eq!(opts.auth_token.as_deref(), Some("tok-abc"));
        assert!(opts.sys);
        assert!(opts.mic);
        assert_eq!(opts.sys_device.as_deref(), Some("monitor-1"));
        assert_eq!(opts.mic_device.as_deref(), Some("mic-1"));
        assert!(opts.aec);
        assert!(!opts.play);
        assert!(opts.ptt);
        assert_eq!(opts.ptt_key, "F9");
        assert_eq!(opts.duck, Some(0.2));
        assert_eq!(opts.include_pid, None);
        assert_eq!(opts.chunk_ms, DEFAULT_CHUNK_MS);

        let all_off = DesktopConfig {
            sys: false,
            mic: false,
            play: false,
            ptt: false,
            ..DesktopConfig::default()
        };
        assert!(all_off.to_capture_options().is_err());
    }

    #[test]
    fn os_config_path_resolution_matches_platform_conventions() {
        assert_eq!(
            resolve_windows_config_path(Some(r"C:\Users\Alice\AppData\Roaming"), None).unwrap(),
            PathBuf::from(r"C:\Users\Alice\AppData\Roaming")
                .join("Sidear")
                .join("config.json")
        );
        assert_eq!(
            resolve_windows_config_path(Some("  "), Some(r"C:\Users\Alice")).unwrap(),
            PathBuf::from(r"C:\Users\Alice")
                .join("AppData")
                .join("Roaming")
                .join("Sidear")
                .join("config.json")
        );
        assert!(resolve_windows_config_path(None, None).is_err());

        assert_eq!(
            resolve_macos_config_path(Some("/Users/alice")).unwrap(),
            PathBuf::from("/Users/alice/Library/Application Support/Sidear/config.json")
        );
        assert!(resolve_macos_config_path(None).is_err());

        assert_eq!(
            resolve_linux_config_path(Some("/xdg/cfg"), Some("/home/alice")).unwrap(),
            PathBuf::from("/xdg/cfg/sidear/config.json")
        );
        assert_eq!(
            resolve_linux_config_path(Some(" "), Some("/home/alice")).unwrap(),
            PathBuf::from("/home/alice/.config/sidear/config.json")
        );
        assert!(resolve_linux_config_path(None, None).is_err());
    }

    #[test]
    fn round_trip_save_and_load_atomic_and_restricts_unix_mode() {
        let dir = unique_temp_dir("roundtrip");
        let path = dir.join("nested").join("config.json");

        // Missing file falls back cleanly to defaults.
        assert_eq!(load_config_from(&path).unwrap(), DesktopConfig::default());

        let first = DesktopConfig {
            server_url: "https://remote.example:8765/".into(),
            session_id: "s1".into(),
            auth_token: Some("tok-1".into()),
            has_auth_token: false,
            sys: true,
            mic: false,
            sys_device: Some("dev-sys".into()),
            mic_device: None,
            aec: false,
            play: true,
            ptt: false,
            ptt_key: "F10".into(),
            duck: Some(0.15),
        };
        let saved = save_config_to(&path, &first).unwrap();
        assert_eq!(saved.server_url, "https://remote.example:8765");
        assert!(saved.has_auth_token);
        assert_eq!(load_config_from(&path).unwrap(), saved);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "config.json must be owner-only (0600)");
        }

        // Atomic overwrite works cleanly and leaves no temp files behind.
        let second = DesktopConfig {
            session_id: "s2".into(),
            auth_token: None,
            ..saved
        };
        let saved2 = save_config_to(&path, &second).unwrap();
        assert!(!saved2.has_auth_token);
        assert_eq!(load_config_from(&path).unwrap(), saved2);

        let entries: Vec<_> = fs::read_dir(path.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec!["config.json".to_string()]);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn sanitize_for_webview_strips_secret_and_reflects_has_auth_token() {
        let with_token = DesktopConfig {
            auth_token: Some("super-secret-bearer".into()),
            has_auth_token: false,
            ..DesktopConfig::default()
        };
        let view = sanitize_for_webview(&with_token);
        assert_eq!(view.auth_token, None);
        assert!(view.has_auth_token);
        let json = serde_json::to_string(&view).unwrap();
        assert!(!json.contains("super-secret-bearer"));
        assert!(json.contains("\"has_auth_token\":true"));

        let blank_token = DesktopConfig {
            auth_token: Some("   ".into()),
            has_auth_token: true,
            ..DesktopConfig::default()
        };
        let blank_view = sanitize_for_webview(&blank_token);
        assert_eq!(blank_view.auth_token, None);
        assert!(!blank_view.has_auth_token);

        let no_token = DesktopConfig {
            auth_token: None,
            has_auth_token: true,
            ..DesktopConfig::default()
        };
        let no_view = sanitize_for_webview(&no_token);
        assert_eq!(no_view.auth_token, None);
        assert!(!no_view.has_auth_token);
    }

    #[test]
    fn resolve_auth_token_prefers_explicit_and_falls_back_to_stored() {
        assert_eq!(
            resolve_auth_token(Some("  explicit-tok  ".into()), Some("stored-tok".into())),
            Some("explicit-tok".into())
        );
        assert_eq!(
            resolve_auth_token(None, Some("  stored-tok  ".into())),
            Some("stored-tok".into())
        );
        assert_eq!(
            resolve_auth_token(Some("   ".into()), Some("stored-tok".into())),
            Some("stored-tok".into())
        );
        assert_eq!(resolve_auth_token(None, None), None);
        assert_eq!(resolve_auth_token(Some(" ".into()), Some(" ".into())), None);
    }

    #[test]
    fn save_preserving_auth_keeps_stored_token_and_clear_removes_it() {
        let dir = unique_temp_dir("preserve-auth");
        let path = dir.join("config.json");

        // 1. Pair / save an initial token natively.
        let paired =
            save_paired_credentials_to(&path, "https://sidear.example/", "tok-initial").unwrap();
        assert_eq!(paired.server_url, "https://sidear.example");
        assert_eq!(paired.auth_token.as_deref(), Some("tok-initial"));
        assert!(paired.has_auth_token);

        // 2. WebView saves updated device settings with auth_token: None -> token preserved!
        let mut from_webview = sanitize_for_webview(&paired);
        assert_eq!(from_webview.auth_token, None);
        assert!(from_webview.has_auth_token);
        from_webview.mic_device = Some("USB Mic".into());

        let persisted = save_config_preserving_auth_to(&path, &from_webview).unwrap();
        assert_eq!(persisted.auth_token.as_deref(), Some("tok-initial"));
        assert!(persisted.has_auth_token);
        assert_eq!(persisted.mic_device.as_deref(), Some("USB Mic"));
        assert_eq!(
            load_config_from(&path).unwrap().auth_token.as_deref(),
            Some("tok-initial")
        );

        // 3. Explicit non-empty token replaces the stored token.
        let mut rotated = from_webview.clone();
        rotated.auth_token = Some("  tok-rotated  ".into());
        let persisted2 = save_config_preserving_auth_to(&path, &rotated).unwrap();
        assert_eq!(persisted2.auth_token.as_deref(), Some("tok-rotated"));
        assert!(persisted2.has_auth_token);

        // 4. Invalid explicit token fails without mutating the stored token on disk.
        let mut bad = from_webview.clone();
        bad.auth_token = Some("bad\r\nsecret".into());
        let err = save_config_preserving_auth_to(&path, &bad).unwrap_err();
        assert!(!err.contains("secret"));
        assert_eq!(
            load_config_from(&path).unwrap().auth_token.as_deref(),
            Some("tok-rotated")
        );

        // 5. clear_auth_token_at removes the stored token atomically while preserving preferences.
        let cleared = clear_auth_token_at(&path).unwrap();
        assert_eq!(cleared.auth_token, None);
        assert!(!cleared.has_auth_token);
        assert_eq!(cleared.mic_device.as_deref(), Some("USB Mic"));
        let reloaded = load_config_from(&path).unwrap();
        assert_eq!(reloaded.auth_token, None);
        assert!(!reloaded.has_auth_token);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        let _ = fs::remove_dir_all(&dir);
    }
}
