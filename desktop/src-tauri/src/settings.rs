//! Persistent OS-native desktop configuration (`config.json`) with origin-bound
//! native Bearer credentials, redacted `Debug`, `0600` Unix permissions, and
//! atomic temp-file replacement.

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

/// WebView-facing desktop client settings matching `web/src/lib/hostBridge.ts` (`DesktopConfig`).
///
/// Intentionally omits any raw `auth_token` secret; WebView only observes
/// `has_auth_token` and `paired_server_url` (both owned natively on disk).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DesktopConfig {
    pub server_url: String,
    pub session_id: String,
    #[serde(default)]
    pub has_auth_token: bool,
    #[serde(default)]
    pub paired_server_url: Option<String>,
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
            has_auth_token: false,
            paired_server_url: None,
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

/// Private on-disk desktop configuration (`config.json`, `0600` on Unix).
///
/// Stores the native Bearer `auth_token` bound to `paired_server_url` alongside
/// user preferences. Never serialized directly to WebView.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PersistedConfig {
    pub server_url: String,
    pub session_id: String,
    pub auth_token: Option<String>,
    pub paired_server_url: Option<String>,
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

impl Default for PersistedConfig {
    fn default() -> Self {
        Self {
            server_url: DEFAULT_SERVER.to_string(),
            session_id: DEFAULT_SESSION.to_string(),
            auth_token: None,
            paired_server_url: None,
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

impl fmt::Debug for PersistedConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PersistedConfig")
            .field("server_url", &self.server_url)
            .field("session_id", &self.session_id)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "<redacted>"),
            )
            .field("paired_server_url", &self.paired_server_url)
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

fn normalize_ptt_key(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        default_ptt_key()
    } else {
        trimmed.to_string()
    }
}

/// Extract a canonical lowercase `scheme://host:effective_port` origin key for
/// origin-scoped Bearer token matching (defaulting to port `80` for `http` and
/// `443` for `https`, with `ws`/`wss` normalized onto `http`/`https`).
pub fn server_origin_key(raw_url: &str) -> Option<String> {
    let endpoint = ServerEndpoint::new(raw_url, DEFAULT_SESSION).ok()?;
    let normalized = endpoint.server_url();
    let (scheme_raw, rest) = normalized.split_once("://")?;
    let scheme = scheme_raw.to_ascii_lowercase();
    let default_port: u16 = match scheme.as_str() {
        "http" => 80,
        "https" => 443,
        _ => return None,
    };
    let authority = rest.split('/').next()?;
    if authority.is_empty() {
        return None;
    }
    let (host, port) = if authority.starts_with('[') {
        let close = authority.find(']')?;
        let host = &authority[..=close];
        let tail = &authority[close + 1..];
        let port = if tail.is_empty() {
            default_port
        } else {
            tail.strip_prefix(':')?.parse::<u16>().ok()?
        };
        (host, port)
    } else if let Some((h, p)) = authority.rsplit_once(':') {
        let port = p.parse::<u16>().ok()?;
        (h, port)
    } else {
        (authority, default_port)
    };
    if host.is_empty() {
        return None;
    }
    Some(format!("{scheme}://{}:{port}", host.to_ascii_lowercase()))
}

/// Resolve the stored Bearer token for `target_url`, returning `Some(token)`
/// **only** when `server_origin_key(target_url)` matches
/// `server_origin_key(persisted.paired_server_url)`.
///
/// Fails closed (`None`) whenever no token is stored, `paired_server_url` is
/// absent, either URL is invalid, or the scheme/host/effective port differs.
pub fn resolve_token_for_server(target_url: &str, persisted: &PersistedConfig) -> Option<String> {
    let token = trim_optional(&persisted.auth_token)?;
    let paired_url = trim_optional(&persisted.paired_server_url)?;
    let target_origin = server_origin_key(target_url)?;
    let paired_origin = server_origin_key(&paired_url)?;
    if target_origin == paired_origin {
        Some(token)
    } else {
        None
    }
}

/// Validate and normalize WebView-provided non-secret preferences.
///
/// Strips `has_auth_token` and `paired_server_url` because native auth status
/// is owned exclusively by [`PersistedConfig`] on disk.
pub fn validate_desktop_config(config: &DesktopConfig) -> Result<DesktopConfig, String> {
    let endpoint = ServerEndpoint::new(&config.server_url, &config.session_id)?;
    if let Some(duck) = config.duck {
        validate_duck(duck)?;
    }
    Ok(DesktopConfig {
        server_url: endpoint.server_url().to_string(),
        session_id: endpoint.session_id().to_string(),
        has_auth_token: false,
        paired_server_url: None,
        sys: config.sys,
        mic: config.mic,
        sys_device: trim_optional(&config.sys_device),
        mic_device: trim_optional(&config.mic_device),
        aec: config.aec,
        play: config.play,
        ptt: config.ptt,
        ptt_key: normalize_ptt_key(&config.ptt_key),
        duck: config.duck,
    })
}

/// Validate and normalize a [`PersistedConfig`], returning the sanitized value.
pub fn validate_persisted_config(config: &PersistedConfig) -> Result<PersistedConfig, String> {
    let endpoint = ServerEndpoint::new(&config.server_url, &config.session_id)?;
    let auth_token = validate_auth_token(&config.auth_token)?;
    let paired_server_url = if auth_token.is_some() {
        match trim_optional(&config.paired_server_url) {
            Some(raw_paired) => {
                let paired_ep = ServerEndpoint::new(&raw_paired, DEFAULT_SESSION)?;
                Some(paired_ep.server_url().to_string())
            }
            None => None,
        }
    } else {
        None
    };
    if let Some(duck) = config.duck {
        validate_duck(duck)?;
    }
    Ok(PersistedConfig {
        server_url: endpoint.server_url().to_string(),
        session_id: endpoint.session_id().to_string(),
        auth_token,
        paired_server_url,
        sys: config.sys,
        mic: config.mic,
        sys_device: trim_optional(&config.sys_device),
        mic_device: trim_optional(&config.mic_device),
        aec: config.aec,
        play: config.play,
        ptt: config.ptt,
        ptt_key: normalize_ptt_key(&config.ptt_key),
        duck: config.duck,
    })
}

impl PersistedConfig {
    /// Validate and normalize this persisted config.
    pub fn validate(&self) -> Result<Self, String> {
        validate_persisted_config(self)
    }

    /// Produce the WebView-safe [`DesktopConfig`] projection (never exposes `auth_token`).
    pub fn to_webview_config(&self) -> DesktopConfig {
        let has_auth_token = self
            .auth_token
            .as_deref()
            .is_some_and(|t| !t.trim().is_empty());
        let paired_server_url = if has_auth_token {
            trim_optional(&self.paired_server_url)
        } else {
            None
        };
        DesktopConfig {
            server_url: self.server_url.clone(),
            session_id: self.session_id.clone(),
            has_auth_token,
            paired_server_url,
            sys: self.sys,
            mic: self.mic,
            sys_device: self.sys_device.clone(),
            mic_device: self.mic_device.clone(),
            aec: self.aec,
            play: self.play,
            ptt: self.ptt,
            ptt_key: self.ptt_key.clone(),
            duck: self.duck,
        }
    }
}

impl DesktopConfig {
    /// Validate and normalize non-secret desktop preferences.
    pub fn validate(&self) -> Result<Self, String> {
        validate_desktop_config(self)
    }

    /// Convert validated preferences + an origin-resolved native `auth_token`
    /// into [`CaptureOptions`] ready for `sidear_io::runtime::CaptureRuntime::start`.
    pub fn to_capture_options(&self, auth_token: Option<String>) -> Result<CaptureOptions, String> {
        let clean = validate_desktop_config(self)?;
        let clean_token = validate_auth_token(&auth_token)?;
        if !(clean.sys || clean.mic || clean.play || clean.ptt) {
            return Err(
                "enable at least one audio source (system audio or microphone) before starting capture"
                    .to_string(),
            );
        }
        Ok(CaptureOptions {
            server_url: clean.server_url,
            session_id: clean.session_id,
            auth_token: clean_token,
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

/// Load [`PersistedConfig`] from the OS config path, returning defaults when no file exists yet.
pub fn load_persisted_config() -> Result<PersistedConfig, String> {
    let path = default_config_path()?;
    load_persisted_config_from(&path)
}

/// Best-effort read of the natively stored Bearer token for `target_url` (origin-checked).
pub fn load_token_for_server(target_url: &str) -> Option<String> {
    let persisted = load_persisted_config().ok()?;
    resolve_token_for_server(target_url, &persisted)
}

/// Load [`PersistedConfig`] from `path`, returning defaults when the file does not exist.
pub fn load_persisted_config_from(path: &Path) -> Result<PersistedConfig, String> {
    let raw = match fs::read_to_string(path) {
        Ok(content) => content,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(PersistedConfig::default());
        }
        Err(err) => {
            return Err(format!("failed to read desktop config: {err}"));
        }
    };
    let parsed: PersistedConfig = serde_json::from_str(&raw)
        .map_err(|err| format!("failed to parse desktop config JSON: {err}"))?;
    validate_persisted_config(&parsed)
}

/// Atomically save non-secret WebView preferences to the OS config path,
/// leaving any stored `auth_token` and `paired_server_url` untouched on disk.
pub fn save_preferences(prefs: &DesktopConfig) -> Result<PersistedConfig, String> {
    let path = default_config_path()?;
    save_preferences_to(&path, prefs)
}

/// Atomically save non-secret WebView preferences to `path`, preserving any
/// existing stored `auth_token` and `paired_server_url` untouched on disk.
pub fn save_preferences_to(path: &Path, prefs: &DesktopConfig) -> Result<PersistedConfig, String> {
    let clean_prefs = validate_desktop_config(prefs)?;
    let existing = load_persisted_config_from(path).unwrap_or_default();
    let merged = PersistedConfig {
        server_url: clean_prefs.server_url,
        session_id: clean_prefs.session_id,
        auth_token: existing.auth_token,
        paired_server_url: existing.paired_server_url,
        sys: clean_prefs.sys,
        mic: clean_prefs.mic,
        sys_device: clean_prefs.sys_device,
        mic_device: clean_prefs.mic_device,
        aec: clean_prefs.aec,
        play: clean_prefs.play,
        ptt: clean_prefs.ptt,
        ptt_key: clean_prefs.ptt_key,
        duck: clean_prefs.duck,
    };
    save_persisted_config_to(path, &merged)
}

/// Atomically persist paired `server_url`, `paired_server_url`, and `auth_token`
/// into `path` (`0600` on Unix) while keeping other saved desktop preferences intact.
pub fn save_paired_credentials_to(
    path: &Path,
    server_url: &str,
    token: &str,
) -> Result<PersistedConfig, String> {
    let endpoint = ServerEndpoint::new(server_url, DEFAULT_SESSION)?;
    let clean_token = validate_auth_token(&Some(token.to_string()))?
        .ok_or_else(|| "auth_token must be non-empty".to_string())?;
    let normalized = endpoint.server_url().to_string();

    let mut cfg = load_persisted_config_from(path).unwrap_or_default();
    cfg.server_url = normalized.clone();
    cfg.paired_server_url = Some(normalized);
    cfg.auth_token = Some(clean_token);
    save_persisted_config_to(path, &cfg)
}

/// Atomically clear both `auth_token` and `paired_server_url` in the OS config path.
pub fn clear_auth_token() -> Result<PersistedConfig, String> {
    let path = default_config_path()?;
    clear_auth_token_at(&path)
}

/// Atomically clear both `auth_token` and `paired_server_url` in `path` (`0600` on Unix)
/// while preserving all non-secret preferences.
pub fn clear_auth_token_at(path: &Path) -> Result<PersistedConfig, String> {
    let mut cfg = load_persisted_config_from(path)?;
    cfg.auth_token = None;
    cfg.paired_server_url = None;
    save_persisted_config_to(path, &cfg)
}

/// Validate and atomically save [`PersistedConfig`] to `path` (temp file + rename; `0600` on Unix).
pub fn save_persisted_config_to(
    path: &Path,
    config: &PersistedConfig,
) -> Result<PersistedConfig, String> {
    let clean = validate_persisted_config(config)?;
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
    fn desktop_config_defaults_and_json_schema_have_no_auth_token() {
        let cfg = DesktopConfig::default();
        assert_eq!(cfg.server_url, "http://127.0.0.1:8765");
        assert_eq!(cfg.session_id, "default");
        assert!(!cfg.has_auth_token);
        assert_eq!(cfg.paired_server_url, None);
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
        assert!(
            !obj.contains_key("auth_token"),
            "WebView DesktopConfig must NEVER serialize an auth_token key"
        );
        let mut keys: Vec<&str> = obj.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            vec![
                "aec",
                "duck",
                "has_auth_token",
                "mic",
                "mic_device",
                "paired_server_url",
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
    fn persisted_debug_redacts_auth_token() {
        let cfg = PersistedConfig {
            auth_token: Some("super-secret-bearer-token".to_string()),
            paired_server_url: Some("https://sidear.example".to_string()),
            ..PersistedConfig::default()
        };
        let rendered = format!("{cfg:?}");
        assert!(!rendered.contains("super-secret-bearer-token"));
        assert!(rendered.contains("<redacted>"));
        assert!(rendered.contains("https://sidear.example"));
    }

    #[test]
    fn server_origin_key_normalizes_scheme_host_and_default_ports() {
        assert_eq!(
            server_origin_key("http://127.0.0.1:80").as_deref(),
            Some("http://127.0.0.1:80")
        );
        assert_eq!(
            server_origin_key("http://127.0.0.1").as_deref(),
            Some("http://127.0.0.1:80")
        );
        assert_eq!(
            server_origin_key("  HTTP://127.0.0.1/prefix/sub  ").as_deref(),
            Some("http://127.0.0.1:80")
        );
        assert_eq!(
            server_origin_key("ws://127.0.0.1:80/ws").as_deref(),
            Some("http://127.0.0.1:80")
        );
        assert_eq!(
            server_origin_key("https://Example.COM:443/sidear").as_deref(),
            Some("https://example.com:443")
        );
        assert_eq!(
            server_origin_key("https://example.com").as_deref(),
            Some("https://example.com:443")
        );
        assert_eq!(
            server_origin_key("wss://EXAMPLE.COM").as_deref(),
            Some("https://example.com:443")
        );
        assert_eq!(
            server_origin_key("http://[::1]:80/test").as_deref(),
            Some("http://[::1]:80")
        );
        assert_eq!(
            server_origin_key("http://[::1]").as_deref(),
            Some("http://[::1]:80")
        );
        assert_eq!(
            server_origin_key("http://[::1]:8765").as_deref(),
            Some("http://[::1]:8765")
        );
        assert_eq!(
            server_origin_key("http://example.com:443").as_deref(),
            Some("http://example.com:443")
        );

        assert_eq!(server_origin_key("not-a-url"), None);
        assert_eq!(server_origin_key(""), None);
        assert_eq!(server_origin_key("ftp://example.com"), None);
        assert_eq!(server_origin_key("http://user:pass@127.0.0.1:8765"), None);
    }

    #[test]
    fn resolve_token_for_server_attaches_only_on_matching_origin() {
        let persisted_http_default = PersistedConfig {
            auth_token: Some("tok-http-80".into()),
            paired_server_url: Some("http://127.0.0.1".into()),
            ..PersistedConfig::default()
        };
        assert_eq!(
            resolve_token_for_server("http://127.0.0.1:80", &persisted_http_default).as_deref(),
            Some("tok-http-80")
        );
        assert_eq!(
            resolve_token_for_server("http://127.0.0.1/sidear", &persisted_http_default).as_deref(),
            Some("tok-http-80")
        );
        assert_eq!(
            resolve_token_for_server("http://127.0.0.1:8765", &persisted_http_default),
            None
        );
        assert_eq!(
            resolve_token_for_server("https://127.0.0.1", &persisted_http_default),
            None
        );
        assert_eq!(
            resolve_token_for_server("http://localhost:80", &persisted_http_default),
            None
        );

        let persisted_https = PersistedConfig {
            auth_token: Some("  tok-prod  ".into()),
            paired_server_url: Some("https://Sidear.Example:443/app".into()),
            ..PersistedConfig::default()
        };
        assert_eq!(
            resolve_token_for_server("https://sidear.example/other", &persisted_https).as_deref(),
            Some("tok-prod")
        );
        assert_eq!(
            resolve_token_for_server("https://sidear.example:8443/app", &persisted_https),
            None
        );
        assert_eq!(
            resolve_token_for_server("http://sidear.example/app", &persisted_https),
            None
        );
        assert_eq!(
            resolve_token_for_server("https://evil.example/app", &persisted_https),
            None
        );
        assert_eq!(
            resolve_token_for_server("not-a-url", &persisted_https),
            None
        );

        // Unbound legacy token (missing paired_server_url) must fail closed.
        let unbound = PersistedConfig {
            server_url: "http://127.0.0.1:8765".into(),
            auth_token: Some("legacy-unbound".into()),
            paired_server_url: None,
            ..PersistedConfig::default()
        };
        assert_eq!(
            resolve_token_for_server("http://127.0.0.1:8765", &unbound),
            None
        );
    }

    #[test]
    fn validate_configs_sanitize_and_reject_invalid_values() {
        let dirty = PersistedConfig {
            server_url: "  https://sidear.example:8443/prefix/  ".into(),
            session_id: "  interview-1  ".into(),
            auth_token: Some("   tok-123   ".into()),
            paired_server_url: Some("  https://sidear.example:8443/prefix/  ".into()),
            sys_device: Some("   ".into()),
            mic_device: Some("  USB Mic  ".into()),
            ptt_key: "   ".into(),
            duck: Some(0.25),
            ..PersistedConfig::default()
        };
        let clean = validate_persisted_config(&dirty).unwrap();
        assert_eq!(clean.server_url, "https://sidear.example:8443/prefix");
        assert_eq!(clean.session_id, "interview-1");
        assert_eq!(clean.auth_token.as_deref(), Some("tok-123"));
        assert_eq!(
            clean.paired_server_url.as_deref(),
            Some("https://sidear.example:8443/prefix")
        );
        assert_eq!(clean.sys_device, None);
        assert_eq!(clean.mic_device.as_deref(), Some("USB Mic"));
        assert_eq!(clean.ptt_key, default_ptt_key());
        assert_eq!(clean.duck, Some(0.25));

        let blank_token = PersistedConfig {
            auth_token: Some("   ".into()),
            paired_server_url: Some("https://sidear.example".into()),
            ..PersistedConfig::default()
        };
        let clean_blank = validate_persisted_config(&blank_token).unwrap();
        assert_eq!(clean_blank.auth_token, None);
        assert_eq!(clean_blank.paired_server_url, None);

        // Invalid URLs, credentials in URL, empty session, bad duck, control chars in token.
        assert!(validate_desktop_config(&DesktopConfig {
            server_url: "not-a-url".into(),
            ..DesktopConfig::default()
        })
        .is_err());
        assert!(validate_desktop_config(&DesktopConfig {
            server_url: "http://user:pass@127.0.0.1:8765".into(),
            ..DesktopConfig::default()
        })
        .is_err());
        assert!(validate_desktop_config(&DesktopConfig {
            session_id: "   ".into(),
            ..DesktopConfig::default()
        })
        .is_err());
        assert!(validate_desktop_config(&DesktopConfig {
            duck: Some(1.5),
            ..DesktopConfig::default()
        })
        .is_err());
        assert!(validate_desktop_config(&DesktopConfig {
            duck: Some(f32::NAN),
            ..DesktopConfig::default()
        })
        .is_err());
        let bad_tok_err = validate_persisted_config(&PersistedConfig {
            auth_token: Some("bad\r\nsecret-token".into()),
            ..PersistedConfig::default()
        })
        .unwrap_err();
        assert!(!bad_tok_err.contains("secret-token"));
        assert!(validate_persisted_config(&PersistedConfig {
            auth_token: Some("tok-ok".into()),
            paired_server_url: Some("not-a-url".into()),
            ..PersistedConfig::default()
        })
        .is_err());
    }

    #[test]
    fn to_capture_options_maps_all_fields_and_checks_enabled_tracks() {
        let cfg = DesktopConfig {
            server_url: "http://127.0.0.1:8765/".into(),
            session_id: "room-7".into(),
            has_auth_token: true,
            paired_server_url: Some("http://127.0.0.1:8765".into()),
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
        let opts = cfg.to_capture_options(Some("  tok-abc  ".into())).unwrap();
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
        assert!(all_off.to_capture_options(None).is_err());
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
        assert_eq!(
            load_persisted_config_from(&path).unwrap(),
            PersistedConfig::default()
        );

        let first = PersistedConfig {
            server_url: "https://remote.example:8765/".into(),
            session_id: "s1".into(),
            auth_token: Some("tok-1".into()),
            paired_server_url: Some("https://remote.example:8765/".into()),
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
        let saved = save_persisted_config_to(&path, &first).unwrap();
        assert_eq!(saved.server_url, "https://remote.example:8765");
        assert_eq!(
            saved.paired_server_url.as_deref(),
            Some("https://remote.example:8765")
        );
        assert_eq!(load_persisted_config_from(&path).unwrap(), saved);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "config.json must be owner-only (0600)");
        }

        // Atomic overwrite works cleanly and leaves no temp files behind.
        let second = PersistedConfig {
            session_id: "s2".into(),
            auth_token: None,
            paired_server_url: None,
            ..saved
        };
        let saved2 = save_persisted_config_to(&path, &second).unwrap();
        assert_eq!(saved2.auth_token, None);
        assert_eq!(saved2.paired_server_url, None);
        assert_eq!(load_persisted_config_from(&path).unwrap(), saved2);

        let entries: Vec<_> = fs::read_dir(path.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec!["config.json".to_string()]);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn to_webview_config_omits_auth_token_and_exposes_has_auth_token_and_paired_server_url() {
        let with_token = PersistedConfig {
            server_url: "https://other.example".into(),
            auth_token: Some("super-secret-bearer".into()),
            paired_server_url: Some("https://paired.example".into()),
            ..PersistedConfig::default()
        };
        let view = with_token.to_webview_config();
        assert!(view.has_auth_token);
        assert_eq!(
            view.paired_server_url.as_deref(),
            Some("https://paired.example")
        );
        let val = serde_json::to_value(&view).unwrap();
        assert!(val.get("auth_token").is_none());
        assert_eq!(val["has_auth_token"], true);
        assert_eq!(val["paired_server_url"], "https://paired.example");
        assert!(!val.to_string().contains("super-secret-bearer"));

        let blank_token = PersistedConfig {
            auth_token: Some("   ".into()),
            paired_server_url: Some("https://paired.example".into()),
            ..PersistedConfig::default()
        };
        let blank_view = blank_token.to_webview_config();
        assert!(!blank_view.has_auth_token);
        assert_eq!(blank_view.paired_server_url, None);

        let no_token = PersistedConfig::default();
        let no_view = no_token.to_webview_config();
        assert!(!no_view.has_auth_token);
        assert_eq!(no_view.paired_server_url, None);
    }

    #[test]
    fn pair_save_preferences_and_clear_lifecycle_preserves_and_clears_origin_binding() {
        let dir = unique_temp_dir("pair-save-clear");
        let path = dir.join("config.json");

        // 1. Pair binds auth_token + paired_server_url atomically on disk.
        let paired =
            save_paired_credentials_to(&path, "https://sidear.example/", "tok-initial").unwrap();
        assert_eq!(paired.server_url, "https://sidear.example");
        assert_eq!(
            paired.paired_server_url.as_deref(),
            Some("https://sidear.example")
        );
        assert_eq!(paired.auth_token.as_deref(), Some("tok-initial"));
        assert_eq!(
            resolve_token_for_server("https://sidear.example:443", &paired).as_deref(),
            Some("tok-initial")
        );

        // 2. WebView saves updated server_url & device preferences (even attempting to spoof
        // paired_server_url / has_auth_token) -> disk auth_token & paired_server_url stay untouched!
        let mut from_webview = paired.to_webview_config();
        from_webview.server_url = "https://other.example:8765".into();
        from_webview.mic_device = Some("USB Mic".into());
        from_webview.has_auth_token = false;
        from_webview.paired_server_url = Some("https://other.example:8765".into());

        let persisted = save_preferences_to(&path, &from_webview).unwrap();
        assert_eq!(persisted.server_url, "https://other.example:8765");
        assert_eq!(persisted.mic_device.as_deref(), Some("USB Mic"));
        assert_eq!(persisted.auth_token.as_deref(), Some("tok-initial"));
        assert_eq!(
            persisted.paired_server_url.as_deref(),
            Some("https://sidear.example")
        );
        // Token must NOT resolve for the newly saved non-paired server, only for the paired one.
        assert_eq!(
            resolve_token_for_server("https://other.example:8765", &persisted),
            None
        );
        assert_eq!(
            resolve_token_for_server("https://sidear.example", &persisted).as_deref(),
            Some("tok-initial")
        );
        let reloaded = load_persisted_config_from(&path).unwrap();
        assert_eq!(reloaded, persisted);

        // 3. clear_auth_token_at removes BOTH auth_token and paired_server_url while keeping preferences.
        let cleared = clear_auth_token_at(&path).unwrap();
        assert_eq!(cleared.auth_token, None);
        assert_eq!(cleared.paired_server_url, None);
        assert_eq!(cleared.server_url, "https://other.example:8765");
        assert_eq!(cleared.mic_device.as_deref(), Some("USB Mic"));
        let cleared_view = cleared.to_webview_config();
        assert!(!cleared_view.has_auth_token);
        assert_eq!(cleared_view.paired_server_url, None);

        let reloaded2 = load_persisted_config_from(&path).unwrap();
        assert_eq!(reloaded2.auth_token, None);
        assert_eq!(reloaded2.paired_server_url, None);
        assert_eq!(
            resolve_token_for_server("https://sidear.example", &reloaded2),
            None
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_config_without_paired_server_url_loads_safely_and_fails_closed() {
        let dir = unique_temp_dir("legacy");
        let path = dir.join("config.json");
        fs::write(
            &path,
            r#"{
                "server_url": "http://127.0.0.1:8765",
                "session_id": "default",
                "auth_token": "legacy-tok",
                "has_auth_token": true,
                "sys": true,
                "mic": true
            }"#,
        )
        .unwrap();

        let loaded = load_persisted_config_from(&path).unwrap();
        assert_eq!(loaded.auth_token.as_deref(), Some("legacy-tok"));
        assert_eq!(loaded.paired_server_url, None);
        assert_eq!(
            resolve_token_for_server("http://127.0.0.1:8765", &loaded),
            None
        );
        let view = loaded.to_webview_config();
        assert!(view.has_auth_token);
        assert_eq!(view.paired_server_url, None);

        let _ = fs::remove_dir_all(&dir);
    }
}
