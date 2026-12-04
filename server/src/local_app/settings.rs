//! Integrates local application settings.
use std::{collections::BTreeMap, fs, path::PathBuf};

use serde_json::Value;

use crate::{Error, Result};

const NO_PROXY_KEY: &str = "http.noProxy";
const KEYS: [&str; 5] = [
    "http.proxy",
    "http.proxyKerberosServicePrincipal",
    "http.proxySupport",
    "cursor.general.disableHttp2",
    "http.experimental.systemCertificatesV2",
];

/// `http.proxy` only covers requests that Cursor's own network stack makes.
/// The Squirrel.Mac updater runs in Electron's main process over the macOS
/// system proxy, so `/updates/api/update/...` never reaches the local proxy
/// and the 204 answer there cannot pin the version. `update.mode` is the only
/// switch that disables that updater (`update#ctor - updates are disabled by
/// user preference`). `cursor.agentHost.updateMode` additionally stops the
/// separate agent-host updater, which otherwise polls downloads.cursor.com
/// for new modules every five minutes.
const UPDATE_KEYS: [(&str, &str); 2] = [
    ("update.mode", "none"),
    ("cursor.agentHost.updateMode", "none"),
];

fn path() -> Result<PathBuf> {
    let home = dirs::home_dir()
        .ok_or_else(|| Error::Config("cannot resolve user home directory".into()))?;
    match std::env::consts::OS {
        "macos" => Ok(home.join("Library/Application Support/Cursor/User/settings.json")),
        "windows" => Ok(std::env::var_os("APPDATA")
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join("AppData/Roaming"))
            .join("Cursor/User/settings.json")),
        "linux" => Ok(std::env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join(".config"))
            .join("Cursor/User/settings.json")),
        platform => Err(Error::Config(format!(
            "Cursor settings are unsupported on {platform}"
        ))),
    }
}

fn read() -> Result<BTreeMap<String, Value>> {
    let path = path()?;
    let data = match fs::read_to_string(path) {
        Ok(data) => data,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(error) => return Err(error.into()),
    };
    if data.trim().is_empty() {
        return Ok(BTreeMap::new());
    }
    json5::from_str(&data)
        .map_err(|error| Error::Config(format!("parse Cursor settings JSONC: {error}")))
}

fn write(settings: &BTreeMap<String, Value>) -> Result<()> {
    let path = path()?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let data = serde_json::to_vec_pretty(settings)?;
    let temp = path.with_extension("json.tmp");
    fs::write(&temp, [data.as_slice(), b"\n"].concat())?;
    fs::rename(temp, path)?;
    Ok(())
}

pub fn apply_managed_settings(proxy_url: &str) -> Result<()> {
    let mut settings = read()?;
    apply_to_map(&mut settings, proxy_url);
    write(&settings)
}

fn apply_to_map(settings: &mut BTreeMap<String, Value>, proxy_url: &str) {
    settings.remove(NO_PROXY_KEY);
    settings.insert(KEYS[0].into(), Value::String(proxy_url.into()));
    settings.insert(KEYS[1].into(), Value::String(proxy_url.into()));
    settings.insert(KEYS[2].into(), Value::String("on".into()));
    settings.insert(KEYS[3].into(), Value::Bool(true));
    settings.insert(KEYS[4].into(), Value::Bool(true));
    for (key, value) in UPDATE_KEYS {
        settings.insert(key.into(), Value::String(value.into()));
    }
}

pub fn clear_managed_settings() -> Result<()> {
    let mut settings = read()?;
    let before = settings.len();
    for key in KEYS {
        settings.remove(key);
    }
    for (key, _) in UPDATE_KEYS {
        settings.remove(key);
    }
    if settings.len() != before {
        write(&settings)?;
    }
    Ok(())
}

pub fn managed_settings_match(proxy_url: &str) -> Result<bool> {
    let settings = read()?;
    Ok(matches_map(&settings, proxy_url))
}

fn matches_map(settings: &BTreeMap<String, Value>, proxy_url: &str) -> bool {
    settings.get(KEYS[0]) == Some(&Value::String(proxy_url.into()))
        && settings.get(KEYS[1]) == Some(&Value::String(proxy_url.into()))
        && settings.get(KEYS[2]) == Some(&Value::String("on".into()))
        && settings.get(KEYS[3]) == Some(&Value::Bool(true))
        && settings.get(KEYS[4]) == Some(&Value::Bool(true))
        && UPDATE_KEYS
            .iter()
            .all(|(key, value)| settings.get(*key) == Some(&Value::String((*value).into())))
}

pub fn clear_stale_managed_settings() -> Result<()> {
    let settings = read()?;
    let managed_signature = settings.get(KEYS[2]) == Some(&Value::String("on".into()))
        && settings.get(KEYS[3]) == Some(&Value::Bool(true))
        && settings.get(KEYS[4]) == Some(&Value::Bool(true));
    let loopback = settings
        .get(KEYS[0])
        .and_then(Value::as_str)
        .and_then(|value| value.parse::<reqwest::Url>().ok())
        .and_then(|url| url.host_str().map(str::to_owned))
        .is_some_and(|host| matches!(host.as_str(), "127.0.0.1" | "localhost" | "::1"));
    if managed_signature && loopback {
        clear_managed_settings()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const PROXY_URL: &str = "http://127.0.0.1:60368";

    fn managed_map(proxy_url: &str) -> BTreeMap<String, Value> {
        let mut settings = BTreeMap::new();
        apply_to_map(&mut settings, proxy_url);
        settings
    }

    /// The local proxy cannot see Squirrel's update check, so the rule that
    /// actually pins the Cursor version must be written next to the proxy keys.
    #[test]
    fn managed_settings_pin_the_cursor_updater() {
        let settings = managed_map(PROXY_URL);
        assert_eq!(
            settings.get("update.mode"),
            Some(&Value::String("none".into()))
        );
        assert_eq!(
            settings.get("cursor.agentHost.updateMode"),
            Some(&Value::String("none".into()))
        );
        assert!(matches_map(&settings, PROXY_URL));
    }

    #[test]
    fn drifted_or_missing_update_mode_is_not_a_match() {
        let mut settings = managed_map(PROXY_URL);
        settings.insert("update.mode".into(), Value::String("default".into()));
        assert!(!matches_map(&settings, PROXY_URL));

        settings.remove("update.mode");
        assert!(!matches_map(&settings, PROXY_URL));
    }

    #[test]
    fn other_proxy_url_is_not_a_match() {
        let settings = managed_map(PROXY_URL);
        assert!(!matches_map(&settings, "http://127.0.0.1:1"));
    }
}
