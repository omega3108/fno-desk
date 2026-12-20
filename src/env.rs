use std::collections::HashMap;
use std::fs;
use std::path::Path;

use chrono::Utc;
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::config::{app_root_dir, atomic_write_string, current_kite_trading_day, path_in_data, BrokerConfig};

#[derive(Debug, Clone, Default)]
pub struct LiveEnv {
    pub env_file_found: bool,
    pub kite_api_key: String,
    pub kite_api_secret: String,
    pub kite_redirect_url: String,
    pub kite_auto_open_login: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KiteSessionCache {
    pub trading_day: String,
    pub api_key_hash: String,
    pub access_token: String,
    pub user_id: String,
    pub user_name: String,
    pub saved_at: String,
}

fn is_placeholder(val: &str) -> bool {
    let v = val.trim().to_ascii_lowercase();
    v.is_empty()
        || v.starts_with("your_")
        || v.contains("replace_me")
        || v == "changeme"
        || v == "example"
}

pub fn parse_env_text(raw: &str) -> HashMap<String, String> {
    let cleaned = raw.strip_prefix('\u{feff}').unwrap_or(raw);
    let mut map = HashMap::new();
    for line in cleaned.lines() {
        let t = line.trim();
        if t.is_empty() || t.starts_with('#') {
            continue;
        }
        let t = t.strip_prefix("export ").unwrap_or(t).trim();
        let Some((k, v_raw)) = t.split_once('=') else {
            continue;
        };
        let key = k.trim().to_string();
        let mut val = v_raw.trim().to_string();
        if val.starts_with('"') {
            if let Some(end_q) = val[1..].find('"') {
                val = val[1..1 + end_q].to_string();
            }
        } else if val.starts_with('\'') {
            if let Some(end_q) = val[1..].find('\'') {
                val = val[1..1 + end_q].to_string();
            }
        } else if let Some((before_comment, _)) = val.split_once(" #") {
            val = before_comment.trim().to_string();
        }
        if !key.is_empty() {
            map.insert(key, val);
        }
    }
    map
}

pub fn ensure_env_example() {
    let root = app_root_dir();
    let example = root.join(".env.live.example");
    if !example.exists() {
        let template = "\
# Copy this file to .env.live and fill in your Zerodha Kite API credentials.
# .env.live stays on your computer only and is never shared.
# Set your Kite Redirect URL in the Zerodha Developer Console to:
#   http://127.0.0.1:7878/kite/callback

KITE_API_KEY=your_kite_api_key
KITE_API_SECRET=your_kite_api_secret
KITE_REDIRECT_URL=http://127.0.0.1:7878/kite/callback
KITE_AUTO_OPEN_LOGIN=false
";
        let _ = fs::write(&example, template);
    }
}

pub fn load_live_env(port: u16) -> LiveEnv {
    ensure_env_example();
    let env_path = app_root_dir().join(".env.live");
    let mut vars = HashMap::new();
    let mut found = false;
    if let Ok(raw) = fs::read_to_string(&env_path) {
        found = true;
        vars = parse_env_text(&raw);
    }

    let get_var = |name: &str| -> String {
        if let Ok(v) = std::env::var(name) {
            if !is_placeholder(&v) {
                return v.trim().to_string();
            }
        }
        if let Some(v) = vars.get(name) {
            if !is_placeholder(v) {
                return v.trim().to_string();
            }
        }
        String::new()
    };

    let default_redir = format!("http://127.0.0.1:{port}/kite/callback");
    let redir = get_var("KITE_REDIRECT_URL");
    let auto_open = get_var("KITE_AUTO_OPEN_LOGIN").eq_ignore_ascii_case("true")
        || get_var("KITE_AUTO_OPEN_LOGIN") == "1";

    LiveEnv {
        env_file_found: found,
        kite_api_key: get_var("KITE_API_KEY"),
        kite_api_secret: get_var("KITE_API_SECRET"),
        kite_redirect_url: if redir.is_empty() { default_redir } else { redir },
        kite_auto_open_login: auto_open,
    }
}

pub fn api_key_fingerprint(api_key: &str) -> String {
    let mut h = Sha256::new();
    h.update(api_key.trim().as_bytes());
    hex::encode(h.finalize())[..16].to_string()
}

pub fn session_cache_path() -> std::path::PathBuf {
    path_in_data("kite_session.json")
}

pub fn load_valid_kite_session(api_key: &str) -> Option<KiteSessionCache> {
    if api_key.trim().is_empty() {
        return None;
    }
    load_valid_kite_session_from(&session_cache_path(), api_key)
}

pub fn load_valid_kite_session_from(path: &Path, api_key: &str) -> Option<KiteSessionCache> {
    let raw = fs::read_to_string(path).ok()?;
    let cache: KiteSessionCache = serde_json::from_str(&raw).ok()?;
    let ist_now = Utc::now().with_timezone(&Kolkata);
    let today_key = current_kite_trading_day(ist_now);
    if cache.trading_day != today_key {
        return None;
    }
    if cache.api_key_hash != api_key_fingerprint(api_key) {
        return None;
    }
    if cache.access_token.trim().is_empty() {
        return None;
    }
    Some(cache)
}

pub fn save_kite_session(
    api_key: &str,
    access_token: &str,
    user_id: &str,
    user_name: &str,
) -> Result<KiteSessionCache, String> {
    let ist_now = Utc::now().with_timezone(&Kolkata);
    let cache = KiteSessionCache {
        trading_day: current_kite_trading_day(ist_now),
        api_key_hash: api_key_fingerprint(api_key),
        access_token: access_token.trim().to_string(),
        user_id: user_id.trim().to_string(),
        user_name: user_name.trim().to_string(),
        saved_at: ist_now.format("%Y-%m-%d %H:%M:%S IST").to_string(),
    };
    let json = serde_json::to_string_pretty(&cache)
        .map_err(|e| format!("Could not format Kite session cache: {e}"))?;
    atomic_write_string(&session_cache_path(), &json)?;
    Ok(cache)
}

pub fn apply_env_and_session(broker: &mut BrokerConfig, live_env: &LiveEnv) -> Option<KiteSessionCache> {
    if !live_env.kite_api_key.is_empty() {
        broker.kite_api_key = live_env.kite_api_key.clone();
    }
    if !live_env.kite_api_secret.is_empty() {
        broker.kite_api_secret = live_env.kite_api_secret.clone();
    }
    if live_env.kite_auto_open_login {
        broker.auto_open_kite_login = true;
    }

    if let Some(sess) = load_valid_kite_session(&broker.kite_api_key) {
        broker.kite_access_token = sess.access_token.clone();
        return Some(sess);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_env_with_bom_quotes_and_placeholders() {
        let raw = "\u{feff}# comment\nKITE_API_KEY=\"abc123\" # inline\nKITE_API_SECRET='sec_xyz'\nKITE_REDIRECT_URL=your_redirect_here\nexport KITE_AUTO_OPEN_LOGIN=true\n";
        let m = parse_env_text(raw);
        assert_eq!(m.get("KITE_API_KEY").map(String::as_str), Some("abc123"));
        assert_eq!(m.get("KITE_API_SECRET").map(String::as_str), Some("sec_xyz"));
        assert!(is_placeholder(m.get("KITE_REDIRECT_URL").unwrap()));
        assert_eq!(m.get("KITE_AUTO_OPEN_LOGIN").map(String::as_str), Some("true"));
    }
}
