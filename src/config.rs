use chrono::{DateTime, Datelike, Duration as ChronoDuration, NaiveDate, NaiveTime, Timelike, Utc, Weekday};
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};

use crate::models::{
    DirectionalMode, FeedProvider, OptionType, OrderType, ProductType, ReferenceBasis,
};

/// Resolve workspace/app root directory (handles running from target/release, repo root, or shortcuts).
pub fn app_root_dir() -> PathBuf {
    if let Ok(cwd) = std::env::current_dir() {
        if cwd.join("Cargo.toml").exists() || cwd.join("config").exists() {
            return cwd;
        }
    }
    if let Ok(exe) = std::env::current_exe() {
        let mut cur = exe.parent().map(Path::to_path_buf);
        for _ in 0..4 {
            if let Some(dir) = cur {
                if dir.join("Cargo.toml").exists() || dir.join("config").exists() {
                    return dir;
                }
                cur = dir.parent().map(Path::to_path_buf);
            } else {
                break;
            }
        }
        if let Some(p) = exe.parent() {
            return p.to_path_buf();
        }
    }
    PathBuf::from(".")
}

pub fn config_path() -> PathBuf {
    app_root_dir().join("config").join("default_config.json")
}

pub fn data_dir() -> PathBuf {
    app_root_dir().join("data")
}

pub fn path_in_data(rel: &str) -> PathBuf {
    data_dir().join(rel)
}

/// Safe atomic file replace across Windows and POSIX.
pub fn atomic_write_string(path: &Path, content: &str) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| format!("Could not create folder {}: {e}", parent.display()))?;
    }
    let pid = std::process::id();
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("file.json");
    let tmp = path.with_file_name(format!(".{file_name}.{pid}.tmp"));
    fs::write(&tmp, content).map_err(|e| format!("Could not write temporary file: {e}"))?;
    if let Err(e) = fs::rename(&tmp, path) {
        // Fallback if Windows target lock/exists edge case triggers
        let _ = fs::remove_file(path);
        fs::rename(&tmp, path).map_err(|e2| {
            let _ = fs::remove_file(&tmp);
            format!("Could not save file {}: {e} / {e2}", path.display())
        })?;
    }
    Ok(())
}

fn default_grid_max_steps() -> i32 {
    10
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DteRule {
    pub id: String,
    pub name: String,
    pub min_dte: i64,
    pub max_dte: i64,
    pub enabled: bool,
    pub block_new_entries: bool,
    pub auto_roll_next_expiry: bool,
    pub gap_down_pct: f64,
    pub gap_up_pct: f64,
    pub strike_offset_steps: i32,
    #[serde(default)]
    pub call_offset_steps: Option<i32>,
    #[serde(default)]
    pub put_offset_steps: Option<i32>,
    #[serde(default = "default_grid_max_steps")]
    pub grid_max_steps: i32,
    pub stop_loss_pct: f64,
    pub target_pct: f64,
    pub trailing_sl_enabled: bool,
    pub tsl_activate_pct: f64,
    pub tsl_trail_pct: f64,
}

impl DteRule {
    /// Signed ATM step offset for Call options on a gap down (+N = ATM + N, -N = ATM - N).
    pub fn effective_call_offset(&self) -> i32 {
        self.call_offset_steps
            .unwrap_or(self.strike_offset_steps)
            .clamp(-10, 10)
    }

    /// Signed ATM step offset for Put options on a gap up (+N = ATM + N, -N = ATM - N).
    pub fn effective_put_offset(&self) -> i32 {
        self.put_offset_steps
            .unwrap_or(-self.strike_offset_steps)
            .clamp(-10, 10)
    }

    pub fn effective_grid_max_steps(&self) -> i32 {
        self.grid_max_steps.clamp(1, 10)
    }

    pub fn default_offset_for(&self, opt_type: OptionType) -> i32 {
        match opt_type {
            OptionType::CE => self.effective_call_offset(),
            OptionType::PE => self.effective_put_offset(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyConfig {
    pub current_expiry: String,
    pub next_expiry: String,
    pub dte_rules: Vec<DteRule>,
    pub max_gap_pct: f64,
    pub reference_basis: ReferenceBasis,
    pub entry_start_time: String,
    pub entry_end_time: String,
    pub allow_signals_anytime: bool,
    pub hold_confirm_secs: u64,
    pub directional_mode: DirectionalMode,
    pub order_type: OrderType,
    pub limit_slippage_pct: f64,
    pub product_type: ProductType,
    pub min_option_premium: f64,
    pub spot_reversal_sl_pct: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskConfig {
    pub available_margin_inr: f64,
    pub max_risk_per_trade_pct: f64,
    pub max_daily_drawdown_pct: f64,
    pub span_margin_pct: f64,
    pub max_margin_utilization_pct: f64,
    pub max_open_positions: usize,
    pub auto_popup_signals: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WatchlistItem {
    pub symbol: String,
    pub lot_size: u32,
    pub strike_step: f64,
    pub kite_token: u32,
    pub base_price: f64,
    pub enabled: bool,
    pub notes: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerConfig {
    pub active_feed: FeedProvider,
    pub kite_api_key: String,
    pub kite_api_secret: String,
    pub kite_access_token: String,
    pub persist_secrets: bool,
    #[serde(default)]
    pub auto_open_kite_login: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RedactedBrokerConfig {
    pub active_feed: FeedProvider,
    pub kite_api_key: String,
    pub has_kite_secret: bool,
    pub has_kite_access_token: bool,
    pub persist_secrets: bool,
    pub auto_open_kite_login: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub strategy: StrategyConfig,
    pub risk: RiskConfig,
    pub watchlist: Vec<WatchlistItem>,
    pub broker: BrokerConfig,
}

#[derive(Debug, Clone, Serialize)]
pub struct RedactedAppConfig {
    pub strategy: StrategyConfig,
    pub risk: RiskConfig,
    pub watchlist: Vec<WatchlistItem>,
    pub broker: RedactedBrokerConfig,
}

impl AppConfig {
    pub fn redacted(&self) -> RedactedAppConfig {
        RedactedAppConfig {
            strategy: self.strategy.clone(),
            risk: self.risk.clone(),
            watchlist: self.watchlist.clone(),
            broker: RedactedBrokerConfig {
                active_feed: self.broker.active_feed,
                kite_api_key: self.broker.kite_api_key.clone(),
                has_kite_secret: !self.broker.kite_api_secret.trim().is_empty(),
                has_kite_access_token: !self.broker.kite_access_token.trim().is_empty(),
                persist_secrets: self.broker.persist_secrets,
                auto_open_kite_login: self.broker.auto_open_kite_login,
            },
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        let r = &self.risk;
        if !r.available_margin_inr.is_finite() || r.available_margin_inr <= 0.0 {
            return Err("Available cash for trading must be greater than ₹0.".into());
        }
        if !r.max_risk_per_trade_pct.is_finite() || !(0.1..=50.0).contains(&r.max_risk_per_trade_pct) {
            return Err("Max risk per trade must be between 0.1% and 50%.".into());
        }
        if !r.max_daily_drawdown_pct.is_finite() || !(0.2..=100.0).contains(&r.max_daily_drawdown_pct) {
            return Err("Max daily loss limit must be between 0.2% and 100%.".into());
        }
        if !r.span_margin_pct.is_finite() || !(5.0..=100.0).contains(&r.span_margin_pct) {
            return Err("Estimated broker margin % must be between 5% and 100%.".into());
        }
        if !r.max_margin_utilization_pct.is_finite() || !(5.0..=100.0).contains(&r.max_margin_utilization_pct) {
            return Err("Max cash to use % must be between 5% and 100%.".into());
        }
        if r.max_open_positions == 0 || r.max_open_positions > 50 {
            return Err("Max open trades must be between 1 and 50.".into());
        }

        let s = &self.strategy;
        NaiveDate::parse_from_str(s.current_expiry.trim(), "%Y-%m-%d")
            .map_err(|_| "Current expiry date must be in YYYY-MM-DD format.".to_string())?;
        NaiveDate::parse_from_str(s.next_expiry.trim(), "%Y-%m-%d")
            .map_err(|_| "Next expiry date must be in YYYY-MM-DD format.".to_string())?;
        NaiveTime::parse_from_str(s.entry_start_time.trim(), "%H:%M:%S")
            .map_err(|_| "Start time must be in HH:MM:SS format (for example 09:16:00).".to_string())?;
        NaiveTime::parse_from_str(s.entry_end_time.trim(), "%H:%M:%S")
            .map_err(|_| "End time must be in HH:MM:SS format (for example 09:30:00).".to_string())?;

        if !s.max_gap_pct.is_finite() || !(0.5..=50.0).contains(&s.max_gap_pct) {
            return Err("Skip stocks that jump more than % must be between 0.5% and 50%.".into());
        }
        if !s.min_option_premium.is_finite() || s.min_option_premium < 0.0 {
            return Err("Minimum option price cannot be negative.".into());
        }
        if !s.spot_reversal_sl_pct.is_finite() || !(0.0..=25.0).contains(&s.spot_reversal_sl_pct) {
            return Err("Alert if stock reverses against you (%) must be between 0% and 25%.".into());
        }

        if s.dte_rules.is_empty() {
            return Err("Keep at least one Days-to-Expiry rule active.".into());
        }
        for rule in &s.dte_rules {
            if rule.name.trim().is_empty() {
                return Err("Every expiry rule must have a name.".into());
            }
            if rule.min_dte < 0 || rule.max_dte < rule.min_dte {
                return Err(format!(
                    "Rule '{}': Min Days ({}) cannot exceed Max Days ({}).",
                    rule.name, rule.min_dte, rule.max_dte
                ));
            }
            if !rule.gap_down_pct.is_finite()
                || !(0.2..=25.0).contains(&rule.gap_down_pct)
                || !rule.gap_up_pct.is_finite()
                || !(0.2..=25.0).contains(&rule.gap_up_pct)
            {
                return Err(format!(
                    "Rule '{}': Opening move % must be between 0.2% and 25%.",
                    rule.name
                ));
            }
            if !(-10..=10).contains(&rule.strike_offset_steps)
                || rule.call_offset_steps.is_some_and(|v| !(-10..=10).contains(&v))
                || rule.put_offset_steps.is_some_and(|v| !(-10..=10).contains(&v))
            {
                return Err(format!(
                    "Rule '{}': Strike offset must be between ATM - 10 and ATM + 10.",
                    rule.name
                ));
            }
            if !(1..=10).contains(&rule.grid_max_steps) {
                return Err(format!(
                    "Rule '{}': Strike grid range must be between 1 and 10 steps.",
                    rule.name
                ));
            }
            if !rule.stop_loss_pct.is_finite() || !(5.0..=300.0).contains(&rule.stop_loss_pct) {
                return Err(format!(
                    "Rule '{}': Stop Loss % must be between 5% and 300%.",
                    rule.name
                ));
            }
            if !rule.target_pct.is_finite() || !(5.0..=98.0).contains(&rule.target_pct) {
                return Err(format!(
                    "Rule '{}': Profit Target % must be between 5% and 98%.",
                    rule.name
                ));
            }
        }

        for w in &self.watchlist {
            if w.symbol.trim().is_empty() {
                return Err("Every stock in your list must have a symbol.".into());
            }
            if w.lot_size == 0 {
                return Err(format!("{}: Lot size must be at least 1.", w.symbol));
            }
            if !w.strike_step.is_finite() || w.strike_step <= 0.0 {
                return Err(format!("{}: Strike gap must be greater than 0.", w.symbol));
            }
            if !w.base_price.is_finite() || w.base_price < 0.0 {
                return Err(format!("{}: Reference price cannot be negative.", w.symbol));
            }
        }
        Ok(())
    }
}

/// NSE shifted monthly equity/index F&O expiries to the last Tuesday of the month.
/// Used only as an offline fallback when live NFO contracts haven't loaded yet.
pub fn last_tuesday_of_month(year: i32, month: u32) -> NaiveDate {
    let (ny, nm) = if month == 12 { (year + 1, 1) } else { (year, month + 1) };
    let mut d = NaiveDate::from_ymd_opt(ny, nm, 1)
        .unwrap()
        .checked_sub_signed(ChronoDuration::days(1))
        .unwrap();
    while d.weekday() != Weekday::Tue {
        d = d.checked_sub_signed(ChronoDuration::days(1)).unwrap();
    }
    d
}

pub fn default_expiries(today: NaiveDate) -> (String, String) {
    let mut y = today.year();
    let mut m = today.month();
    let mut curr = last_tuesday_of_month(y, m);
    if curr < today {
        if m == 12 {
            y += 1;
            m = 1;
        } else {
            m += 1;
        }
        curr = last_tuesday_of_month(y, m);
    }
    let (ny, nm) = if m == 12 { (y + 1, 1) } else { (y, m + 1) };
    let next = last_tuesday_of_month(ny, nm);
    (
        curr.format("%Y-%m-%d").to_string(),
        next.format("%Y-%m-%d").to_string(),
    )
}

/// Kite Connect access tokens invalidate every morning at 06:00 AM IST.
pub fn current_kite_trading_day(ist_now: DateTime<chrono_tz::Tz>) -> String {
    let cutoff = NaiveTime::from_hms_opt(6, 0, 0).unwrap();
    let d = if ist_now.time() < cutoff {
        ist_now.date_naive().pred_opt().unwrap_or_else(|| ist_now.date_naive())
    } else {
        ist_now.date_naive()
    };
    let _ = ist_now.hour();
    d.format("%Y-%m-%d").to_string()
}

impl Default for AppConfig {
    fn default() -> Self {
        let today = Utc::now().with_timezone(&Kolkata).date_naive();
        let (current_expiry, next_expiry) = default_expiries(today);
        Self {
            strategy: StrategyConfig {
                current_expiry,
                next_expiry,
                dte_rules: vec![
                    DteRule {
                        id: "far".into(),
                        name: "Far Expiry (15-45 Days Left)".into(),
                        min_dte: 15,
                        max_dte: 45,
                        enabled: true,
                        block_new_entries: false,
                        auto_roll_next_expiry: false,
                        gap_down_pct: 2.0,
                        gap_up_pct: 2.0,
                        strike_offset_steps: 0,
                        call_offset_steps: Some(0),
                        put_offset_steps: Some(0),
                        grid_max_steps: 10,
                        stop_loss_pct: 40.0,
                        target_pct: 55.0,
                        trailing_sl_enabled: true,
                        tsl_activate_pct: 25.0,
                        tsl_trail_pct: 15.0,
                    },
                    DteRule {
                        id: "mid".into(),
                        name: "Mid Month (7-14 Days Left)".into(),
                        min_dte: 7,
                        max_dte: 14,
                        enabled: true,
                        block_new_entries: false,
                        auto_roll_next_expiry: false,
                        gap_down_pct: 2.0,
                        gap_up_pct: 2.0,
                        strike_offset_steps: 0,
                        call_offset_steps: Some(0),
                        put_offset_steps: Some(0),
                        grid_max_steps: 10,
                        stop_loss_pct: 35.0,
                        target_pct: 60.0,
                        trailing_sl_enabled: true,
                        tsl_activate_pct: 25.0,
                        tsl_trail_pct: 12.0,
                    },
                    DteRule {
                        id: "near".into(),
                        name: "Last Few Days (3-6 Days Left)".into(),
                        min_dte: 3,
                        max_dte: 6,
                        enabled: true,
                        block_new_entries: false,
                        auto_roll_next_expiry: false,
                        gap_down_pct: 2.0,
                        gap_up_pct: 2.0,
                        strike_offset_steps: 1,
                        call_offset_steps: Some(1),
                        put_offset_steps: Some(-1),
                        grid_max_steps: 10,
                        stop_loss_pct: 25.0,
                        target_pct: 65.0,
                        trailing_sl_enabled: true,
                        tsl_activate_pct: 20.0,
                        tsl_trail_pct: 10.0,
                    },
                    DteRule {
                        id: "expiry".into(),
                        name: "Final Days (0-2 Days Left)".into(),
                        min_dte: 0,
                        max_dte: 2,
                        enabled: true,
                        block_new_entries: false,
                        auto_roll_next_expiry: true,
                        gap_down_pct: 2.0,
                        gap_up_pct: 2.0,
                        strike_offset_steps: 2,
                        call_offset_steps: Some(2),
                        put_offset_steps: Some(-2),
                        grid_max_steps: 10,
                        stop_loss_pct: 20.0,
                        target_pct: 70.0,
                        trailing_sl_enabled: true,
                        tsl_activate_pct: 15.0,
                        tsl_trail_pct: 8.0,
                    },
                ],
                max_gap_pct: 8.0,
                reference_basis: ReferenceBasis::OpenPrice,
                entry_start_time: "09:16:00".into(),
                entry_end_time: "09:30:00".into(),
                allow_signals_anytime: true,
                hold_confirm_secs: 3,
                directional_mode: DirectionalMode::Both,
                order_type: OrderType::Limit,
                limit_slippage_pct: 0.5,
                product_type: ProductType::Mis,
                min_option_premium: 3.0,
                spot_reversal_sl_pct: 1.8,
            },
            risk: RiskConfig {
                available_margin_inr: 500_000.0,
                max_risk_per_trade_pct: 2.0,
                max_daily_drawdown_pct: 5.0,
                span_margin_pct: 22.0,
                max_margin_utilization_pct: 80.0,
                max_open_positions: 5,
                auto_popup_signals: true,
            },
            watchlist: default_watchlist(),
            broker: BrokerConfig {
                active_feed: FeedProvider::KiteWs,
                kite_api_key: String::new(),
                kite_api_secret: String::new(),
                kite_access_token: String::new(),
                persist_secrets: false,
                auto_open_kite_login: false,
            },
        }
    }
}

fn default_watchlist() -> Vec<WatchlistItem> {
    let rows = [
        ("RELIANCE", 500, 10.0, 738561, 1500.0, "Energy & Telecom Leader"),
        ("TCS", 175, 50.0, 2953217, 3200.0, "Large IT Services"),
        ("INFY", 400, 20.0, 408065, 1600.0, "IT Global Leader"),
        ("HDFCBANK", 550, 10.0, 341249, 900.0, "Largest Private Bank"),
        ("ICICIBANK", 700, 10.0, 1270529, 1300.0, "Private Bank Leader"),
        ("SBIN", 750, 10.0, 779521, 850.0, "Public Sector Bank"),
        ("TATASTEEL", 5500, 2.5, 895745, 180.0, "Metals & Steel"),
        ("BAJFINANCE", 750, 10.0, 81153, 1070.0, "Consumer Finance"),
        ("LT", 150, 50.0, 2939649, 3600.0, "Engineering & Infra"),
        ("AXISBANK", 625, 10.0, 1510401, 1200.0, "Private Bank"),
        ("BHARTIARTL", 475, 20.0, 2714625, 1900.0, "Telecom Leader"),
        ("SUNPHARMA", 350, 20.0, 857857, 1800.0, "Pharma Leader"),
        ("MARUTI", 50, 200.0, 2815745, 14000.0, "Auto Leader"),
        ("M&M", 200, 50.0, 519937, 3200.0, "Auto & Farm"),
        ("ADANIENT", 300, 50.0, 6401, 2400.0, "High-Move F&O Stock"),
    ];
    rows.into_iter()
        .map(|(sym, lot, step, kite, base, notes)| WatchlistItem {
            symbol: sym.into(),
            lot_size: lot,
            strike_step: step,
            kite_token: kite,
            base_price: base,
            enabled: true,
            notes: notes.into(),
        })
        .collect()
}

pub fn load_or_create_config() -> AppConfig {
    let path = config_path();
    if let Ok(raw) = fs::read_to_string(&path) {
        if let Ok(mut cfg) = serde_json::from_str::<AppConfig>(&raw) {
            if cfg.strategy.dte_rules.is_empty() {
                cfg.strategy.dte_rules = AppConfig::default().strategy.dte_rules;
            }
            // Upgrade old jargon rule labels gracefully
            for rule in &mut cfg.strategy.dte_rules {
                if rule.name == "Near Expiry (Gamma)" {
                    rule.name = "Last Few Days (3-6 Days Left)".into();
                } else if rule.name == "Far Expiry" {
                    rule.name = "Far Expiry (15-45 Days Left)".into();
                } else if rule.name == "Mid Expiry" {
                    rule.name = "Mid Month (7-14 Days Left)".into();
                } else if rule.name == "Expiry Week" {
                    rule.name = "Final Days (0-2 Days Left)".into();
                }
            }
            let today = Utc::now().with_timezone(&Kolkata).date_naive();
            if NaiveDate::parse_from_str(&cfg.strategy.current_expiry, "%Y-%m-%d")
                .map(|d| d < today)
                .unwrap_or(true)
            {
                let (c, n) = default_expiries(today);
                cfg.strategy.current_expiry = c;
                cfg.strategy.next_expiry = n;
            }
            return cfg;
        }
    }
    let cfg = AppConfig::default();
    let _ = save_config(&cfg);
    cfg
}

pub fn save_config(cfg: &AppConfig) -> Result<(), String> {
    cfg.validate()?;
    let mut to_save = cfg.clone();
    if !to_save.broker.persist_secrets {
        to_save.broker.kite_api_secret.clear();
        to_save.broker.kite_access_token.clear();
    }
    let path = config_path();
    let json = serde_json::to_string_pretty(&to_save)
        .map_err(|e| format!("Could not format settings JSON: {e}"))?;
    atomic_write_string(&path, &json)
}

impl StrategyConfig {
    pub fn resolve_dte(&self, today: NaiveDate) -> i64 {
        crate::pricing::compute_dte(&self.current_expiry, today)
    }

    pub fn active_rule(&self, dte: i64) -> Option<DteRule> {
        self.dte_rules
            .iter()
            .find(|r| r.enabled && dte >= r.min_dte && dte <= r.max_dte)
            .cloned()
            .or_else(|| self.dte_rules.iter().find(|r| r.enabled).cloned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn validates_bounds_and_expiries_use_tuesday() {
        let mut cfg = AppConfig::default();
        assert!(cfg.validate().is_ok());

        cfg.risk.available_margin_inr = -100.0;
        assert!(cfg.validate().is_err());

        cfg = AppConfig::default();
        cfg.strategy.dte_rules[0].min_dte = 20;
        cfg.strategy.dte_rules[0].max_dte = 5;
        assert!(cfg.validate().is_err());

        cfg = AppConfig::default();
        cfg.strategy.dte_rules[0].call_offset_steps = Some(11);
        assert!(cfg.validate().is_err());

        cfg = AppConfig::default();
        cfg.strategy.dte_rules[0].put_offset_steps = Some(-10);
        cfg.strategy.dte_rules[0].call_offset_steps = Some(10);
        cfg.strategy.dte_rules[0].grid_max_steps = 10;
        assert!(cfg.validate().is_ok());

        let today = NaiveDate::from_ymd_opt(2026, 12, 17).unwrap();
        let (curr, next) = default_expiries(today);
        assert_eq!(curr, "2026-12-29");
        assert_eq!(next, "2027-01-26");
    }

    #[test]
    fn kite_trading_day_rolls_over_at_6am_ist() {
        let before = Kolkata.with_ymd_and_hms(2026, 12, 17, 5, 59, 0).unwrap();
        let after = Kolkata.with_ymd_and_hms(2026, 12, 17, 6, 1, 0).unwrap();
        assert_eq!(current_kite_trading_day(before), "2026-12-16");
        assert_eq!(current_kite_trading_day(after), "2026-12-17");
    }

    #[test]
    fn redacted_config_hides_raw_secrets() {
        let mut cfg = AppConfig::default();
        cfg.broker.kite_api_secret = "super_secret_123".into();
        cfg.broker.kite_access_token = "tok_abc".into();
        let json = serde_json::to_string(&cfg.redacted()).unwrap();
        assert!(!json.contains("super_secret_123"));
        assert!(!json.contains("tok_abc"));
        assert!(json.contains("\"has_kite_secret\":true"));
    }
}
