use serde::{Deserialize, Serialize};

use crate::config::DteRule;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum OptionType {
    CE,
    PE,
}

impl OptionType {
    pub fn plain_name(self) -> &'static str {
        match self {
            OptionType::CE => "Call",
            OptionType::PE => "Put",
        }
    }
}

impl std::fmt::Display for OptionType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OptionType::CE => write!(f, "CE"),
            OptionType::PE => write!(f, "PE"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FeedProvider {
    KiteWs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DirectionalMode {
    Both,
    SellCeOnly,
    SellPeOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReferenceBasis {
    OpenPrice,
    LiveLtp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderType {
    Limit,
    Market,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ProductType {
    Mis,
    Nrml,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExitReason {
    StopLoss,
    TargetHit,
    TrailingSl,
    SpotReversal,
    ManualCover,
    FlattenAll,
}

impl std::fmt::Display for ExitReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            ExitReason::StopLoss => "Stop Loss Alert",
            ExitReason::TargetHit => "Profit Target Reached",
            ExitReason::TrailingSl => "Profit Protection Alert",
            ExitReason::SpotReversal => "Stock Reversal Alert",
            ExitReason::ManualCover => "Closed by You",
            ExitReason::FlattenAll => "Closed All Trades",
        };
        write!(f, "{s}")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tick {
    pub symbol: String,
    pub instrument_token: u64,
    pub ltp: f64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub prev_close: f64,
    pub volume: u64,
    pub timestamp_ms: i64,
    pub source: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScannerRow {
    pub symbol: String,
    pub prev_close: f64,
    pub open: f64,
    pub ltp: f64,
    pub gap_pct: f64,
    pub has_live_price: bool,
    pub price_source: String,
    pub status: String,
    pub signal_side: Option<OptionType>,
    pub preview_contract: String,
    pub preview_premium: f64,
    pub lot_size: u32,
    pub strike_step: f64,
    pub suitability_score: Option<f64>,
    pub best_strategy: Option<String>,
    pub ignored_today: bool,
    pub pending_signal_id: Option<String>,
}

/// One strike row inside the ATM ±10 two-column decision grid.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrikeGridRow {
    pub step: i32,
    pub label: String,
    pub strike: f64,
    pub contract_symbol: String,
    pub option_token: u32,
    pub premium: f64,
    pub bid_price: Option<f64>,
    pub ask_price: Option<f64>,
    pub price_source: String,
    pub moneyness: String,
    pub breakeven: f64,
    pub credit_per_lot_inr: f64,
    pub is_recommended: bool,
}

/// Sell-only trade suggestion with interactive ATM ±10 strike ladder for manual confirmation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeSuggestion {
    pub id: String,
    pub symbol: String,
    pub option_type: OptionType,
    pub contract_symbol: String,
    pub option_token: u32,
    pub expiry_date: String,
    pub dte: i64,
    pub spot: f64,
    pub gap_pct: f64,
    pub strike: f64,
    pub strike_step: f64,
    pub strike_offset_steps: i32,
    pub available_strikes: Vec<f64>,
    #[serde(default)]
    pub strike_grid: Vec<StrikeGridRow>,
    pub lot_size: u32,
    pub entry_premium: f64,
    pub bid_price: Option<f64>,
    pub ask_price: Option<f64>,
    pub price_source: String,
    pub available_margin_inr: f64,
    pub free_margin_inr: f64,
    pub margin_per_lot: f64,
    pub margin_source: String,
    pub max_lots_margin: u32,
    pub max_lots_drawdown: u32,
    pub suggested_lots: u32,
    pub suggested_sl_pct: f64,
    pub suggested_sl_price: f64,
    pub suggested_target_pct: f64,
    pub suggested_target_price: f64,
    pub order_type: OrderType,
    pub product_type: ProductType,
    pub risk_per_lot_inr: f64,
    pub suggested_risk_inr: f64,
    pub suggested_risk_pct_of_margin: f64,
    pub suggested_credit_inr: f64,
    pub suggested_margin_inr: f64,
    pub breakeven: f64,
    pub suitability_score: Option<f64>,
    pub gap_hold_win_pct: Option<f64>,
    pub atr_pct: Option<f64>,
    pub trend: Option<String>,
    pub rationale: String,
    pub created_at: String,
}

/// Confirmed sell-only option trade (system never auto-places entries or exits).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Position {
    pub id: String,
    pub symbol: String,
    pub contract_symbol: String,
    #[serde(default)]
    pub option_token: u32,
    pub option_type: OptionType,
    pub strike: f64,
    pub expiry_date: String,
    pub dte_at_entry: i64,
    pub lots: u32,
    pub lot_size: u32,
    pub quantity: u32,
    pub entry_spot: f64,
    pub current_spot: f64,
    pub entry_price: f64,
    pub ltp: f64,
    #[serde(default = "default_est_source")]
    pub ltp_source: String,
    pub sl_price: f64,
    pub target_price: f64,
    pub trailing_sl_active: bool,
    pub best_price: f64,
    pub margin_blocked_inr: f64,
    pub sl_risk_inr: f64,
    pub alert_status: Option<String>,
    pub unrealized_pnl: f64,
    pub entry_gap_pct: f64,
    pub order_id: String,
    #[serde(default = "default_order_status")]
    pub order_status: String,
    #[serde(default = "default_product")]
    pub product_type: ProductType,
    pub opened_at: String,
}

fn default_est_source() -> String {
    "Estimated".into()
}
fn default_order_status() -> String {
    "Confirmed".into()
}
fn default_product() -> ProductType {
    ProductType::Mis
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompletedTrade {
    pub id: String,
    pub symbol: String,
    pub contract_symbol: String,
    pub option_type: OptionType,
    pub strike: f64,
    pub expiry_date: String,
    pub dte_at_entry: i64,
    pub lots: u32,
    pub quantity: u32,
    pub entry_price: f64,
    pub exit_price: f64,
    pub exit_reason: ExitReason,
    pub realized_pnl: f64,
    pub entry_gap_pct: f64,
    pub opened_at: String,
    pub closed_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PacketSample {
    pub timestamp: String,
    pub provider: FeedProvider,
    pub format: String,
    pub byte_len: usize,
    pub raw_preview: String,
    pub parsed_summary: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub timestamp: String,
    pub level: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum FeedStatus {
    Disconnected,
    Connecting,
    Connected { detail: String },
    Error { message: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppSnapshot {
    pub ist_time: String,
    pub screener_active: bool,
    pub active_feed: FeedProvider,
    pub feed_status: FeedStatus,
    pub price_source_badge: String,
    pub kite_logged_in: bool,
    pub kite_user_name: String,
    pub nfo_synced_at: String,
    pub nfo_stock_count: usize,
    pub effective_dte: i64,
    pub active_expiry: String,
    pub active_dte_rule: Option<DteRule>,
    pub available_margin_inr: f64,
    pub free_margin_inr: f64,
    pub used_margin_inr: f64,
    pub max_trade_risk_inr: f64,
    pub max_daily_drawdown_inr: f64,
    pub open_mtm: f64,
    pub realized_pnl: f64,
    pub total_mtm: f64,
    pub max_open_positions: usize,
    pub pending_signals: Vec<TradeSuggestion>,
    pub scanner: Vec<ScannerRow>,
    pub open_positions: Vec<Position>,
    pub completed_trades: Vec<CompletedTrade>,
    pub packet_samples: Vec<PacketSample>,
    pub logs: Vec<LogEntry>,
}
