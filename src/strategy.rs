use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::path::Path;

use chrono::{NaiveDate, NaiveTime, Utc};
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};

use crate::brokers::kite::{parse_option_type_from_symbol, KiteShortPosition};
use crate::config::{
    atomic_write_string, current_kite_trading_day, path_in_data, AppConfig, DteRule, WatchlistItem,
};
use crate::instruments::InstrumentMaster;
use crate::models::{
    AppSnapshot, CompletedTrade, DirectionalMode, ExitReason, FeedStatus, LogEntry,
    OptionType, OrderType, PacketSample, Position, ProductType, ReferenceBasis, ScannerRow,
    StrikeGridRow, Tick, TradeSuggestion,
};
use crate::pricing::{
    build_signed_strike_ladder, estimate_option_premium, format_nfo_symbol, format_step_label,
    format_strike, select_strike_signed, select_strike_signed_from_list,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedLedger {
    trading_day: String,
    open_positions: Vec<Position>,
    completed_trades: Vec<CompletedTrade>,
    ignored_today: Vec<String>,
}

pub struct EngineRuntime {
    pub config: AppConfig,
    pub screener_active: bool,
    pub feed_status: FeedStatus,
    pub kite_user_name: String,
    pub nfo_synced_at: String,
    pub nfo_stock_count: usize,
    pub latest_ticks: HashMap<String, Tick>,
    pub signal_first_seen: HashMap<String, (OptionType, i64)>,
    pub ignored_today: HashSet<String>,
    pub dismissed_signals: HashSet<String>,
    pub pending_signals: Vec<TradeSuggestion>,
    pub inspected_signals: HashMap<String, TradeSuggestion>,
    pub open_positions: Vec<Position>,
    pub completed_trades: Vec<CompletedTrade>,
    pub packet_samples: VecDeque<PacketSample>,
    pub logs: VecDeque<LogEntry>,
    pub persist_ledger: bool,
}

impl EngineRuntime {
    pub fn new(config: AppConfig) -> Self {
        let mut rt = Self {
            config,
            screener_active: true,
            feed_status: FeedStatus::Disconnected,
            kite_user_name: String::new(),
            nfo_synced_at: String::new(),
            nfo_stock_count: 0,
            latest_ticks: HashMap::new(),
            signal_first_seen: HashMap::new(),
            ignored_today: HashSet::new(),
            dismissed_signals: HashSet::new(),
            pending_signals: Vec::new(),
            inspected_signals: HashMap::new(),
            open_positions: Vec::new(),
            completed_trades: Vec::new(),
            packet_samples: VecDeque::with_capacity(80),
            logs: VecDeque::with_capacity(200),
            persist_ledger: true,
        };
        rt.load_ledger_from(&path_in_data("ledger.json"));
        rt.push_log(
            "INFO",
            "Live Option Seller ready. Signals open a decision pop-up — nothing trades without you.",
        );
        rt
    }

    #[cfg(test)]
    pub fn new_for_test(config: AppConfig) -> Self {
        Self {
            config,
            screener_active: true,
            feed_status: FeedStatus::Disconnected,
            kite_user_name: String::new(),
            nfo_synced_at: String::new(),
            nfo_stock_count: 0,
            latest_ticks: HashMap::new(),
            signal_first_seen: HashMap::new(),
            ignored_today: HashSet::new(),
            dismissed_signals: HashSet::new(),
            pending_signals: Vec::new(),
            inspected_signals: HashMap::new(),
            open_positions: Vec::new(),
            completed_trades: Vec::new(),
            packet_samples: VecDeque::with_capacity(80),
            logs: VecDeque::with_capacity(200),
            persist_ledger: false,
        }
    }

    pub fn now_ist() -> (NaiveDate, NaiveTime, String) {
        let dt = Utc::now().with_timezone(&Kolkata);
        (dt.date_naive(), dt.time(), dt.format("%H:%M:%S").to_string())
    }

    pub fn save_ledger(&self) {
        if !self.persist_ledger {
            return;
        }
        self.save_ledger_to(&path_in_data("ledger.json"));
    }

    pub fn save_ledger_to(&self, path: &Path) {
        let day = current_kite_trading_day(Utc::now().with_timezone(&Kolkata));
        let payload = PersistedLedger {
            trading_day: day,
            open_positions: self.open_positions.clone(),
            completed_trades: self.completed_trades.clone(),
            ignored_today: self.ignored_today.iter().cloned().collect(),
        };
        if let Ok(json) = serde_json::to_string_pretty(&payload) {
            let _ = atomic_write_string(path, &json);
        }
    }

    pub fn load_ledger_from(&mut self, path: &Path) {
        let Ok(raw) = fs::read_to_string(path) else {
            return;
        };
        let Ok(ledger) = serde_json::from_str::<PersistedLedger>(&raw) else {
            return;
        };
        let today = current_kite_trading_day(Utc::now().with_timezone(&Kolkata));
        // Carry open positions anytime; carry completed trades & skips from current trading day
        self.open_positions = ledger.open_positions;
        if ledger.trading_day == today {
            self.completed_trades = ledger.completed_trades;
            self.ignored_today = ledger.ignored_today.into_iter().collect();
        }
    }

    pub fn push_log(&mut self, level: &str, msg: impl Into<String>) {
        let (_, _, ts) = Self::now_ist();
        if self.logs.len() >= 200 {
            self.logs.pop_back();
        }
        self.logs.push_front(LogEntry {
            timestamp: ts,
            level: level.to_string(),
            message: msg.into(),
        });
    }

    pub fn push_packet_sample(&mut self, sample: PacketSample) {
        if self.packet_samples.len() >= 60 {
            self.packet_samples.pop_back();
        }
        self.packet_samples.push_front(sample);
    }

    pub fn reset_day(&mut self) {
        self.ignored_today.clear();
        self.dismissed_signals.clear();
        self.signal_first_seen.clear();
        self.pending_signals.clear();
        self.save_ledger();
        self.push_log("INFO", "Cleared today's skipped stocks and signal alerts.");
    }

    pub fn compute_gap_pct(&self, tick: &Tick) -> f64 {
        if tick.prev_close <= 0.0 {
            return 0.0;
        }
        let ref_px = match self.config.strategy.reference_basis {
            ReferenceBasis::OpenPrice => {
                if tick.open > 0.0 { tick.open } else { tick.ltp }
            }
            ReferenceBasis::LiveLtp => tick.ltp,
        };
        ((ref_px - tick.prev_close) / tick.prev_close) * 100.0
    }

    fn effective_dte_and_rule(&self, today: NaiveDate) -> (i64, String, Option<DteRule>) {
        let dte = self.config.strategy.resolve_dte(today);
        let rule = self.config.strategy.active_rule(dte);
        let expiry = if rule.as_ref().is_some_and(|r| r.auto_roll_next_expiry) {
            self.config.strategy.next_expiry.clone()
        } else {
            self.config.strategy.current_expiry.clone()
        };
        (dte, expiry, rule)
    }

    fn within_entry_window(&self, now_t: NaiveTime) -> bool {
        if self.config.strategy.allow_signals_anytime {
            return true;
        }
        let start = NaiveTime::parse_from_str(&self.config.strategy.entry_start_time, "%H:%M:%S")
            .unwrap_or_else(|_| NaiveTime::from_hms_opt(9, 16, 0).unwrap());
        let end = NaiveTime::parse_from_str(&self.config.strategy.entry_end_time, "%H:%M:%S")
            .unwrap_or_else(|_| NaiveTime::from_hms_opt(9, 30, 0).unwrap());
        now_t >= start && now_t <= end
    }

    pub fn used_margin_inr(&self) -> f64 {
        self.open_positions.iter().map(|p| p.margin_blocked_inr).sum()
    }

    pub fn free_margin_inr(&self) -> f64 {
        (self.config.risk.available_margin_inr - self.used_margin_inr()).max(0.0)
    }

    pub fn update_live_option_price(&mut self, contract_symbol: &str, new_ltp: f64, source: &str) {
        if new_ltp <= 0.0 || !new_ltp.is_finite() {
            return;
        }
        let (_, _, rule_opt) = self.effective_dte_and_rule(Self::now_ist().0);
        let rev_sl = self.config.strategy.spot_reversal_sl_pct;
        let mut new_alerts = Vec::new();
        for pos in &mut self.open_positions {
            if pos.contract_symbol == contract_symbol {
                pos.ltp = (new_ltp * 20.0).round() / 20.0;
                pos.ltp_source = source.into();
                if pos.ltp < pos.best_price {
                    pos.best_price = pos.ltp;
                }
                pos.unrealized_pnl = ((pos.entry_price - pos.ltp) * (pos.quantity as f64)).round();
                Self::evaluate_position_alerts(pos, &rule_opt, rev_sl, &mut new_alerts);
            }
        }
        for a in new_alerts {
            self.push_log("ALERT", a);
        }
    }

    fn evaluate_position_alerts(
        pos: &mut Position,
        rule_opt: &Option<DteRule>,
        rev_sl: f64,
        new_alerts: &mut Vec<String>,
    ) {
        if let Some(rule) = rule_opt {
            if rule.trailing_sl_enabled && pos.entry_price > 0.0 {
                let decay_pct = ((pos.entry_price - pos.best_price) / pos.entry_price) * 100.0;
                if decay_pct >= rule.tsl_activate_pct {
                    pos.trailing_sl_active = true;
                    let trailed = ((pos.best_price * (1.0 + rule.tsl_trail_pct / 100.0)) * 20.0)
                        .round()
                        / 20.0;
                    if trailed < pos.sl_price {
                        pos.sl_price = trailed;
                    }
                }
            }
        }

        let prev_alert = pos.alert_status.clone();
        let spot_move_pct = if pos.entry_spot > 0.0 {
            ((pos.current_spot - pos.entry_spot) / pos.entry_spot) * 100.0
        } else {
            0.0
        };
        let spot_rev = rev_sl > 0.0
            && match pos.option_type {
                OptionType::CE => spot_move_pct >= rev_sl,
                OptionType::PE => spot_move_pct <= -rev_sl,
            };

        pos.alert_status = if pos.ltp >= pos.sl_price {
            Some(
                if pos.trailing_sl_active {
                    "Profit Protection Hit — Close?"
                } else {
                    "Stop Loss Hit — Close?"
                }
                .into(),
            )
        } else if pos.ltp <= pos.target_price {
            Some("Profit Target Hit — Book?".into())
        } else if spot_rev {
            Some("Stock Reversed — Check Trade".into())
        } else {
            None
        };

        if pos.alert_status.is_some() && pos.alert_status != prev_alert {
            new_alerts.push(format!(
                "{}: {}",
                pos.contract_symbol,
                pos.alert_status.as_deref().unwrap_or("")
            ));
        }
    }

    pub fn build_strike_grid(
        &self,
        item: &WatchlistItem,
        spot: f64,
        opt_type: OptionType,
        active_expiry: &str,
        dte: i64,
        rule: &DteRule,
        master: Option<&InstrumentMaster>,
    ) -> (Vec<f64>, Vec<StrikeGridRow>) {
        let contracts = master
            .map(|m| m.strikes_for(&item.symbol, active_expiry, opt_type))
            .unwrap_or_default();
        let all_strikes: Vec<f64> = contracts.iter().map(|c| c.strike).collect();
        let ladder = build_signed_strike_ladder(
            spot,
            &all_strikes,
            item.strike_step,
            rule.effective_grid_max_steps(),
        );
        let dte_days = (dte.max(1)) as f64;
        let iv = 0.24;
        let rec_step = rule.default_offset_for(opt_type);
        let qty_per_lot = item.lot_size.max(1) as f64;

        let mut rows = Vec::with_capacity(ladder.len());
        let mut strikes = Vec::with_capacity(ladder.len());
        for (step, strike) in ladder {
            let matched = master.and_then(|m| m.find_option(&item.symbol, active_expiry, strike, opt_type));
            let contract_symbol = matched
                .as_ref()
                .map(|c| c.tradingsymbol.clone())
                .unwrap_or_else(|| format_nfo_symbol(&item.symbol, active_expiry, strike, opt_type));
            let option_token = matched.as_ref().map(|c| c.instrument_token).unwrap_or(0);
            let premium = estimate_option_premium(spot, strike, dte_days, iv, opt_type);
            let moneyness = if step == 0 {
                "ATM"
            } else if (opt_type == OptionType::CE && step > 0)
                || (opt_type == OptionType::PE && step < 0)
            {
                "OTM"
            } else {
                "ITM"
            };
            let breakeven = match opt_type {
                OptionType::CE => ((strike + premium) * 10.0).round() / 10.0,
                OptionType::PE => ((strike - premium).max(0.0) * 10.0).round() / 10.0,
            };
            strikes.push(strike);
            rows.push(StrikeGridRow {
                step,
                label: format_step_label(step),
                strike,
                contract_symbol,
                option_token,
                premium,
                bid_price: None,
                ask_price: None,
                price_source: "Estimated".into(),
                moneyness: moneyness.into(),
                breakeven,
                credit_per_lot_inr: (premium * qty_per_lot).round(),
                is_recommended: step == rec_step,
            });
        }
        (strikes, rows)
    }

    pub fn build_suggestion(
        &self,
        item: &WatchlistItem,
        spot: f64,
        gap_pct: f64,
        opt_type: OptionType,
        override_offset: Option<i32>,
        master: Option<&InstrumentMaster>,
    ) -> Option<TradeSuggestion> {
        let (today, _, now_str) = Self::now_ist();
        let (dte, active_expiry, rule_opt) = self.effective_dte_and_rule(today);
        let rule = rule_opt?;
        let offset = override_offset
            .unwrap_or_else(|| rule.default_offset_for(opt_type))
            .clamp(-10, 10);

        let (available_strikes, strike_grid) =
            self.build_strike_grid(item, spot, opt_type, &active_expiry, dte, &rule, master);
        let strike = strike_grid
            .iter()
            .find(|r| r.step == offset)
            .map(|r| r.strike)
            .unwrap_or_else(|| {
                select_strike_signed_from_list(spot, &available_strikes, item.strike_step, offset)
            });

        self.compose_suggestion(
            item,
            spot,
            gap_pct,
            opt_type,
            strike,
            offset,
            available_strikes,
            strike_grid,
            active_expiry,
            dte,
            &rule,
            now_str,
            master,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn compose_suggestion(
        &self,
        item: &WatchlistItem,
        spot: f64,
        gap_pct: f64,
        opt_type: OptionType,
        strike: f64,
        offset_steps: i32,
        available_strikes: Vec<f64>,
        mut strike_grid: Vec<StrikeGridRow>,
        active_expiry: String,
        dte: i64,
        rule: &DteRule,
        created_at: String,
        master: Option<&InstrumentMaster>,
        override_lots: Option<u32>,
        override_sl_pct: Option<f64>,
        override_target_pct: Option<f64>,
        override_order_type: Option<OrderType>,
        override_product_type: Option<ProductType>,
        live_quote: Option<(f64, Option<f64>, Option<f64>, String)>,
        live_margin_per_lot: Option<(f64, String)>,
    ) -> Option<TradeSuggestion> {
        let dte_days = (dte.max(1)) as f64;
        let iv = 0.24;

        let est_premium = estimate_option_premium(spot, strike, dte_days, iv, opt_type);
        let (entry_premium, bid_price, ask_price, price_source) = match live_quote {
            Some((px, b, a, src)) if px > 0.0 => (((px * 20.0).round() / 20.0), b, a, src),
            _ => (est_premium, None, None, "Estimated".into()),
        };

        let matched_contract = master.and_then(|m| m.find_option(&item.symbol, &active_expiry, strike, opt_type));
        let contract_symbol = matched_contract
            .as_ref()
            .map(|c| c.tradingsymbol.clone())
            .unwrap_or_else(|| format_nfo_symbol(&item.symbol, &active_expiry, strike, opt_type));
        let option_token = matched_contract.as_ref().map(|c| c.instrument_token).unwrap_or(0);

        let base_span = (self.config.risk.span_margin_pct / 100.0).clamp(0.10, 0.60);
        let eff_span = base_span;
        let qty_per_lot = item.lot_size.max(1) as f64;
        let est_margin_per_lot = ((spot * qty_per_lot * eff_span) / 100.0).round() * 100.0;
        let (margin_per_lot, margin_source) = match live_margin_per_lot {
            Some((m, src)) if m > 0.0 => (m, src),
            _ => (est_margin_per_lot, "Estimated".into()),
        };

        let avail = self.config.risk.available_margin_inr.max(0.0);
        let free = self.free_margin_inr();
        let usable_free = free * (self.config.risk.max_margin_utilization_pct / 100.0).clamp(0.1, 1.0);
        let max_lots_margin = if margin_per_lot > 0.0 {
            (usable_free / margin_per_lot).floor().max(0.0) as u32
        } else {
            0
        };

        let sl_pct = override_sl_pct.unwrap_or(rule.stop_loss_pct).clamp(5.0, 300.0);
        let tgt_pct = override_target_pct.unwrap_or(rule.target_pct).clamp(5.0, 98.0);
        let sl_price = ((entry_premium * (1.0 + sl_pct / 100.0)) * 20.0).round() / 20.0;
        let target_price = ((entry_premium * (1.0 - tgt_pct / 100.0)).max(0.5) * 20.0).round() / 20.0;

        let risk_per_lot_inr = ((sl_price - entry_premium).max(0.5) * qty_per_lot).round();

        let max_trade_risk_budget = avail * (self.config.risk.max_risk_per_trade_pct / 100.0);
        let daily_dd_cap = avail * (self.config.risk.max_daily_drawdown_pct / 100.0);
        let committed_risk: f64 = self.open_positions.iter().map(|p| p.sl_risk_inr).sum();
        let realized_loss = (-self.realized_pnl()).max(0.0);
        let rem_daily_risk = (daily_dd_cap - committed_risk - realized_loss).max(0.0);
        let effective_risk_budget = max_trade_risk_budget.min(rem_daily_risk);

        let max_lots_drawdown = if risk_per_lot_inr > 0.0 {
            (effective_risk_budget / risk_per_lot_inr).floor().max(0.0) as u32
        } else {
            0
        };

        let suggested_lots = 1u32;
        let calc_lots = override_lots.unwrap_or(suggested_lots).max(1);
        let suggested_risk_inr = (risk_per_lot_inr * calc_lots as f64).round();
        let suggested_risk_pct = if avail > 0.0 {
            ((suggested_risk_inr / avail) * 10000.0).round() / 100.0
        } else {
            0.0
        };
        let suggested_credit_inr = (entry_premium * qty_per_lot * calc_lots as f64).round();
        let suggested_margin_inr = (margin_per_lot * calc_lots as f64).round();
        let breakeven = match opt_type {
            OptionType::CE => ((strike + entry_premium) * 10.0).round() / 10.0,
            OptionType::PE => ((strike - entry_premium).max(0.0) * 10.0).round() / 10.0,
        };

        let gap_hold = None;

        let move_word = if gap_pct <= 0.0 { "down" } else { "up" };
        let rationale = format!(
            "{} opened {} {:+.2}% ({} days left). Default strike: {} {} ({}) @ ₹{:.2}. Pick any strike in the grid below.",
            item.symbol,
            move_word,
            gap_pct,
            dte,
            format_strike(strike),
            opt_type.plain_name(),
            format_step_label(
                strike_grid
                    .iter()
                    .find(|r| (r.strike - strike).abs() < 0.05)
                    .map(|r| r.step)
                    .unwrap_or(offset_steps)
            ),
            entry_premium
        );

        let resolved_step = strike_grid
            .iter()
            .find(|r| (r.strike - strike).abs() < 0.05)
            .map(|r| r.step)
            .unwrap_or(offset_steps);
        if let Some(row) = strike_grid.iter_mut().find(|r| (r.strike - strike).abs() < 0.05) {
            row.premium = entry_premium;
            row.bid_price = bid_price;
            row.ask_price = ask_price;
            row.price_source = price_source.clone();
            row.credit_per_lot_inr = (entry_premium * qty_per_lot).round();
            row.breakeven = breakeven;
        }

        Some(TradeSuggestion {
            id: format!("{:08x}", rand::random::<u32>()),
            symbol: item.symbol.clone(),
            option_type: opt_type,
            contract_symbol,
            option_token,
            expiry_date: active_expiry,
            dte,
            spot: (spot * 100.0).round() / 100.0,
            gap_pct: (gap_pct * 100.0).round() / 100.0,
            strike,
            strike_step: item.strike_step,
            strike_offset_steps: resolved_step,
            available_strikes,
            strike_grid,
            lot_size: item.lot_size,
            entry_premium,
            bid_price,
            ask_price,
            price_source,
            available_margin_inr: avail,
            free_margin_inr: free,
            margin_per_lot,
            margin_source,
            max_lots_margin,
            max_lots_drawdown,
            suggested_lots,
            suggested_sl_pct: sl_pct,
            suggested_sl_price: sl_price,
            suggested_target_pct: tgt_pct,
            suggested_target_price: target_price,
            order_type: override_order_type.unwrap_or(self.config.strategy.order_type),
            product_type: override_product_type.unwrap_or(self.config.strategy.product_type),
            risk_per_lot_inr,
            suggested_risk_inr,
            suggested_risk_pct_of_margin: suggested_risk_pct,
            suggested_credit_inr,
            suggested_margin_inr,
            breakeven,
            suitability_score: None,
            gap_hold_win_pct: gap_hold,
            atr_pct: None,
            trend: None,
            rationale,
            created_at,
        })
    }

    pub fn on_tick(&mut self, mut tick: Tick, master: Option<&InstrumentMaster>) {
        // Preserve known real previous close and opening price if a compact Kite WS LTP frame omits them
        if let Some(prev_tick) = self.latest_ticks.get(&tick.symbol) {
            if tick.prev_close <= 0.0 && prev_tick.prev_close > 0.0 {
                tick.prev_close = prev_tick.prev_close;
            }
            if tick.open <= 0.0 && prev_tick.open > 0.0 {
                tick.open = prev_tick.open;
            }
        }
        if tick.open <= 0.0 && tick.ltp > 0.0 {
            tick.open = tick.ltp;
        }

        let (today, now_t, _) = Self::now_ist();
        let sym = tick.symbol.clone();
        self.latest_ticks.insert(sym.clone(), tick.clone());

        let (dte, _, rule_opt) = self.effective_dte_and_rule(today);
        let dte_days = (dte.max(1)) as f64;
        let rev_sl = self.config.strategy.spot_reversal_sl_pct;

        let mut new_alerts = Vec::new();
        for pos in &mut self.open_positions {
            if pos.symbol == sym {
                pos.current_spot = tick.ltp;
                // Only re-estimate position option price if no live Kite option quote has updated it yet
                if pos.ltp_source == "Estimated" {
                    let est = estimate_option_premium(
                        tick.ltp,
                        pos.strike,
                        dte_days,
                        0.24,
                        pos.option_type,
                    );
                    pos.ltp = est;
                    if est < pos.best_price {
                        pos.best_price = est;
                    }
                    pos.unrealized_pnl = ((pos.entry_price - pos.ltp) * (pos.quantity as f64)).round();
                }
                Self::evaluate_position_alerts(pos, &rule_opt, rev_sl, &mut new_alerts);
            }
        }
        for a in new_alerts {
            self.push_log("ALERT", a);
        }

        if !self.screener_active
            || self.ignored_today.contains(&sym)
            || self.dismissed_signals.contains(&sym)
            || tick.prev_close <= 0.0
        {
            return;
        }
        if self.open_positions.iter().any(|p| p.symbol == sym)
            || self.pending_signals.iter().any(|s| s.symbol == sym)
        {
            return;
        }
        let Some(item) = self
            .config
            .watchlist
            .iter()
            .find(|w| w.symbol == sym && w.enabled)
            .cloned()
        else {
            return;
        };
        let Some(rule) = rule_opt else {
            return;
        };
        if !rule.enabled || rule.block_new_entries || !self.within_entry_window(now_t) {
            return;
        }

        let gap_pct = self.compute_gap_pct(&tick);
        if gap_pct.abs() > self.config.strategy.max_gap_pct {
            return;
        }

        let opt_type = if gap_pct <= -rule.gap_down_pct
            && self.config.strategy.directional_mode != DirectionalMode::SellPeOnly
        {
            Some(OptionType::CE)
        } else if gap_pct >= rule.gap_up_pct
            && self.config.strategy.directional_mode != DirectionalMode::SellCeOnly
        {
            Some(OptionType::PE)
        } else {
            None
        };

        let Some(side_opt) = opt_type else {
            self.signal_first_seen.remove(&sym);
            return;
        };

        let now_ms = if tick.timestamp_ms > 0 {
            tick.timestamp_ms
        } else {
            Utc::now().timestamp_millis()
        };
        let first_ms = match self.signal_first_seen.get(&sym) {
            Some(&(prev_opt, t0)) if prev_opt == side_opt => t0,
            _ => {
                self.signal_first_seen.insert(sym.clone(), (side_opt, now_ms));
                now_ms
            }
        };

        let held_secs = if tick.source == "kite_quote" {
            self.config.strategy.hold_confirm_secs
        } else {
            ((now_ms - first_ms).max(0) as u64) / 1000
        };
        if held_secs < self.config.strategy.hold_confirm_secs {
            return;
        }

        if let Some(sugg) = self.build_suggestion(&item, tick.ltp, gap_pct, side_opt, None, master) {
            if sugg.entry_premium >= self.config.strategy.min_option_premium {
                self.push_log(
                    "SIGNAL",
                    format!(
                        "Ready to review: {} ({:+.2}%) -> Sell {} ({} lot(s), cash ₹{:.0}, stop-loss risk ₹{:.0})",
                        sugg.symbol,
                        sugg.gap_pct,
                        sugg.contract_symbol,
                        sugg.suggested_lots,
                        sugg.suggested_margin_inr,
                        sugg.suggested_risk_inr
                    ),
                );
                self.pending_signals.push(sugg);
                self.signal_first_seen.remove(&sym);
            }
        }
    }

    pub fn find_signal(&self, signal_id: &str) -> Option<&TradeSuggestion> {
        self.pending_signals
            .iter()
            .find(|s| s.id == signal_id)
            .or_else(|| self.inspected_signals.get(signal_id))
    }

    pub fn prepare_confirmed_position(
        &self,
        signal_id: &str,
        lots: u32,
        option_type: Option<OptionType>,
        strike: Option<f64>,
        strike_offset_steps: Option<i32>,
        limit_price: Option<f64>,
        sl_pct: f64,
        target_pct: f64,
        product_type: Option<ProductType>,
        master: Option<&InstrumentMaster>,
    ) -> Result<Position, String> {
        if lots == 0 || !sl_pct.is_finite() || !target_pct.is_finite() {
            return Err("Invalid lots or risk settings entered.".into());
        }
        let sig = self
            .find_signal(signal_id)
            .cloned()
            .ok_or_else(|| "This trade prompt has expired or was already handled.".to_string())?;

        let item = self
            .config
            .watchlist
            .iter()
            .find(|w| w.symbol == sig.symbol)
            .cloned()
            .ok_or_else(|| "Stock not found in your watchlist.".to_string())?;

        let opt_type = option_type.unwrap_or(sig.option_type);
        let (today, _, now_str) = Self::now_ist();
        let (dte, active_expiry, rule_opt) = self.effective_dte_and_rule(today);
        let rule = rule_opt.ok_or_else(|| "No active expiry rule found.".to_string())?;

        let contracts = master
            .map(|m| m.strikes_for(&item.symbol, &active_expiry, opt_type))
            .unwrap_or_default();
        let all_strikes: Vec<f64> = contracts.iter().map(|c| c.strike).collect();

        let chosen_strike = if let Some(k) = strike.filter(|v| v.is_finite() && *v > 0.0) {
            k
        } else {
            let offset = strike_offset_steps.unwrap_or_else(|| {
                if opt_type == sig.option_type {
                    sig.strike_offset_steps
                } else {
                    rule.default_offset_for(opt_type)
                }
            });
            select_strike_signed_from_list(sig.spot, &all_strikes, item.strike_step, offset)
        };

        let sugg = self
            .compose_suggestion(
                &item,
                sig.spot,
                sig.gap_pct,
                opt_type,
                chosen_strike,
                0,
                all_strikes,
                Vec::new(),
                active_expiry,
                dte,
                &rule,
                sig.created_at,
                master,
                Some(lots),
                Some(sl_pct),
                Some(target_pct),
                None,
                product_type,
                limit_price
                    .filter(|p| p.is_finite() && *p > 0.0)
                    .map(|p| (p, None, None, "Your Price".into())),
                None,
            )
            .ok_or_else(|| "Could not build order details.".to_string())?;

        let entry_price = sugg.entry_premium;
        let qty = lots * sugg.lot_size.max(1);
        let sl_price = ((entry_price * (1.0 + sl_pct.max(5.0) / 100.0)) * 20.0).round() / 20.0;
        let target_price = ((entry_price * (1.0 - target_pct.clamp(5.0, 95.0) / 100.0)).max(0.5)
            * 20.0)
            .round()
            / 20.0;
        let margin_blocked = (sugg.margin_per_lot * lots as f64).round();
        let sl_risk = ((sl_price - entry_price).max(0.5) * qty as f64).round();

        Ok(Position {
            id: format!("{:08x}", rand::random::<u32>()),
            symbol: sugg.symbol,
            contract_symbol: sugg.contract_symbol,
            option_token: sugg.option_token,
            option_type: sugg.option_type,
            strike: sugg.strike,
            expiry_date: sugg.expiry_date,
            dte_at_entry: sugg.dte,
            lots,
            lot_size: sugg.lot_size,
            quantity: qty,
            entry_spot: sugg.spot,
            current_spot: sugg.spot,
            entry_price,
            ltp: entry_price,
            ltp_source: sugg.price_source,
            sl_price,
            target_price,
            trailing_sl_active: false,
            best_price: entry_price,
            margin_blocked_inr: margin_blocked,
            sl_risk_inr: sl_risk,
            alert_status: None,
            unrealized_pnl: 0.0,
            entry_gap_pct: sugg.gap_pct,
            order_id: String::new(),
            order_status: "Confirmed".into(),
            product_type: sugg.product_type,
            opened_at: now_str,
        })
    }

    pub fn commit_live_position(&mut self, signal_id: &str, pos: Position, order_id: String) {
        self.clear_pending_signal(signal_id);
        self.record_live_position(pos, order_id);
    }

    pub fn record_live_position(&mut self, mut pos: Position, order_id: String) {
        pos.order_id = order_id.clone();
        self.push_log(
            "ORDER",
            format!(
                "Sold on Kite [{}] {} ({} lots) @ ₹{:.2} | Cash ₹{:.0} | Stop Loss ₹{:.2} | Target ₹{:.2}",
                order_id,
                pos.contract_symbol,
                pos.lots,
                pos.entry_price,
                pos.margin_blocked_inr,
                pos.sl_price,
                pos.target_price
            ),
        );
        self.open_positions.push(pos);
        self.save_ledger();
    }

    pub fn clear_pending_signal(&mut self, signal_id: &str) {
        self.pending_signals.retain(|s| s.id != signal_id);
        self.inspected_signals.remove(signal_id);
    }

    pub fn sync_kite_positions(&mut self, kite_rows: &[KiteShortPosition], master: &InstrumentMaster) -> usize {
        let mut changed = 0usize;
        let (today, _, now_str) = Self::now_ist();
        let (dte, _, rule_opt) = self.effective_dte_and_rule(today);
        let sl_pct = rule_opt.as_ref().map(|r| r.stop_loss_pct).unwrap_or(35.0);
        let tgt_pct = rule_opt.as_ref().map(|r| r.target_pct).unwrap_or(60.0);

        let resolve_meta = |kr: &KiteShortPosition, watchlist: &[WatchlistItem]| -> (String, u32, f64, Option<String>, u32) {
            // 1. Exact lookup via Kite instrument_token / tradingsymbol in NSE NFO master (eliminates prefix collisions like LT vs LTF)
            if let Some((stock, opt)) = master.find_stock_and_option(kr.instrument_token, &kr.tradingsymbol) {
                return (
                    stock.symbol.clone(),
                    stock.lot_size.max(1),
                    opt.strike,
                    Some(opt.expiry.clone()),
                    if kr.instrument_token > 0 { kr.instrument_token } else { opt.instrument_token },
                );
            }
            // 2. Fallback: longest symbol prefix immediately followed by an ASCII digit (e.g. LTF before 26DEC)
            let matches_prefix = |sym: &str| -> bool {
                kr.tradingsymbol
                    .strip_prefix(sym)
                    .is_some_and(|rest| rest.chars().next().is_some_and(|c| c.is_ascii_digit()))
            };
            let best_wl = watchlist
                .iter()
                .filter(|w| matches_prefix(&w.symbol))
                .max_by_key(|w| w.symbol.len())
                .map(|w| (w.symbol.clone(), w.lot_size.max(1)));
            let best_master = master
                .stocks
                .values()
                .filter(|s| matches_prefix(&s.symbol))
                .max_by_key(|s| s.symbol.len())
                .map(|s| (s.symbol.clone(), s.lot_size.max(1)));
            let (symbol, lot_size) = best_wl
                .or(best_master)
                .unwrap_or_else(|| (kr.tradingsymbol.clone(), kr.quantity.max(1)));
            let opt = master.find_by_tradingsymbol(&symbol, &kr.tradingsymbol);
            let strike = opt.as_ref().map(|c| c.strike).unwrap_or(0.0);
            let expiry = opt.as_ref().map(|c| c.expiry.clone());
            let tok = if kr.instrument_token > 0 {
                kr.instrument_token
            } else {
                opt.as_ref().map(|c| c.instrument_token).unwrap_or(0)
            };
            (symbol, lot_size, strike, expiry, tok)
        };

        // Remove stale positions that have been closed directly on Kite (keep pending unfilled sell limit orders)
        let live_syms: HashSet<&str> = kite_rows.iter().map(|r| r.tradingsymbol.as_str()).collect();
        let before_len = self.open_positions.len();
        self.open_positions.retain(|p| {
            live_syms.contains(p.contract_symbol.as_str()) || p.order_status == "Open Limit"
        });
        let pruned = before_len.saturating_sub(self.open_positions.len());

        for kr in kite_rows {
            let (symbol, lot_size, strike, expiry_opt, tok) = resolve_meta(kr, &self.config.watchlist);
            let lots = (kr.quantity / lot_size.max(1)).max(1);
            let spot = self.latest_ticks.get(&symbol).map(|t| t.ltp).unwrap_or(0.0);

            if let Some(existing) = self
                .open_positions
                .iter_mut()
                .find(|p| p.contract_symbol == kr.tradingsymbol)
            {
                existing.symbol = symbol;
                existing.lot_size = lot_size;
                existing.lots = lots;
                if strike > 0.0 {
                    existing.strike = strike;
                }
                if let Some(exp) = expiry_opt {
                    existing.expiry_date = exp;
                }
                if tok > 0 {
                    existing.option_token = tok;
                }
                if spot > 0.0 {
                    existing.current_spot = spot;
                    if existing.entry_spot <= 0.0 {
                        existing.entry_spot = spot;
                    }
                }
                existing.product_type = kr.product;
                existing.ltp = kr.ltp;
                existing.ltp_source = "Live Kite".into();
                existing.quantity = kr.quantity;
                existing.unrealized_pnl = ((existing.entry_price - kr.ltp) * kr.quantity as f64).round();
                changed += 1;
                continue;
            }
            let Some(opt_type) = parse_option_type_from_symbol(&kr.tradingsymbol) else {
                continue;
            };
            let expiry = expiry_opt.unwrap_or_else(|| self.config.strategy.current_expiry.clone());
            let entry_px = if kr.sell_price > 0.0 { kr.sell_price } else { kr.ltp };
            let sl_px = ((entry_px * (1.0 + sl_pct / 100.0)) * 20.0).round() / 20.0;
            let tgt_px = ((entry_px * (1.0 - tgt_pct / 100.0)).max(0.5) * 20.0).round() / 20.0;
            let margin = if spot > 0.0 {
                (spot * kr.quantity as f64 * (self.config.risk.span_margin_pct / 100.0)).round()
            } else {
                0.0
            };
            self.open_positions.push(Position {
                id: format!("{:08x}", rand::random::<u32>()),
                symbol,
                contract_symbol: kr.tradingsymbol.clone(),
                option_token: tok,
                option_type: opt_type,
                strike,
                expiry_date: expiry,
                dte_at_entry: dte,
                lots,
                lot_size,
                quantity: kr.quantity,
                entry_spot: spot,
                current_spot: spot,
                entry_price: entry_px,
                ltp: kr.ltp,
                ltp_source: "Live Kite".into(),
                sl_price: sl_px,
                target_price: tgt_px,
                trailing_sl_active: false,
                best_price: kr.ltp.min(entry_px),
                margin_blocked_inr: margin,
                sl_risk_inr: ((sl_px - entry_px).max(0.5) * kr.quantity as f64).round(),
                alert_status: None,
                unrealized_pnl: ((entry_px - kr.ltp) * kr.quantity as f64).round(),
                entry_gap_pct: 0.0,
                order_id: "Synced".into(),
                order_status: "Open on Kite".into(),
                product_type: kr.product,
                opened_at: now_str.clone(),
            });
            changed += 1;
        }
        if changed > 0 || pruned > 0 {
            self.save_ledger();
        }
        changed
    }

    pub fn dismiss_signal(&mut self, signal_id: &str) {
        if let Some(idx) = self.pending_signals.iter().position(|s| s.id == signal_id) {
            let sig = self.pending_signals.remove(idx);
            self.dismissed_signals.insert(sig.symbol.clone());
            self.push_log("INFO", format!("Skipped {} trade alert.", sig.symbol));
        }
    }

    pub fn close_position_at_price(
        &mut self,
        id: &str,
        exit_price: Option<f64>,
        reason: ExitReason,
    ) -> Option<CompletedTrade> {
        let idx = self.open_positions.iter().position(|p| p.id == id)?;
        let pos = self.open_positions.remove(idx);
        let (_, _, now_str) = Self::now_ist();
        let final_exit = exit_price.filter(|p| p.is_finite() && *p > 0.0).unwrap_or(pos.ltp);
        let pnl = (pos.entry_price - final_exit) * (pos.quantity as f64);

        let trade = CompletedTrade {
            id: pos.id,
            symbol: pos.symbol,
            contract_symbol: pos.contract_symbol.clone(),
            option_type: pos.option_type,
            strike: pos.strike,
            expiry_date: pos.expiry_date,
            dte_at_entry: pos.dte_at_entry,
            lots: pos.lots,
            quantity: pos.quantity,
            entry_price: pos.entry_price,
            exit_price: final_exit,
            exit_reason: reason,
            realized_pnl: (pnl * 100.0).round() / 100.0,
            entry_gap_pct: pos.entry_gap_pct,
            opened_at: pos.opened_at,
            closed_at: now_str,
        };

        self.push_log(
            "ORDER",
            format!(
                "Closed {} @ ₹{:.2} ({}) -> Result ₹{:+.0}",
                trade.contract_symbol, trade.exit_price, reason, trade.realized_pnl
            ),
        );
        self.completed_trades.insert(0, trade.clone());
        self.save_ledger();
        Some(trade)
    }

    pub fn open_mtm(&self) -> f64 {
        self.open_positions.iter().map(|p| p.unrealized_pnl).sum()
    }

    pub fn realized_pnl(&self) -> f64 {
        self.completed_trades.iter().map(|t| t.realized_pnl).sum()
    }

    pub fn snapshot(&self) -> AppSnapshot {
        let (today, _, now_str) = Self::now_ist();
        let (dte, active_expiry, rule_opt) = self.effective_dte_and_rule(today);
        let dte_days = (dte.max(1)) as f64;

        let mut scanner: Vec<ScannerRow> = self
            .config
            .watchlist
            .iter()
            .filter(|w| w.enabled)
            .map(|w| {
                let tick = self.latest_ticks.get(&w.symbol);
                let has_live_price = tick.as_ref().is_some_and(|t| {
                    t.source == "kite_ws" || t.source == "kite_quote"
                });
                let price_source = tick
                    .as_ref()
                    .map(|t| match t.source.as_str() {
                        "kite_ws" => "Kite Live",
                        "kite_quote" => "Kite Quote",
                        _ => "Waiting",
                    })
                    .unwrap_or("Waiting")
                    .to_string();
                let (prev_close, open, ltp) = tick
                    .map(|t| (t.prev_close, t.open, t.ltp))
                    .unwrap_or((w.base_price, w.base_price, w.base_price));
                let gap_pct = tick.map(|t| self.compute_gap_pct(t)).unwrap_or(0.0);
                let ignored = self.ignored_today.contains(&w.symbol);
                let pending_signal_id = self
                    .pending_signals
                    .iter()
                    .find(|s| s.symbol == w.symbol)
                    .map(|s| s.id.clone());

                let (signal_side, status, preview_contract, preview_premium) =
                    if tick.is_none() || prev_close <= 0.0 {
                        (None, "Waiting for price".into(), "—".into(), 0.0)
                    } else if let Some(rule) = &rule_opt {
                        let sig = if gap_pct <= -rule.gap_down_pct
                            && self.config.strategy.directional_mode != DirectionalMode::SellPeOnly
                        {
                            Some(OptionType::CE)
                        } else if gap_pct >= rule.gap_up_pct
                            && self.config.strategy.directional_mode != DirectionalMode::SellCeOnly
                        {
                            Some(OptionType::PE)
                        } else {
                            None
                        };

                        let st = if ignored {
                            "Skipped Today".into()
                        } else if pending_signal_id.is_some() {
                            format!(
                                "Ready: Sell {}",
                                sig.map(|s| s.plain_name()).unwrap_or("Option")
                            )
                        } else if self.open_positions.iter().any(|p| p.symbol == w.symbol) {
                            "Trade Open".into()
                        } else if gap_pct.abs() > self.config.strategy.max_gap_pct {
                            "Move Too Big".into()
                        } else if let Some(s) = sig {
                            format!("Matches: Sell {}", s.plain_name())
                        } else {
                            "Watching".into()
                        };

                        if let Some(s) = sig {
                            let k = select_strike_signed(ltp, w.strike_step, rule.default_offset_for(s));
                            let p = estimate_option_premium(ltp, k, dte_days, 0.24, s);
                            (Some(s), st, format_nfo_symbol(&w.symbol, &active_expiry, k, s), p)
                        } else {
                            (None, st, "—".into(), 0.0)
                        }
                    } else {
                        (None, "No Rule".into(), "—".into(), 0.0)
                    };

                ScannerRow {
                    symbol: w.symbol.clone(),
                    prev_close,
                    open,
                    ltp,
                    gap_pct: (gap_pct * 100.0).round() / 100.0,
                    has_live_price,
                    price_source,
                    status,
                    signal_side,
                    preview_contract,
                    preview_premium,
                    lot_size: w.lot_size,
                    strike_step: w.strike_step,
                    suitability_score: None,
                    best_strategy: None,
                    ignored_today: ignored,
                    pending_signal_id,
                }
            })
            .collect();

        scanner.sort_by(|a, b| {
            let a_trig = a.signal_side.is_some() || a.pending_signal_id.is_some();
            let b_trig = b.signal_side.is_some() || b.pending_signal_id.is_some();
            b_trig
                .cmp(&a_trig)
                .then_with(|| b.has_live_price.cmp(&a.has_live_price))
                .then_with(|| b.gap_pct.abs().total_cmp(&a.gap_pct.abs()))
                .then_with(|| a.symbol.cmp(&b.symbol))
        });

        let price_source_badge = match &self.feed_status {
            FeedStatus::Connected { .. } => "Kite Live Feed".into(),
            FeedStatus::Connecting => "Kite Connecting".into(),
            FeedStatus::Error { .. } => "Kite Feed Error".into(),
            FeedStatus::Disconnected => "Kite Offline".into(),
        };

        let open_mtm = (self.open_mtm() * 100.0).round() / 100.0;
        let realized = (self.realized_pnl() * 100.0).round() / 100.0;
        let avail = self.config.risk.available_margin_inr;
        let kite_logged_in = !self.config.broker.kite_api_key.trim().is_empty()
            && !self.config.broker.kite_access_token.trim().is_empty();

        AppSnapshot {
            ist_time: now_str,
            screener_active: self.screener_active,
            active_feed: self.config.broker.active_feed,
            feed_status: self.feed_status.clone(),
            price_source_badge,
            kite_logged_in,
            kite_user_name: self.kite_user_name.clone(),
            nfo_synced_at: self.nfo_synced_at.clone(),
            nfo_stock_count: self.nfo_stock_count,
            effective_dte: dte,
            active_expiry,
            active_dte_rule: rule_opt,
            available_margin_inr: avail,
            free_margin_inr: (self.free_margin_inr() * 100.0).round() / 100.0,
            used_margin_inr: (self.used_margin_inr() * 100.0).round() / 100.0,
            max_trade_risk_inr: (avail * (self.config.risk.max_risk_per_trade_pct / 100.0)).round(),
            max_daily_drawdown_inr: (avail * (self.config.risk.max_daily_drawdown_pct / 100.0)).round(),
            open_mtm,
            realized_pnl: realized,
            total_mtm: ((open_mtm + realized) * 100.0).round() / 100.0,
            max_open_positions: self.config.risk.max_open_positions,
            pending_signals: self.pending_signals.clone(),
            scanner,
            open_positions: self.open_positions.clone(),
            completed_trades: self.completed_trades.iter().take(100).cloned().collect(),
            packet_samples: self.packet_samples.iter().take(30).cloned().collect(),
            logs: self.logs.iter().take(80).cloned().collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_tick(sym: &str, prev: f64, open: f64, ltp: f64, ts_ms: i64, src: &str) -> Tick {
        Tick {
            symbol: sym.into(),
            instrument_token: 1,
            ltp,
            open,
            high: open.max(ltp),
            low: open.min(ltp),
            prev_close: prev,
            volume: 10000,
            timestamp_ms: ts_ms,
            source: src.into(),
        }
    }

    #[test]
    fn never_auto_places_orders_and_preserves_prev_close() {
        let mut cfg = AppConfig::default();
        cfg.strategy.hold_confirm_secs = 0;
        cfg.risk.available_margin_inr = 500_000.0;
        cfg.risk.max_risk_per_trade_pct = 2.0;
        let mut rt = EngineRuntime::new_for_test(cfg);

        // First Kite quote gives real prev_close=1860
        rt.on_tick(make_tick("INFY", 1860.0, 1850.0, 1855.0, 500, "kite_quote"), None);
        // Live Kite WS tick omits prev_close (0.0) while opening down -> MUST preserve 1860.0
        rt.on_tick(make_tick("INFY", 0.0, 1808.0, 1808.0, 1000, "kite_ws"), None);

        assert_eq!(rt.open_positions.len(), 0);
        assert_eq!(rt.pending_signals.len(), 1);
        let sig = rt.pending_signals[0].clone();
        assert_eq!(sig.option_type, OptionType::CE);
        assert!(sig.margin_per_lot > 0.0);
        assert!(!sig.rationale.contains("DTE"));

        let pos = rt
            .prepare_confirmed_position(
                &sig.id,
                1,
                Some(OptionType::CE),
                Some(1820.0),
                None,
                Some(32.5),
                35.0,
                60.0,
                Some(ProductType::Mis),
                None,
            )
            .expect("prepare");
        assert_eq!(pos.entry_price, 32.5);
        rt.open_positions.push(pos);

        // Live option update updates unrealized P&L
        rt.update_live_option_price(&sig.contract_symbol.replace("1800", "1820"), 20.0, "Live Kite");
        // Sharp spot reversal fires alert, NEVER closes without manual confirmation
        rt.on_tick(make_tick("INFY", 1860.0, 1808.0, 1950.0, 5000, "kite_ws"), None);
        assert_eq!(rt.open_positions.len(), 1);
        assert!(rt.open_positions[0].alert_status.is_some());
    }

    #[test]
    fn ledger_round_trip_saves_and_restores_positions() {
        let dir = std::env::temp_dir().join(format!("fno_test_{}", rand::random::<u32>()));
        let ledger_path = dir.join("ledger.json");
        let cfg = AppConfig::default();
        let mut rt = EngineRuntime::new_for_test(cfg.clone());
        rt.open_positions.push(Position {
            id: "pos1".into(),
            symbol: "RELIANCE".into(),
            contract_symbol: "RELIANCE26DEC1500CE".into(),
            option_token: 999,
            option_type: OptionType::CE,
            strike: 1500.0,
            expiry_date: "2026-12-29".into(),
            dte_at_entry: 12,
            lots: 1,
            lot_size: 500,
            quantity: 500,
            entry_spot: 1480.0,
            current_spot: 1480.0,
            entry_price: 25.0,
            ltp: 22.0,
            ltp_source: "Live Kite".into(),
            sl_price: 35.0,
            target_price: 10.0,
            trailing_sl_active: false,
            best_price: 22.0,
            margin_blocked_inr: 165000.0,
            sl_risk_inr: 5000.0,
            alert_status: None,
            unrealized_pnl: 1500.0,
            entry_gap_pct: -2.3,
            order_id: "OID99".into(),
            order_status: "Filled".into(),
            product_type: ProductType::Mis,
            opened_at: "09:20:00".into(),
        });
        rt.save_ledger_to(&ledger_path);

        let mut rt2 = EngineRuntime::new_for_test(cfg);
        rt2.load_ledger_from(&ledger_path);
        assert_eq!(rt2.open_positions.len(), 1);
        assert_eq!(rt2.open_positions[0].order_id, "OID99");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn builds_full_atm_plus_minus_10_grid_with_dte_call_put_defaults() {
        let mut cfg = AppConfig::default();
        cfg.strategy.hold_confirm_secs = 0;
        for r in &mut cfg.strategy.dte_rules {
            r.call_offset_steps = Some(3);
            r.put_offset_steps = Some(-4);
            r.grid_max_steps = 10;
        }
        let mut rt = EngineRuntime::new_for_test(cfg);

        // Gap down > 2% triggers Call grid with ATM + 3 default
        rt.on_tick(make_tick("INFY", 1860.0, 1800.0, 1800.0, 1000, "kite_quote"), None);
        assert_eq!(rt.pending_signals.len(), 1);
        let sig_ce = rt.pending_signals[0].clone();
        assert_eq!(sig_ce.option_type, OptionType::CE);
        assert_eq!(sig_ce.strike_grid.len(), 21);
        assert_eq!(sig_ce.strike_grid[0].label, "ATM - 10");
        assert_eq!(sig_ce.strike_grid[10].label, "ATM");
        assert_eq!(sig_ce.strike_grid[20].label, "ATM + 10");
        assert_eq!(sig_ce.strike_offset_steps, 3);
        assert_eq!(sig_ce.strike, 1860.0); // ATM(1800) + 3 * 20
        assert!(sig_ce.strike_grid.iter().find(|r| r.step == 3).unwrap().is_recommended);

        // Multi-leg confirmation preserves signal until cleared
        let leg1 = rt
            .prepare_confirmed_position(&sig_ce.id, 1, Some(OptionType::CE), Some(1860.0), Some(3), None, 35.0, 60.0, None, None)
            .expect("leg1");
        let leg2 = rt
            .prepare_confirmed_position(&sig_ce.id, 2, Some(OptionType::CE), Some(1920.0), Some(6), None, 35.0, 60.0, None, None)
            .expect("leg2");
        rt.record_live_position(leg1, "OID1".into());
        rt.record_live_position(leg2, "OID2".into());
        rt.clear_pending_signal(&sig_ce.id);
        assert_eq!(rt.open_positions.len(), 2);
        assert_eq!(rt.pending_signals.len(), 0);
    }

    #[test]
    fn sync_kite_positions_matches_exact_symbol_and_prunes_closed() {
        use crate::instruments::{FnoStockInfo, OptionContract};

        let mut cfg = AppConfig::default();
        cfg.watchlist.push(WatchlistItem {
            symbol: "LTF".into(),
            lot_size: 2250,
            strike_step: 5.0,
            kite_token: 6386689,
            base_price: 280.0,
            enabled: true,
            notes: "L&T Finance".into(),
        });
        let mut rt = EngineRuntime::new_for_test(cfg);

        let mut master = InstrumentMaster::default();
        master.stocks.insert(
            "LTF".into(),
            FnoStockInfo {
                symbol: "LTF".into(),
                company_name: "L&T Finance".into(),
                lot_size: 2250,
                strike_step: 5.0,
                kite_eq_token: 6386689,
                expiries: vec!["2026-12-29".into()],
                options: vec![OptionContract {
                    expiry: "2026-12-29".into(),
                    strike: 260.0,
                    option_type: OptionType::PE,
                    tradingsymbol: "LTF26DEC260PE".into(),
                    instrument_token: 34829570,
                    tick_size: 0.05,
                }],
            },
        );

        let rows = vec![KiteShortPosition {
            tradingsymbol: "LTF26DEC260PE".into(),
            product: ProductType::Nrml,
            quantity: 4500,
            sell_price: 3.25,
            ltp: 1.85,
            instrument_token: 34829570,
        }];

        rt.sync_kite_positions(&rows, &master);
        assert_eq!(rt.open_positions.len(), 1);
        assert_eq!(rt.open_positions[0].symbol, "LTF");
        assert_eq!(rt.open_positions[0].lot_size, 2250);
        assert_eq!(rt.open_positions[0].lots, 2);
        assert_eq!(rt.open_positions[0].strike, 260.0);

        // When Kite reports position is closed (empty list), sync prunes it
        rt.sync_kite_positions(&[], &master);
        assert_eq!(rt.open_positions.len(), 0);
    }

    #[test]
    fn on_tick_preserves_day_open_on_compact_ws_frames() {
        let mut cfg = AppConfig::default();
        cfg.strategy.hold_confirm_secs = 0;
        let mut rt = EngineRuntime::new_for_test(cfg);
        rt.on_tick(make_tick("INFY", 1860.0, 1800.0, 1810.0, 1000, "kite_quote"), None);
        // Subsequent 8-byte LTP packet omits open (0.0) and prev_close (0.0)
        rt.on_tick(make_tick("INFY", 0.0, 0.0, 1835.0, 2000, "kite_ws"), None);
        let t = rt.latest_ticks.get("INFY").unwrap();
        assert_eq!(t.prev_close, 1860.0);
        assert_eq!(t.open, 1800.0);
        assert_eq!(t.ltp, 1835.0);
    }
}
