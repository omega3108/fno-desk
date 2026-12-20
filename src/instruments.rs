use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::time::Duration;

use chrono::Utc;
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};

use crate::config::{atomic_write_string, path_in_data, AppConfig, WatchlistItem};
use crate::models::OptionType;

const KITE_NFO_URL: &str = "https://api.kite.trade/instruments/NFO";
const KITE_NSE_URL: &str = "https://api.kite.trade/instruments/NSE";
const CACHE_TTL_SECS: u64 = 12 * 3600;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OptionContract {
    pub expiry: String,
    pub strike: f64,
    pub option_type: OptionType,
    pub tradingsymbol: String,
    pub instrument_token: u32,
    pub tick_size: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FnoStockInfo {
    pub symbol: String,
    pub company_name: String,
    pub lot_size: u32,
    pub strike_step: f64,
    pub kite_eq_token: u32,
    pub expiries: Vec<String>,
    pub options: Vec<OptionContract>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct InstrumentMaster {
    pub updated_at: String,
    pub global_expiries: Vec<String>,
    pub stocks: HashMap<String, FnoStockInfo>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StockSearchHit {
    pub symbol: String,
    pub company_name: String,
    pub lot_size: u32,
    pub strike_step: f64,
    pub kite_eq_token: u32,
    pub next_expiry: String,
}

#[derive(Debug, Clone)]
struct EqMeta {
    kite_token: u32,
    company_name: String,
}

/// Split one CSV line honoring double-quoted fields.
pub fn split_csv_line(line: &str) -> Vec<String> {
    let mut cols = Vec::with_capacity(14);
    let mut cur = String::new();
    let mut in_quotes = false;
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' => {
                if in_quotes && chars.peek() == Some(&'"') {
                    cur.push('"');
                    chars.next();
                } else {
                    in_quotes = !in_quotes;
                }
            }
            ',' if !in_quotes => {
                cols.push(cur.trim().to_string());
                cur.clear();
            }
            '\r' => {}
            _ => cur.push(c),
        }
    }
    cols.push(cur.trim().to_string());
    cols
}

fn infer_strike_step(strikes: &[f64]) -> f64 {
    if strikes.len() < 2 {
        return 10.0;
    }
    let mut sorted = strikes.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    sorted.dedup_by(|a, b| (*a - *b).abs() < 0.001);

    let mut diff_counts: BTreeMap<i64, usize> = BTreeMap::new();
    for w in sorted.windows(2) {
        let d = ((w[1] - w[0]) * 100.0).round() as i64;
        if d > 0 {
            *diff_counts.entry(d).or_insert(0) += 1;
        }
    }
    // Use the most frequent step in the middle cluster of strikes so illiquid far wings don't skew step
    diff_counts
        .into_iter()
        .max_by_key(|&(_, count)| count)
        .map(|(cents, _)| (cents as f64) / 100.0)
        .unwrap_or(10.0)
}

pub fn parse_instruments_csv(nse_csv: &str, nfo_csv: &str) -> InstrumentMaster {
    let mut eq_map: HashMap<String, EqMeta> = HashMap::new();
    for line in nse_csv.lines().skip(1) {
        if line.trim().is_empty() {
            continue;
        }
        let cols = split_csv_line(line);
        if cols.len() < 12 {
            continue;
        }
        let seg = &cols[10];
        let itype = &cols[9];
        if seg == "NSE" && itype == "EQ" {
            let sym = cols[2].to_uppercase();
            if let Ok(tok) = cols[0].parse::<u32>() {
                eq_map.insert(
                    sym,
                    EqMeta {
                        kite_token: tok,
                        company_name: cols[3].clone(),
                    },
                );
            }
        }
    }

    struct RawOpt {
        expiry: String,
        strike: f64,
        opt_type: OptionType,
        tradingsymbol: String,
        token: u32,
        tick_size: f64,
        lot_size: u32,
    }

    let mut per_sym: HashMap<String, Vec<RawOpt>> = HashMap::new();
    let mut fut_lots: HashMap<String, u32> = HashMap::new();
    let mut all_expiries: BTreeSet<String> = BTreeSet::new();

    for line in nfo_csv.lines().skip(1) {
        if line.trim().is_empty() {
            continue;
        }
        let cols = split_csv_line(line);
        if cols.len() < 12 {
            continue;
        }
        let underlying = cols[3].to_uppercase();
        if underlying.is_empty() {
            continue;
        }
        let expiry = cols[5].clone();
        if expiry.len() != 10 {
            continue;
        }
        let itype = cols[9].as_str();
        let lot_size = cols[8].parse::<u32>().unwrap_or(0);
        if itype == "FUT" && lot_size > 0 {
            fut_lots.entry(underlying.clone()).or_insert(lot_size);
            all_expiries.insert(expiry);
            continue;
        }
        if itype != "CE" && itype != "PE" {
            continue;
        }
        let Ok(token) = cols[0].parse::<u32>() else {
            continue;
        };
        let Ok(strike) = cols[6].parse::<f64>() else {
            continue;
        };
        if strike <= 0.0 || lot_size == 0 {
            continue;
        }
        let opt_type = if itype == "CE" {
            OptionType::CE
        } else {
            OptionType::PE
        };
        let tick_size = cols[7].parse::<f64>().unwrap_or(0.05).max(0.01);
        per_sym.entry(underlying).or_default().push(RawOpt {
            expiry,
            strike,
            opt_type,
            tradingsymbol: cols[2].clone(),
            token,
            tick_size,
            lot_size,
        });
    }

    let ist_now = Utc::now().with_timezone(&Kolkata);
    let today_str = ist_now.format("%Y-%m-%d").to_string();
    let global_expiries: Vec<String> = all_expiries
        .into_iter()
        .filter(|e| e.as_str() >= today_str.as_str())
        .take(4)
        .collect();

    let mut stocks = HashMap::new();
    for (sym, mut rows) in per_sym {
        // Skip weekly index options unless stock has EQ mapping or is major F&O stock
        let eq = eq_map.get(&sym);
        if eq.is_none() && !fut_lots.contains_key(&sym) {
            continue;
        }
        let mut sym_expiries: BTreeSet<String> = BTreeSet::new();
        for r in &rows {
            if r.expiry.as_str() >= today_str.as_str() {
                sym_expiries.insert(r.expiry.clone());
            }
        }
        let kept_expiries: Vec<String> = sym_expiries.into_iter().take(2).collect();
        if kept_expiries.is_empty() {
            continue;
        }
        let kept_set: BTreeSet<&str> = kept_expiries.iter().map(String::as_str).collect();
        rows.retain(|r| kept_set.contains(r.expiry.as_str()));
        if rows.is_empty() {
            continue;
        }

        let front_exp = &kept_expiries[0];
        let front_strikes: Vec<f64> = rows
            .iter()
            .filter(|r| &r.expiry == front_exp && r.opt_type == OptionType::CE)
            .map(|r| r.strike)
            .collect();
        let strike_step = infer_strike_step(&front_strikes);
        let lot_size = *fut_lots.get(&sym).unwrap_or(&rows[0].lot_size);

        let options: Vec<OptionContract> = rows
            .into_iter()
            .map(|r| OptionContract {
                expiry: r.expiry,
                strike: r.strike,
                option_type: r.opt_type,
                tradingsymbol: r.tradingsymbol,
                instrument_token: r.token,
                tick_size: r.tick_size,
            })
            .collect();

        stocks.insert(
            sym.clone(),
            FnoStockInfo {
                symbol: sym.clone(),
                company_name: eq.map(|e| e.company_name.clone()).unwrap_or_else(|| sym.clone()),
                lot_size,
                strike_step,
                kite_eq_token: eq.map(|e| e.kite_token).unwrap_or(0),
                expiries: kept_expiries,
                options,
            },
        );
    }

    InstrumentMaster {
        updated_at: ist_now.format("%Y-%m-%d %H:%M IST").to_string(),
        global_expiries,
        stocks,
    }
}

impl InstrumentMaster {
    pub fn load_cached() -> Option<Self> {
        let path = path_in_data("nfo_master.json");
        let meta = fs::metadata(&path).ok()?;
        let age = meta.modified().ok()?.elapsed().unwrap_or(Duration::MAX);
        if age > Duration::from_secs(CACHE_TTL_SECS) {
            return None;
        }
        let raw = fs::read_to_string(&path).ok()?;
        let master: InstrumentMaster = serde_json::from_str(&raw).ok()?;
        if master.stocks.is_empty() {
            return None;
        }
        Some(master)
    }

    pub fn load_stale_fallback() -> Option<Self> {
        let path = path_in_data("nfo_master.json");
        let raw = fs::read_to_string(&path).ok()?;
        let master: InstrumentMaster = serde_json::from_str(&raw).ok()?;
        if master.stocks.is_empty() {
            None
        } else {
            Some(master)
        }
    }

    pub async fn sync_from_kite(http: &reqwest::Client) -> Result<Self, String> {
        let (nse_res, nfo_res) = tokio::join!(
            http.get(KITE_NSE_URL).timeout(Duration::from_secs(20)).send(),
            http.get(KITE_NFO_URL).timeout(Duration::from_secs(30)).send()
        );
        let nse_csv = nse_res
            .map_err(|e| format!("Could not download NSE stock list: {e}"))?
            .error_for_status()
            .map_err(|e| format!("NSE list returned an error: {e}"))?
            .text()
            .await
            .map_err(|e| format!("Could not read NSE list text: {e}"))?;
        let nfo_csv = nfo_res
            .map_err(|e| format!("Could not download NFO contract list: {e}"))?
            .error_for_status()
            .map_err(|e| format!("NFO contract list returned an error: {e}"))?
            .text()
            .await
            .map_err(|e| format!("Could not read NFO list text: {e}"))?;

        let master = tokio::task::spawn_blocking(move || parse_instruments_csv(&nse_csv, &nfo_csv))
            .await
            .map_err(|e| format!("Failed parsing NSE contract list: {e}"))?;

        if master.stocks.is_empty() {
            return Err("Downloaded contract list was empty.".into());
        }
        if let Ok(json) = serde_json::to_string(&master) {
            let _ = atomic_write_string(&path_in_data("nfo_master.json"), &json);
        }
        Ok(master)
    }

    pub fn apply_to_config(&self, cfg: &mut AppConfig) -> usize {
        if self.stocks.is_empty() {
            return 0;
        }
        if let Some(first_exp) = self.global_expiries.first() {
            cfg.strategy.current_expiry = first_exp.clone();
        }
        if let Some(second_exp) = self.global_expiries.get(1) {
            cfg.strategy.next_expiry = second_exp.clone();
        }

        let mut updated = 0usize;
        for item in &mut cfg.watchlist {
            let key = item.symbol.trim().to_uppercase();
            if let Some(info) = self.stocks.get(&key) {
                item.lot_size = info.lot_size;
                if info.strike_step > 0.0 {
                    item.strike_step = info.strike_step;
                }
                if info.kite_eq_token > 0 {
                    item.kite_token = info.kite_eq_token;
                }
                updated += 1;
            }
        }
        updated
    }

    /// Populate all NSE F&O equity stocks (with valid `kite_eq_token`) into `cfg.watchlist`.
    pub fn populate_all_fno_stocks(&self, cfg: &mut AppConfig) -> usize {
        if self.stocks.is_empty() {
            return 0;
        }
        self.apply_to_config(cfg);
        let mut existing: std::collections::HashSet<String> = cfg
            .watchlist
            .iter()
            .map(|w| w.symbol.trim().to_uppercase())
            .collect();
        let mut syms: Vec<&FnoStockInfo> = self
            .stocks
            .values()
            .filter(|s| s.kite_eq_token > 0)
            .collect();
        syms.sort_by(|a, b| a.symbol.cmp(&b.symbol));

        let mut added = 0usize;
        for info in syms {
            let sym = info.symbol.trim().to_uppercase();
            if existing.insert(sym.clone()) {
                cfg.watchlist.push(WatchlistItem {
                    symbol: sym,
                    lot_size: info.lot_size.max(1),
                    strike_step: if info.strike_step > 0.0 {
                        info.strike_step
                    } else {
                        10.0
                    },
                    kite_token: info.kite_eq_token,
                    base_price: 0.0,
                    enabled: true,
                    notes: info.company_name.clone(),
                });
                added += 1;
            }
        }
        added
    }

    pub fn strikes_for(&self, symbol: &str, expiry: &str, option_type: OptionType) -> Vec<OptionContract> {
        let Some(info) = self.stocks.get(&symbol.trim().to_uppercase()) else {
            return Vec::new();
        };
        let target_exp = if info.expiries.iter().any(|e| e == expiry) {
            expiry.to_string()
        } else {
            info.expiries.first().cloned().unwrap_or_default()
        };
        let mut out: Vec<OptionContract> = info
            .options
            .iter()
            .filter(|o| o.expiry == target_exp && o.option_type == option_type)
            .cloned()
            .collect();
        out.sort_by(|a, b| a.strike.total_cmp(&b.strike));
        out
    }

    pub fn find_option(
        &self,
        symbol: &str,
        expiry: &str,
        strike: f64,
        option_type: OptionType,
    ) -> Option<OptionContract> {
        self.strikes_for(symbol, expiry, option_type)
            .into_iter()
            .find(|o| (o.strike - strike).abs() < 0.05)
    }

    pub fn find_by_tradingsymbol(&self, symbol: &str, tradingsymbol: &str) -> Option<OptionContract> {
        let info = self.stocks.get(&symbol.trim().to_uppercase())?;
        info.options
            .iter()
            .find(|o| o.tradingsymbol.eq_ignore_ascii_case(tradingsymbol))
            .cloned()
    }

    /// Exact lookup of an NFO option contract by Kite `instrument_token` or exact `tradingsymbol`.
    pub fn find_stock_and_option(
        &self,
        instrument_token: u32,
        tradingsymbol: &str,
    ) -> Option<(&FnoStockInfo, &OptionContract)> {
        if instrument_token > 0 {
            for info in self.stocks.values() {
                if let Some(opt) = info.options.iter().find(|o| o.instrument_token == instrument_token) {
                    return Some((info, opt));
                }
            }
        }
        for info in self.stocks.values() {
            if let Some(opt) = info
                .options
                .iter()
                .find(|o| o.tradingsymbol.eq_ignore_ascii_case(tradingsymbol))
            {
                return Some((info, opt));
            }
        }
        None
    }

    pub fn search(&self, query: &str, limit: usize) -> Vec<StockSearchHit> {
        let q = query.trim().to_uppercase();
        let mut hits: Vec<StockSearchHit> = self
            .stocks
            .values()
            .filter(|s| {
                if q.is_empty() {
                    true
                } else {
                    s.symbol.contains(&q) || s.company_name.to_uppercase().contains(&q)
                }
            })
            .map(|s| StockSearchHit {
                symbol: s.symbol.clone(),
                company_name: s.company_name.clone(),
                lot_size: s.lot_size,
                strike_step: s.strike_step,
                kite_eq_token: s.kite_eq_token,
                next_expiry: s.expiries.first().cloned().unwrap_or_default(),
            })
            .collect();
        hits.sort_by(|a, b| {
            let a_pref = !q.is_empty() && a.symbol.starts_with(&q);
            let b_pref = !q.is_empty() && b.symbol.starts_with(&q);
            b_pref.cmp(&a_pref).then_with(|| a.symbol.cmp(&b.symbol))
        });
        hits.truncate(limit);
        hits
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_real_kite_csv_for_lot_size_expiry_and_strikes() {
        let nse = "\
instrument_token,exchange_token,tradingsymbol,name,last_price,expiry,strike,tick_size,lot_size,instrument_type,segment,exchange
81153,317,BAJFINANCE,\"BAJAJ FINANCE\",0,,0,0.1,1,EQ,NSE,NSE
";
        let nfo = "\
instrument_token,exchange_token,tradingsymbol,name,last_price,expiry,strike,tick_size,lot_size,instrument_type,segment,exchange
15082498,58916,BAJFINANCE29DECFUT,\"BAJFINANCE\",0,2029-12-27,0,0.1,750,FUT,NFO-FUT,NFO
21987842,85890,BAJFINANCE29DEC1080CE,\"BAJFINANCE\",0,2029-12-27,1080,0.05,750,CE,NFO-OPT,NFO
21988098,85891,BAJFINANCE29DEC1080PE,\"BAJFINANCE\",0,2029-12-27,1080,0.05,750,PE,NFO-OPT,NFO
19161602,74850,BAJFINANCE29DEC1090CE,\"BAJFINANCE\",0,2029-12-27,1090,0.05,750,CE,NFO-OPT,NFO
19158018,74836,BAJFINANCE29DEC1070CE,\"BAJFINANCE\",0,2029-12-27,1070,0.05,750,CE,NFO-OPT,NFO
";
        let m = parse_instruments_csv(nse, nfo);
        let bf = m.stocks.get("BAJFINANCE").expect("BAJFINANCE parsed");
        assert_eq!(bf.lot_size, 750);
        assert_eq!(bf.strike_step, 10.0);
        assert_eq!(bf.kite_eq_token, 81153);
        assert_eq!(bf.expiries, vec!["2029-12-27".to_string()]);
        let ce = m.strikes_for("BAJFINANCE", "2029-12-27", OptionType::CE);
        assert_eq!(ce.len(), 3);
        assert_eq!(ce[1].tradingsymbol, "BAJFINANCE29DEC1080CE");

        let mut cfg = AppConfig::default();
        cfg.watchlist.clear();
        let added = m.populate_all_fno_stocks(&mut cfg);
        assert_eq!(added, 1);
        assert_eq!(cfg.watchlist[0].symbol, "BAJFINANCE");
        assert_eq!(cfg.watchlist[0].kite_token, 81153);
    }
}
