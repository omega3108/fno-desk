use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::time::{interval, sleep};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::Error as WsError;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::brokers::{mod_helpers, KiteOrderReq, OrderResult};
use crate::config::{BrokerConfig, WatchlistItem};
use crate::models::{FeedProvider, FeedStatus, OptionType, OrderType, PacketSample, ProductType, Tick};
use crate::state::AppState;

#[derive(Debug, Clone)]
pub struct KiteRawTick {
    pub token: u32,
    pub ltp: f64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub prev_close: f64,
    pub volume: u64,
}

#[derive(Debug, Clone)]
pub struct KiteOptionQuote {
    pub ltp: f64,
    pub bid: Option<f64>,
    pub ask: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct KiteOrderStatus {
    pub status: String,
    pub average_price: f64,
    pub status_message: String,
}

#[derive(Debug, Clone)]
pub struct KiteShortPosition {
    pub tradingsymbol: String,
    pub product: ProductType,
    pub quantity: u32,
    pub sell_price: f64,
    pub ltp: f64,
    pub instrument_token: u32,
}

fn read_u16_be(b: &[u8], off: usize) -> u16 {
    u16::from_be_bytes([b[off], b[off + 1]])
}

fn read_u32_be(b: &[u8], off: usize) -> u32 {
    u32::from_be_bytes([b[off], b[off + 1], b[off + 2], b[off + 3]])
}

fn read_i32_be(b: &[u8], off: usize) -> i32 {
    i32::from_be_bytes([b[off], b[off + 1], b[off + 2], b[off + 3]])
}

/// Parse Zerodha KiteTicker v3 binary frame (heartbeats, 8-byte fast price, >=44-byte full quote).
pub fn parse_kite_binary_packet(bytes: &[u8]) -> Vec<KiteRawTick> {
    if bytes.len() < 2 {
        return Vec::new();
    }
    let count = read_u16_be(bytes, 0) as usize;
    let mut off = 2usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        if off + 2 > bytes.len() {
            break;
        }
        let pkt_len = read_u16_be(bytes, off) as usize;
        off += 2;
        if off + pkt_len > bytes.len() {
            break;
        }
        let pkt = &bytes[off..off + pkt_len];
        off += pkt_len;

        if pkt.len() >= 8 {
            let token = read_u32_be(pkt, 0);
            let ltp = read_i32_be(pkt, 4) as f64 / 100.0;
            let (volume, open, high, low, prev_close) = if pkt.len() >= 44 {
                (
                    read_u32_be(pkt, 16) as u64,
                    read_i32_be(pkt, 28) as f64 / 100.0,
                    read_i32_be(pkt, 32) as f64 / 100.0,
                    read_i32_be(pkt, 36) as f64 / 100.0,
                    read_i32_be(pkt, 40) as f64 / 100.0,
                )
            } else {
                (0, 0.0, 0.0, 0.0, 0.0)
            };
            out.push(KiteRawTick {
                token,
                ltp,
                open,
                high,
                low,
                prev_close,
                volume,
            });
        }
    }
    out
}

pub async fn run_kite_ws(state: Arc<AppState>, broker: BrokerConfig) {
    let mut backoff = 2u64;
    loop {
        if let Err(err) = connect_and_stream(&state, &broker).await {
            {
                let mut rt = state.runtime.write().await;
                rt.feed_status = FeedStatus::Error {
                    message: err.clone(),
                };
                rt.push_log("ERROR", format!("Kite live feed: {err}"));
            }
            state.broadcast_snapshot().await;
            sleep(Duration::from_secs(backoff)).await;
            backoff = (backoff * 2).min(30);
        } else {
            backoff = 2;
        }
    }
}

async fn connect_and_stream(state: &Arc<AppState>, broker: &BrokerConfig) -> Result<(), String> {
    if broker.kite_api_key.trim().is_empty() || broker.kite_access_token.trim().is_empty() {
        return Err("Sign in to Kite first to start the live Kite price feed.".into());
    }
    {
        let mut rt = state.runtime.write().await;
        rt.feed_status = FeedStatus::Connecting;
        rt.push_log("INFO", "Connecting to Zerodha Kite live price feed...");
    }
    state.broadcast_snapshot().await;

    let url = format!(
        "wss://ws.kite.trade/?api_key={}&access_token={}",
        urlencoding::encode(broker.kite_api_key.trim()),
        urlencoding::encode(broker.kite_access_token.trim())
    );
    let mut req = url
        .into_client_request()
        .map_err(|e| format!("Invalid Kite WebSocket URL: {e}"))?;
    req.headers_mut().insert(
        "User-Agent",
        HeaderValue::from_static("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"),
    );
    req.headers_mut()
        .insert("X-Kite-Version", HeaderValue::from_static("3"));
    let (mut ws, _) = connect_async(req).await.map_err(|e| match e {
        WsError::Http(resp) => {
            let status = resp.status();
            let detail = resp
                .body()
                .as_ref()
                .and_then(|b| serde_json::from_slice::<Value>(b).ok())
                .and_then(|v| v.get("message").and_then(|m| m.as_str()).map(str::to_string))
                .unwrap_or_default();
            if detail.is_empty() {
                format!("Kite live feed handshake failed: HTTP {status}")
            } else {
                format!("Kite live feed handshake failed ({status}): {detail}")
            }
        }
        other => format!("Kite live feed handshake failed: {other}"),
    })?;

    let (token_map, option_tokens): (HashMap<u32, String>, HashMap<u32, String>) = {
        let rt = state.runtime.read().await;
        let eq = rt
            .config
            .watchlist
            .iter()
            .filter(|w| w.enabled && w.kite_token > 0)
            .map(|w| (w.kite_token, w.symbol.clone()))
            .collect();
        let opt = rt
            .open_positions
            .iter()
            .filter(|p| p.option_token > 0)
            .map(|p| (p.option_token, p.contract_symbol.clone()))
            .collect();
        (eq, opt)
    };
    let mut tokens: Vec<u32> = token_map.keys().copied().collect();
    for t in option_tokens.keys() {
        if !tokens.contains(t) {
            tokens.push(*t);
        }
    }

    ws.send(WsMessage::Text(
        json!({"a": "subscribe", "v": tokens}).to_string().into(),
    ))
    .await
    .map_err(|e| format!("Kite subscribe failed: {e}"))?;
    ws.send(WsMessage::Text(
        json!({"a": "mode", "v": ["full", tokens]}).to_string().into(),
    ))
    .await
    .map_err(|e| format!("Kite mode setup failed: {e}"))?;

    {
        let mut rt = state.runtime.write().await;
        rt.feed_status = FeedStatus::Connected {
            detail: format!("Kite Live ({} stocks)", token_map.len()),
        };
        rt.push_log("INFO", format!("Kite live price feed connected ({} instruments).", tokens.len()));
    }
    state.broadcast_snapshot().await;

    let mut wd = interval(Duration::from_secs(30));
    wd.tick().await;
    let mut last_msg = tokio::time::Instant::now();

    loop {
        tokio::select! {
            _ = wd.tick() => {
                if last_msg.elapsed() > Duration::from_secs(90) {
                    return Err("No live data received from Kite for 90 seconds — reconnecting".into());
                }
            }
            frame = ws.next() => {
                let Some(frame) = frame else {
                    return Err("Kite live feed closed by server".into());
                };
                let frame = frame.map_err(|e| format!("Kite read error: {e}"))?;
                last_msg = tokio::time::Instant::now();
                match frame {
                    WsMessage::Binary(bytes) => {
                        if bytes.len() <= 1 {
                            continue;
                        }
                        let raw_ticks = parse_kite_binary_packet(&bytes);
                        let now_ms = Utc::now().timestamp_millis();
                        let mut ticks = Vec::new();
                        let mut opt_updates = Vec::new();
                        for rk in &raw_ticks {
                            if let Some(sym) = token_map.get(&rk.token) {
                                if rk.ltp > 0.0 {
                                    ticks.push(Tick {
                                        symbol: sym.clone(),
                                        instrument_token: rk.token as u64,
                                        ltp: rk.ltp,
                                        open: rk.open,
                                        high: rk.high,
                                        low: rk.low,
                                        prev_close: rk.prev_close, // Never inject stale hardcoded price
                                        volume: rk.volume,
                                        timestamp_ms: now_ms,
                                        source: "kite_ws".into(),
                                    });
                                }
                            } else if let Some(csym) = option_tokens.get(&rk.token) {
                                if rk.ltp > 0.0 {
                                    opt_updates.push((csym.clone(), rk.ltp));
                                }
                            }
                        }
                        {
                            let mut rt = state.runtime.write().await;
                            rt.push_packet_sample(PacketSample {
                                timestamp: crate::strategy::EngineRuntime::now_ist().2,
                                provider: FeedProvider::KiteWs,
                                format: "KiteBinary".into(),
                                byte_len: bytes.len(),
                                raw_preview: hex::encode(&bytes[..bytes.len().min(32)]),
                                parsed_summary: format!("{} Kite packet(s), {} stock update(s)", raw_ticks.len(), ticks.len()),
                            });
                            for (csym, px) in opt_updates {
                                rt.update_live_option_price(&csym, px, "Live Kite");
                            }
                        }
                        if !ticks.is_empty() {
                            mod_helpers::ingest_ticks(state, ticks).await;
                        }
                        state.broadcast_snapshot().await;
                    }
                    WsMessage::Ping(p) => {
                        let _ = ws.send(WsMessage::Pong(p)).await;
                    }
                    WsMessage::Close(c) => return Err(format!("Kite live feed closed: {c:?}")),
                    _ => {}
                }
            }
        }
    }
}

pub async fn exchange_request_token(
    client: &reqwest::Client,
    api_key: &str,
    api_secret: &str,
    request_token: &str,
) -> Result<(String, String, String), String> {
    let mut hasher = Sha256::new();
    hasher.update(format!("{}{}{}", api_key.trim(), request_token.trim(), api_secret.trim()));
    let checksum = hex::encode(hasher.finalize());

    let resp = client
        .post("https://api.kite.trade/session/token")
        .header("X-Kite-Version", "3")
        .form(&[
            ("api_key", api_key.trim()),
            ("request_token", request_token.trim()),
            ("checksum", checksum.as_str()),
        ])
        .send()
        .await
        .map_err(|e| format!("Could not reach Kite login server: {e}"))?;

    let val: Value = resp
        .json()
        .await
        .map_err(|e| format!("Unexpected response from Kite login: {e}"))?;

    if let Some(tok) = val.pointer("/data/access_token").and_then(|v| v.as_str()) {
        let user_id = val
            .pointer("/data/user_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let user_name = val
            .pointer("/data/user_name")
            .and_then(|v| v.as_str())
            .unwrap_or("Kite User")
            .to_string();
        Ok((tok.to_string(), user_id, user_name))
    } else {
        let msg = val
            .get("message")
            .and_then(|v| v.as_str())
            .unwrap_or("Kite sign-in expired or keys did not match.");
        Err(msg.to_string())
    }
}

pub async fn verify_kite_profile(
    client: &reqwest::Client,
    api_key: &str,
    access_token: &str,
) -> Result<(String, String), String> {
    if api_key.trim().is_empty() || access_token.trim().is_empty() {
        return Err("Missing Kite API key or session token.".into());
    }
    let auth = format!("token {}:{}", api_key.trim(), access_token.trim());
    let resp = client
        .get("https://api.kite.trade/user/profile")
        .header("X-Kite-Version", "3")
        .header("Authorization", auth)
        .send()
        .await
        .map_err(|e| format!("Could not verify Kite session: {e}"))?;
    let val: Value = resp
        .json()
        .await
        .map_err(|e| format!("Unexpected Kite profile response: {e}"))?;
    if let Some(uid) = val.pointer("/data/user_id").and_then(|v| v.as_str()) {
        let uname = val
            .pointer("/data/user_name")
            .and_then(|v| v.as_str())
            .unwrap_or(uid)
            .to_string();
        Ok((uid.to_string(), uname))
    } else {
        Err(val
            .get("message")
            .and_then(|v| v.as_str())
            .unwrap_or("Today's Kite session has expired — please sign in again.")
            .to_string())
    }
}

pub async fn fetch_kite_margins(
    client: &reqwest::Client,
    api_key: &str,
    access_token: &str,
) -> Result<f64, String> {
    if api_key.trim().is_empty() || access_token.trim().is_empty() {
        return Err("Sign in to Kite first before fetching cash balance.".into());
    }
    let auth = format!("token {}:{}", api_key.trim(), access_token.trim());
    let resp = client
        .get("https://api.kite.trade/user/margins")
        .header("X-Kite-Version", "3")
        .header("Authorization", auth)
        .send()
        .await
        .map_err(|e| format!("Could not reach Kite cash balance service: {e}"))?;

    let val: Value = resp
        .json()
        .await
        .map_err(|e| format!("Unexpected Kite cash response: {e}"))?;
    if let Some(net) = val
        .pointer("/data/equity/net")
        .or_else(|| val.pointer("/data/equity/available/live_balance"))
        .and_then(|v| v.as_f64())
    {
        Ok((net * 100.0).round() / 100.0)
    } else {
        Err(val
            .get("message")
            .and_then(|v| v.as_str())
            .unwrap_or("Could not read available cash from Kite.")
            .to_string())
    }
}

pub async fn fetch_kite_multi_quotes(
    client: &reqwest::Client,
    api_key: &str,
    access_token: &str,
    nfo_symbols: &[String],
) -> Result<HashMap<String, KiteOptionQuote>, String> {
    if api_key.trim().is_empty() || access_token.trim().is_empty() || nfo_symbols.is_empty() {
        return Ok(HashMap::new());
    }
    let auth = format!("token {}:{}", api_key.trim(), access_token.trim());
    let mut out = HashMap::new();
    for chunk in nfo_symbols.chunks(100) {
        let mut url = String::from("https://api.kite.trade/quote?");
        for (idx, sym) in chunk.iter().enumerate() {
            if idx > 0 {
                url.push('&');
            }
            url.push_str("i=");
            url.push_str(&urlencoding::encode(&format!("NFO:{sym}")));
        }

        let resp = client
            .get(&url)
            .header("X-Kite-Version", "3")
            .header("Authorization", &auth)
            .timeout(Duration::from_secs(8))
            .send()
            .await
            .map_err(|e| format!("Could not fetch live Kite option quotes: {e}"))?;
        let val: Value = resp
            .json()
            .await
            .map_err(|e| format!("Unexpected Kite quote response: {e}"))?;
        if val.get("status").and_then(|v| v.as_str()) == Some("error") {
            let msg = val
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("Kite option quote API returned an error");
            return Err(msg.to_string());
        }

        let Some(data) = val.get("data").and_then(|d| d.as_object()) else {
            continue;
        };
        for (key, item) in data {
            let sym = key.strip_prefix("NFO:").unwrap_or(key).to_string();
            let ltp = item.get("last_price").and_then(|v| v.as_f64()).unwrap_or(0.0);
            let bid = item
                .pointer("/depth/buy/0/price")
                .and_then(|v| v.as_f64())
                .filter(|&p| p > 0.0);
            let ask = item
                .pointer("/depth/sell/0/price")
                .and_then(|v| v.as_f64())
                .filter(|&p| p > 0.0);
            if ltp > 0.0 || bid.is_some() || ask.is_some() {
                let eff_ltp = if ltp > 0.0 {
                    ltp
                } else {
                    bid.or(ask).unwrap_or(0.0)
                };
                out.insert(
                    sym,
                    KiteOptionQuote {
                        ltp: eff_ltp,
                        bid,
                        ask,
                    },
                );
            }
        }
    }
    Ok(out)
}

#[allow(dead_code)]
pub async fn fetch_kite_option_quote(
    client: &reqwest::Client,
    api_key: &str,
    access_token: &str,
    nfo_symbol: &str,
) -> Result<KiteOptionQuote, String> {
    let map = fetch_kite_multi_quotes(client, api_key, access_token, &[nfo_symbol.to_string()]).await?;
    map.get(nfo_symbol)
        .cloned()
        .ok_or_else(|| format!("Live price not returned for {nfo_symbol}"))
}

pub fn parse_kite_equity_quotes_json(val: &Value, chunk: &[WatchlistItem], now_ms: i64) -> Vec<Tick> {
    let Some(data) = val.get("data").and_then(|d| d.as_object()) else {
        return Vec::new();
    };
    let mut ticks = Vec::with_capacity(chunk.len());
    for item in chunk {
        let key = format!("NSE:{}", item.symbol);
        let Some(row) = data.get(&key) else {
            continue;
        };
        let ltp = row.get("last_price").and_then(|v| v.as_f64()).unwrap_or(0.0);
        if ltp <= 0.0 {
            continue;
        }
        let open = row
            .pointer("/ohlc/open")
            .and_then(|v| v.as_f64())
            .filter(|&p| p > 0.0)
            .unwrap_or(ltp);
        let high = row
            .pointer("/ohlc/high")
            .and_then(|v| v.as_f64())
            .filter(|&p| p > 0.0)
            .unwrap_or(ltp.max(open));
        let low = row
            .pointer("/ohlc/low")
            .and_then(|v| v.as_f64())
            .filter(|&p| p > 0.0)
            .unwrap_or(ltp.min(open));
        let prev_close = row
            .pointer("/ohlc/close")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);
        let volume = row.get("volume").and_then(|v| v.as_u64()).unwrap_or(0);
        ticks.push(Tick {
            symbol: item.symbol.clone(),
            instrument_token: item.kite_token as u64,
            ltp: (ltp * 100.0).round() / 100.0,
            open: (open * 100.0).round() / 100.0,
            high: (high * 100.0).round() / 100.0,
            low: (low * 100.0).round() / 100.0,
            prev_close: (prev_close * 100.0).round() / 100.0,
            volume,
            timestamp_ms: now_ms,
            source: "kite_quote".into(),
        });
    }
    ticks
}

/// Batch-fetch NSE equity quotes (prev_close, open, ltp) across all enabled F&O stocks via Kite `/quote`.
pub async fn fetch_kite_equity_quotes(
    client: &reqwest::Client,
    api_key: &str,
    access_token: &str,
    watchlist: &[WatchlistItem],
) -> Result<Vec<Tick>, String> {
    if api_key.trim().is_empty() || access_token.trim().is_empty() {
        return Err("Sign in to Kite first to load live equity quotes.".into());
    }
    let enabled: Vec<WatchlistItem> = watchlist.iter().filter(|w| w.enabled).cloned().collect();
    if enabled.is_empty() {
        return Ok(Vec::new());
    }
    let auth = format!("token {}:{}", api_key.trim(), access_token.trim());
    let now_ms = Utc::now().timestamp_millis();
    let mut all_ticks = Vec::with_capacity(enabled.len());

    for chunk in enabled.chunks(200) {
        let mut url = String::from("https://api.kite.trade/quote?");
        for (idx, item) in chunk.iter().enumerate() {
            if idx > 0 {
                url.push('&');
            }
            url.push_str("i=");
            url.push_str(&urlencoding::encode(&format!("NSE:{}", item.symbol)));
        }
        let resp = client
            .get(&url)
            .header("X-Kite-Version", "3")
            .header("Authorization", &auth)
            .timeout(Duration::from_secs(10))
            .send()
            .await
            .map_err(|e| format!("Could not reach Kite quote API: {e}"))?;
        let val: Value = resp
            .json()
            .await
            .map_err(|e| format!("Unexpected Kite quote response: {e}"))?;
        if val.get("status").and_then(|v| v.as_str()) == Some("error") {
            let msg = val
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("Kite quote API returned an error");
            return Err(msg.to_string());
        }
        all_ticks.extend(parse_kite_equity_quotes_json(&val, chunk, now_ms));
    }
    Ok(all_ticks)
}

pub async fn fetch_kite_order_margin(
    client: &reqwest::Client,
    api_key: &str,
    access_token: &str,
    contract_symbol: &str,
    quantity: u32,
    price: f64,
    product: ProductType,
) -> Result<f64, String> {
    if api_key.trim().is_empty() || access_token.trim().is_empty() {
        return Err("Sign in to Kite for exact margin.".into());
    }
    let auth = format!("token {}:{}", api_key.trim(), access_token.trim());
    let prod = match product {
        ProductType::Mis => "MIS",
        ProductType::Nrml => "NRML",
    };
    let payload = json!([{
        "exchange": "NFO",
        "tradingsymbol": contract_symbol,
        "transaction_type": "SELL",
        "variety": "regular",
        "product": prod,
        "order_type": "LIMIT",
        "quantity": quantity,
        "price": price,
        "trigger_price": 0
    }]);

    let resp = client
        .post("https://api.kite.trade/margins/orders")
        .header("X-Kite-Version", "3")
        .header("Authorization", auth)
        .json(&payload)
        .timeout(Duration::from_secs(6))
        .send()
        .await
        .map_err(|e| format!("Could not check live Kite margin: {e}"))?;
    let val: Value = resp
        .json()
        .await
        .map_err(|e| format!("Unexpected Kite margin response: {e}"))?;
    if let Some(total) = val.pointer("/data/0/total").and_then(|v| v.as_f64()) {
        Ok((total * 100.0).round() / 100.0)
    } else {
        Err("Could not read exact Kite margin".into())
    }
}

pub async fn fetch_kite_order_status(
    client: &reqwest::Client,
    api_key: &str,
    access_token: &str,
    order_id: &str,
) -> Result<KiteOrderStatus, String> {
    let auth = format!("token {}:{}", api_key.trim(), access_token.trim());
    let url = format!("https://api.kite.trade/orders/{}", urlencoding::encode(order_id));
    let resp = client
        .get(&url)
        .header("X-Kite-Version", "3")
        .header("Authorization", auth)
        .timeout(Duration::from_secs(6))
        .send()
        .await
        .map_err(|e| format!("Could not check order status: {e}"))?;
    let val: Value = resp
        .json()
        .await
        .map_err(|e| format!("Unexpected Kite order status response: {e}"))?;
    let Some(last) = val
        .get("data")
        .and_then(|d| d.as_array())
        .and_then(|arr| arr.last())
    else {
        return Err("Order history empty on Kite".into());
    };
    Ok(KiteOrderStatus {
        status: last
            .get("status")
            .and_then(|v| v.as_str())
            .unwrap_or("UNKNOWN")
            .to_string(),
        average_price: last.get("average_price").and_then(|v| v.as_f64()).unwrap_or(0.0),
        status_message: last
            .get("status_message")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
    })
}

pub async fn fetch_kite_open_positions(
    client: &reqwest::Client,
    api_key: &str,
    access_token: &str,
) -> Result<Vec<KiteShortPosition>, String> {
    if api_key.trim().is_empty() || access_token.trim().is_empty() {
        return Err("Sign in to Kite first before syncing open positions.".into());
    }
    let auth = format!("token {}:{}", api_key.trim(), access_token.trim());
    let resp = client
        .get("https://api.kite.trade/portfolio/positions")
        .header("X-Kite-Version", "3")
        .header("Authorization", auth)
        .timeout(Duration::from_secs(8))
        .send()
        .await
        .map_err(|e| format!("Could not fetch open positions from Kite: {e}"))?;
    let val: Value = resp
        .json()
        .await
        .map_err(|e| format!("Unexpected Kite positions response: {e}"))?;
    let Some(net) = val.pointer("/data/net").and_then(|v| v.as_array()) else {
        return Err(val
            .get("message")
            .and_then(|v| v.as_str())
            .unwrap_or("Could not read positions from Kite.")
            .to_string());
    };

    let mut out = Vec::new();
    for p in net {
        let exch = p.get("exchange").and_then(|v| v.as_str()).unwrap_or("");
        let tsym = p.get("tradingsymbol").and_then(|v| v.as_str()).unwrap_or("");
        let qty = p.get("quantity").and_then(|v| v.as_i64()).unwrap_or(0);
        // Only track open SOLD option contracts (net negative quantity on NFO ending CE/PE)
        if exch == "NFO" && qty < 0 && (tsym.ends_with("CE") || tsym.ends_with("PE")) {
            let prod_str = p.get("product").and_then(|v| v.as_str()).unwrap_or("MIS");
            let product = if prod_str.eq_ignore_ascii_case("NRML") {
                ProductType::Nrml
            } else {
                ProductType::Mis
            };
            let sell_price = p
                .get("sell_price")
                .or_else(|| p.get("average_price"))
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0);
            let ltp = p.get("last_price").and_then(|v| v.as_f64()).unwrap_or(sell_price);
            let tok = p.get("instrument_token").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
            out.push(KiteShortPosition {
                tradingsymbol: tsym.to_string(),
                product,
                quantity: (-qty) as u32,
                sell_price,
                ltp,
                instrument_token: tok,
            });
        }
    }
    Ok(out)
}

pub fn parse_option_type_from_symbol(tsym: &str) -> Option<OptionType> {
    if tsym.ends_with("CE") {
        Some(OptionType::CE)
    } else if tsym.ends_with("PE") {
        Some(OptionType::PE)
    } else {
        None
    }
}

pub async fn place_kite_order(
    client: &reqwest::Client,
    broker: &BrokerConfig,
    order_type: OrderType,
    product: ProductType,
    slippage_pct: f64,
    ord: &KiteOrderReq,
) -> Result<OrderResult, String> {
    if broker.kite_api_key.trim().is_empty() || broker.kite_access_token.trim().is_empty() {
        return Err("Sign in to Kite first before placing a real order.".into());
    }
    // Strict Sell-Only Rule: SELL opens a short position; BUY is only allowed to close an open short.
    let tx_type = if ord.is_sell_open { "SELL" } else { "BUY" };
    let otype = match order_type {
        OrderType::Limit => "LIMIT",
        OrderType::Market => "MARKET",
    };
    let prod = match product {
        ProductType::Mis => "MIS",
        ProductType::Nrml => "NRML",
    };
    let limit_px = if ord.is_sell_open {
        // When user specifies an explicit limit price, use it cleanly; apply slippage only if market-protecting
        if slippage_pct > 0.0 && ord.price > 0.0 {
            ord.price
        } else {
            ord.price.max(0.05)
        }
    } else {
        ord.price * (1.0 + slippage_pct.max(0.0) / 100.0)
    };
    let limit_str = format!("{:.2}", ((limit_px.max(0.05)) * 20.0).round() / 20.0);
    let qty_str = ord.quantity.to_string();

    let mut form = vec![
        ("tradingsymbol", ord.contract_symbol.as_str()),
        ("exchange", "NFO"),
        ("transaction_type", tx_type),
        ("order_type", otype),
        ("quantity", qty_str.as_str()),
        ("product", prod),
        ("validity", "DAY"),
    ];
    if order_type == OrderType::Limit {
        form.push(("price", limit_str.as_str()));
    }

    let auth = format!("token {}:{}", broker.kite_api_key.trim(), broker.kite_access_token.trim());
    let resp = client
        .post("https://api.kite.trade/orders/regular")
        .header("X-Kite-Version", "3")
        .header("Authorization", auth)
        .form(&form)
        .send()
        .await
        .map_err(|e| format!("Could not reach Kite to place order: {e}"))?;

    let val: Value = resp
        .json()
        .await
        .map_err(|e| format!("Unexpected response after sending Kite order: {e}"))?;
    if let Some(oid) = val.pointer("/data/order_id").and_then(|v| v.as_str()) {
        Ok(OrderResult {
            order_id: oid.to_string(),
            status: "SUBMITTED".into(),
            message: format!("{tx_type} {} qty {}", ord.contract_symbol, ord.quantity),
        })
    } else {
        Err(val
            .get("message")
            .and_then(|v| v.as_str())
            .unwrap_or("Kite rejected this order.")
            .to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_kite_ltp_and_quote_binary_packets() {
        assert!(parse_kite_binary_packet(&[0x00]).is_empty());

        let mut buf = Vec::new();
        buf.extend_from_slice(&1u16.to_be_bytes());
        buf.extend_from_slice(&8u16.to_be_bytes());
        buf.extend_from_slice(&738561u32.to_be_bytes());
        buf.extend_from_slice(&128050i32.to_be_bytes());

        let ticks = parse_kite_binary_packet(&buf);
        assert_eq!(ticks.len(), 1);
        assert_eq!(ticks[0].token, 738561);
        assert_eq!(ticks[0].ltp, 1280.5);
        assert_eq!(ticks[0].open, 0.0);

        let mut qpkt = [0u8; 44];
        qpkt[0..4].copy_from_slice(&408065u32.to_be_bytes());
        qpkt[4..8].copy_from_slice(&181000i32.to_be_bytes());
        qpkt[16..20].copy_from_slice(&95000u32.to_be_bytes());
        qpkt[28..32].copy_from_slice(&180500i32.to_be_bytes());
        qpkt[32..36].copy_from_slice(&182000i32.to_be_bytes());
        qpkt[36..40].copy_from_slice(&179800i32.to_be_bytes());
        qpkt[40..44].copy_from_slice(&186000i32.to_be_bytes());

        let mut qbuf = Vec::new();
        qbuf.extend_from_slice(&1u16.to_be_bytes());
        qbuf.extend_from_slice(&44u16.to_be_bytes());
        qbuf.extend_from_slice(&qpkt);

        let qticks = parse_kite_binary_packet(&qbuf);
        assert_eq!(qticks.len(), 1);
        assert_eq!(qticks[0].token, 408065);
        assert_eq!(qticks[0].open, 1805.0);
        assert_eq!(qticks[0].prev_close, 1860.0);
        assert_eq!(qticks[0].volume, 95000);
    }

    #[test]
    fn parses_kite_batch_equity_quote_json_including_ampersand_symbols() {
        let payload = json!({
            "status": "success",
            "data": {
                "NSE:M&M": {
                    "last_price": 3462.0,
                    "volume": 12345,
                    "ohlc": { "open": 3462.0, "high": 3510.0, "low": 3450.0, "close": 3540.0 }
                }
            }
        });
        let items = vec![WatchlistItem {
            symbol: "M&M".into(),
            lot_size: 200,
            strike_step: 50.0,
            kite_token: 519937,
            base_price: 0.0,
            enabled: true,
            notes: "".into(),
        }];
        let ticks = parse_kite_equity_quotes_json(&payload, &items, 1000);
        assert_eq!(ticks.len(), 1);
        assert_eq!(ticks[0].symbol, "M&M");
        assert_eq!(ticks[0].prev_close, 3540.0);
        assert_eq!(ticks[0].open, 3462.0);
        assert_eq!(ticks[0].source, "kite_quote");
    }
}
