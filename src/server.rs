use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::ws::{Message, WebSocket};
use axum::extract::{Path, Query, State, WebSocketUpgrade};
use axum::http::{header, Method, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Json, Redirect, Response};
use axum::routing::{get, post};
use axum::Router;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::brokers::kite::{
    exchange_request_token, fetch_kite_equity_quotes, fetch_kite_margins, fetch_kite_multi_quotes,
    fetch_kite_open_positions, fetch_kite_order_margin, fetch_kite_order_status,
    place_kite_order, verify_kite_profile,
};
use crate::brokers::{mod_helpers, KiteOrderReq};
use crate::config::{save_config, AppConfig, BrokerConfig};
use crate::env::save_kite_session;
use crate::instruments::InstrumentMaster;
use crate::models::{ExitReason, FeedProvider, OptionType, OrderType, Position, ProductType};
use crate::pricing::select_strike_signed_from_list;
use crate::state::AppState;
use crate::strategy::EngineRuntime;

pub fn router(state: Arc<AppState>) -> Router {
    let guard_state = Arc::clone(&state);
    Router::new()
        .route("/", get(index_html))
        .route("/styles.css", get(styles_css))
        .route("/app.js", get(app_js))
        .route("/ws", get(ws_handler))
        .route("/kite/login", get(kite_login_redirect))
        .route("/kite/callback", get(kite_oauth_callback))
        .route("/api/bootstrap", get(get_bootstrap))
        .route("/api/state", get(get_state))
        .route("/api/config", get(get_config).put(put_config))
        .route("/api/instruments/sync", post(sync_instruments))
        .route("/api/instruments/search", get(search_instruments))
        .route("/api/watchlist/load_all_fno", post(load_all_fno_watchlist))
        .route("/api/screener/toggle", post(toggle_screener))
        .route("/api/screener/reset_day", post(reset_day))
        .route("/api/quotes/refresh", post(refresh_nse_quotes))
        .route("/api/signals/manual", post(open_manual_signal))
        .route("/api/signals/preview", post(preview_signal))
        .route("/api/signals/{id}/confirm", post(confirm_signal))
        .route("/api/signals/{id}/confirm_batch", post(confirm_signal_batch))
        .route("/api/signals/{id}/dismiss", post(dismiss_signal))
        .route("/api/positions/{id}/cover", post(cover_position))
        .route("/api/flatten", post(flatten_all))
        .route("/api/scanner/{symbol}/ignore", post(toggle_ignore))
        .route("/api/feed/connect", post(feed_connect))
        .route("/api/feed/disconnect", post(feed_disconnect))
        .route("/api/broker/kite/session", post(kite_session))
        .route("/api/broker/kite/margins", post(kite_margins))
        .route("/api/broker/kite/positions", post(kite_sync_positions))
        .route("/api/trades/csv", get(trades_csv))
        .layer(middleware::from_fn_with_state(guard_state, local_security_guard))
        .with_state(state)
}

pub fn is_valid_local_host(host: &str) -> bool {
    let bare = host.split(':').next().unwrap_or("").trim().to_ascii_lowercase();
    bare == "127.0.0.1" || bare == "localhost"
}

pub fn is_valid_local_origin(origin: &str) -> bool {
    let o = origin.trim().to_ascii_lowercase();
    o.starts_with("http://127.0.0.1:")
        || o == "http://127.0.0.1"
        || o.starts_with("http://localhost:")
        || o == "http://localhost"
}

async fn local_security_guard(
    State(state): State<Arc<AppState>>,
    req: Request<Body>,
    next: Next,
) -> Response {
    if let Some(host) = req.headers().get(header::HOST).and_then(|v| v.to_str().ok()) {
        if !is_valid_local_host(host) {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "error": "Only local browser access is allowed." })),
            )
                .into_response();
        }
    }

    let is_mutation = matches!(
        *req.method(),
        Method::POST | Method::PUT | Method::DELETE | Method::PATCH
    );
    if is_mutation {
        if let Some(origin) = req.headers().get(header::ORIGIN).and_then(|v| v.to_str().ok()) {
            if !is_valid_local_origin(origin) {
                return (
                    StatusCode::FORBIDDEN,
                    Json(json!({ "error": "Blocked request from external website." })),
                )
                    .into_response();
            }
        }
        if req.uri().path().starts_with("/api/") {
            let hdr_tok = req
                .headers()
                .get("x-desk-token")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if hdr_tok != state.desk_token {
                return (
                    StatusCode::FORBIDDEN,
                    Json(json!({ "error": "Missing or expired local session token. Please reload the page." })),
                )
                    .into_response();
            }
        }
    }

    next.run(req).await
}

async fn index_html() -> Html<&'static str> {
    Html(include_str!("../web/index.html"))
}

async fn styles_css() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
        include_str!("../web/styles.css"),
    )
}

async fn app_js() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "application/javascript; charset=utf-8")],
        include_str!("../web/app.js"),
    )
}

async fn ws_handler(ws: WebSocketUpgrade, State(state): State<Arc<AppState>>) -> Response {
    ws.on_upgrade(move |socket| handle_ws(socket, state))
}

async fn handle_ws(mut socket: WebSocket, state: Arc<AppState>) {
    let initial = {
        let rt = state.runtime.read().await;
        serde_json::to_string(&rt.snapshot()).unwrap_or_default()
    };
    if socket.send(Message::Text(initial.into())).await.is_err() {
        return;
    }

    let mut rx = state.ws_tx.subscribe();
    loop {
        tokio::select! {
            msg = rx.recv() => {
                match msg {
                    Ok(txt) => {
                        if socket.send(Message::Text(txt.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => break,
                }
            }
            incoming = socket.recv() => {
                if incoming.is_none() || matches!(incoming, Some(Ok(Message::Close(_))) | Some(Err(_))) {
                    break;
                }
            }
        }
    }
}

async fn get_bootstrap(State(state): State<Arc<AppState>>) -> Json<Value> {
    let stale_session_day = {
        let rt = state.runtime.read().await;
        let b = &rt.config.broker;
        !b.kite_api_key.trim().is_empty()
            && !b.kite_access_token.trim().is_empty()
            && crate::env::session_cache_path().exists()
            && crate::env::load_valid_kite_session(&b.kite_api_key).is_none()
    };
    if stale_session_day {
        state.stop_feed().await;
        let mut rt = state.runtime.write().await;
        rt.config.broker.kite_access_token.clear();
        rt.kite_user_name.clear();
        rt.push_log(
            "WARN",
            "New trading day detected (after 06:00 AM IST). Sign in to Kite for today's live session.",
        );
    }

    let rt = state.runtime.read().await;
    let b = &rt.config.broker;
    let kite_configured = !b.kite_api_key.trim().is_empty() && !b.kite_api_secret.trim().is_empty();
    let kite_logged_in = !b.kite_api_key.trim().is_empty() && !b.kite_access_token.trim().is_empty();
    Json(json!({
        "desk_token": state.desk_token,
        "kite_configured": kite_configured,
        "kite_logged_in": kite_logged_in,
        "kite_auto_open_login": b.auto_open_kite_login,
        "kite_user_name": rt.kite_user_name,
        "env_live_loaded": state.live_env.env_file_found,
        "redirect_url": state.live_env.kite_redirect_url,
        "nfo_synced_at": rt.nfo_synced_at,
        "nfo_stock_count": rt.nfo_stock_count
    }))
}

async fn kite_login_redirect(State(state): State<Arc<AppState>>) -> Response {
    let api_key = {
        let rt = state.runtime.read().await;
        rt.config.broker.kite_api_key.trim().to_string()
    };
    if api_key.is_empty() {
        return Html(
            "<html><body style='background:#090b0f;color:#eceff4;font-family:sans-serif;padding:32px'>\
             <h2>Kite API Key Not Found</h2>\
             <p>Please add <code>KITE_API_KEY</code> and <code>KITE_API_SECRET</code> to your <code>.env.live</code> file (or save them in Kite &amp; Stocks Setup), then click Sign In again.</p>\
             <p><a href='/' style='color:#60a5fa'>Back to F&amp;O Option Seller</a></p></body></html>",
        )
        .into_response();
    }
    let url = format!(
        "https://kite.zerodha.com/connect/login?v=3&api_key={}",
        urlencoding::encode(&api_key)
    );
    Redirect::temporary(&url).into_response()
}

#[derive(Deserialize)]
struct KiteCallbackQuery {
    request_token: Option<String>,
    status: Option<String>,
    action: Option<String>,
}

async fn kite_oauth_callback(
    State(state): State<Arc<AppState>>,
    Query(q): Query<KiteCallbackQuery>,
) -> Redirect {
    let _ = &q.action;
    if q.status.as_deref() == Some("error") || q.request_token.as_deref().unwrap_or("").is_empty() {
        return Redirect::temporary("/?kite_error=Kite+sign-in+was+cancelled+or+did+not+complete.");
    }
    let req_tok = q.request_token.unwrap_or_default();
    let (api_key, api_secret, active_feed) = {
        let rt = state.runtime.read().await;
        (
            rt.config.broker.kite_api_key.trim().to_string(),
            rt.config.broker.kite_api_secret.trim().to_string(),
            rt.config.broker.active_feed,
        )
    };
    if api_key.is_empty() || api_secret.is_empty() {
        return Redirect::temporary("/?kite_error=Missing+Kite+API+Key+or+Secret+in+.env.live.");
    }

    match exchange_request_token(&state.http, &api_key, &api_secret, &req_tok).await {
        Ok((access_token, mut user_id, mut user_name)) => {
            if let Ok((uid, uname)) = verify_kite_profile(&state.http, &api_key, &access_token).await {
                user_id = uid;
                user_name = uname;
            }
            let _ = save_kite_session(&api_key, &access_token, &user_id, &user_name);

            let margin_res = fetch_kite_margins(&state.http, &api_key, &access_token).await;
            let pos_res = fetch_kite_open_positions(&state.http, &api_key, &access_token).await;
            let master = state.instruments.read().await.clone();

            let (broker_copy, watchlist_copy) = {
                let mut rt = state.runtime.write().await;
                rt.config.broker.kite_access_token = access_token.clone();
                rt.kite_user_name = user_name.clone();
                if let Ok(m) = margin_res {
                    rt.config.risk.available_margin_inr = m;
                    rt.push_log("INFO", format!("Signed in to Kite ({user_name}). Available cash synced: ₹{m:.0}."));
                } else {
                    rt.push_log("INFO", format!("Signed in to Kite ({user_name}) for today's session."));
                }
                if let Ok(kpos) = pos_res {
                    let count = rt.sync_kite_positions(&kpos, &master);
                    if count > 0 {
                        rt.push_log("INFO", format!("Synced {count} open short trade(s) from Kite."));
                    }
                }
                let _ = save_config(&rt.config);
                (rt.config.broker.clone(), rt.config.watchlist.clone())
            };

            if active_feed == FeedProvider::KiteWs {
                state.start_feed(FeedProvider::KiteWs, broker_copy).await;
            } else {
                state.force_broadcast().await;
            }
            {
                let st = Arc::clone(&state);
                let k_key = api_key.clone();
                let k_tok = access_token.clone();
                tokio::spawn(async move {
                    if let Ok(ticks) = fetch_kite_equity_quotes(&st.http, &k_key, &k_tok, &watchlist_copy).await {
                        if !ticks.is_empty() {
                            mod_helpers::ingest_ticks(&st, ticks).await;
                            st.force_broadcast().await;
                        }
                    }
                });
            }
            Redirect::temporary("/?kite_connected=1")
        }
        Err(err) => {
            let msg = format!("/?kite_error={}", urlencoding::encode(&err));
            Redirect::temporary(&msg)
        }
    }
}

async fn get_state(State(state): State<Arc<AppState>>) -> Json<Value> {
    let snap = state.runtime.read().await.snapshot();
    Json(serde_json::to_value(snap).unwrap_or_else(|_| json!({})))
}

async fn get_config(State(state): State<Arc<AppState>>) -> Json<Value> {
    let red = state.runtime.read().await.config.redacted();
    Json(serde_json::to_value(red).unwrap_or_else(|_| json!({})))
}

async fn put_config(
    State(state): State<Arc<AppState>>,
    Json(mut new_cfg): Json<AppConfig>,
) -> (StatusCode, Json<Value>) {
    {
        let rt = state.runtime.read().await;
        if new_cfg.broker.kite_api_secret.trim().is_empty() {
            new_cfg.broker.kite_api_secret = rt.config.broker.kite_api_secret.clone();
        }
        if new_cfg.broker.kite_access_token.trim().is_empty() {
            new_cfg.broker.kite_access_token = rt.config.broker.kite_access_token.clone();
        }
    }

    if let Err(err) = save_config(&new_cfg) {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": err })));
    }
    {
        let mut rt = state.runtime.write().await;
        rt.config = new_cfg;
        rt.push_log("INFO", "Your rules, cash budget, and stock list were saved.");
    }
    state.force_broadcast().await;
    (StatusCode::OK, Json(json!({ "ok": true })))
}

async fn sync_instruments(State(state): State<Arc<AppState>>) -> (StatusCode, Json<Value>) {
    match InstrumentMaster::sync_from_kite(&state.http).await {
        Ok(master) => {
            let count = master.stocks.len();
            let updated_at = master.updated_at.clone();
            {
                *state.instruments.write().await = master.clone();
            }
            let updated_rows = {
                let mut rt = state.runtime.write().await;
                master.populate_all_fno_stocks(&mut rt.config);
                let total = rt.config.watchlist.len();
                rt.nfo_synced_at = updated_at.clone();
                rt.nfo_stock_count = count;
                let _ = save_config(&rt.config);
                rt.push_log(
                    "INFO",
                    format!("Refreshed official NSE contract list ({count} F&O entries, {total} stocks in screener)."),
                );
                total
            };
            state.force_broadcast().await;
            (
                StatusCode::OK,
                Json(json!({ "ok": true, "stocks": count, "updated_watchlist": updated_rows, "updated_at": updated_at })),
            )
        }
        Err(err) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": err }))),
    }
}

#[derive(Deserialize)]
struct SearchQuery {
    q: Option<String>,
}

async fn search_instruments(
    State(state): State<Arc<AppState>>,
    Query(query): Query<SearchQuery>,
) -> Json<Value> {
    let q = query.q.unwrap_or_default();
    let hits = state.instruments.read().await.search(&q, 25);
    Json(json!({ "results": hits }))
}

async fn toggle_screener(State(state): State<Arc<AppState>>) -> Json<Value> {
    let active = {
        let mut rt = state.runtime.write().await;
        rt.screener_active = !rt.screener_active;
        let st = rt.screener_active;
        rt.push_log(
            "INFO",
            if st {
                "Screener resumed — matching stocks will open a decision pop-up."
            } else {
                "Screener paused."
            },
        );
        st
    };
    state.force_broadcast().await;
    Json(json!({ "active": active }))
}

async fn reset_day(State(state): State<Arc<AppState>>) -> Json<Value> {
    {
        let mut rt = state.runtime.write().await;
        rt.reset_day();
    }
    state.force_broadcast().await;
    Json(json!({ "ok": true }))
}

async fn load_all_fno_watchlist(State(state): State<Arc<AppState>>) -> (StatusCode, Json<Value>) {
    let master = state.instruments.read().await.clone();
    if master.stocks.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "NSE contract list not loaded yet. Click Sync NSE Contracts first." })),
        );
    }
    let (added, total, watchlist, kite_k, kite_t) = {
        let mut rt = state.runtime.write().await;
        let added = master.populate_all_fno_stocks(&mut rt.config);
        for w in &mut rt.config.watchlist {
            w.enabled = true;
        }
        let _ = save_config(&rt.config);
        let total = rt.config.watchlist.len();
        rt.push_log(
            "INFO",
            format!("Loaded all {total} NSE F&O stocks into Gap Screener (+{added} added)."),
        );
        (
            added,
            total,
            rt.config.watchlist.clone(),
            rt.config.broker.kite_api_key.clone(),
            rt.config.broker.kite_access_token.clone(),
        )
    };
    if !kite_k.trim().is_empty() && !kite_t.trim().is_empty() {
        if let Ok(ticks) = fetch_kite_equity_quotes(&state.http, &kite_k, &kite_t, &watchlist).await {
            if !ticks.is_empty() {
                mod_helpers::ingest_ticks(&state, ticks).await;
            }
        }
    }
    state.force_broadcast().await;
    (StatusCode::OK, Json(json!({ "ok": true, "added": added, "total": total })))
}

async fn refresh_nse_quotes(State(state): State<Arc<AppState>>) -> (StatusCode, Json<Value>) {
    let (watchlist, kite_k, kite_t) = {
        let rt = state.runtime.read().await;
        (
            rt.config.watchlist.clone(),
            rt.config.broker.kite_api_key.clone(),
            rt.config.broker.kite_access_token.clone(),
        )
    };
    if kite_k.trim().is_empty() || kite_t.trim().is_empty() {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "Sign in to Kite first to refresh live prices." })),
        );
    }
    match fetch_kite_equity_quotes(&state.http, &kite_k, &kite_t, &watchlist).await {
        Ok(ticks) => {
            let count = ticks.len();
            mod_helpers::ingest_ticks(&state, ticks).await;
            {
                let mut rt = state.runtime.write().await;
                rt.push_log("INFO", format!("Refreshed live Kite prices for {count} F&O stocks."));
            }
            state.force_broadcast().await;
            (StatusCode::OK, Json(json!({ "count": count, "source": "kite" })))
        }
        Err(err) => {
            {
                let mut rt = state.runtime.write().await;
                rt.push_log("ERROR", format!("Kite quote refresh failed: {err}"));
            }
            state.force_broadcast().await;
            (StatusCode::BAD_GATEWAY, Json(json!({ "error": err })))
        }
    }
}

#[derive(Deserialize)]
struct ManualSignalReq {
    symbol: String,
    option_type: Option<OptionType>,
    strike_offset_steps: Option<i32>,
    #[serde(default)]
    inspect_only: bool,
}

async fn open_manual_signal(
    State(state): State<Arc<AppState>>,
    Json(req): Json<ManualSignalReq>,
) -> (StatusCode, Json<Value>) {
    let sym = req.symbol.trim().to_uppercase();
    let master = state.instruments.read().await.clone();
    let mut sugg = {
        let rt = state.runtime.read().await;
        let Some(item) = rt.config.watchlist.iter().find(|w| w.symbol == sym).cloned() else {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": format!("{sym} was not found in your stock list.") })),
            );
        };
        let tick = rt.latest_ticks.get(&sym).cloned();
        let spot = tick.as_ref().map(|t| t.ltp).unwrap_or(item.base_price);
        let gap_pct = tick.as_ref().map(|t| rt.compute_gap_pct(t)).unwrap_or(0.0);
        let opt = req.option_type.unwrap_or(if gap_pct >= 0.0 {
            OptionType::PE
        } else {
            OptionType::CE
        });
        let Some(s) = rt.build_suggestion(&item, spot, gap_pct, opt, req.strike_offset_steps, Some(&master))
        else {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "No enabled expiry rule matches the active expiry date." })),
            );
        };
        s
    };

    enrich_suggestion_with_kite(&state, &mut sugg, true, None).await;

    {
        let mut rt = state.runtime.write().await;
        if req.inspect_only {
            if let Some(existing_pending) = rt.pending_signals.iter().find(|s| s.symbol == sym).map(|s| s.id.clone()) {
                sugg.id = existing_pending;
            } else {
                rt.inspected_signals.retain(|_, v| v.symbol != sym);
                rt.inspected_signals.insert(sugg.id.clone(), sugg.clone());
            }
        } else {
            rt.pending_signals.retain(|s| s.symbol != sym);
            rt.pending_signals.insert(0, sugg.clone());
        }
    }
    state.force_broadcast().await;
    (StatusCode::OK, Json(json!({ "signal": sugg })))
}

#[derive(Deserialize)]
struct PreviewSignalReq {
    signal_id: String,
    option_type: Option<OptionType>,
    strike: Option<f64>,
    lots: Option<u32>,
    sl_pct: Option<f64>,
    target_pct: Option<f64>,
    order_type: Option<OrderType>,
    product_type: Option<ProductType>,
    manual_price: Option<f64>,
}

async fn preview_signal(
    State(state): State<Arc<AppState>>,
    Json(req): Json<PreviewSignalReq>,
) -> (StatusCode, Json<Value>) {
    let master = state.instruments.read().await.clone();
    let mut sugg = {
        let rt = state.runtime.read().await;
        let Some(orig) = rt.find_signal(&req.signal_id).cloned() else {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "Trade alert not found or already closed." })),
            );
        };
        let Some(item) = rt.config.watchlist.iter().find(|w| w.symbol == orig.symbol).cloned() else {
            return (StatusCode::NOT_FOUND, Json(json!({ "error": "Stock missing from watchlist." })));
        };
        let (today, _, _) = EngineRuntime::now_ist();
        let dte = rt.config.strategy.resolve_dte(today);
        let Some(rule) = rt.config.strategy.active_rule(dte) else {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": "No expiry rule active." })));
        };
        let expiry = if rule.auto_roll_next_expiry {
            rt.config.strategy.next_expiry.clone()
        } else {
            rt.config.strategy.current_expiry.clone()
        };
        let opt_type = req.option_type.unwrap_or(orig.option_type);
        let (avail_strikes, strike_grid) =
            rt.build_strike_grid(&item, orig.spot, opt_type, &expiry, dte, &rule, Some(&master));
        let default_offset = if opt_type == orig.option_type {
            orig.strike_offset_steps
        } else {
            rule.default_offset_for(opt_type)
        };
        let chosen_strike = req
            .strike
            .filter(|k| k.is_finite() && *k > 0.0)
            .unwrap_or_else(|| {
                strike_grid
                    .iter()
                    .find(|r| r.step == default_offset)
                    .map(|r| r.strike)
                    .unwrap_or_else(|| {
                        select_strike_signed_from_list(
                            orig.spot,
                            &avail_strikes,
                            item.strike_step,
                            default_offset,
                        )
                    })
            });
        let manual_quote = req
            .manual_price
            .filter(|p| p.is_finite() && *p > 0.0)
            .map(|p| (p, None, None, "Your Price".into()));
        let Some(s) = rt.compose_suggestion(
            &item,
            orig.spot,
            orig.gap_pct,
            opt_type,
            chosen_strike,
            default_offset,
            avail_strikes,
            strike_grid,
            expiry,
            dte,
            &rule,
            orig.created_at,
            Some(&master),
            req.lots,
            req.sl_pct,
            req.target_pct,
            req.order_type,
            req.product_type,
            manual_quote,
            None,
        ) else {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": "Could not calculate preview." })));
        };
        s
    };

    enrich_suggestion_with_kite(&state, &mut sugg, req.manual_price.is_none(), req.lots).await;
    // Restore requested signal id so repeated previews stay bound to the active pending alert
    sugg.id = req.signal_id;

    (StatusCode::OK, Json(json!({ "signal": sugg })))
}

async fn enrich_suggestion_with_kite(
    state: &Arc<AppState>,
    sugg: &mut crate::models::TradeSuggestion,
    update_active_quote: bool,
    override_lots: Option<u32>,
) {
    let broker = { state.runtime.read().await.config.broker.clone() };
    if broker.kite_api_key.trim().is_empty() || broker.kite_access_token.trim().is_empty() {
        return;
    }

    let mut symbols: Vec<String> = sugg
        .strike_grid
        .iter()
        .map(|r| r.contract_symbol.clone())
        .collect();
    if !symbols.iter().any(|s| s == &sugg.contract_symbol) {
        symbols.push(sugg.contract_symbol.clone());
    }

    let quotes_fut = fetch_kite_multi_quotes(
        &state.http,
        &broker.kite_api_key,
        &broker.kite_access_token,
        &symbols,
    );
    let margin_fut = fetch_kite_order_margin(
        &state.http,
        &broker.kite_api_key,
        &broker.kite_access_token,
        &sugg.contract_symbol,
        sugg.lot_size.max(1),
        sugg.entry_premium,
        sugg.product_type,
    );
    let (q_res, m_res) = tokio::join!(quotes_fut, margin_fut);

    let qty_per_lot = sugg.lot_size.max(1) as f64;
    if let Ok(quotes) = q_res {
        for row in &mut sugg.strike_grid {
            if let Some(q) = quotes.get(&row.contract_symbol) {
                let px = (q.ltp * 20.0).round() / 20.0;
                row.premium = px;
                row.bid_price = q.bid;
                row.ask_price = q.ask;
                row.price_source = "Live Kite Quote".into();
                row.credit_per_lot_inr = (px * qty_per_lot).round();
                row.breakeven = match sugg.option_type {
                    OptionType::CE => ((row.strike + px) * 10.0).round() / 10.0,
                    OptionType::PE => ((row.strike - px).max(0.0) * 10.0).round() / 10.0,
                };
            }
        }
        if update_active_quote {
            if let Some(q) = quotes.get(&sugg.contract_symbol) {
                sugg.entry_premium = (q.ltp * 20.0).round() / 20.0;
                sugg.bid_price = q.bid;
                sugg.ask_price = q.ask;
                sugg.price_source = "Live Kite Quote".into();
            }
        }
    }
    if let Ok(m) = m_res {
        if m > 0.0 {
            sugg.margin_per_lot = m.round();
            sugg.margin_source = "Live Kite Margin".into();
        }
    }

    let lots = override_lots.unwrap_or(sugg.suggested_lots.max(1)).max(1) as f64;
    sugg.suggested_sl_price =
        ((sugg.entry_premium * (1.0 + sugg.suggested_sl_pct / 100.0)) * 20.0).round() / 20.0;
    sugg.suggested_target_price =
        ((sugg.entry_premium * (1.0 - sugg.suggested_target_pct / 100.0)).max(0.5) * 20.0).round()
            / 20.0;
    sugg.risk_per_lot_inr =
        ((sugg.suggested_sl_price - sugg.entry_premium).max(0.5) * qty_per_lot).round();
    sugg.suggested_risk_inr = (sugg.risk_per_lot_inr * lots).round();
    sugg.suggested_credit_inr = (sugg.entry_premium * qty_per_lot * lots).round();
    sugg.suggested_margin_inr = (sugg.margin_per_lot * lots).round();
    if sugg.available_margin_inr > 0.0 {
        sugg.suggested_risk_pct_of_margin =
            ((sugg.suggested_risk_inr / sugg.available_margin_inr) * 10000.0).round() / 100.0;
    }
    sugg.breakeven = match sugg.option_type {
        OptionType::CE => ((sugg.strike + sugg.entry_premium) * 10.0).round() / 10.0,
        OptionType::PE => ((sugg.strike - sugg.entry_premium).max(0.0) * 10.0).round() / 10.0,
    };
}

#[derive(Deserialize)]
struct ConfirmSignalReq {
    lots: u32,
    option_type: Option<OptionType>,
    strike: Option<f64>,
    strike_offset_steps: Option<i32>,
    limit_price: Option<f64>,
    sl_pct: f64,
    target_pct: f64,
    order_type: Option<OrderType>,
    product_type: Option<ProductType>,
}

#[derive(Deserialize)]
struct ConfirmBatchReq {
    legs: Vec<ConfirmSignalReq>,
}

async fn execute_kite_sell_leg(
    state: &Arc<AppState>,
    broker: &BrokerConfig,
    otype: OrderType,
    prod: ProductType,
    slip: f64,
    sl_pct: f64,
    target_pct: f64,
    mut pos: Position,
) -> Result<(String, Position), String> {
    let ord = KiteOrderReq {
        contract_symbol: pos.contract_symbol.clone(),
        is_sell_open: true,
        quantity: pos.quantity,
        price: pos.entry_price,
    };

    let r = place_kite_order(&state.http, broker, otype, prod, slip, &ord).await?;
    let mut final_status = "Submitted".to_string();
    for _ in 0..3 {
        tokio::time::sleep(Duration::from_millis(350)).await;
        if let Ok(st) = fetch_kite_order_status(
            &state.http,
            &broker.kite_api_key,
            &broker.kite_access_token,
            &r.order_id,
        )
        .await
        {
            let up = st.status.to_uppercase();
            if up == "REJECTED" || up == "CANCELLED" {
                let reason = if st.status_message.is_empty() {
                    up
                } else {
                    st.status_message
                };
                return Err(format!("Kite rejected this order: {reason}"));
            }
            if up == "COMPLETE" {
                final_status = "Filled".into();
                if st.average_price > 0.0 {
                    pos.entry_price = st.average_price;
                    pos.ltp = st.average_price;
                    pos.best_price = st.average_price;
                    pos.sl_price = ((st.average_price * (1.0 + sl_pct / 100.0)) * 20.0).round() / 20.0;
                    pos.target_price =
                        ((st.average_price * (1.0 - target_pct / 100.0)).max(0.5) * 20.0).round()
                            / 20.0;
                }
                break;
            }
            if up == "OPEN" || up == "TRIGGER PENDING" {
                final_status = "Open Limit".into();
            }
        }
    }
    pos.order_status = final_status;
    Ok((r.order_id, pos))
}

async fn confirm_signal(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<ConfirmSignalReq>,
) -> (StatusCode, Json<Value>) {
    let _order_guard = state.order_lock.lock().await;
    if req.lots == 0 || req.lots > 500 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "Lots must be between 1 and 500." })),
        );
    }
    let master = state.instruments.read().await.clone();
    let (pos, broker, otype, prod, slip) = {
        let rt = state.runtime.read().await;
        let resolved_otype = req.order_type.unwrap_or(rt.config.strategy.order_type);
        if resolved_otype == OrderType::Limit
            && !req.limit_price.is_some_and(|p| p.is_finite() && p >= 0.05)
        {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "Enter a valid Limit sell price (>= ₹0.05) before placing a live order." })),
            );
        }
        match rt.prepare_confirmed_position(
            &id,
            req.lots,
            req.option_type,
            req.strike,
            req.strike_offset_steps,
            req.limit_price,
            req.sl_pct,
            req.target_pct,
            req.product_type,
            Some(&master),
        ) {
            Ok(pos) => {
                if !master.stocks.is_empty() && pos.option_token == 0 {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({
                            "error": format!("Contract {} was not found in the NSE NFO master list. Refresh contracts or pick a valid strike.", pos.contract_symbol)
                        })),
                    );
                }
                (
                    pos,
                    rt.config.broker.clone(),
                    resolved_otype,
                    req.product_type.unwrap_or(rt.config.strategy.product_type),
                    rt.config.strategy.limit_slippage_pct,
                )
            }
            Err(err) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": err }))),
        }
    };

    let csym = pos.contract_symbol.clone();
    match execute_kite_sell_leg(
        &state,
        &broker,
        otype,
        prod,
        slip,
        req.sl_pct,
        req.target_pct,
        pos,
    )
    .await
    {
        Ok((order_id, filled_pos)) => {
            {
                let mut rt = state.runtime.write().await;
                rt.commit_live_position(&id, filled_pos.clone(), order_id.clone());
            }
            state.force_broadcast().await;
            (
                StatusCode::OK,
                Json(json!({ "ok": true, "order_id": order_id, "position": filled_pos })),
            )
        }
        Err(e) => {
            {
                let mut rt = state.runtime.write().await;
                rt.push_log("ERROR", format!("Live sell failed ({csym}): {e}"));
            }
            state.force_broadcast().await;
            (StatusCode::BAD_GATEWAY, Json(json!({ "error": e })))
        }
    }
}

async fn confirm_signal_batch(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<ConfirmBatchReq>,
) -> (StatusCode, Json<Value>) {
    let _order_guard = state.order_lock.lock().await;
    if req.legs.is_empty() || req.legs.len() > 21 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "Select between 1 and 21 strikes to sell." })),
        );
    }
    let master = state.instruments.read().await.clone();
    let (prepared, broker, slip) = {
        let rt = state.runtime.read().await;
        let mut list = Vec::with_capacity(req.legs.len());
        let mut seen = std::collections::HashSet::new();
        for leg in &req.legs {
            if leg.lots == 0 || leg.lots > 500 {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": "Lots per strike must be between 1 and 500." })),
                );
            }
            let otype = leg.order_type.unwrap_or(rt.config.strategy.order_type);
            if otype == OrderType::Limit
                && !leg.limit_price.is_some_and(|p| p.is_finite() && p >= 0.05)
            {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": "Every Limit strike must have a valid price (>= ₹0.05)." })),
                );
            }
            let pos = match rt.prepare_confirmed_position(
                &id,
                leg.lots,
                leg.option_type,
                leg.strike,
                leg.strike_offset_steps,
                leg.limit_price,
                leg.sl_pct,
                leg.target_pct,
                leg.product_type,
                Some(&master),
            ) {
                Ok(p) => p,
                Err(err) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": err }))),
            };
            if !master.stocks.is_empty() && pos.option_token == 0 {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({
                        "error": format!("Contract {} was not found in the NSE NFO master list.", pos.contract_symbol)
                    })),
                );
            }
            if !seen.insert(pos.contract_symbol.clone()) {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": format!("Duplicate strike {} in selection.", pos.contract_symbol) })),
                );
            }
            let prod = leg.product_type.unwrap_or(rt.config.strategy.product_type);
            list.push((pos, otype, prod, leg.sl_pct, leg.target_pct));
        }
        (
            list,
            rt.config.broker.clone(),
            rt.config.strategy.limit_slippage_pct,
        )
    };

    let mut placed = Vec::new();
    let mut failed = Vec::new();
    for (pos, otype, prod, sl_pct, target_pct) in prepared {
        let csym = pos.contract_symbol.clone();
        let strike_val = pos.strike;
        match execute_kite_sell_leg(&state, &broker, otype, prod, slip, sl_pct, target_pct, pos).await {
            Ok((order_id, filled_pos)) => {
                {
                    let mut rt = state.runtime.write().await;
                    rt.record_live_position(filled_pos.clone(), order_id.clone());
                }
                placed.push(json!({
                    "order_id": order_id,
                    "contract_symbol": csym,
                    "strike": strike_val,
                    "position": filled_pos
                }));
            }
            Err(err) => {
                {
                    let mut rt = state.runtime.write().await;
                    rt.push_log("ERROR", format!("Live sell failed ({csym}): {err}"));
                }
                failed.push(json!({
                    "contract_symbol": csym,
                    "strike": strike_val,
                    "error": err
                }));
            }
        }
    }

    if failed.is_empty() {
        let mut rt = state.runtime.write().await;
        rt.clear_pending_signal(&id);
    }
    state.force_broadcast().await;

    if failed.is_empty() {
        (
            StatusCode::OK,
            Json(json!({ "ok": true, "placed": placed, "failed": [] })),
        )
    } else if !placed.is_empty() {
        let err_msg = failed
            .iter()
            .filter_map(|f| {
                Some(format!(
                    "{}: {}",
                    f.get("contract_symbol")?.as_str()?,
                    f.get("error")?.as_str()?
                ))
            })
            .collect::<Vec<_>>()
            .join("; ");
        (
            StatusCode::MULTI_STATUS,
            Json(json!({
                "ok": false,
                "partial": true,
                "error": err_msg,
                "placed": placed,
                "failed": failed
            })),
        )
    } else {
        let first_err = failed[0]
            .get("error")
            .and_then(|v| v.as_str())
            .unwrap_or("Kite rejected the order(s).")
            .to_string();
        (
            StatusCode::BAD_GATEWAY,
            Json(json!({
                "ok": false,
                "error": first_err,
                "placed": [],
                "failed": failed
            })),
        )
    }
}

async fn dismiss_signal(State(state): State<Arc<AppState>>, Path(id): Path<String>) -> Json<Value> {
    {
        let mut rt = state.runtime.write().await;
        rt.dismiss_signal(&id);
    }
    state.force_broadcast().await;
    Json(json!({ "ok": true }))
}

enum CoverExecResult {
    Filled { order_id: String, avg_price: Option<f64> },
    OpenPending { order_id: String },
}

async fn execute_kite_cover_leg(
    state: &Arc<AppState>,
    broker: &BrokerConfig,
    otype: OrderType,
    prod: ProductType,
    slip: f64,
    pos: &Position,
) -> Result<CoverExecResult, String> {
    let ord = KiteOrderReq {
        contract_symbol: pos.contract_symbol.clone(),
        is_sell_open: false,
        quantity: pos.quantity,
        price: pos.ltp.max(0.05),
    };
    let r = place_kite_order(&state.http, broker, otype, prod, slip, &ord).await?;
    for _ in 0..4 {
        tokio::time::sleep(Duration::from_millis(350)).await;
        if let Ok(st) = fetch_kite_order_status(
            &state.http,
            &broker.kite_api_key,
            &broker.kite_access_token,
            &r.order_id,
        )
        .await
        {
            let up = st.status.to_uppercase();
            if up == "REJECTED" || up == "CANCELLED" {
                let reason = if st.status_message.is_empty() {
                    up
                } else {
                    st.status_message
                };
                return Err(format!("Kite rejected close order: {reason}"));
            }
            if up == "COMPLETE" {
                let avg = if st.average_price > 0.0 {
                    Some(st.average_price)
                } else {
                    None
                };
                return Ok(CoverExecResult::Filled {
                    order_id: r.order_id,
                    avg_price: avg,
                });
            }
        }
    }
    Ok(CoverExecResult::OpenPending { order_id: r.order_id })
}

async fn cover_position(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> (StatusCode, Json<Value>) {
    let _order_guard = state.order_lock.lock().await;
    let (pos, broker, otype, prod, slip) = {
        let rt = state.runtime.read().await;
        let Some(p) = rt.open_positions.iter().find(|p| p.id == id).cloned() else {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "Trade not found." })),
            );
        };
        if p.order_status.starts_with("Close Open") {
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "error": format!("A close order is already pending on Kite ({}). Check Kite or click Sync from Kite.", p.order_status)
                })),
            );
        }
        (
            p.clone(),
            rt.config.broker.clone(),
            rt.config.strategy.order_type,
            p.product_type,
            rt.config.strategy.limit_slippage_pct,
        )
    };

    match execute_kite_cover_leg(&state, &broker, otype, prod, slip, &pos).await {
        Ok(CoverExecResult::Filled { order_id, avg_price }) => {
            let tr = {
                let mut rt = state.runtime.write().await;
                rt.close_position_at_price(&id, avg_price, ExitReason::ManualCover)
            };
            state.force_broadcast().await;
            (
                StatusCode::OK,
                Json(json!({ "ok": true, "pending": false, "order_id": order_id, "trade": tr })),
            )
        }
        Ok(CoverExecResult::OpenPending { order_id }) => {
            {
                let mut rt = state.runtime.write().await;
                if let Some(p) = rt.open_positions.iter_mut().find(|p| p.id == id) {
                    p.order_status = format!("Close Open ({order_id})");
                }
                rt.push_log(
                    "ORDER",
                    format!(
                        "Close order [{order_id}] for {} is open on Kite (not filled yet). Click Sync from Kite once executed.",
                        pos.contract_symbol
                    ),
                );
                rt.save_ledger();
            }
            state.force_broadcast().await;
            (
                StatusCode::OK,
                Json(json!({ "ok": true, "pending": true, "order_id": order_id })),
            )
        }
        Err(e) => {
            {
                let mut rt = state.runtime.write().await;
                rt.push_log("ERROR", format!("Could not close {} on Kite: {e}", pos.contract_symbol));
            }
            state.force_broadcast().await;
            (StatusCode::BAD_GATEWAY, Json(json!({ "error": e })))
        }
    }
}

async fn flatten_all(State(state): State<Arc<AppState>>) -> (StatusCode, Json<Value>) {
    let _order_guard = state.order_lock.lock().await;
    let (positions, broker, otype, slip) = {
        let rt = state.runtime.read().await;
        (
            rt.open_positions.clone(),
            rt.config.broker.clone(),
            rt.config.strategy.order_type,
            rt.config.strategy.limit_slippage_pct,
        )
    };

    let mut errors = Vec::new();
    let mut pending_count = 0usize;
    for pos in positions {
        if pos.order_status.starts_with("Close Open") {
            pending_count += 1;
            continue;
        }
        match execute_kite_cover_leg(&state, &broker, otype, pos.product_type, slip, &pos).await {
            Ok(CoverExecResult::Filled { avg_price, .. }) => {
                let mut rt = state.runtime.write().await;
                rt.close_position_at_price(&pos.id, avg_price, ExitReason::FlattenAll);
            }
            Ok(CoverExecResult::OpenPending { order_id }) => {
                pending_count += 1;
                let mut rt = state.runtime.write().await;
                if let Some(p) = rt.open_positions.iter_mut().find(|p| p.id == pos.id) {
                    p.order_status = format!("Close Open ({order_id})");
                }
                rt.push_log(
                    "ORDER",
                    format!("Close order [{order_id}] for {} is open on Kite.", pos.contract_symbol),
                );
                rt.save_ledger();
            }
            Err(e) => {
                errors.push(format!("{}: {e}", pos.contract_symbol));
            }
        }
    }
    state.force_broadcast().await;
    if errors.is_empty() {
        (StatusCode::OK, Json(json!({ "ok": true, "pending": pending_count })))
    } else {
        (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": format!("Some trades could not close: {}", errors.join("; ")), "pending": pending_count })),
        )
    }
}

async fn toggle_ignore(State(state): State<Arc<AppState>>, Path(symbol): Path<String>) -> Json<Value> {
    let ignored = {
        let mut rt = state.runtime.write().await;
        let sym = symbol.to_uppercase();
        if rt.ignored_today.contains(&sym) {
            rt.ignored_today.remove(&sym);
            false
        } else {
            rt.pending_signals.retain(|s| s.symbol != sym);
            rt.ignored_today.insert(sym);
            true
        }
    };
    {
        state.runtime.read().await.save_ledger();
    }
    state.force_broadcast().await;
    Json(json!({ "ignored": ignored }))
}

#[derive(Deserialize)]
struct FeedConnectReq {
    provider: FeedProvider,
    broker: BrokerConfig,
}

async fn feed_connect(
    State(state): State<Arc<AppState>>,
    Json(req): Json<FeedConnectReq>,
) -> Json<Value> {
    state.start_feed(req.provider, req.broker).await;
    let cfg = state.runtime.read().await.config.clone();
    let _ = save_config(&cfg);
    Json(json!({ "ok": true }))
}

async fn feed_disconnect(State(state): State<Arc<AppState>>) -> Json<Value> {
    state.stop_feed().await;
    state.force_broadcast().await;
    Json(json!({ "ok": true }))
}

#[derive(Deserialize)]
struct KiteSessionReq {
    api_key: String,
    api_secret: String,
    request_token: String,
}

async fn kite_session(
    State(state): State<Arc<AppState>>,
    Json(req): Json<KiteSessionReq>,
) -> (StatusCode, Json<Value>) {
    match exchange_request_token(&state.http, &req.api_key, &req.api_secret, &req.request_token)
        .await
    {
        Ok((access_token, user_id, user_name)) => {
            let _ = save_kite_session(&req.api_key, &access_token, &user_id, &user_name);
            let (broker_copy, watchlist_copy, active_feed) = {
                let mut rt = state.runtime.write().await;
                if !req.api_key.trim().is_empty() {
                    rt.config.broker.kite_api_key = req.api_key.trim().to_string();
                }
                if !req.api_secret.trim().is_empty() {
                    rt.config.broker.kite_api_secret = req.api_secret.trim().to_string();
                }
                rt.config.broker.kite_access_token = access_token.clone();
                rt.kite_user_name = user_name.clone();
                let _ = save_config(&rt.config);
                rt.push_log("INFO", format!("Signed in to Kite as {user_name}."));
                (
                    rt.config.broker.clone(),
                    rt.config.watchlist.clone(),
                    rt.config.broker.active_feed,
                )
            };
            if active_feed == FeedProvider::KiteWs {
                state.start_feed(FeedProvider::KiteWs, broker_copy.clone()).await;
            } else {
                state.force_broadcast().await;
            }
            {
                let st = Arc::clone(&state);
                let k_key = broker_copy.kite_api_key.clone();
                let k_tok = access_token.clone();
                tokio::spawn(async move {
                    if let Ok(ticks) = fetch_kite_equity_quotes(&st.http, &k_key, &k_tok, &watchlist_copy).await {
                        if !ticks.is_empty() {
                            mod_helpers::ingest_ticks(&st, ticks).await;
                            st.force_broadcast().await;
                        }
                    }
                });
            }
            (StatusCode::OK, Json(json!({ "ok": true, "user_name": user_name })))
        }
        Err(err) => (StatusCode::BAD_REQUEST, Json(json!({ "error": err }))),
    }
}

async fn kite_margins(State(state): State<Arc<AppState>>) -> (StatusCode, Json<Value>) {
    let (key, tok) = {
        let rt = state.runtime.read().await;
        (
            rt.config.broker.kite_api_key.clone(),
            rt.config.broker.kite_access_token.clone(),
        )
    };
    match fetch_kite_margins(&state.http, &key, &tok).await {
        Ok(margin) => {
            {
                let mut rt = state.runtime.write().await;
                rt.config.risk.available_margin_inr = margin;
                let _ = save_config(&rt.config);
                rt.push_log("INFO", format!("Synced available Kite cash: ₹{margin:.0}."));
            }
            state.force_broadcast().await;
            (StatusCode::OK, Json(json!({ "available_margin_inr": margin })))
        }
        Err(err) => (StatusCode::BAD_REQUEST, Json(json!({ "error": err }))),
    }
}

async fn kite_sync_positions(State(state): State<Arc<AppState>>) -> (StatusCode, Json<Value>) {
    let (key, tok) = {
        let rt = state.runtime.read().await;
        (
            rt.config.broker.kite_api_key.clone(),
            rt.config.broker.kite_access_token.clone(),
        )
    };
    match fetch_kite_open_positions(&state.http, &key, &tok).await {
        Ok(rows) => {
            let master = state.instruments.read().await.clone();
            let count = {
                let mut rt = state.runtime.write().await;
                let c = rt.sync_kite_positions(&rows, &master);
                rt.push_log("INFO", format!("Synced {c} open sold option trade(s) from Kite."));
                c
            };
            state.force_broadcast().await;
            (StatusCode::OK, Json(json!({ "ok": true, "count": count })))
        }
        Err(err) => (StatusCode::BAD_REQUEST, Json(json!({ "error": err }))),
    }
}

async fn trades_csv(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let trades = { state.runtime.read().await.completed_trades.clone() };
    let mut csv = String::from(
        "id,symbol,contract,side,strike,expiry,days_left,qty,sold_price,closed_price,reason,profit_loss,opening_move_pct,opened_at,closed_at\n",
    );
    for t in trades {
        csv.push_str(&format!(
            "{},{},{},{},{},{},{},{},{:.2},{:.2},{},{:.2},{:.2},{},{}\n",
            t.id,
            t.symbol,
            t.contract_symbol,
            t.option_type.plain_name(),
            t.strike,
            t.expiry_date,
            t.dte_at_entry,
            t.quantity,
            t.entry_price,
            t.exit_price,
            t.exit_reason,
            t.realized_pnl,
            t.entry_gap_pct,
            t.opened_at,
            t.closed_at
        ));
    }
    (
        [
            (header::CONTENT_TYPE, "text/csv; charset=utf-8"),
            (
                header::CONTENT_DISPOSITION,
                "attachment; filename=\"fno_option_trades.csv\"",
            ),
        ],
        csv,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn localhost_origin_and_host_checks_reject_external_sites() {
        assert!(is_valid_local_host("127.0.0.1:7878"));
        assert!(is_valid_local_host("localhost:7878"));
        assert!(!is_valid_local_host("evil.com"));
        assert!(!is_valid_local_host("127.0.0.1.evil.com"));

        assert!(is_valid_local_origin("http://127.0.0.1:7878"));
        assert!(is_valid_local_origin("http://localhost:7878"));
        assert!(!is_valid_local_origin("https://attacker.example"));
    }
}
