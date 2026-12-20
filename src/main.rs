mod brokers;
mod config;
mod env;
mod instruments;
mod models;
mod pricing;
mod server;
mod state;
mod strategy;

use std::net::SocketAddr;
use std::process::Command;
use std::time::Duration;

use crate::brokers::kite::{
    fetch_kite_equity_quotes, fetch_kite_margins, fetch_kite_multi_quotes,
    fetch_kite_open_positions, verify_kite_profile,
};
use crate::brokers::mod_helpers;
use crate::config::{load_or_create_config, save_config};
use crate::env::{apply_env_and_session, load_live_env};
use crate::instruments::InstrumentMaster;
use crate::models::FeedProvider;
use crate::state::AppState;

#[tokio::main]
async fn main() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let mut port: u16 = 7878;
    let mut no_browser = false;
    let mut auto_login_flag = false;
    let args: Vec<String> = std::env::args().collect();
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--no-browser" => no_browser = true,
            "--auto-login" => auto_login_flag = true,
            "--port" if i + 1 < args.len() => {
                if let Ok(p) = args[i + 1].parse::<u16>() {
                    port = p;
                }
                i += 1;
            }
            _ => {}
        }
        i += 1;
    }

    let mut cfg = load_or_create_config();
    let live_env = load_live_env(port);
    let cached_sess = apply_env_and_session(&mut cfg.broker, &live_env);

    let initial_master = InstrumentMaster::load_cached()
        .or_else(InstrumentMaster::load_stale_fallback)
        .unwrap_or_default();
    if !initial_master.stocks.is_empty() {
        if cfg.watchlist.len() <= 25 {
            initial_master.populate_all_fno_stocks(&mut cfg);
            let _ = save_config(&cfg);
        } else {
            initial_master.apply_to_config(&mut cfg);
        }
    }

    let cfg_auto_open_login = (cfg.broker.auto_open_kite_login || auto_login_flag)
        && !cfg.broker.kite_api_key.trim().is_empty();
    let open_login_on_boot = cfg_auto_open_login && cfg.broker.kite_access_token.trim().is_empty();

    let state = AppState::new(cfg, initial_master.clone(), live_env.clone());
    if let Some(sess) = cached_sess {
        state.runtime.write().await.kite_user_name = sess.user_name;
    }

    // Background startup sync: NFO contract master, automatic Kite session verification/sync,
    // initial NSE prices, and 2-year stock suitability analysis.
    {
        let st = std::sync::Arc::clone(&state);
        tokio::spawn(async move {
            // 1. Refresh live NSE + NFO contracts if cache is missing or older than 12 hours
            if InstrumentMaster::load_cached().is_none() {
                if let Ok(fresh) = InstrumentMaster::sync_from_kite(&st.http).await {
                    let count = fresh.stocks.len();
                    let updated_at = fresh.updated_at.clone();
                    *st.instruments.write().await = fresh.clone();
                    let mut rt = st.runtime.write().await;
                    fresh.populate_all_fno_stocks(&mut rt.config);
                    rt.nfo_synced_at = updated_at;
                    rt.nfo_stock_count = count;
                    let _ = save_config(&rt.config);
                    let wl_len = rt.config.watchlist.len();
                    rt.push_log(
                        "INFO",
                        format!("Synced official NSE contract list ({count} F&O stocks, {wl_len} in screener)."),
                    );
                }
            }

            // 2. Verify today's Kite session automatically if token was restored
            let (kite_key, kite_tok, auto_login) = {
                let rt = st.runtime.read().await;
                let b = &rt.config.broker;
                (
                    b.kite_api_key.clone(),
                    b.kite_access_token.clone(),
                    b.auto_open_kite_login,
                )
            };

            let mut kite_valid_today = false;
            if !kite_key.trim().is_empty() && !kite_tok.trim().is_empty() {
                match verify_kite_profile(&st.http, &kite_key, &kite_tok).await {
                    Ok((_, uname)) => {
                        kite_valid_today = true;
                        let margin_res = fetch_kite_margins(&st.http, &kite_key, &kite_tok).await;
                        let pos_res = fetch_kite_open_positions(&st.http, &kite_key, &kite_tok).await;
                        let master = st.instruments.read().await.clone();
                        let mut rt = st.runtime.write().await;
                        rt.kite_user_name = uname.clone();
                        if let Ok(m) = margin_res {
                            rt.config.risk.available_margin_inr = m;
                            rt.push_log("INFO", format!("Restored Kite session ({uname}). Cash: ₹{m:.0}."));
                        }
                        if let Ok(rows) = pos_res {
                            let c = rt.sync_kite_positions(&rows, &master);
                            if c > 0 {
                                rt.push_log("INFO", format!("Synced {c} open short trade(s) from Kite."));
                            }
                        }
                    }
                    Err(e) => {
                        {
                            let mut rt = st.runtime.write().await;
                            rt.config.broker.kite_access_token.clear();
                            rt.kite_user_name.clear();
                            rt.push_log("WARN", format!("Kite sign-in needed for today: {e}"));
                        }
                        st.force_broadcast().await;
                        if (auto_login || auto_login_flag) && !kite_key.trim().is_empty() && !no_browser {
                            let login_url = format!("http://127.0.0.1:{port}/kite/login");
                            #[cfg(target_os = "windows")]
                            let _ = Command::new("cmd").args(["/C", "start", "", &login_url]).spawn();
                            #[cfg(not(target_os = "windows"))]
                            let _ = Command::new("xdg-open").arg(&login_url).spawn();
                        }
                    }
                }
            }

            // 3. Auto-connect Kite live WebSocket feed and fetch initial Kite batch equity quotes
            let broker_now = { st.runtime.read().await.config.broker.clone() };
            if kite_valid_today {
                st.start_feed(FeedProvider::KiteWs, broker_now).await;
                let (watchlist, kite_k, kite_t) = {
                    let rt = st.runtime.read().await;
                    (
                        rt.config.watchlist.clone(),
                        rt.config.broker.kite_api_key.clone(),
                        rt.config.broker.kite_access_token.clone(),
                    )
                };
                if !kite_k.trim().is_empty() && !kite_t.trim().is_empty() {
                    if let Ok(ticks) = fetch_kite_equity_quotes(&st.http, &kite_k, &kite_t, &watchlist).await {
                        if !ticks.is_empty() {
                            mod_helpers::ingest_ticks(&st, ticks).await;
                        }
                    }
                }
            }
            st.force_broadcast().await;
        });
    }

    // Background live option-price poller for open trades (every 5s when Kite is signed in)
    {
        let st = std::sync::Arc::clone(&state);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(5));
            loop {
                ticker.tick().await;
                let (key, tok, syms): (String, String, Vec<String>) = {
                    let rt = st.runtime.read().await;
                    let list = rt
                        .open_positions
                        .iter()
                        .map(|p| p.contract_symbol.clone())
                        .collect();
                    (
                        rt.config.broker.kite_api_key.clone(),
                        rt.config.broker.kite_access_token.clone(),
                        list,
                    )
                };
                if key.trim().is_empty() || tok.trim().is_empty() || syms.is_empty() {
                    continue;
                }
                if let Ok(quotes) = fetch_kite_multi_quotes(&st.http, &key, &tok, &syms).await {
                    if !quotes.is_empty() {
                        {
                            let mut rt = st.runtime.write().await;
                            for (csym, q) in quotes {
                                rt.update_live_option_price(&csym, q.ltp, "Live Kite");
                            }
                        }
                        st.force_broadcast().await;
                    }
                }
            }
        });
    }

    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("Failed to bind local GUI port");
    let url = format!("http://127.0.0.1:{port}");
    println!("F&O Option Seller running at {url}");

    if !no_browser {
        let launch_url = if open_login_on_boot {
            format!("http://127.0.0.1:{port}/kite/login")
        } else {
            url.clone()
        };
        #[cfg(target_os = "windows")]
        let _ = Command::new("cmd").args(["/C", "start", "", &launch_url]).spawn();
        #[cfg(not(target_os = "windows"))]
        let _ = Command::new("xdg-open").arg(&launch_url).spawn();
    }

    axum::serve(listener, server::router(state))
        .await
        .expect("Axum server failed");
}
