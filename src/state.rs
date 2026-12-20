use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{broadcast, Mutex, RwLock};
use tokio::task::JoinHandle;

use crate::brokers::kite;
use crate::config::{AppConfig, BrokerConfig};
use crate::env::LiveEnv;
use crate::instruments::InstrumentMaster;
use crate::models::{FeedProvider, FeedStatus};
use crate::strategy::EngineRuntime;

pub struct FeedHandle {
    pub task: JoinHandle<()>,
}

pub struct AppState {
    pub runtime: RwLock<EngineRuntime>,
    pub instruments: RwLock<InstrumentMaster>,
    pub live_env: LiveEnv,
    pub desk_token: String,
    pub http: reqwest::Client,
    pub ws_tx: broadcast::Sender<String>,
    pub feed_handle: Mutex<Option<FeedHandle>>,
    pub order_lock: Mutex<()>,
    pub last_broadcast: Mutex<Instant>,
}

impl AppState {
    pub fn new(config: AppConfig, instruments: InstrumentMaster, live_env: LiveEnv) -> Arc<Self> {
        let (ws_tx, _) = broadcast::channel(64);
        let http = reqwest::Client::builder()
            .user_agent("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36")
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());

        let desk_token = format!(
            "{:016x}{:016x}",
            rand::random::<u64>(),
            rand::random::<u64>()
        );

        let mut rt = EngineRuntime::new(config);
        rt.nfo_synced_at = instruments.updated_at.clone();
        rt.nfo_stock_count = instruments.stocks.len();

        Arc::new(Self {
            runtime: RwLock::new(rt),
            instruments: RwLock::new(instruments),
            live_env,
            desk_token,
            http,
            ws_tx,
            feed_handle: Mutex::new(None),
            order_lock: Mutex::new(()),
            last_broadcast: Mutex::new(Instant::now() - Duration::from_secs(5)),
        })
    }

    pub async fn broadcast_snapshot(&self) {
        {
            let mut last = self.last_broadcast.lock().await;
            if last.elapsed() < Duration::from_millis(220) {
                return;
            }
            *last = Instant::now();
        }
        self.force_broadcast().await;
    }

    pub async fn force_broadcast(&self) {
        if self.ws_tx.receiver_count() == 0 {
            return;
        }
        let snap = self.runtime.read().await.snapshot();
        if let Ok(json) = serde_json::to_string(&snap) {
            let _ = self.ws_tx.send(json);
        }
    }

    pub async fn stop_feed(self: &Arc<Self>) {
        let mut guard = self.feed_handle.lock().await;
        if let Some(h) = guard.take() {
            h.task.abort();
        }
        let mut rt = self.runtime.write().await;
        rt.feed_status = FeedStatus::Disconnected;
    }

    pub async fn start_feed(self: &Arc<Self>, provider: FeedProvider, broker: BrokerConfig) {
        self.stop_feed().await;
        let merged = {
            let mut rt = self.runtime.write().await;
            rt.config.broker.active_feed = FeedProvider::KiteWs;
            rt.config.broker.persist_secrets = broker.persist_secrets;
            rt.config.broker.auto_open_kite_login = broker.auto_open_kite_login;
            if !broker.kite_api_key.trim().is_empty() {
                rt.config.broker.kite_api_key = broker.kite_api_key.trim().to_string();
            }
            if !broker.kite_api_secret.trim().is_empty() {
                rt.config.broker.kite_api_secret = broker.kite_api_secret.trim().to_string();
            }
            if !broker.kite_access_token.trim().is_empty() {
                rt.config.broker.kite_access_token = broker.kite_access_token.trim().to_string();
            }
            rt.config.broker.clone()
        };

        let _ = provider;
        let state = Arc::clone(self);
        let task = tokio::spawn(async move {
            kite::run_kite_ws(state, merged).await;
        });

        *self.feed_handle.lock().await = Some(FeedHandle { task });
        self.force_broadcast().await;
    }
}
