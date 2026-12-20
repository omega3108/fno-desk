pub mod kite;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderResult {
    pub order_id: String,
    pub status: String,
    pub message: String,
}

#[derive(Debug, Clone)]
pub struct KiteOrderReq {
    pub contract_symbol: String,
    pub is_sell_open: bool,
    pub quantity: u32,
    pub price: f64,
}

pub mod mod_helpers {
    use std::sync::Arc;

    use crate::models::Tick;
    use crate::state::AppState;

    /// Ingest live WebSocket ticks into the screener & position alert monitor.
    /// NEVER auto-places orders: signals wait for confirmation in the pop-up dialog.
    pub async fn ingest_ticks(state: &Arc<AppState>, ticks: Vec<Tick>) {
        let master = state.instruments.read().await.clone();
        let mut rt = state.runtime.write().await;
        for t in ticks {
            rt.on_tick(t, Some(&master));
        }
    }
}
