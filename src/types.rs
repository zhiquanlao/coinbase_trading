use serde::Deserialize;
use chrono::{DateTime, Utc};


#[derive(Debug, Deserialize)]
pub struct CoinbaseMessage {
    pub channel: String,
    pub client_id: Option<String>,
    pub timestamp: String,
    pub sequence_num: u64,
    pub events: Vec<serde_json::Value>,  // temporarily hold untyped events
}
impl CoinbaseMessage {
    pub fn parse_events(&self) -> Vec<Event> {
        self.events.iter().map(|raw| {
            let event_type = raw.get("type").and_then(|v| v.as_str()).unwrap_or("").to_string();

            match self.channel.as_str() {
                "l2_data" => {
                    let product_id = raw.get("product_id").and_then(|v| v.as_str()).unwrap_or("").to_string();
                    let updates = raw.get("updates")
                        .and_then(|v| serde_json::from_value::<Vec<Level2Update>>(v.clone()).ok())
                        .unwrap_or_default();

                    Event::Level2 {
                        product_id,
                        updates,
                        event_type,
                    }
                },
                "market_trades" => {
                    let trades = raw.get("trades")
                        .and_then(|v| serde_json::from_value::<Vec<Trade>>(v.clone()).ok())
                        .unwrap_or_default();

                    Event::Trade {
                        trades,
                        event_type,
                    }
                },
                "subscriptions" => {
                    let subs = raw.get("subscriptions")
                        .and_then(|v| serde_json::from_value::<Vec<Subscription>>(v.clone()).ok())
                        .unwrap_or_default();
                    Event::Subscriptions { subscriptions: subs }
                },
                "user" => {

                        let orders = raw.get("orders")
                            .and_then(|v| serde_json::from_value::<Vec<UserOrder>>(v.clone()).ok())
                            .unwrap_or_default();

                        let positions = raw.get("positions")
                            .and_then(|v| serde_json::from_value::<Vec<Positions>>(v.clone()).ok())
                            .unwrap_or_default();

                        Event::User {
                            orders,
                            positions,
                            event_type,
                        }
                    },
                _ => Event::Unknown,
            }
        }).collect()
    }
}
#[derive(Debug, Clone)]
pub enum Event {
    Level2 {
        product_id: String,
        updates: Vec<Level2Update>,
        event_type: String,
    },
    Trade {
        trades: Vec<Trade>,
        event_type: String,
    },
    Subscriptions {
        subscriptions: Vec<Subscription>,
    },
    User {
        orders: Vec<UserOrder>,
        positions: Vec<Positions>,
        event_type: String,
    },
    Unknown,
}



#[derive(Debug, Deserialize, Clone)]
pub struct Level2Update {
    pub side: String, // "bid" or "offer"
    pub event_time: String, // ISO timestamp
    pub price_level: String,
    pub new_quantity: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Trade {
    pub trade_id: String,
    pub product_id: String,
    pub price: String,
    pub size: String,
    pub side: String, // "BUY" or "SELL"
    pub time: String, // ISO8601 timestamp
}

#[derive(Debug, Deserialize,Clone)]
pub struct Subscription {
    pub user: String,
}
#[derive(Debug, Clone, Deserialize)]
pub struct UserOrder {
    pub avg_price: String,
    pub cancel_reason: Option<String>,
    pub client_order_id: String,
    pub completion_percentage: String,
    pub contract_expiry_type: String,
    pub cumulative_quantity: String,
    pub filled_value: String,
    pub leaves_quantity: String,
    pub limit_price: String,
    pub number_of_fills: String,
    pub order_id: String,
    pub order_side: String,
    pub order_type: String,
    pub outstanding_hold_amount: String,
    pub post_only: String,
    pub product_id: String,
    pub product_type: String,
    pub reject_reason: Option<String>,
    pub retail_portfolio_id: String,
    pub risk_managed_by: String,
    pub status: String,
    pub stop_price: String,
    pub time_in_force: String,
    pub total_fees: String,
    pub total_value_after_fees: String,
    pub trigger_status: String,
    pub creation_time: String,
    pub end_time: String,
    pub start_time: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct Positions {
    #[serde(default)]
    pub perpetual_futures_positions: Vec<PerpetualPosition>,

    #[serde(default)]
    pub expiring_futures_positions: Vec<ExpiringPosition>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PerpetualPosition {
    pub product_id: String,
    pub portfolio_uuid: String,
    pub vwap: String,
    pub entry_vwap: String,
    pub position_side: String,
    pub margin_type: String,
    pub net_size: String,
    pub buy_order_size: String,
    pub sell_order_size: String,
    pub leverage: String,
    pub mark_price: String,
    pub liquidation_price: String,
    pub im_notional: String,
    pub mm_notional: String,
    pub position_notional: String,
    pub unrealized_pnl: String,
    pub aggregated_pnl: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ExpiringPosition {
    pub product_id: String,
    pub side: String,
    pub number_of_contracts: String,
    pub realized_pnl: String,
    pub unrealized_pnl: String,
    pub entry_price: String,
}
#[derive(Debug, Clone)]
pub struct OrderBookRawUpdate {
    pub product_id: String,
    pub side: String,        // "bid" or "offer"
    pub price_level: f64,
    pub new_quantity: f64,
    pub event_time: u64,     // converted to unix ms
}
impl OrderBookRawUpdate {
    pub fn from_level2(u: &Level2Update, product_id: &str) -> Self {
        let price_level = u.price_level.parse().unwrap_or(0.0);
        let new_quantity = u.new_quantity.parse().unwrap_or(0.0);
        let event_time = parse_iso_utc_millis(&u.event_time).unwrap_or(0);
        //let event_time = &u.event_time;
        OrderBookRawUpdate {
            product_id: product_id.to_string(),
            side: u.side.clone(),
            price_level,
            new_quantity,
            event_time,
        }
    }
}


fn parse_iso_utc_millis(iso: &str) -> Option<u64> {
    DateTime::parse_from_rfc3339(iso)
        .ok()
        .map(|dt| dt.timestamp_millis() as u64)
}