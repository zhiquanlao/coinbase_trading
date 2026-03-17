use std::collections::HashMap;
use crate::types::UserOrder;


const NORMALIZE_PRICE_MULTIPLER: f64=100.0;
#[derive(Debug, Clone)]

pub struct Order {
    pub order_id: String,
    pub side: OrderSide,
    pub status: OrderStatus,
    pub price: f64,
    pub size: f64,
    pub filled_size: f64,
    pub post_only:bool,
}
impl From<&UserOrder> for Order {
    fn from(u: &UserOrder) -> Self {
        Self {
            order_id: u.order_id.clone(),
            side: match u.order_side.as_str() {
                "BUY" => OrderSide::Buy,
                "SELL" => OrderSide::Sell,
                _ => OrderSide::Unknown,
            },
            status: match u.status.as_str() {
                "OPEN" => OrderStatus::Open,
                "FILLED" => OrderStatus::Filled,
                "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
                "CANCELLED" => OrderStatus::Cancelled,
                "REJECTED" => OrderStatus::Rejected,
                _ => OrderStatus::Unknown,
            },
            price: u.limit_price.parse().unwrap_or(0.0),
            size: u.leaves_quantity.parse().unwrap_or(0.0),
            filled_size: u.cumulative_quantity.parse().unwrap_or(0.0),
            post_only: u.post_only == "true", 
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]

pub enum OrderSide {
    Buy,
    Sell,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderStatus {
    Open,
    Filled,
    PartiallyFilled,
    Cancelled,
    Rejected,
    Unknown,
}
#[derive(Debug, Default)]
pub struct SelfPosition {
    pub net_position: f64,
    pub avg_entry_price: f64,
}

impl SelfPosition {
    pub fn new() -> Self {
        Self {
            net_position: 0.0,
            avg_entry_price:0.0,
        }
    }
    pub fn apply_fill(&mut self, side: OrderSide, fill_size: f64, fill_price: f64) {
        match side {
            OrderSide::Buy => {
                let cost = self.net_position * self.avg_entry_price + fill_size * fill_price;
                self.net_position += fill_size;
                self.avg_entry_price = cost / self.net_position.max(1e-8);
            }
            OrderSide::Sell => {
                self.net_position -= fill_size;
                if self.net_position.abs() < 1e-8 {
                    self.avg_entry_price = 0.0;
                }
            }
            OrderSide::Unknown => {}
        }
    }
}



#[derive(Debug, Default)]
pub struct OrderManager {
    pub active_orders: HashMap<String, Order>, // keyed by order_id
    pub price_index: HashMap<(u64, OrderSide), Vec<String>>,      // (price, side) -> order_id
}
impl OrderManager {
    pub fn new() -> Self {
        Self {
            active_orders: HashMap::new(),
            price_index:HashMap::new(),
        }
    }
    pub fn handle_user_order(
        &mut self,
        order: Order,
        self_position: &mut SelfPosition,
    ) {
        // Update position if filled or partially filled
        if order.status == OrderStatus::Filled || order.status == OrderStatus::PartiallyFilled {
            self_position.apply_fill(order.side.clone(), order.filled_size, order.price);
        }

        // Update open order tracking
        match order.status {
            OrderStatus::Open => {
                self.active_orders.insert(order.order_id.clone(), order.clone());

                let key = (normalize_price(order.price), order.side);
                self.price_index.entry(key).or_default().push(order.order_id.clone());
            }
            OrderStatus::Cancelled | OrderStatus::Filled | OrderStatus::Rejected => {
                self.active_orders.remove(&order.order_id);
                let price_key = (normalize_price(order.price), order.side);
                self.price_index.remove(&price_key);
            }
            _ => {}
        }
    }
}
fn normalize_price(price: f64) -> u64 {
    (price * NORMALIZE_PRICE_MULTIPLER).round() as u64  // use 1e4 or 1e2 depending on tick size
}