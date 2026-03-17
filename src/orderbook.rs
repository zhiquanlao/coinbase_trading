pub const DEPTH: usize = 15;
use crate::types::{CoinbaseMessage, Event, OrderBookRawUpdate};


#[derive(Clone, Debug)]
pub struct OrderBookSnapshot {
    pub bids: Vec<(f64, f64)>,  // (price, size)
    pub asks: Vec<(f64, f64)>,
    pub timestamp: u64,
}
pub fn compare_book(ws: &[(f64, f64)], rest: &[(f64, f64)], tol: f64) -> bool {
    if ws.len() != rest.len() {
        return false;
    }
    ws.iter()
        .zip(rest.iter())
        .all(|((p1, s1), (p2, s2))| (p1 - p2).abs() < tol && (s1 - s2).abs() < tol)
}
impl OrderBookSnapshot {
    pub fn new() -> Self {
        Self {
            bids: Vec::new(),
            asks: Vec::new(),
            timestamp: 0,
        }
    }
    pub fn apply_single_update(&mut self, update: &OrderBookRawUpdate) {
        // Convert "bid" or "offer" into the corresponding side of the book
        //println!("Inside apply_single_update");
        let side = update.side.to_lowercase();
        let book = if side == "bid" {
            &mut self.bids
        } else if side == "offer" {
            &mut self.asks
        } else {
            // Ignore unknown sides
            return;
        };
    
        // Remove the price level if it already exists
        // This handles both "replace with new quantity" and "delete if size = 0"
        if let Some(pos) = book.iter().position(|(price, _)| *price == update.price_level) {
            book.remove(pos);
        }
    
        // If new_quantity > 0, reinsert this price level with the new size
        // This handles the "add/update" case
        if update.new_quantity > 0.0 {
            book.push((update.price_level, update.new_quantity));
        }
    
        // Sort the book: bids descending, asks ascending
        if side == "bid" {
            book.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap());
        } else {
            book.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
        }
    
        // Truncate the book to the top DEPTH levels (e.g., 10)
        if book.len() > DEPTH {
            book.truncate(DEPTH);
        }
    
        // Update timestamp to the latest seen update
        self.timestamp = update.event_time;
    }
    pub fn apply_event(&mut self, event: &Event) {
        match event {
            Event::Level2 { product_id, updates, event_type } => {
                if event_type == "snapshot" {
                    self.reset();
                }
    
                for u in updates {
                    let parsed = OrderBookRawUpdate::from_level2(u, product_id);
                    self.apply_single_update(&parsed);
                }
            }
            _ => {} // ignore other events
        }
    }
    pub fn apply_message(&mut self, msg: &CoinbaseMessage) {
        if msg.channel != "l2_data" {
            return;  // ignore market_trades, user, etc.
        }
        for event in msg.parse_events() {
            self.apply_event(&event);
        }
    }
    pub fn reset(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.timestamp = 0;
    }
    pub fn get_bid_price(&self, i: usize) -> Option<f64> {
        self.bids.get(i - 1).map(|(p, _)| *p)
    }

    // pub fn get_ask_price(&self, i: usize) -> Option<f64> {
    //     self.asks.get(i - 1).map(|(p, _)| *p)
    // }

    // pub fn get_bid_size(&self, i: usize) -> Option<f64> {
    //     self.bids.get(i - 1).map(|(_, s)| *s)
    // }

    // pub fn get_ask_size(&self, i: usize) -> Option<f64> {
    //     self.asks.get(i - 1).map(|(_, s)| *s)
    // }

    // pub fn get_mid(&self)->f64 {
    //     (bids[0].0+asks[0].0)/2.0
    // }
    // pub fn get_micro_price(&self)->f64 {
    //     let (bp, bs) = self.bids[0];
    //     let (ap, as_) = self.asks[0];
    //     (bp * as_ + ap * bs) / (bs + as_)
    // }
    // pub fn get_imbalance(&self) -> f64 {
    //     let bs = self.bids[0].1;
    //     let as_ = self.asks[0].1;
    //     bs / (bs + as_)
    // }
    // pub fn get_spread(&self) -> f64 {
    //     asks[0].0-bids[0].0
    // }
}
