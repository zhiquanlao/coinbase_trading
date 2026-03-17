use anyhow::Result;
use tokio;
use tokio::task::coop::has_budget_remaining;
use std::collections::VecDeque;
const MAX_SNAPSHOTS: usize = 50;
use crate::orderbook::OrderBookSnapshot;
use crate::types::{CoinbaseMessage,Event};
use std::io::{stdout, Write};
mod coinbase_connector;
mod types;
mod orderbook;
mod rest_snapshot;
mod order;
mod order_posting;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use futures_util::{SinkExt, StreamExt};
use crate::order::{OrderManager, SelfPosition, Order};
use serde_json::json;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::sync::RwLock;
use tokio::time::{sleep, Duration,Instant};
use crate::order_posting::CoinbaseClient;
const LOG_EPSILON: f32 = 1e-8;
const MAX_TRADE_SIZE: f64 = 399.0;
use onnxruntime::environment::Environment;
use onnxruntime::LoggingLevel;
use onnxruntime::GraphOptimizationLevel;
use onnxruntime::{
    ndarray::{Array2, Array3, Axis},
    tensor::OrtOwnedTensor,
    session::Session,
};
enum OnMessageResult {
    Continue,
    Reconnect,
}
use std::fs::OpenOptions;
use chrono::{Timelike, Utc};

fn log_prediction_line(
    file_path: &str,
    best_bid: f64,
    best_ask: f64,
    label: u8,
    confs: &[f32],
) -> std::io::Result<()> {
    let timestamp = Utc::now().timestamp_millis();
    let line = format!(
        "{},{:.2},{:.2},{},{:.4},{:.4},{:.4}\n",
        timestamp,
        best_bid,
        best_ask,
        label,
        confs.get(0).copied().unwrap_or(0.0),
        confs.get(1).copied().unwrap_or(0.0),
        confs.get(2).copied().unwrap_or(0.0),
    );

    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open("predictions.log")?;

    file.write_all(line.as_bytes())?;
    Ok(())
}
const MODEL_PATH: &str = "src/model_patched.onnx";
#[tokio::main]
async fn main() -> Result<()> {
    let products = ["BTC-PERP-INTX"];
    println!("🚀 Starting Coinbase multi-channel connector...");

    // Initialize ONNX Runtime
    let env = Box::leak(Box::new(
        Environment::builder()
            .with_name("onnx-eval")
            .with_log_level(LoggingLevel::Warning)
            .build()?,
    ));
    let mut session = env
        .new_session_builder()?
        .with_optimization_level(GraphOptimizationLevel::All)?
        .with_number_threads(1)?
        .with_model_from_file(MODEL_PATH)?;

    let mut session = Arc::new(Mutex::new(session));

    let mut last_sequence_num = 0;
    let mut orderbook = OrderBookSnapshot::new();
    let mut snapshot_buffer: VecDeque<OrderBookSnapshot> = VecDeque::with_capacity(MAX_SNAPSHOTS);
    let mut coinbase_client = CoinbaseClient::new().await?;
    let mut order_manager =OrderManager::new();
    let mut self_position = SelfPosition::new();
    let mut last_trade_sequence_num: u64 = 0;
    let mut cumulative_trade_volume: f64 = 0.0;
    let mut reach_max_trade_size:bool = false;
    let mut last_update_orderbook: u64 = 0;
    loop {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

        // (Re)connect to Coinbase user feed
        coinbase_connector::connect_to_coinbase(&products, tx).await?;

        while let Some(msg) = rx.recv().await {
            let result = on_message(
                msg,
                &mut orderbook,
                &mut snapshot_buffer,
                &mut last_sequence_num,
                &mut order_manager,
                &mut self_position,
                &mut coinbase_client,
                session.clone(),
                &mut last_trade_sequence_num,
                &mut cumulative_trade_volume,
                &mut last_update_orderbook,
                &mut reach_max_trade_size,
            )
            .await;

            if matches!(result, OnMessageResult::Continue){ //everything is fine
            }
            else {
                eprintln!("🔁 Reconnecting due to sequence gap...");
                break; // break inner loop to reconnect
            }
        }

        last_sequence_num = 0; // Reset sequence number for next connection
        last_trade_sequence_num = 0; // Reset trade sequence number
        // If we reach here, it means the connection was lost or a sequence gap was detected
        // sleep a bit before reconnecting
        tokio::time::sleep(Duration::from_millis(1)).await;
    }


    Ok(())

}
pub async fn on_message(
    msg: CoinbaseMessage,
    snapshot: &mut OrderBookSnapshot,
    snapshot_buffer: &mut VecDeque<OrderBookSnapshot>,
    last_sequence_num: &mut u64,
    order_manager: &mut OrderManager,
    self_position: &mut SelfPosition,
    coinbase_client: &mut CoinbaseClient,
    session: Arc<Mutex<Session<'static>>>,
    last_trade_sequence_num: &mut u64,
    cumulative_trade_volume: &mut f64,
    last_update_orderbook: &mut u64,
    reach_max_trade_size: &mut bool,
) -> OnMessageResult {

    //validate sequence number
    if *last_sequence_num == 0 && msg.sequence_num == 0 {
        // first message, OK
    } else if msg.sequence_num != *last_sequence_num + 1 && *last_sequence_num < msg.sequence_num {
        eprintln!(
            "⚠️ Sequence gap detected! Expected {}, got {}",
            *last_sequence_num + 1,
            msg.sequence_num
        );
        return OnMessageResult::Reconnect;
    }
    *last_sequence_num = msg.sequence_num;
    //println!("{:?}",msg);
    match msg.channel.as_str() {
        "l2_data" => {
            //println!("{:?}",snapshot);
            update_orderbook(msg, snapshot, snapshot_buffer,last_update_orderbook);
            *last_update_orderbook += 1;
            if snapshot_buffer.len() >= MAX_SNAPSHOTS && *last_update_orderbook % 3 == 0 {
                let mut session_guard = session.lock().await; // this is a MutexGuard<'_, Session<'static>>
                if let Ok((label, confs)) = predict_price_movement(&mut *session_guard, snapshot_buffer, 50) {

                    // let best_bid = snapshot.bids.first().map(|(p, _)| *p).unwrap_or(0.0);
                    // let best_ask = snapshot.asks.first().map(|(p, _)| *p).unwrap_or(0.0);

                    // if let Err(err) = log_prediction_line("predictions.log", best_bid, best_ask, label, &confs) {
                    //     eprintln!("❌ Failed to log prediction: {:?}", err);
                    // }


                    //Make a trade decision based on the prediction
                    let now = Utc::now();
                    let minute_of_day = now.hour() * 60 + now.minute();
                    let is_funding_window =
                        (minute_of_day >= 715 && minute_of_day <= 725) || (minute_of_day >= 5 && minute_of_day <= 15);

                    // 🛑 1. Don't trade during funding window if flat
                    if self_position.net_position == 0.0 && is_funding_window {
                        return OnMessageResult::Continue;
                    }

                    // 🛑 2. Must wait at least 30 messages since last trade, unless just reconnected
                    if *last_trade_sequence_num != 0 && (*last_sequence_num - *last_trade_sequence_num < 30) {
                        return OnMessageResult::Continue;
                    }

                    // 🛑 3. Stop if we’ve hit total max trade size
                    if *cumulative_trade_volume >= MAX_TRADE_SIZE {
                        println!("❌ Reached max trade size of {}. Closing position. Total trade size is: {}", MAX_TRADE_SIZE,*cumulative_trade_volume);
                        if ! *reach_max_trade_size {
                            if let Err(err) = coinbase_client.close_position("BTC-PERP-INTX").await {
                                eprintln!("❌ Failed to close position: {:?}", err);
                            }
                            else{        
                                *reach_max_trade_size = true;
                            }
                        }
                        return OnMessageResult::Continue;
                    }
                    // ✅ Label-based trade decision
                    let (side, raw_size) = match label {
                        0 if confs.get(0).copied().unwrap_or(0.0) > 0.5 => {
                            if self_position.net_position < 0.0 {
                                // already short
                                return OnMessageResult::Continue;
                            }
                            let size = if self_position.net_position > 0.0 {
                                self_position.net_position
                            } else {
                                0.0035
                            };
                            ("SELL", size)
                        }
                        2 if confs.get(2).copied().unwrap_or(0.0) > 0.5 => {
                            if self_position.net_position > 0.0 {
                                // already long
                                return OnMessageResult::Continue;
                            }
                            let size = if self_position.net_position < 0.0 {
                                -self_position.net_position
                            } else {
                                0.0035
                            };
                            ("BUY", size)
                        }
                        _ => return OnMessageResult::Continue,
                    };

                    // ✅ Post the order
                    let size_str = format!("{:.6}", raw_size);
                    if size_str.parse::<f64>().unwrap_or(0.0) <= 0.0000001 {
                        eprintln!("❌ Invalid trade size: {}", size_str);
                        return OnMessageResult::Continue;
                    }
                    if let Ok(order_id) = coinbase_client
                        .post_market_order_nowait("BTC-PERP-INTX", side, &size_str)
                        .await
                    {
                        *last_trade_sequence_num = *last_sequence_num;
                        *cumulative_trade_volume += raw_size;
                        println!("✅ Order posted: {side} {size_str}, id={order_id}");
                    }
                }
                else {
                    eprintln!("❌ Prediction failed");
                    eprintln!("snapshot_buffer: {:?}", snapshot_buffer);
                }
            }
        }
        "user" => {
            update_order_and_pos(msg, order_manager, self_position);
            println!("order_manager: {:?}",order_manager);
            println!("self_position: {:?}",self_position);
        }
        _ => {}
    }

    OnMessageResult::Continue
}

fn update_orderbook(msg: CoinbaseMessage,
    snapshot: &mut OrderBookSnapshot,
    snapshot_buffer: &mut VecDeque<OrderBookSnapshot>,last_update_orderbook: &mut u64) {
        snapshot.apply_message(&msg);
        if *last_update_orderbook %3 == 0  {
            snapshot_buffer.push_back(snapshot.clone());
        }
        if snapshot_buffer.len() > MAX_SNAPSHOTS {
            snapshot_buffer.pop_front();
            //println!("{:?}",snapshot_buffer);
        }

}

fn update_order_and_pos(msg: CoinbaseMessage,order_manager: &mut OrderManager,
    self_position: &mut SelfPosition,) {
    for event in msg.parse_events() {
        if let Event::User { orders, .. } = event {
            for user_order in orders {
                let order: Order = (&user_order).into(); // Convert UserOrder to internal Order
                order_manager.handle_user_order(order, self_position);
            }
        }
    }
}



pub fn predict_price_movement(
    session: &mut Session, // not mutable in onnxruntime!
    snapshots: &VecDeque<OrderBookSnapshot>,
    dim: usize,
) -> anyhow::Result<(u8, Vec<f32>)> {
    if snapshots.len() < dim {
        anyhow::bail!("Not enough snapshots to run prediction (need at least {}).", dim);
    }

    // Output tensor shape: [1, 40, dim]
    let mut input = Array2::<f32>::zeros((40, dim));

    for (t, snap) in snapshots.iter().rev().take(dim).collect::<Vec<_>>().into_iter().rev().enumerate() {
        let mut row = [0.0f32; 40];

        for i in 0..10 {
            // bid price
            if i < snap.bids.len() {
                row[i * 2] = snap.bids[i].0 as f32;
                row[i * 2 + 1] = (snap.bids[i].1 as f32 + LOG_EPSILON).ln();  // ⬅ log-transform size
            }

            // ask price
            if i < snap.asks.len() {
                row[20 + i * 2] = snap.asks[i].0 as f32;
                row[20 + i * 2 + 1] = (snap.asks[i].1 as f32 + LOG_EPSILON).ln();  // ⬅ log-transform size
            }
        }

        for (i, val) in row.iter().enumerate() {
            input[[i, t]] = *val;
        }
    }


    // Shape: [1, 40, 50]
    let input_tensor: Array3<f32> = input.insert_axis(Axis(0));
    let input_tensor_values = vec![input_tensor];

    // Run ONNX prediction
    //let outputs: Vec<OrtOwnedTensor<f32, _>> = session.run(input_tensor_values)?;
    let outputs: Vec<OrtOwnedTensor<f32, _>> = session.run(input_tensor_values.clone())?;
    let output = outputs[0].view();
    let (label, confs) = if output.ndim() == 1 {
        let prob = softmax(output.as_slice().unwrap());
        if prob.is_empty() {
            eprintln!("⚠️ ONNX model returned empty probability vector");
            eprintln!("prob: {:?}", prob);
            eprintln!("input_tensor_values: {:?}", input_tensor_values);
            anyhow::bail!("ONNX model returned empty probability vector");
        }
        (argmax(&prob) as u8, prob)
    } else {
        let row = output.index_axis(Axis(0), 0);
        let prob = softmax(row.as_slice().unwrap());
        if prob.is_empty() {
            anyhow::bail!("ONNX model returned empty probability vector");
        }
        (argmax(&prob) as u8, prob)
    };

    Ok((label, confs))
}

fn softmax(xs: &[f32]) -> Vec<f32> {
    let max = xs.iter().cloned().fold(f32::NEG_INFINITY, f32::max);
    let exps: Vec<f32> = xs.iter().map(|x| (x - max).exp()).collect();
    let sum: f32 = exps.iter().sum();
    exps.into_iter().map(|x| x / sum).collect()
}

fn argmax(xs: &[f32]) -> usize {
    if xs.is_empty() {
        eprintln!("⚠️ argmax called on empty slice");
        return 0;
    }

    xs.iter()
        .enumerate()
        .max_by(|a, b| a.1.partial_cmp(b.1).unwrap_or(std::cmp::Ordering::Equal))
        .map(|(idx, _)| idx)
        .unwrap_or(0)
}
