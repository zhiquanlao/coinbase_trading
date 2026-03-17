use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use tokio::{select, time::{interval, Duration}};
use futures_util::{StreamExt, SinkExt};
use anyhow::Result;
use serde_json::json;
use tokio::sync::mpsc::UnboundedSender;
use crate::orderbook::{OrderBookSnapshot, DEPTH,compare_book};
use crate::types::{CoinbaseMessage, Event, OrderBookRawUpdate};
use std::{collections::VecDeque, sync::{Arc, Mutex}};
use crate::rest_snapshot::fetch_rest_snapshot;
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use p256::ecdsa::{SigningKey, signature::Signer};
use p256::pkcs8::DecodePrivateKey;
use sec1::DecodeEcPrivateKey;
use serde::Serialize;
use time::{OffsetDateTime};
use p256::pkcs8::EncodePrivateKey;


// Set these environment variables before running:
// COINBASE_KEY_NAME=organizations/<org-id>/apiKeys/<key-id>
// COINBASE_KEY_SECRET=<EC private key in PEM format, with literal \n for newlines>
pub async fn connect_to_level2(
    symbols: &[&str],jwt:String,
    tx: UnboundedSender<CoinbaseMessage>,
) -> Result<()> {

    let url = "wss://advanced-trade-ws.coinbase.com";
    let (ws_stream, _) = connect_async(url).await?;
    let (mut write, mut read) = ws_stream.split();

    let msg = json!({
        "type": "subscribe",
        "channel": "level2",
        "product_ids": symbols,
        "jwt":jwt,
    });
    write.send(Message::Text(msg.to_string().into())).await?;
    println!("📡 Subscribed to level2 for {:?}", symbols);

    while let Some(msg) = read.next().await {
        if let Ok(Message::Text(txt)) = msg {
            //println!("{:?}",txt);
            if let Ok(parsed) = serde_json::from_str::<CoinbaseMessage>(&txt) {
                //println!("message sent to main.rs");
                if tx.send(parsed).is_err() {
                    println!("Receiver dropped — exiting task");
                    return Ok(());
                }
            }
        }
    };

    Ok(())
}

pub async fn connect_to_coinbase(
    product_ids: &[&str],
    tx: UnboundedSender<CoinbaseMessage>,
) -> Result<()> {
    let products: Arc<Vec<String>> = Arc::new(product_ids.iter().map(|s| s.to_string()).collect());
    let jwt = create_jwt()?;
    //let jwt="abc".to_string();
    //println!("{jwt}");


    // Level2
    {
        let tx = tx.clone();
        let jwt = jwt.clone();
        let products = Arc::clone(&products);
        tokio::spawn(async move {
            let ids: Vec<&str> = products.iter().map(String::as_str).collect();
            if let Err(e) = connect_to_level2(&ids, jwt, tx).await {
                eprintln!("❌ Level2 connection error: {:?}", e);
            }
        });
    }

    // // Trade
    // {
    //     let tx = tx.clone();
    //     let jwt = jwt.clone();
    //     let products = Arc::clone(&products);
    //     tokio::spawn(async move {
    //         let ids: Vec<&str> = products.iter().map(String::as_str).collect();
    //         if let Err(e) = connect_to_trade(&ids, jwt, tx).await {
    //             eprintln!("❌ Trade connection error: {:?}", e);
    //         }
    //     });
    // }

    // User
    {
        let tx = tx.clone();
        let jwt = jwt.clone();
        let products = Arc::clone(&products);
        tokio::spawn(async move {
            let ids: Vec<&str> = products.iter().map(String::as_str).collect();
            if let Err(e) = connect_to_user(&ids, jwt, tx).await {
                eprintln!("❌ User connection error: {:?}", e);
            }
        });
    }

    Ok(())
}




#[derive(Serialize)]
struct Claims<'a> {
    sub: &'a str,
    iss: &'a str,
    nbf: u64,
    exp: u64,
}

pub async fn connect_to_trade(
    product_ids: &[&str],jwt:String,
    tx: UnboundedSender<CoinbaseMessage>,
) -> anyhow::Result<()> {
    let url = "wss://advanced-trade-ws.coinbase.com";
    let (ws_stream, _) = connect_async(url).await?;
    let (mut write, mut read) = ws_stream.split();
    // Send subscription
    let subscribe_msg = json!({
        "type": "subscribe",
        "channel": "market_trades",
        "product_ids": product_ids,
        "jwt": jwt,
    });
    write.send(Message::Text(subscribe_msg.to_string().into())).await?;
    println!("✅ Subscribed to market_trades for {:?}", product_ids);

    // Start reading messages
    while let Some(msg) = read.next().await {
        if let Ok(Message::Text(txt)) = msg {
            //println!("{:?}",txt);
            match serde_json::from_str::<CoinbaseMessage>(&txt) {
                Ok(parsed) => {
                    if tx.send(parsed).is_err() {
                        println!("❌ Receiver dropped — exiting trade task");
                        break;
                    }
                }
                Err(e) => {
                    eprintln!("⚠️ Failed to parse message: {}", e);
                }
            }
        }
    }

    Ok(())
}

pub async fn connect_to_user(
    product_ids: &[&str],
    jwt: String,
    tx: UnboundedSender<CoinbaseMessage>,
) -> anyhow::Result<()> {
    let url = "wss://advanced-trade-ws-user.coinbase.com";
    let (ws_stream, _) = connect_async(url).await?;
    let (mut write, mut read) = ws_stream.split();

    let subscribe_msg = json!({
        "type": "subscribe",
        "channel": "user",
        "product_ids": product_ids,
        "jwt": jwt,
    });

    write.send(Message::Text(subscribe_msg.to_string().into())).await?;
    println!("✅ Subscribed to user channel for {:?}", product_ids);

    while let Some(msg) = read.next().await {
        if let Ok(Message::Text(txt)) = msg {
            match serde_json::from_str::<CoinbaseMessage>(&txt) {
                Ok(parsed) => {
                    if tx.send(parsed).is_err() {
                        println!("❌ Receiver dropped — exiting user task");
                        break;
                    }
                }
                Err(e) => {
                    eprintln!("⚠️ Failed to parse message: {}", e);
                }
            }
        }
    }

    Ok(())
}

pub fn create_jwt() -> anyhow::Result<String> {
    let key_name = std::env::var("COINBASE_KEY_NAME")
        .map_err(|_| anyhow::anyhow!("COINBASE_KEY_NAME environment variable not set"))?;
    let key_secret_raw = std::env::var("COINBASE_KEY_SECRET")
        .map_err(|_| anyhow::anyhow!("COINBASE_KEY_SECRET environment variable not set"))?;
    let key_secret = key_secret_raw.replace("\\n", "\n");

    let now = OffsetDateTime::now_utc().unix_timestamp() as u64;
    let claims = Claims {
        sub: Box::leak(key_name.clone().into_boxed_str()),
        iss: "cdp",
        nbf: now,
        exp: now + 120,
    };

    let signing_key = SigningKey::from_sec1_pem(&key_secret)?;
    let der_bytes = signing_key.to_pkcs8_der()?;
    let encoding_key = EncodingKey::from_ec_der(der_bytes.as_bytes());

    let mut header = Header::new(Algorithm::ES256);
    header.kid = Some(key_name);

    let token = encode(&header, &claims, &encoding_key)?;
    Ok(token)
}