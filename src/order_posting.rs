use serde_json::json;
use p256::ecdsa::{SigningKey};
use sec1::DecodeEcPrivateKey;
use p256::pkcs8::EncodePrivateKey;
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use time::OffsetDateTime;
use serde::Serialize;
//use reqwest::{Client, StatusCode};
use std::time::{Duration, Instant};
use hyper::{Body, Client, Method, Request};
use std::sync::Arc;
use hyper_tls::HttpsConnector;
// Set these environment variables before running:
// COINBASE_KEY_NAME=organizations/<org-id>/apiKeys/<key-id>
// COINBASE_KEY_SECRET=<EC private key in PEM format, with literal \n for newlines>
use anyhow::{Result, bail};
use uuid::Uuid;
use tokio::time::timeout;
use std::collections::HashMap;
use hyper::{Client as HyperClient};
use hyper::client::HttpConnector;
use tokio::sync::Mutex;
#[derive(Serialize)]
struct ClosePositionRequest<'a> {
    client_order_id: String,
    product_id: &'a str,
}
#[derive(Serialize)]
struct MarketOrderConfiguration<'a> {
    market_market_ioc: MarketOrderConfig<'a>,
}

#[derive(Debug, Serialize)]
struct MarketOrderConfig<'a> {
    base_size: &'a str,  // ✅ Use base_size now
}

#[derive(Serialize)]
struct MarketOrder<'a> {
    client_order_id: String,
    product_id: &'a str,
    side: &'a str,
    order_configuration: MarketOrderConfiguration<'a>,
}
#[derive(Debug, Serialize)]
struct CancelOrderRequest<'a> {
    order_ids: [&'a str; 1],
}

#[derive(Debug, Serialize)]
struct LimitOrderConfig<'a> {
    base_size: &'a str,
    limit_price: &'a str,
    post_only: bool,
}

#[derive(Serialize)]
struct LimitOrder<'a> {
    client_order_id: String,
    product_id: &'a str,
    side: &'a str,
    order_configuration: OrderConfig<'a>,
}

#[derive(Serialize)]
struct OrderConfig<'a> {
    limit_limit_gtc: LimitOrderConfig<'a>,
}

pub struct JwtToken {
    token: String,
    expiry: Instant,
}

// pub struct CoinbaseClient {
//     client: HyperClient<HttpsConnector<hyper::client::HttpConnector>>,
//     jwt_tokens: HashMap<&'static str, JwtToken>,
// }
pub struct CoinbaseClient {
    pub client: Arc<HyperClient<HttpsConnector<hyper::client::HttpConnector>, Body>>,
    pub jwt_tokens: Arc<Mutex<HashMap<&'static str, JwtToken>>>,
}
impl CoinbaseClient {
    pub async fn new() -> Result<Self> {
        let https = HttpsConnector::new();
        let client = HyperClient::builder().build::<_, Body>(https);
        let instance = CoinbaseClient {
            client: Arc::new(client),
            jwt_tokens: Arc::new(Mutex::new(HashMap::new())),
        };
        instance.warm_up().await?;
        Ok(instance)
    }

    pub async fn regenerate_jwt_if_needed(&self, uri: &'static str) -> Result<String> {
        let mut map = self.jwt_tokens.lock().await;
        let now = Instant::now();
        let needs_new = map.get(uri).map_or(true, |t| now >= t.expiry);
        if needs_new {
            let token = create_jwt_rest(uri)?;
            map.insert(uri, JwtToken {
                token: token.clone(),
                expiry: now + Duration::from_secs(110),
            });
            return Ok(token);
        }
        Ok(map.get(uri).unwrap().token.clone())
    }

    pub async fn warm_up(&self) -> Result<()> {
        let jwt = create_jwt_rest("GET api.coinbase.com/api/v3/brokerage/accounts")?;
        let req = Request::builder()
            .method("GET")
            .uri("https://api.coinbase.com/api/v3/brokerage/accounts")
            .header("Authorization", format!("Bearer {}", jwt))
            .body(Body::empty())?;
        let _ = self.client.request(req).await?;
        Ok(())
    }

    pub async fn post_market_order_nowait(
        &self,
        product_id: &str,
        side: &str,
        base_size: &str,  // ✅ renamed
    ) -> Result<String> {
        let jwt = self
            .regenerate_jwt_if_needed("POST api.coinbase.com/api/v3/brokerage/orders")
            .await?;

        let client = Arc::clone(&self.client);

        let product_id = product_id.to_string();
        let side = side.to_string();
        let base_size = base_size.to_string(); // ✅ renamed
        let jwt = jwt.clone();

        let client_order_id = Uuid::new_v4().to_string();
        let order_id_clone = client_order_id.clone();

        tokio::spawn(async move {
            let order = MarketOrder {
                client_order_id: order_id_clone,
                product_id: &product_id,
                side: &side,
                order_configuration: MarketOrderConfiguration {
                    market_market_ioc: MarketOrderConfig {
                        base_size: &base_size,  // ✅ renamed
                    },
                },
            };

            let json_body = match serde_json::to_string(&order) {
                Ok(b) => b,
                Err(e) => {
                    eprintln!("❌ serialize error: {:?}", e);
                    return;
                }
            };

            let req = match Request::builder()
                .method("POST")
                .uri("https://api.coinbase.com/api/v3/brokerage/orders")
                .header("Authorization", format!("Bearer {}", jwt))
                .header("Content-Type", "application/json")
                .body(Body::from(json_body))
            {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("❌ build req error: {:?}", e);
                    return;
                }
            };

            if let Err(e) = client.request(req).await {
                eprintln!("❌ order send error: {:?}", e);
            }
        });

        Ok(client_order_id)
    }

    pub async fn close_position(
        &self,
        product_id: &str,
    ) -> Result<String> {
        // 🔁 async + &self version of regenerate_jwt_if_needed
        let jwt = self
            .regenerate_jwt_if_needed("POST api.coinbase.com/api/v3/brokerage/orders/close_position")
            .await?;

        let req_body = ClosePositionRequest {
            client_order_id: Uuid::new_v4().to_string(),
            product_id,
        };

        let json_body = serde_json::to_string(&req_body)?;

        let req = Request::builder()
            .method(Method::POST)
            .uri("https://api.coinbase.com/api/v3/brokerage/orders/close_position") // ✅ fix URI
            .header("Authorization", format!("Bearer {}", jwt))
            .header("Content-Type", "application/json")
            .body(Body::from(json_body))?;

        let res = timeout(Duration::from_secs(2), self.client.request(req)).await??;

        let status = res.status();
        let body_bytes = hyper::body::to_bytes(res.into_body()).await?;
        let body_str = String::from_utf8_lossy(&body_bytes);

        if !status.is_success() {
            eprintln!("❌ Failed to close position: HTTP {} — {}", status, body_str);
            bail!("Close position failed");
        }

        Ok(body_str.to_string())
    }
}

// impl CoinbaseClient {
//     pub async fn new() -> Result<Self> {
//         let https = HttpsConnector::new();
//         let client = HyperClient::builder().build::<_, Body>(https);

//         let client_instance = Self {
//             client: Arc::new(client),  // 👈 wrap in Arc
//             jwt_tokens: HashMap::new(),
//         };

//         client_instance.warm_up().await?;

//         Ok(client_instance)
//     }

//     pub fn regenerate_jwt_if_needed(&mut self, uri: &'static str) -> Result<&str> {
//         let now = Instant::now();
//         let needs_new = self.jwt_tokens.get(uri).map_or(true, |jwt| now >= jwt.expiry);
//         //println!("uri: {:?}, needs_new: {:?}",uri, needs_new);
//         if needs_new {
//             let jwt = create_jwt_rest(uri)?;
//             self.jwt_tokens.insert(uri, JwtToken {
//                 token: jwt,
//                 expiry: now + Duration::from_secs(110),
//             });
//         }

//         Ok(&self.jwt_tokens.get(uri).unwrap().token)
//     }
//     pub async fn warm_up(&self) -> Result<()> {
//         let jwt=create_jwt_rest("GET api.coinbase.com/api/v3/brokerage/accounts")?;
//         //println!("jwt: {:?}",jwt);
//         let req = Request::builder()
//             .method(Method::GET)
//             .uri("https://api.coinbase.com/api/v3/brokerage/accounts")
//             .header("Authorization", format!("Bearer {}", jwt))
//             .header("Content-Type", "application/json")
//             .body(Body::empty())?;
//         //println!("req sent: {:?}",req);
//         let _ = self.client.request(req).await?;
//         //println!("{:?}",res);
//         Ok(())
//     }
    
//     pub async fn post_limit_order(
//         &mut self,
//         product_id: &str,
//         side: &str,
//         base_size: &str,
//         limit_price: &str,
//         post_only: bool,
//     ) -> Result<String> {
//         let t0 = Instant::now();

//         let jwt = self.regenerate_jwt_if_needed("POST api.coinbase.com/api/v3/brokerage/orders")?;
        
//         let t1 = Instant::now();

//         let order = LimitOrder {
//             client_order_id: Uuid::new_v4().to_string(),
//             product_id,
//             side,
//             order_configuration: OrderConfig {
//                 limit_limit_gtc: LimitOrderConfig {
//                     base_size,
//                     limit_price,
//                     post_only,
//                 },
//             },
//         };

//         let json_body = serde_json::to_string(&order)?;


//         let req = Request::builder()
//             .method(Method::POST)
//             .uri("https://api.coinbase.com/api/v3/brokerage/orders")
//             .header("Content-Type", "application/json")
//             .header("Authorization", format!("Bearer {}", jwt))
//             .body(Body::from(json_body))?;
        
//         let t3 = Instant::now();

//         let res = timeout(Duration::from_secs(2), self.client.request(req)).await??;
        
//         let t4 = Instant::now();
        
//         let status = res.status();
//         //println!("status: {:?}",status);
//         let body_bytes = hyper::body::to_bytes(res.into_body()).await?;

//         let t5 = Instant::now();

//         let body_str = String::from_utf8_lossy(&body_bytes);
//         //println!("📦 Order response body: {}", body_str);

//         if !status.is_success() {
//             eprintln!("Order post failed ({}): {}", status, body_str);
//             bail!("Post order failed");
//         }

//         println!(
//             "⏱️ Timings: jwt={}ms, serialize={}ms, req_build={}ms, network={}ms, body_parse={}ms",
//             (t1 - t0).as_millis(),
//             (t2 - t1).as_millis(),
//             (t3 - t2).as_millis(),
//             (t4 - t3).as_millis(),
//             (t5 - t4).as_millis(),
//         );

//         Ok(body_str.to_string())
//     }
    
// pub fn post_market_order_nowait(
//     &mut self,
//     product_id: &str,
//     side: &str,
//     quote_size: &str,
// ) -> Result<String> {
//     let jwt = self.regenerate_jwt_if_needed("POST api.coinbase.com/api/v3/brokerage/orders")?;
//     let client = self.client.clone();

//     let product_id = product_id.to_string();
//     let side = side.to_string();
//     let quote_size = quote_size.to_string();
//     let client_order_id = Uuid::new_v4().to_string();
//     let jwt = jwt.clone();
//     let client = self.client.clone();

//     tokio::spawn(async move {
//         let order = MarketOrder {
//             client_order_id,
//             product_id: &product_id,
//             side: &side,
//             order_configuration: MarketOrderConfiguration {
//                 market_market_ioc: MarketOrderConfig {
//                     quote_size: &quote_size,
//                 },
//             },
//         };

//         let json_body = match serde_json::to_string(&order) {
//             Ok(body) => body,
//             Err(err) => {
//                 eprintln!("❌ Failed to serialize order: {:?}", err);
//                 return;
//             }
//         };

//         let req = match Request::builder()
//             .method(Method::POST)
//             .uri("https://api.coinbase.com/api/v3/brokerage/orders")
//             .header("Authorization", format!("Bearer {}", jwt))
//             .header("Content-Type", "application/json")
//             .body(Body::from(json_body))
//         {
//             Ok(r) => r,
//             Err(err) => {
//                 eprintln!("❌ Failed to build request: {:?}", err);
//                 return;
//             }
//         };

//         if let Err(err) = client.request(req).await {
//             eprintln!("❌ Order send error: {:?}", err);
//         }
//     });

//     // ✅ Return immediately with client_order_id
//     Ok(client_order_id)
// }



//     pub async fn post_market_order(
//         &mut self,
//         product_id: &str,
//         side: &str,
//         quote_size: &str,
//     ) -> Result<String> {
//         let jwt = self.regenerate_jwt_if_needed("POST api.coinbase.com/api/v3/brokerage/orders")?;

//         let order = MarketOrder {
//             client_order_id: Uuid::new_v4().to_string(),
//             product_id,
//             side,
//             order_configuration: MarketOrderConfiguration {
//                 market_market_ioc: MarketOrderConfig { quote_size },
//             },
//         };

//         let json_body = serde_json::to_string(&order)?;

//         let req = Request::builder()
//             .method(Method::POST)
//             .uri("https://api.coinbase.com/api/v3/brokerage/orders")
//             .header("Authorization", format!("Bearer {}", jwt))
//             .header("Content-Type", "application/json")
//             .body(Body::from(json_body))?;

//         let res = timeout(Duration::from_secs(2), self.client.request(req)).await??;

//         let status = res.status();
//         let body_bytes = hyper::body::to_bytes(res.into_body()).await?;
//         let body_str = String::from_utf8_lossy(&body_bytes);

//         if !status.is_success() {
//             eprintln!("❌ Market order failed ({}): {}", status, body_str);
//             bail!("Market order error");
//         }

//         Ok(body_str.to_string())
//     }
//     pub async fn close_position(
//         &mut self,
//         product_id: &str,
//     ) -> Result<String> {
//         let jwt = self.regenerate_jwt_if_needed("POST api.coinbase.com/api/v3/brokerage/orders/close_position")?;

//         let req_body = ClosePositionRequest {
//             client_order_id: Uuid::new_v4().to_string(),
//             product_id,
//         };

//         let json_body = serde_json::to_string(&req_body)?;

//         let req = Request::builder()
//             .method(Method::POST)
//             .uri("POST api.coinbase.com/api/v3/brokerage/orders/close_position")
//             .header("Authorization", format!("Bearer {}", jwt))
//             .header("Content-Type", "application/json")
//             .body(Body::from(json_body))?;

//         let res = timeout(Duration::from_secs(2), self.client.request(req)).await??;

//         let status = res.status();
//         let body_bytes = hyper::body::to_bytes(res.into_body()).await?;
//         let body_str = String::from_utf8_lossy(&body_bytes);

//         if !status.is_success() {
//             eprintln!("❌ Failed to close position: HTTP {} — {}", status, body_str);
//             bail!("Close position failed");
//         }

//         Ok(body_str.to_string())
//     }


//     pub async fn cancel_order(
//         &mut self,
//         order_id: &str,
//     ) -> Result<String> {
//         let jwt = self.regenerate_jwt_if_needed("POST api.coinbase.com/api/v3/brokerage/orders/batch_cancel")?;

//         let req_body = CancelOrderRequest {
//             order_ids: [order_id],
//         };

//         let json_body = serde_json::to_string(&req_body)?;

//         let req = Request::builder()
//             .method(Method::POST)
//             .uri("https://api.coinbase.com/api/v3/brokerage/orders/batch_cancel")
//             .header("Authorization", format!("Bearer {}", jwt))
//             .header("Content-Type", "application/json")
//             .body(Body::from(json_body))?;

//         let res = timeout(Duration::from_secs(2), self.client.request(req)).await??;

//         let status = res.status();
//         let body_bytes = hyper::body::to_bytes(res.into_body()).await?;
//         let body_str = String::from_utf8_lossy(&body_bytes);

//         if !status.is_success() {
//             eprintln!("⚠️ Order cancel failed ({}): {}", status, body_str);
//             bail!("Cancel request failed");
//         }

//         Ok(body_str.to_string())
//     }
// }






#[derive(Debug, Serialize)]
struct Claims<'a> {
    sub: &'a str,
    iss: &'a str,
    nbf: u64,
    exp: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    uri: Option<&'a str>,
}

pub fn create_jwt_rest(uri: &str) -> anyhow::Result<String> {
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
        uri: Some(uri),
    };

    let signing_key = SigningKey::from_sec1_pem(&key_secret)?;
    let der_bytes = signing_key.to_pkcs8_der()?;
    let encoding_key = EncodingKey::from_ec_der(der_bytes.as_bytes());

    let mut header = Header::new(Algorithm::ES256);
    header.kid = Some(key_name);

    let token = encode(&header, &claims, &encoding_key)?;
    Ok(token)
}
