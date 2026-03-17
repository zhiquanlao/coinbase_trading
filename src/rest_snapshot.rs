use reqwest::Client;
use serde::Deserialize;


#[derive(Debug, Deserialize)]
pub struct RestPriceBook {
    pub product_id: String,
    pub bids: Vec<RestLevel>,
    pub asks: Vec<RestLevel>,
    pub time: String,
}

#[derive(Debug, Deserialize)]
pub struct RestLevel {
    pub price: String,
    pub size: String,
}

#[derive(Debug, Deserialize)]
pub struct RestBookResponse {
    pub pricebook: RestPriceBook,
}

pub async fn fetch_rest_snapshot(product_id: &str) -> anyhow::Result<(Vec<(f64, f64)>, Vec<(f64, f64)>)> {
    let url = format!(
        "https://api.coinbase.com/api/v3/brokerage/market/product_book?product_id={}",
        product_id
    );
    let resp = reqwest::Client::new()
        .get(&url)
        .header("User-Agent", "orderbook-validator")
        .send()
        .await?
        .json::<RestBookResponse>()
        .await?;

    let parse_side = |raw: Vec<RestLevel>| {
        raw.into_iter()
            .filter_map(|entry| {
                let price = entry.price.parse::<f64>().ok()?;
                let size = entry.size.parse::<f64>().ok()?;
                Some((price, size))
            })
            .collect()
    };

    Ok((
        parse_side(resp.pricebook.bids),
        parse_side(resp.pricebook.asks),
    ))
}