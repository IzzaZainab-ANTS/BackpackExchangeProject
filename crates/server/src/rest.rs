use crate::api::ApiMarket;
use backpack_common::Market;
use std::time::Duration;
use ureq::Agent;

pub(crate) fn create_http_agent() -> Agent {
    let config = Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(15)))
        .build();

    Agent::new_with_config(config)
}
pub(crate) fn fetch_spot_markets(agent: &Agent, endpoint: &str) -> Result<Vec<Market>, String> {
    // 1. Send GET request to Backpack.
    let mut response = agent
        .get(endpoint)
        .query("marketType", "SPOT")
        .call()
        .map_err(|error| format!("Backpack API request failed: {error}"))?;

    // 2. Read the HTTP response body into a String.
    let response_body = response
        .body_mut()
        .read_to_string()
        .map_err(|error| format!("Could not read API response: {error}"))?;

    // 3. Deserialize the JSON into API-specific market structures.
    let api_markets: Vec<ApiMarket> = serde_json::from_str(&response_body)
        .map_err(|error| format!("Could not parse market JSON: {error}"))?;

    // 4. Convert API structures into our shared Market structures.

    convert_spot_markets(api_markets)
}
fn convert_spot_markets(api_markets: Vec<ApiMarket>) -> Result<Vec<Market>, String> {
    let mut markets = Vec::new();

    for api_market in api_markets {
        if api_market.market_type != "SPOT" {
            continue;
        }

        let market = Market::try_from(api_market)
            .map_err(|error| format!("Market conversion failed: {error:?}"))?;

        markets.push(market);
    }

    Ok(markets)
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;
    fn start_mock_server(
        status_line: &'static str,
        body: &'static str,
    ) -> (String, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();

        let address = listener.local_addr().unwrap();

        let handle = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();

            // Read the incoming HTTP request.
            let mut buffer = [0; 1024];
            let _ = stream.read(&mut buffer);

            // Prepare the HTTP response.
            let response = format!(
                "{status_line}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );

            stream.write_all(response.as_bytes()).unwrap();
        });

        (format!("http://{address}"), handle)
    }
    #[test]
    fn http_server_error_returns_error() {
        let (endpoint, server_handle) = start_mock_server(
            "HTTP/1.1 500 Internal Server Error",
            "Internal Server Error",
        );

        let agent = create_http_agent();

        let result = fetch_spot_markets(&agent, &endpoint);

        assert!(result.is_err());

        let error = result.unwrap_err();

        assert!(error.starts_with("Backpack API request failed:"));

        server_handle.join().unwrap();
    }
    #[test]
    fn perp_markets_are_ignored() {
        let json = r#"
    [
        {
            "symbol": "SOL_USDC",
            "quoteSymbol": "USDC",
            "marketType": "SPOT",
            "orderBookState": "Open",
            "filters": {
                "price": {
                    "tickSize": "0.01"
                },
                "quantity": {
                    "minQuantity": "0.01",
                    "stepSize": "0.01"
                }
            }
        },
        {
            "symbol": "BTC_USDC",
            "quoteSymbol": "USDC",
            "marketType": "PERP",
            "orderBookState": "Open",
            "filters": {
                "price": {
                    "tickSize": "0.1"
                },
                "quantity": {
                    "minQuantity": "0.001",
                    "stepSize": "0.001"
                }
            }
        }
    ]
    "#;

        let api_markets: Vec<ApiMarket> = serde_json::from_str(json).unwrap();

        let markets = convert_spot_markets(api_markets).unwrap();

        assert_eq!(markets.len(), 1);
        assert_eq!(markets[0].symbol(), "SOL_USDC");
    }
}
