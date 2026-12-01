use backpack_common::Market;
use serde::Deserialize;
use std::convert::TryFrom;

#[derive(Debug, PartialEq)]
pub(crate) enum MarketConversionError {
    UnsupportedMarketType(String),
}

impl TryFrom<ApiMarket> for Market {
    type Error = MarketConversionError;

    fn try_from(api_market: ApiMarket) -> Result<Self, Self::Error> {
        if api_market.market_type != "SPOT" {
            return Err(MarketConversionError::UnsupportedMarketType(
                api_market.market_type,
            ));
        }

        Ok(Market::new(
            api_market.symbol,
            api_market.quote_symbol,
            api_market.order_book_state,
            api_market.filters.price.tick_size,
            api_market.filters.quantity.min_quantity,
            api_market.filters.quantity.step_size,
        ))
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ApiMarket {
    pub(crate) symbol: String,
    pub(crate) quote_symbol: String,
    pub(crate) market_type: String,
    pub(crate) order_book_state: String,
    pub(crate) filters: ApiFilters,
}

#[derive(Debug, Deserialize)]
pub(crate) struct ApiFilters {
    pub(crate) price: ApiPriceFilter,
    pub(crate) quantity: ApiQuantityFilter,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ApiPriceFilter {
    pub(crate) tick_size: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ApiQuantityFilter {
    pub(crate) min_quantity: String,
    pub(crate) step_size: String,
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deserialize_backpack_market() {
        let json = r#"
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
        }
        "#;

        let market: ApiMarket = serde_json::from_str(json).unwrap();

        assert_eq!(market.symbol, "SOL_USDC");
        assert_eq!(market.quote_symbol, "USDC");
        assert_eq!(market.market_type, "SPOT");
        assert_eq!(market.order_book_state, "Open");
        assert_eq!(market.filters.price.tick_size, "0.01");
        assert_eq!(market.filters.quantity.min_quantity, "0.01");
        assert_eq!(market.filters.quantity.step_size, "0.01");
    }
    #[test]
    fn missing_required_field_returns_error() {
        let json = r#"
    {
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
    }
    "#;

        let result: Result<ApiMarket, _> = serde_json::from_str(json);

        assert!(result.is_err());
    }

    #[test]
    fn malformed_json_returns_error() {
        let json = r#"{"symbol": "SOL_USDC", "quoteSymbol": "#;

        let result: Result<ApiMarket, _> = serde_json::from_str(json);

        assert!(result.is_err());
    }

    #[test]
    fn spot_market_conversion_succeeds() {
        let json = r#"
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
    }
    "#;

        let api_market: ApiMarket = serde_json::from_str(json).unwrap();

        let market = Market::try_from(api_market).unwrap();

        assert_eq!(market.symbol(), "SOL_USDC");
        assert_eq!(market.quote_symbol(), "USDC");
        assert_eq!(market.order_book_state(), "Open");
        assert_eq!(market.tick_size(), "0.01");
        assert_eq!(market.min_quantity(), "0.01");
        assert_eq!(market.step_size(), "0.01");
    }

    #[test]
    fn perp_market_conversion_returns_error() {
        let json = r#"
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
    "#;

        let api_market: ApiMarket = serde_json::from_str(json).unwrap();

        let result = Market::try_from(api_market);

        assert_eq!(
            result.unwrap_err(),
            MarketConversionError::UnsupportedMarketType("PERP".to_string())
        );
    }
}
