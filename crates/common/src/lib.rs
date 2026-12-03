mod messages;

pub use messages::{
    BookUpdate, ClientRequest, ClientResponse, ClientTopicParts, MarketUpdate, ProtocolError,
    QueryFile, QueryType, ResponseStatus, parse_client_request,
};

use messages::MarketUpdate as MarketUpdatePatch;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Market {
    symbol: String,
    quote_symbol: String,
    order_book_state: String,
    tick_size: String,
    min_quantity: String,
    step_size: String,
}

impl Market {
    pub fn new(
        symbol: String,
        quote_symbol: String,
        order_book_state: String,
        tick_size: String,
        min_quantity: String,
        step_size: String,
    ) -> Self {
        Self {
            symbol,
            quote_symbol,
            order_book_state,
            tick_size,
            min_quantity,
            step_size,
        }
    }

    // Getters

    pub fn symbol(&self) -> &str {
        &self.symbol
    }

    pub fn quote_symbol(&self) -> &str {
        &self.quote_symbol
    }

    pub fn order_book_state(&self) -> &str {
        &self.order_book_state
    }

    pub fn tick_size(&self) -> &str {
        &self.tick_size
    }

    pub fn min_quantity(&self) -> &str {
        &self.min_quantity
    }

    pub fn step_size(&self) -> &str {
        &self.step_size
    }

    // Setters

    pub fn set_symbol(&mut self, value: String) {
        self.symbol = value;
    }

    pub fn set_quote_symbol(&mut self, value: String) {
        self.quote_symbol = value;
    }

    pub fn set_order_book_state(&mut self, value: String) {
        self.order_book_state = value;
    }

    pub fn set_tick_size(&mut self, value: String) {
        self.tick_size = value;
    }

    pub fn set_min_quantity(&mut self, value: String) {
        self.min_quantity = value;
    }

    pub fn set_step_size(&mut self, value: String) {
        self.step_size = value;
    }

    /// Apply a partial UPDATE patch. Does not modify `symbol`.
    pub fn apply_update(&mut self, update: &MarketUpdatePatch) {
        if let Some(value) = &update.order_book_state {
            self.set_order_book_state(value.clone());
        }
        if let Some(value) = &update.quote_symbol {
            self.set_quote_symbol(value.clone());
        }
        if let Some(value) = &update.tick_size {
            self.set_tick_size(value.clone());
        }
        if let Some(value) = &update.min_quantity {
            self.set_min_quantity(value.clone());
        }
        if let Some(value) = &update.step_size {
            self.set_step_size(value.clone());
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    fn create_market() -> Market {
        Market::new(
            "SOL_USDC".to_string(),
            "USDC".to_string(),
            "Open".to_string(),
            "0.01".to_string(),
            "0.001".to_string(),
            "0.001".to_string(),
        )
    }

    #[test]
    fn test_market_getters() {
        let market = create_market();

        assert_eq!(market.symbol(), "SOL_USDC");
        assert_eq!(market.quote_symbol(), "USDC");
        assert_eq!(market.order_book_state(), "Open");
        assert_eq!(market.tick_size(), "0.01");
        assert_eq!(market.min_quantity(), "0.001");
        assert_eq!(market.step_size(), "0.001");
    }

    #[test]
    fn test_market_setters() {
        let mut market = create_market();

        market.set_symbol("ETH_USDC".to_string());

        assert_eq!(market.symbol(), "ETH_USDC");
    }

    #[test]
    fn test_market_serialization() {
        let market = create_market();

        let json = serde_json::to_value(&market).unwrap();

        assert_eq!(json["symbol"], "SOL_USDC");
        assert_eq!(json["quoteSymbol"], "USDC");
        assert_eq!(json["orderBookState"], "Open");
        assert_eq!(json["tickSize"], "0.01");
    }

    #[test]
    fn test_market_deserialization() {
        let json = r#"
        {
            "symbol": "SOL_USDC",
            "quoteSymbol": "USDC",
            "orderBookState": "Open",
            "tickSize": "0.01",
            "minQuantity": "0.001",
            "stepSize": "0.001"
        }
        "#;

        let market: Market = serde_json::from_str(json).unwrap();

        assert_eq!(market.symbol(), "SOL_USDC");
        assert_eq!(market.quote_symbol(), "USDC");
    }

    #[test]
    fn test_market_apply_update_preserves_unpatched_fields() {
        let mut market = create_market();
        let patch = MarketUpdate {
            order_book_state: Some("PostOnly".to_string()),
            ..MarketUpdate::default()
        };

        market.apply_update(&patch);

        assert_eq!(market.symbol(), "SOL_USDC");
        assert_eq!(market.order_book_state(), "PostOnly");
        assert_eq!(market.tick_size(), "0.01");
    }
}
