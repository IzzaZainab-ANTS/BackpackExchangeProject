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
}
