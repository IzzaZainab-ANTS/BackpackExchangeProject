use backpack_common::Market;
use std::collections::HashMap;

pub(crate) struct MarketStore {
    markets: HashMap<String, Market>,
}

impl MarketStore {
    pub(crate) fn new() -> Self {
        Self {
            markets: HashMap::new(),
        }
    }

    pub(crate) fn insert(&mut self, market: Market) -> Option<Market> {
        let symbol = market.symbol().to_string();

        self.markets.insert(symbol, market)
    }

    pub(crate) fn get(&self, symbol: &str) -> Option<&Market> {
        self.markets.get(symbol)
    }

    pub(crate) fn remove(&mut self, symbol: &str) -> Option<Market> {
        self.markets.remove(symbol)
    }

    pub(crate) fn len(&self) -> usize {
        self.markets.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.markets.is_empty()
    }
    pub(crate) fn replace_all(&mut self, markets: Vec<Market>) {
        let mut updated_markets = HashMap::with_capacity(markets.len());

        for market in markets {
            let symbol = market.symbol().to_string();
            updated_markets.insert(symbol, market);
        }

        self.markets = updated_markets;
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    fn create_market(symbol: &str) -> Market {
        Market::new(
            symbol.to_string(),
            "USDC".to_string(),
            "Open".to_string(),
            "0.01".to_string(),
            "0.001".to_string(),
            "0.001".to_string(),
        )
    }

    #[test]
    fn new_store_is_empty() {
        let store = MarketStore::new();

        assert!(store.is_empty());
        assert_eq!(store.len(), 0);
    }

    #[test]
    fn insert_and_retrieve_market() {
        let mut store = MarketStore::new();

        store.insert(create_market("SOL_USDC"));

        let market = store.get("SOL_USDC");

        assert!(market.is_some());
        assert_eq!(market.unwrap().symbol(), "SOL_USDC");
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn retrieve_missing_market_returns_none() {
        let store = MarketStore::new();

        assert!(store.get("BTC_USDC").is_none());
    }

    #[test]
    fn remove_market() {
        let mut store = MarketStore::new();

        store.insert(create_market("SOL_USDC"));

        let removed = store.remove("SOL_USDC");

        assert!(removed.is_some());
        assert!(store.is_empty());
    }

    #[test]
    fn inserting_same_symbol_replaces_market() {
        let mut store = MarketStore::new();

        let original = create_market("SOL_USDC");
        let mut updated = create_market("SOL_USDC");

        updated.set_order_book_state("Closed".to_string());

        store.insert(original);

        let previous = store.insert(updated);

        assert!(previous.is_some());
        assert_eq!(store.len(), 1);
        assert_eq!(store.get("SOL_USDC").unwrap().order_book_state(), "Closed");
    }
    #[test]
    fn replace_all_removes_old_markets() {
        let mut store = MarketStore::new();

        store.insert(create_market("SOL_USDC"));
        store.insert(create_market("BTC_USDC"));

        let updated_markets = vec![create_market("SOL_USDC"), create_market("ETH_USDC")];

        store.replace_all(updated_markets);

        assert_eq!(store.len(), 2);

        assert!(store.get("SOL_USDC").is_some());
        assert!(store.get("ETH_USDC").is_some());
        assert!(store.get("BTC_USDC").is_none());
    }
}
