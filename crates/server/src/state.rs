use crate::filter::{FilterChanges, FilterConfig, FilterEngine, FilterError};
use crate::store::MarketStore;
use backpack_common::Market;
use std::collections::HashSet;

pub(crate) struct StateFilterChanges {
    pub(crate) filter_changes: FilterChanges,
    pub(crate) revoked_instruments: Vec<String>,
}
pub(crate) struct ServerState {
    // All SPOT markets received from Backpack, before filtering.
    market_catalog: Vec<Market>,

    // Only markets permitted by the active filter rules.
    market_store: MarketStore,

    // Active whitelist, blacklist, and order-book configuration.
    filter_engine: FilterEngine,

    /// Process-local DELETE tombstones.
    ///
    /// Training PDF: "A DELETE request removes the market definition for that
    /// instrument." The document does not define a restore API or whether REST
    /// refresh may revive a deleted instrument. We treat DELETE as durable for
    /// the lifetime of the server process: tombstoned symbols are excluded from
    /// MarketStore rebuilds after REST refresh. Filter rules still apply
    /// independently. There is no client operation that clears a tombstone.
    locally_deleted: HashSet<String>,
}

impl ServerState {
    pub(crate) fn new(filter_engine: FilterEngine) -> Self {
        Self {
            market_catalog: Vec::new(),
            market_store: MarketStore::new(),
            filter_engine,
            locally_deleted: HashSet::new(),
        }
    }

    // Replace the raw market catalog and rebuild the filtered store.
    pub(crate) fn update_market_catalog(&mut self, markets: Vec<Market>) {
        self.market_catalog = markets;
        self.rebuild_market_store();
    }

    /// Remove a market definition and record a process-local DELETE tombstone.
    pub(crate) fn delete_market(&mut self, symbol: &str) -> Option<Market> {
        self.locally_deleted.insert(symbol.to_string());
        self.market_store.remove(symbol)
    }

    pub(crate) fn is_locally_deleted(&self, symbol: &str) -> bool {
        self.locally_deleted.contains(symbol)
    }

    // Reload filter.json and apply the new rules.
    pub(crate) fn reload_filters(
        &mut self,
        new_config: FilterConfig,
    ) -> Result<StateFilterChanges, FilterError> {
        // Remember the instruments permitted before reloading.
        let previous_symbols = self.market_store.symbols();

        // Apply the new filter configuration.
        let filter_changes = self.filter_engine.reload(new_config)?;

        // Rebuild the permitted market store if the configuration changed.
        if filter_changes.has_changes() {
            self.rebuild_market_store();
        }

        // Get the instruments permitted after reloading.
        let current_symbols = self.market_store.symbols();

        // Identify instruments that were removed by the new filters.
        let revoked_instruments = previous_symbols
            .into_iter()
            .filter(|symbol| !current_symbols.contains(symbol))
            .collect();

        Ok(StateFilterChanges {
            filter_changes,
            revoked_instruments,
        })
    }

    // Rebuild MarketStore using the current filter rules and DELETE tombstones.
    fn rebuild_market_store(&mut self) {
        let permitted_markets: Vec<Market> = self
            .market_catalog
            .iter()
            .filter(|market| {
                self.filter_engine.is_allowed(market.symbol())
                    && !self.locally_deleted.contains(market.symbol())
            })
            .cloned()
            .collect();

        self.market_store.replace_all(permitted_markets);
    }

    // Provide read-only access to the filtered market store.
    pub(crate) fn market_store(&self) -> &MarketStore {
        &self.market_store
    }

    // Provide mutable access for in-memory UPDATE/DELETE operations.
    pub(crate) fn market_store_mut(&mut self) -> &mut MarketStore {
        &mut self.market_store
    }

    // Report whether an instrument is permitted by the active filter rules.
    pub(crate) fn is_instrument_allowed(&self, symbol: &str) -> bool {
        self.filter_engine.is_allowed(symbol)
    }

    // Report whether order-book functionality is enabled.
    pub(crate) fn orderbook_enabled(&self) -> bool {
        self.filter_engine.orderbook_enabled()
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::filter::FilterConfig;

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

    fn create_state() -> ServerState {
        let json = r#"
        {
            "orderbook_enabled": true,
            "query": [
                {
                    "id": 1,
                    "query_type": "WHITELIST",
                    "instruments": ["SOL_USDC", "ETH_USDC"]
                },
                {
                    "id": 2,
                    "query_type": "BLACKLIST",
                    "instruments": ["BTC_USDC"]
                }
            ]
        }
        "#;

        let config: FilterConfig = serde_json::from_str(json).unwrap();
        let engine = FilterEngine::new(config).unwrap();

        ServerState::new(engine)
    }

    #[test]
    fn only_permitted_markets_enter_market_store() {
        let mut state = create_state();

        let markets = vec![
            create_market("SOL_USDC"),
            create_market("ETH_USDC"),
            create_market("BTC_USDC"),
            create_market("XRP_USDC"),
        ];

        state.update_market_catalog(markets);

        let store = state.market_store();

        assert_eq!(store.len(), 2);
        assert!(store.get("SOL_USDC").is_some());
        assert!(store.get("ETH_USDC").is_some());
        assert!(store.get("BTC_USDC").is_none());
        assert!(store.get("XRP_USDC").is_none());
    }

    #[test]
    fn rest_refresh_does_not_reintroduce_blocked_markets() {
        let mut state = create_state();

        let first_refresh = vec![create_market("SOL_USDC"), create_market("BTC_USDC")];

        state.update_market_catalog(first_refresh);

        assert_eq!(state.market_store().len(), 1);

        // Simulate another REST refresh.
        let second_refresh = vec![
            create_market("SOL_USDC"),
            create_market("BTC_USDC"),
            create_market("XRP_USDC"),
        ];

        state.update_market_catalog(second_refresh);

        let store = state.market_store();

        assert_eq!(store.len(), 1);
        assert!(store.get("SOL_USDC").is_some());
        assert!(store.get("BTC_USDC").is_none());
        assert!(store.get("XRP_USDC").is_none());
    }

    #[test]
    fn orderbook_setting_is_available() {
        let state = create_state();

        assert!(state.orderbook_enabled());
    }
    #[test]
    fn reloading_filters_rebuilds_market_store() {
        let mut state = create_state();

        // Initially, both SOL_USDC and ETH_USDC are permitted.
        let markets = vec![
            create_market("SOL_USDC"),
            create_market("ETH_USDC"),
            create_market("BTC_USDC"),
        ];

        state.update_market_catalog(markets);

        assert_eq!(state.market_store().len(), 2);
        assert!(state.market_store().get("SOL_USDC").is_some());
        assert!(state.market_store().get("ETH_USDC").is_some());

        // Create a new configuration allowing only SOL_USDC.
        let new_json = r#"
    {
        "orderbook_enabled": true,
        "query": [
            {
                "id": 1,
                "query_type": "WHITELIST",
                "instruments": ["SOL_USDC"]
            },
            {
                "id": 2,
                "query_type": "BLACKLIST",
                "instruments": ["BTC_USDC"]
            }
        ]
    }
    "#;

        let new_config: FilterConfig = serde_json::from_str(new_json).unwrap();

        // Apply the new configuration.
        let changes = state.reload_filters(new_config).unwrap();

        assert!(changes.filter_changes.has_changes());

        // Verify that MarketStore has been rebuilt.
        let store = state.market_store();

        assert_eq!(store.len(), 1);
        assert!(store.get("SOL_USDC").is_some());
        assert!(store.get("ETH_USDC").is_none());
        assert!(store.get("BTC_USDC").is_none());
    }
    #[test]
    fn reloading_filters_reports_revoked_instruments() {
        let mut state = create_state();
        state.update_market_catalog(vec![
            create_market("SOL_USDC"),
            create_market("ETH_USDC"),
            create_market("BTC_USDC"),
        ]);
        let new_config: FilterConfig = serde_json::from_str(
            r#"
        {
            "orderbook_enabled": true,
            "query": [
                {
                    "id": 1,
                    "query_type": "WHITELIST",
                    "instruments": ["SOL_USDC"]
                }
            ]
        }
        "#,
        )
        .unwrap();

        let changes = state.reload_filters(new_config).unwrap();

        assert_eq!(changes.revoked_instruments, vec!["ETH_USDC".to_string()]);

        assert!(state.market_store().get("SOL_USDC").is_some());
        assert!(state.market_store().get("ETH_USDC").is_none());
    }
    #[test]
    fn unchanged_filter_reload_reports_no_changes_or_revocations() {
        let mut state = create_state();

        // Populate the market catalog.
        state.update_market_catalog(vec![
            create_market("SOL_USDC"),
            create_market("ETH_USDC"),
            create_market("BTC_USDC"),
        ]);

        let config_json = r#"
    {
        "orderbook_enabled": true,
        "query": [
            {
                "id": 1,
                "query_type": "WHITELIST",
                "instruments": ["SOL_USDC"]
            }
        ]
    }
    "#;

        // Apply the configuration once.
        let first_config: FilterConfig = serde_json::from_str(config_json).unwrap();

        state.reload_filters(first_config).unwrap();

        // Apply exactly the same configuration again.
        let second_config: FilterConfig = serde_json::from_str(config_json).unwrap();

        let changes = state.reload_filters(second_config).unwrap();

        // No configuration changes should be detected.
        assert!(!changes.filter_changes.has_changes());

        // No additional instruments should be revoked.
        assert!(changes.revoked_instruments.is_empty());

        // SOL should remain in the store.
        assert!(state.market_store().get("SOL_USDC").is_some());

        // ETH and BTC should remain excluded.
        assert!(state.market_store().get("ETH_USDC").is_none());
        assert!(state.market_store().get("BTC_USDC").is_none());
    }
    #[test]
    fn invalid_filter_reload_preserves_previous_state() {
        let mut state = create_state();

        // Populate the market catalog.
        state.update_market_catalog(vec![
            create_market("SOL_USDC"),
            create_market("ETH_USDC"),
            create_market("BTC_USDC"),
        ]);

        // Confirm the initial permitted markets.
        assert!(state.market_store().get("SOL_USDC").is_some());
        assert!(state.market_store().get("ETH_USDC").is_some());
        assert!(state.market_store().get("BTC_USDC").is_none());

        // Create an invalid configuration with an empty instrument name.
        let invalid_config: FilterConfig = serde_json::from_str(
            r#"
        {
            "orderbook_enabled": false,
            "query": [
                {
                    "id": 1,
                    "query_type": "WHITELIST",
                    "instruments": [""]
                }
            ]
        }
        "#,
        )
        .unwrap();

        // Attempt to reload the invalid configuration.
        let result = state.reload_filters(invalid_config);

        // The reload must return an error.
        assert!(result.is_err());

        // The previous order-book setting must remain unchanged.
        assert!(state.orderbook_enabled());

        // The previous permitted markets must remain unchanged.
        assert!(state.market_store().get("SOL_USDC").is_some());
        assert!(state.market_store().get("ETH_USDC").is_some());
        assert!(state.market_store().get("BTC_USDC").is_none());
    }

    #[test]
    fn delete_survives_rest_refresh() {
        let mut state = create_state();
        state.update_market_catalog(vec![create_market("SOL_USDC"), create_market("ETH_USDC")]);

        let removed = state.delete_market("ETH_USDC");
        assert!(removed.is_some());
        assert!(state.market_store().get("ETH_USDC").is_none());
        assert!(state.is_locally_deleted("ETH_USDC"));

        // REST refresh still includes ETH_USDC in the exchange catalog.
        state.update_market_catalog(vec![create_market("SOL_USDC"), create_market("ETH_USDC")]);

        assert!(state.market_store().get("SOL_USDC").is_some());
        assert!(state.market_store().get("ETH_USDC").is_none());
    }

    #[test]
    fn filter_still_blocks_after_delete_tombstone() {
        let mut state = create_state();
        state.update_market_catalog(vec![create_market("SOL_USDC"), create_market("BTC_USDC")]);

        // BTC is blacklisted — never stored; tombstone is still allowed.
        assert!(state.delete_market("BTC_USDC").is_none());
        assert!(state.is_locally_deleted("BTC_USDC"));

        state.update_market_catalog(vec![create_market("SOL_USDC"), create_market("BTC_USDC")]);
        assert!(state.market_store().get("BTC_USDC").is_none());
    }
}
