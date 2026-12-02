use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use thiserror::Error;

// ============================================================
// 1. FILTER CONFIGURATION STRUCTURES
// ============================================================

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FilterConfig {
    orderbook_enabled: bool,
    query: Vec<FilterQuery>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FilterQuery {
    id: u64,
    query_type: FilterQueryType,
    instruments: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub(crate) enum FilterQueryType {
    Whitelist,
    Blacklist,
}

// ============================================================
// 2. FILTER ERRORS
// ============================================================

#[derive(Debug, Error)]
pub(crate) enum FilterError {
    #[error("Failed to read filter file: {0}")]
    FileRead(#[from] std::io::Error),

    #[error("Failed to parse filter JSON: {0}")]
    JsonParse(#[from] serde_json::Error),

    #[error("Duplicate filter query ID: {0}")]
    DuplicateQueryId(u64),

    #[error("Query {query_id} contains an empty instrument name")]
    EmptyInstrument { query_id: u64 },
}

// ============================================================
// 3. FILTER CONFIGURATION VALIDATION
// ============================================================

impl FilterConfig {
    pub(crate) fn load(path: impl AsRef<Path>) -> Result<Self, FilterError> {
        let contents = std::fs::read_to_string(path)?;

        let config: FilterConfig = serde_json::from_str(&contents)?;

        config.validate()?;

        Ok(config)
    }

    fn validate(&self) -> Result<(), FilterError> {
        let mut seen_ids = HashSet::new();

        for query in &self.query {
            // Every query ID must be unique.
            if !seen_ids.insert(query.id) {
                return Err(FilterError::DuplicateQueryId(query.id));
            }

            // Instrument names must not be empty.
            for instrument in &query.instruments {
                if instrument.trim().is_empty() {
                    return Err(FilterError::EmptyInstrument { query_id: query.id });
                }
            }
        }

        Ok(())
    }
}

// ============================================================
// 4. FILTER CHANGE INFORMATION
// ============================================================

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct FilterChanges {
    pub(crate) added_query_ids: Vec<u64>,
    pub(crate) modified_query_ids: Vec<u64>,
    pub(crate) removed_query_ids: Vec<u64>,

    // Some(false) means orderbook_enabled changed to false.
    // Some(true) means it changed to true.
    // None means it did not change.
    pub(crate) orderbook_enabled_changed: Option<bool>,
}

impl FilterChanges {
    pub(crate) fn has_changes(&self) -> bool {
        !self.added_query_ids.is_empty()
            || !self.modified_query_ids.is_empty()
            || !self.removed_query_ids.is_empty()
            || self.orderbook_enabled_changed.is_some()
    }
}

// ============================================================
// 5. COMPILED FILTER ENGINE
// ============================================================

pub(crate) struct FilterEngine {
    orderbook_enabled: bool,

    // None means no whitelist query exists.
    // Some(empty set) means a whitelist exists but allows nothing.
    whitelist: Option<HashSet<String>>,

    blacklist: HashSet<String>,

    // Stores the previous query content using its ID.
    // This allows us to detect changes even when an ID stays the same.
    queries: HashMap<u64, FilterQuery>,
}

impl FilterEngine {
    // --------------------------------------------------------
    // Create a filter engine from a valid configuration.
    // --------------------------------------------------------

    pub(crate) fn new(config: FilterConfig) -> Result<Self, FilterError> {
        config.validate()?;

        let (whitelist, blacklist) = Self::compile_rules(&config);

        let queries = config
            .query
            .into_iter()
            .map(|query| (query.id, query))
            .collect();

        Ok(Self {
            orderbook_enabled: config.orderbook_enabled,
            whitelist,
            blacklist,
            queries,
        })
    }

    // --------------------------------------------------------
    // Convert filter queries into efficient HashSet lookups.
    // --------------------------------------------------------

    fn compile_rules(config: &FilterConfig) -> (Option<HashSet<String>>, HashSet<String>) {
        let mut whitelist: Option<HashSet<String>> = None;
        let mut blacklist = HashSet::new();

        for query in &config.query {
            match query.query_type {
                FilterQueryType::Whitelist => {
                    let allowed = whitelist.get_or_insert_with(HashSet::new);

                    for instrument in &query.instruments {
                        allowed.insert(instrument.clone());
                    }
                }

                FilterQueryType::Blacklist => {
                    for instrument in &query.instruments {
                        blacklist.insert(instrument.clone());
                    }
                }
            }
        }

        (whitelist, blacklist)
    }

    // --------------------------------------------------------
    // Check whether an instrument is allowed.
    // --------------------------------------------------------

    pub(crate) fn is_allowed(&self, instrument: &str) -> bool {
        // Blacklist always takes precedence.
        if self.blacklist.contains(instrument) {
            return false;
        }

        // If a whitelist exists, the instrument must be in it.
        match &self.whitelist {
            Some(allowed) => allowed.contains(instrument),

            // No whitelist means all non-blacklisted instruments
            // are allowed.
            None => true,
        }
    }

    // --------------------------------------------------------
    // Check whether order book functionality is enabled.
    // --------------------------------------------------------

    pub(crate) fn orderbook_enabled(&self) -> bool {
        self.orderbook_enabled
    }

    // --------------------------------------------------------
    // Apply a new valid configuration and detect changes.
    // --------------------------------------------------------

    pub(crate) fn reload(
        &mut self,
        new_config: FilterConfig,
    ) -> Result<FilterChanges, FilterError> {
        // Validate before changing the existing state.
        new_config.validate()?;

        let mut changes = FilterChanges::default();

        // Build a new query map.
        let new_queries: HashMap<u64, FilterQuery> = new_config
            .query
            .iter()
            .cloned()
            .map(|query| (query.id, query))
            .collect();

        // Detect added and modified queries.
        for (id, new_query) in &new_queries {
            match self.queries.get(id) {
                None => {
                    changes.added_query_ids.push(*id);
                }

                Some(old_query) if old_query != new_query => {
                    changes.modified_query_ids.push(*id);
                }

                Some(_) => {
                    // Same ID and same content: no change.
                }
            }
        }

        // Detect removed queries.
        for id in self.queries.keys() {
            if !new_queries.contains_key(id) {
                changes.removed_query_ids.push(*id);
            }
        }

        // Detect orderbook_enabled changes.
        if self.orderbook_enabled != new_config.orderbook_enabled {
            changes.orderbook_enabled_changed = Some(new_config.orderbook_enabled);
        }

        // Compile the new rules before replacing the old state.
        let (new_whitelist, new_blacklist) = Self::compile_rules(&new_config);

        // Commit the new configuration.
        // At this point, validation and compilation succeeded.
        self.orderbook_enabled = new_config.orderbook_enabled;
        self.whitelist = new_whitelist;
        self.blacklist = new_blacklist;
        self.queries = new_queries;

        // Sort IDs to make results predictable in tests and logs.
        changes.added_query_ids.sort_unstable();
        changes.modified_query_ids.sort_unstable();
        changes.removed_query_ids.sort_unstable();

        Ok(changes)
    }
}

// ============================================================
// 6. UNIT TESTS
// ============================================================

#[cfg(test)]
mod tests {
    use super::*;

    fn create_engine(json: &str) -> FilterEngine {
        let config: FilterConfig = serde_json::from_str(json).expect("Valid filter JSON");

        FilterEngine::new(config).expect("Valid filter configuration")
    }

    #[test]
    fn test_whitelist_allows_only_listed_instruments() {
        let engine = create_engine(
            r#"
            {
                "orderbook_enabled": true,
                "query": [
                    {
                        "id": 1,
                        "query_type": "WHITELIST",
                        "instruments": ["SOL_USDC", "ETH_USDC"]
                    }
                ]
            }
            "#,
        );

        assert!(engine.is_allowed("SOL_USDC"));
        assert!(engine.is_allowed("ETH_USDC"));
        assert!(!engine.is_allowed("BTC_USDC"));
    }

    #[test]
    fn test_blacklist_blocks_instruments() {
        let engine = create_engine(
            r#"
            {
                "orderbook_enabled": true,
                "query": [
                    {
                        "id": 1,
                        "query_type": "BLACKLIST",
                        "instruments": ["BTC_USDC"]
                    }
                ]
            }
            "#,
        );

        assert!(engine.is_allowed("SOL_USDC"));
        assert!(!engine.is_allowed("BTC_USDC"));
    }

    #[test]
    fn test_blacklist_takes_precedence_over_whitelist() {
        let engine = create_engine(
            r#"
            {
                "orderbook_enabled": true,
                "query": [
                    {
                        "id": 1,
                        "query_type": "WHITELIST",
                        "instruments": ["SOL_USDC", "BTC_USDC"]
                    },
                    {
                        "id": 2,
                        "query_type": "BLACKLIST",
                        "instruments": ["BTC_USDC"]
                    }
                ]
            }
            "#,
        );

        assert!(engine.is_allowed("SOL_USDC"));
        assert!(!engine.is_allowed("BTC_USDC"));
        assert!(!engine.is_allowed("ETH_USDC"));
    }

    #[test]
    fn test_multiple_whitelists_are_combined() {
        let engine = create_engine(
            r#"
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
                        "query_type": "WHITELIST",
                        "instruments": ["ETH_USDC"]
                    }
                ]
            }
            "#,
        );

        assert!(engine.is_allowed("SOL_USDC"));
        assert!(engine.is_allowed("ETH_USDC"));
        assert!(!engine.is_allowed("BTC_USDC"));
    }

    #[test]
    fn test_no_whitelist_allows_non_blacklisted_instruments() {
        let engine = create_engine(
            r#"
            {
                "orderbook_enabled": true,
                "query": [
                    {
                        "id": 1,
                        "query_type": "BLACKLIST",
                        "instruments": ["BTC_USDC"]
                    }
                ]
            }
            "#,
        );

        assert!(engine.is_allowed("SOL_USDC"));
        assert!(!engine.is_allowed("BTC_USDC"));
    }

    #[test]
    fn test_empty_whitelist_allows_nothing() {
        let engine = create_engine(
            r#"
            {
                "orderbook_enabled": true,
                "query": [
                    {
                        "id": 1,
                        "query_type": "WHITELIST",
                        "instruments": []
                    }
                ]
            }
            "#,
        );

        assert!(!engine.is_allowed("SOL_USDC"));
        assert!(!engine.is_allowed("BTC_USDC"));
    }

    #[test]
    fn test_unchanged_queries_are_not_reported_as_changes() {
        let mut engine = create_engine(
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
        );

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

        let changes = engine.reload(new_config).unwrap();

        assert!(!changes.has_changes());
    }

    #[test]
    fn test_modified_query_with_same_id_is_detected() {
        let mut engine = create_engine(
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
        );

        let new_config: FilterConfig = serde_json::from_str(
            r#"
            {
                "orderbook_enabled": true,
                "query": [
                    {
                        "id": 1,
                        "query_type": "WHITELIST",
                        "instruments": ["ETH_USDC"]
                    }
                ]
            }
            "#,
        )
        .unwrap();

        let changes = engine.reload(new_config).unwrap();

        assert_eq!(changes.modified_query_ids, vec![1]);
        assert!(!engine.is_allowed("SOL_USDC"));
        assert!(engine.is_allowed("ETH_USDC"));
    }

    #[test]
    fn test_added_and_removed_queries_are_detected() {
        let mut engine = create_engine(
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
        );

        let new_config: FilterConfig = serde_json::from_str(
            r#"
            {
                "orderbook_enabled": true,
                "query": [
                    {
                        "id": 2,
                        "query_type": "BLACKLIST",
                        "instruments": ["BTC_USDC"]
                    }
                ]
            }
            "#,
        )
        .unwrap();

        let changes = engine.reload(new_config).unwrap();

        assert_eq!(changes.added_query_ids, vec![2]);
        assert_eq!(changes.removed_query_ids, vec![1]);
    }

    #[test]
    fn test_orderbook_switch_change_is_detected() {
        let mut engine = create_engine(
            r#"
            {
                "orderbook_enabled": true,
                "query": []
            }
            "#,
        );

        let new_config: FilterConfig = serde_json::from_str(
            r#"
            {
                "orderbook_enabled": false,
                "query": []
            }
            "#,
        )
        .unwrap();

        let changes = engine.reload(new_config).unwrap();

        assert_eq!(changes.orderbook_enabled_changed, Some(false));
        assert!(!engine.orderbook_enabled());
    }

    #[test]
    fn test_duplicate_query_ids_are_rejected() {
        let config: FilterConfig = serde_json::from_str(
            r#"
            {
                "orderbook_enabled": true,
                "query": [
                    {
                        "id": 1,
                        "query_type": "WHITELIST",
                        "instruments": ["SOL_USDC"]
                    },
                    {
                        "id": 1,
                        "query_type": "BLACKLIST",
                        "instruments": ["BTC_USDC"]
                    }
                ]
            }
            "#,
        )
        .unwrap();

        let result = FilterEngine::new(config);

        assert!(matches!(result, Err(FilterError::DuplicateQueryId(1))));
    }

    #[test]
    fn test_unknown_query_type_is_rejected() {
        let json = r#"
        {
            "orderbook_enabled": true,
            "query": [
                {
                    "id": 1,
                    "query_type": "UNKNOWN",
                    "instruments": ["SOL_USDC"]
                }
            ]
        }
        "#;

        assert!(serde_json::from_str::<FilterConfig>(json).is_err());
    }

    #[test]
    fn test_missing_instruments_field_is_rejected() {
        let json = r#"
        {
            "orderbook_enabled": true,
            "query": [
                {
                    "id": 1,
                    "query_type": "WHITELIST"
                }
            ]
        }
        "#;

        assert!(serde_json::from_str::<FilterConfig>(json).is_err());
    }

    #[test]
    fn test_empty_instrument_name_is_rejected() {
        let config: FilterConfig = serde_json::from_str(
            r#"
            {
                "orderbook_enabled": true,
                "query": [
                    {
                        "id": 1,
                        "query_type": "WHITELIST",
                        "instruments": ["SOL_USDC", "  "]
                    }
                ]
            }
            "#,
        )
        .unwrap();

        let result = FilterEngine::new(config);

        assert!(matches!(
            result,
            Err(FilterError::EmptyInstrument { query_id: 1 })
        ));
    }

    #[test]
    fn test_invalid_reload_preserves_previous_filter_state() {
        let mut engine = create_engine(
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
        );

        let invalid_config: FilterConfig = serde_json::from_str(
            r#"
            {
                "orderbook_enabled": false,
                "query": [
                    {
                        "id": 1,
                        "query_type": "WHITELIST",
                        "instruments": ["ETH_USDC"]
                    },
                    {
                        "id": 1,
                        "query_type": "BLACKLIST",
                        "instruments": ["BTC_USDC"]
                    }
                ]
            }
            "#,
        )
        .unwrap();

        let result = engine.reload(invalid_config);

        assert!(result.is_err());

        // The old configuration must still be active.
        assert!(engine.orderbook_enabled());
        assert!(engine.is_allowed("SOL_USDC"));
        assert!(!engine.is_allowed("ETH_USDC"));
    }
}
