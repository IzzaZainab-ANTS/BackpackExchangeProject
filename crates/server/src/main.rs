fn main() {
    // Actual server startup will go here.
}

#[cfg(test)]
mod tests {
    use backpack_common::Market;

    #[test]
    fn can_use_shared_market_type() {
        let market = Market::new(
            "SOL_USDC".to_string(),
            "USDC".to_string(),
            "Open".to_string(),
            "0.01".to_string(),
            "0.001".to_string(),
            "0.001".to_string(),
        );

        assert_eq!(market.symbol(), "SOL_USDC");
    }
}
