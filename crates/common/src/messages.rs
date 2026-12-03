use serde::{Deserialize, Serialize};

use crate::Market;

/// Client query / ZMQ request operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum QueryType {
    Get,
    Update,
    Delete,
    Subscribe,
    Unsubscribe,
}

/// Partial market fields accepted by an UPDATE query.
///
/// Unknown fields are rejected. `symbol` cannot be patched.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MarketUpdate {
    pub order_book_state: Option<String>,
    pub quote_symbol: Option<String>,
    pub tick_size: Option<String>,
    pub min_quantity: Option<String>,
    pub step_size: Option<String>,
}

impl MarketUpdate {
    /// Returns true when at least one patch field is present.
    pub fn has_fields(&self) -> bool {
        self.order_book_state.is_some()
            || self.quote_symbol.is_some()
            || self.tick_size.is_some()
            || self.min_quantity.is_some()
            || self.step_size.is_some()
    }

    /// Validates that the patch is non-empty and that supplied values are usable.
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if !self.has_fields() {
            return Err(ProtocolError::EmptyUpdatePatch);
        }

        validate_optional_non_empty(self.order_book_state.as_deref(), "orderBookState")?;
        validate_optional_non_empty(self.quote_symbol.as_deref(), "quoteSymbol")?;
        validate_optional_non_empty(self.tick_size.as_deref(), "tickSize")?;
        validate_optional_non_empty(self.min_quantity.as_deref(), "minQuantity")?;
        validate_optional_non_empty(self.step_size.as_deref(), "stepSize")?;

        Ok(())
    }
}

fn validate_optional_non_empty(
    value: Option<&str>,
    field: &'static str,
) -> Result<(), ProtocolError> {
    if let Some(text) = value
        && text.trim().is_empty()
    {
        return Err(ProtocolError::InvalidUpdateField { field });
    }

    Ok(())
}

/// Single client query entry and ZMQ request body.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClientRequest {
    pub id: u64,
    pub query_type: QueryType,
    pub instrument_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<MarketUpdate>,
    /// Internal SUB connection generation. Optional in query.json; filled by the client.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscription_generation: Option<u64>,
}

impl ClientRequest {
    /// Validates structural rules for the request.
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if self.instrument_name.trim().is_empty() {
            return Err(ProtocolError::EmptyInstrumentName);
        }

        match self.query_type {
            QueryType::Update => match &self.data {
                None => Err(ProtocolError::MissingUpdateData),
                Some(update) => update.validate(),
            },
            _ => {
                if self.data.is_some() {
                    return Err(ProtocolError::UnexpectedUpdateData);
                }
                Ok(())
            }
        }
    }
}

/// Status field on ZMQ responses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ResponseStatus {
    Ok,
    Error,
}

/// Successful or error response returned to the client (same `id` as the request).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClientResponse {
    pub id: u64,
    pub status: ResponseStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Market>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl ClientResponse {
    pub fn ok(id: u64, data: Market) -> Self {
        Self {
            id,
            status: ResponseStatus::Ok,
            data: Some(data),
            error: None,
        }
    }

    pub fn error(id: u64, message: impl Into<String>) -> Self {
        Self {
            id,
            status: ResponseStatus::Error,
            data: None,
            error: Some(message.into()),
        }
    }

    pub fn is_ok(&self) -> bool {
        matches!(self.status, ResponseStatus::Ok)
    }

    pub fn is_error(&self) -> bool {
        matches!(self.status, ResponseStatus::Error)
    }
}

/// Live top-of-book (BookTicker) update published on the XPUB socket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookUpdate {
    pub instrument_name: String,
    /// `[price, quantity]` at best bid.
    pub bids: [String; 2],
    /// `[price, quantity]` at best ask.
    pub asks: [String; 2],
    pub timestamp: u64,
}

/// Parsed client-specific XPUB/SUB topic parts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientTopicParts {
    pub runtime_identity: Vec<u8>,
    pub generation: u64,
    pub instrument: String,
}

impl BookUpdate {
    pub fn new(
        instrument_name: impl Into<String>,
        bid_price: impl Into<String>,
        bid_qty: impl Into<String>,
        ask_price: impl Into<String>,
        ask_qty: impl Into<String>,
        timestamp: u64,
    ) -> Self {
        Self {
            instrument_name: instrument_name.into(),
            bids: [bid_price.into(), bid_qty.into()],
            asks: [ask_price.into(), ask_qty.into()],
            timestamp,
        }
    }

    /// Client-specific XPUB/SUB topic.
    ///
    /// Format: `csub.v1.<hex(runtime_id)>.<generation>.<hex(instrument)> `
    /// Hex encoding avoids delimiter collisions with user-controlled values.
    /// Trailing space prevents unintended prefix matches.
    pub fn client_topic(runtime_identity: &[u8], instrument: &str, generation: u64) -> String {
        format!(
            "csub.v1.{}.{}.{} ",
            bytes_to_hex(runtime_identity),
            generation,
            bytes_to_hex(instrument.as_bytes())
        )
    }

    /// Parse a client-specific topic produced by [`BookUpdate::client_topic`].
    pub fn parse_client_topic(topic: &str) -> Option<ClientTopicParts> {
        let topic = topic.trim_end_matches(' ');
        let rest = topic.strip_prefix("csub.v1.")?;
        let mut parts = rest.splitn(3, '.');
        let identity_hex = parts.next()?;
        let generation = parts.next()?.parse::<u64>().ok()?;
        let instrument_hex = parts.next()?;
        if parts.next().is_some() {
            return None;
        }
        let runtime_identity = hex_to_bytes(identity_hex)?;
        let instrument_bytes = hex_to_bytes(instrument_hex)?;
        let instrument = String::from_utf8(instrument_bytes).ok()?;
        Some(ClientTopicParts {
            runtime_identity,
            generation,
            instrument,
        })
    }
}

fn bytes_to_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(char::from_digit((byte >> 4) as u32, 16).unwrap());
        out.push(char::from_digit((byte & 0x0f) as u32, 16).unwrap());
    }
    out
}

fn hex_to_bytes(input: &str) -> Option<Vec<u8>> {
    if !input.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(input.len() / 2);
    let bytes = input.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        let hi = (bytes[index] as char).to_digit(16)?;
        let lo = (bytes[index + 1] as char).to_digit(16)?;
        out.push(((hi << 4) | lo) as u8);
        index += 2;
    }
    Some(out)
}

/// Protocol-level validation and parse errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProtocolError {
    EmptyInstrumentName,
    MissingUpdateData,
    UnexpectedUpdateData,
    EmptyUpdatePatch,
    InvalidUpdateField { field: &'static str },
    InvalidJson(String),
}

impl std::fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EmptyInstrumentName => write!(f, "instrument_name must not be empty"),
            Self::MissingUpdateData => write!(f, "UPDATE requires a data object"),
            Self::UnexpectedUpdateData => {
                write!(f, "data is only allowed on UPDATE requests")
            }
            Self::EmptyUpdatePatch => write!(f, "UPDATE data must include at least one field"),
            Self::InvalidUpdateField { field } => {
                write!(f, "UPDATE field '{field}' must not be empty")
            }
            Self::InvalidJson(message) => write!(f, "invalid JSON: {message}"),
        }
    }
}

impl std::error::Error for ProtocolError {}

/// Parse and validate a client request from JSON bytes.
pub fn parse_client_request(bytes: &[u8]) -> Result<ClientRequest, ProtocolError> {
    let request: ClientRequest = serde_json::from_slice(bytes)
        .map_err(|error| ProtocolError::InvalidJson(error.to_string()))?;
    request.validate()?;
    Ok(request)
}

/// Client `query.json` schema.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueryFile {
    pub query: Vec<ClientRequest>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_market() -> Market {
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
    fn serializes_get_request() {
        let request = ClientRequest {
            id: 1,
            query_type: QueryType::Get,
            instrument_name: "SOL_USDC".to_string(),
            data: None,
            subscription_generation: None,
        };

        let json = serde_json::to_value(&request).unwrap();
        assert_eq!(json["id"], 1);
        assert_eq!(json["query_type"], "GET");
        assert_eq!(json["instrument_name"], "SOL_USDC");
        assert!(json.get("data").is_none());
    }

    #[test]
    fn deserializes_update_request() {
        let json = r#"
        {
            "id": 2,
            "query_type": "UPDATE",
            "instrument_name": "ETH_USDC",
            "data": { "orderBookState": "PostOnly" }
        }
        "#;

        let request: ClientRequest = serde_json::from_str(json).unwrap();
        assert_eq!(request.query_type, QueryType::Update);
        assert_eq!(
            request.data.as_ref().unwrap().order_book_state.as_deref(),
            Some("PostOnly")
        );
        assert!(request.validate().is_ok());
    }

    #[test]
    fn rejects_invalid_query_type() {
        let json = r#"
        {
            "id": 1,
            "query_type": "UNKNOWN",
            "instrument_name": "SOL_USDC"
        }
        "#;

        assert!(serde_json::from_str::<ClientRequest>(json).is_err());
    }

    #[test]
    fn rejects_empty_update_patch() {
        let request = ClientRequest {
            id: 2,
            query_type: QueryType::Update,
            instrument_name: "ETH_USDC".to_string(),
            data: Some(MarketUpdate::default()),
            subscription_generation: None,
        };

        assert_eq!(request.validate(), Err(ProtocolError::EmptyUpdatePatch));
    }

    #[test]
    fn rejects_unknown_update_fields() {
        let json = r#"
        {
            "orderBookState": "PostOnly",
            "symbol": "ETH_USDC"
        }
        "#;

        assert!(serde_json::from_str::<MarketUpdate>(json).is_err());
    }

    #[test]
    fn rejects_update_without_data() {
        let request = ClientRequest {
            id: 2,
            query_type: QueryType::Update,
            instrument_name: "ETH_USDC".to_string(),
            data: None,
            subscription_generation: None,
        };

        assert_eq!(request.validate(), Err(ProtocolError::MissingUpdateData));
    }

    #[test]
    fn serializes_ok_response() {
        let response = ClientResponse::ok(1, sample_market());
        let json = serde_json::to_value(&response).unwrap();

        assert_eq!(json["id"], 1);
        assert_eq!(json["status"], "OK");
        assert_eq!(json["data"]["symbol"], "SOL_USDC");
        assert_eq!(json["data"]["quoteSymbol"], "USDC");
        assert!(json.get("error").is_none());
    }

    #[test]
    fn serializes_error_response() {
        let response = ClientResponse::error(3, "instrument not found");
        let json = serde_json::to_value(&response).unwrap();

        assert_eq!(json["id"], 3);
        assert_eq!(json["status"], "ERROR");
        assert_eq!(json["error"], "instrument not found");
        assert!(json.get("data").is_none());
    }

    #[test]
    fn deserializes_response_roundtrip() {
        let original = ClientResponse::ok(9, sample_market());
        let encoded = serde_json::to_vec(&original).unwrap();
        let decoded: ClientResponse = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded, original);
    }

    #[test]
    fn serializes_book_update() {
        let book = BookUpdate::new(
            "SOL_USDC",
            "142.09",
            "11.00",
            "142.13",
            "8.40",
            1764158400000,
        );
        let json = serde_json::to_value(&book).unwrap();

        assert_eq!(json["instrument_name"], "SOL_USDC");
        assert_eq!(json["bids"][0], "142.09");
        assert_eq!(json["asks"][1], "8.40");
        assert_eq!(json["timestamp"], 1764158400000_u64);
    }

    #[test]
    fn client_topic_roundtrips_safely() {
        let identity = b"client-1-session-abc";
        let topic = BookUpdate::client_topic(identity, "SOL_USDC", 7);
        assert!(topic.ends_with(' '));
        let parsed = BookUpdate::parse_client_topic(&topic).unwrap();
        assert_eq!(parsed.runtime_identity, identity);
        assert_eq!(parsed.generation, 7);
        assert_eq!(parsed.instrument, "SOL_USDC");
    }

    #[test]
    fn client_topic_handles_delimiter_like_instrument_names() {
        let identity = b"id.with.dots";
        let topic = BookUpdate::client_topic(identity, "A.B.C", 1);
        let parsed = BookUpdate::parse_client_topic(&topic).unwrap();
        assert_eq!(parsed.runtime_identity, identity);
        assert_eq!(parsed.instrument, "A.B.C");
    }

    #[test]
    fn subscription_generation_defaults_when_absent() {
        let json = r#"{"id":1,"query_type":"SUBSCRIBE","instrument_name":"SOL_USDC"}"#;
        let request: ClientRequest = serde_json::from_str(json).unwrap();
        assert_eq!(request.subscription_generation, None);
    }

    #[test]
    fn parse_client_request_rejects_invalid_json() {
        let result = parse_client_request(b"{ invalid");
        assert!(matches!(result, Err(ProtocolError::InvalidJson(_))));
    }
}
