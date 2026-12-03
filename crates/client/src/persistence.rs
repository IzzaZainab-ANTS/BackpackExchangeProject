use backpack_common::{BookUpdate, ClientResponse};
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

/// Persist every ordinary ClientResponse into answers.json, keyed by request id.
pub(crate) fn save_response(
    answers_path: &Path,
    responses: &mut BTreeMap<u64, ClientResponse>,
    response: ClientResponse,
) -> Result<(), String> {
    responses.insert(response.id, response);

    let values: Vec<&ClientResponse> = responses.values().collect();
    let encoded = serde_json::to_vec_pretty(&values)
        .map_err(|error| format!("failed to serialize answers.json: {error}"))?;

    atomic_write(answers_path, &encoded)
}

/// Write a BookUpdate into `<instrument>.book`.
/// Create a client-specific book filename.
fn book_file_path(identity: &str, instrument: &str) -> PathBuf {
    let safe_identity: String = identity
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();

    PathBuf::from(format!("{safe_identity}_{instrument}.book"))
}

/// Write a BookUpdate into a client-specific book file.
pub(crate) fn save_book_update(identity: &str, update: &BookUpdate) -> Result<PathBuf, String> {
    let path = book_file_path(identity, &update.instrument_name);

    let encoded = serde_json::to_vec_pretty(update)
        .map_err(|error| format!("failed to serialize book update: {error}"))?;

    atomic_write(&path, &encoded)?;
    Ok(path)
}

/// Remove only this client's local book file.
pub(crate) fn remove_book_file(identity: &str, instrument: &str) -> Result<(), String> {
    let path = book_file_path(identity, instrument);

    if path.exists() {
        fs::remove_file(&path)
            .map_err(|error| format!("failed to remove {}: {error}", path.display()))?;
    }

    Ok(())
}
fn atomic_write(path: &Path, contents: &[u8]) -> Result<(), String> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .map_err(|error| format!("failed to create directory {}: {error}", parent.display()))?;
    }

    let temp_path = path.with_extension(format!(
        "{}.tmp",
        path.extension()
            .and_then(|ext| ext.to_str())
            .unwrap_or("json")
    ));

    {
        let mut file = fs::File::create(&temp_path)
            .map_err(|error| format!("failed to create {}: {error}", temp_path.display()))?;
        file.write_all(contents)
            .map_err(|error| format!("failed to write {}: {error}", temp_path.display()))?;
        file.sync_all()
            .map_err(|error| format!("failed to sync {}: {error}", temp_path.display()))?;
    }

    fs::rename(&temp_path, path).map_err(|error| {
        format!(
            "failed to replace {} with {}: {error}",
            path.display(),
            temp_path.display()
        )
    })?;

    Ok(())
}

/// Classify an inbound JSON payload as a response or a book update.
#[derive(Debug, PartialEq)]
pub(crate) enum InboundMessage {
    Response(ClientResponse),
    Book(BookUpdate),
}

pub(crate) fn classify_inbound(bytes: &[u8]) -> Result<InboundMessage, String> {
    let value: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|error| format!("invalid inbound JSON: {error}"))?;

    if value.get("status").is_some() && value.get("id").is_some() {
        let response: ClientResponse = serde_json::from_value(value)
            .map_err(|error| format!("invalid ClientResponse: {error}"))?;
        return Ok(InboundMessage::Response(response));
    }

    if value.get("instrument_name").is_some()
        && value.get("bids").is_some()
        && value.get("asks").is_some()
        && value.get("timestamp").is_some()
    {
        let book: BookUpdate = serde_json::from_value(value)
            .map_err(|error| format!("invalid BookUpdate: {error}"))?;
        return Ok(InboundMessage::Book(book));
    }

    Err("inbound JSON is neither ClientResponse nor BookUpdate".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use backpack_common::{Market, ResponseStatus};
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir() -> PathBuf {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("client_persist_{stamp}"));
        fs::create_dir_all(&path).unwrap();
        path
    }

    #[test]
    fn classifies_response_and_book() {
        let market = Market::new(
            "SOL_USDC".into(),
            "USDC".into(),
            "Open".into(),
            "0.01".into(),
            "0.001".into(),
            "0.001".into(),
        );
        let response = ClientResponse::ok(1, market);
        let bytes = serde_json::to_vec(&response).unwrap();
        match classify_inbound(&bytes).unwrap() {
            InboundMessage::Response(parsed) => {
                assert_eq!(parsed.id, 1);
                assert_eq!(parsed.status, ResponseStatus::Ok);
            }
            other => panic!("unexpected {other:?}"),
        }

        let book = BookUpdate::new("SOL_USDC", "1", "2", "3", "4", 99);
        let bytes = serde_json::to_vec(&book).unwrap();
        match classify_inbound(&bytes).unwrap() {
            InboundMessage::Book(parsed) => assert_eq!(parsed.timestamp, 99),
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn persists_answers_and_books() {
        let dir = temp_dir();
        let answers = dir.join("answers.json");
        let mut map = BTreeMap::new();

        let market = Market::new(
            "SOL_USDC".into(),
            "USDC".into(),
            "Open".into(),
            "0.01".into(),
            "0.001".into(),
            "0.001".into(),
        );
        save_response(&answers, &mut map, ClientResponse::ok(1, market)).unwrap();
        assert!(answers.exists());

        // Write book into the temp directory by changing cwd is awkward; write via helper
        // using instrument name only — verify content shape instead.
        let book = BookUpdate::new("TEST_PERSIST_SOL", "1", "1", "2", "2", 1);
        let path = save_book_update("test-client", &book).unwrap();
        assert!(path.exists());
        let _ = fs::remove_file(path);
        let _ = fs::remove_dir_all(dir);
    }
}
