use serde::Deserialize;
use std::path::PathBuf;
use thiserror::Error;

#[derive(Debug, Deserialize)]
pub(crate) struct ClientConfig {
    pub(crate) logging: LoggingConfig,
    pub(crate) dealer_connect_endpoint: String,
    pub(crate) sub_connect_endpoint: String,
    pub(crate) query_file: String,
    pub(crate) query_interval_sec: u64,
    pub(crate) identity: String,
    pub(crate) request_timeout_ms: u64,
    pub(crate) answers_file: String,
}

#[derive(Debug, Deserialize)]
pub(crate) struct LoggingConfig {
    pub(crate) level: String,
    pub(crate) file: bool,
    pub(crate) console: bool,
    pub(crate) file_path: String,
}

#[derive(Debug, Error)]
pub(crate) enum ConfigError {
    #[error("Failed to read configuration file '{path}': {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("Invalid JSON in configuration file '{path}': {source}")]
    Parse {
        path: PathBuf,
        #[source]
        source: serde_json::Error,
    },

    #[error("Invalid configuration in '{path}': field '{field}' {reason}")]
    InvalidValue {
        path: PathBuf,
        field: &'static str,
        reason: String,
    },
}

impl ClientConfig {
    fn validate(&self, path: &std::path::Path) -> Result<(), ConfigError> {
        if self.query_interval_sec == 0 {
            return Err(ConfigError::InvalidValue {
                path: path.to_path_buf(),
                field: "query_interval_sec",
                reason: "must be greater than zero".to_string(),
            });
        }

        if self.request_timeout_ms == 0 {
            return Err(ConfigError::InvalidValue {
                path: path.to_path_buf(),
                field: "request_timeout_ms",
                reason: "must be greater than zero".to_string(),
            });
        }

        for (field, value) in [
            (
                "dealer_connect_endpoint",
                self.dealer_connect_endpoint.as_str(),
            ),
            ("sub_connect_endpoint", self.sub_connect_endpoint.as_str()),
            ("query_file", self.query_file.as_str()),
            ("identity", self.identity.as_str()),
            ("answers_file", self.answers_file.as_str()),
        ] {
            if value.trim().is_empty() {
                return Err(ConfigError::InvalidValue {
                    path: path.to_path_buf(),
                    field,
                    reason: "must not be empty".to_string(),
                });
            }
        }

        let valid_levels = ["error", "warn", "info", "debug", "trace"];
        let level = self.logging.level.to_lowercase();
        if !valid_levels.contains(&level.as_str()) {
            return Err(ConfigError::InvalidValue {
                path: path.to_path_buf(),
                field: "logging.level",
                reason: "must be one of: error, warn, info, debug, trace".to_string(),
            });
        }

        if !self.logging.file && !self.logging.console {
            return Err(ConfigError::InvalidValue {
                path: path.to_path_buf(),
                field: "logging",
                reason: "at least one logging output must be enabled".to_string(),
            });
        }

        if self.logging.file && self.logging.file_path.trim().is_empty() {
            return Err(ConfigError::InvalidValue {
                path: path.to_path_buf(),
                field: "logging.file_path",
                reason: "must not be empty when file logging is enabled".to_string(),
            });
        }

        Ok(())
    }
}

pub(crate) fn load_client_config(
    path: impl AsRef<std::path::Path>,
) -> Result<ClientConfig, ConfigError> {
    let path = path.as_ref();

    let contents = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
        path: path.to_path_buf(),
        source,
    })?;

    let config: ClientConfig =
        serde_json::from_str(&contents).map_err(|source| ConfigError::Parse {
            path: path.to_path_buf(),
            source,
        })?;

    config.validate(path)?;
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_file(contents: &str) -> PathBuf {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("client_config_{stamp}.json"));
        fs::write(&path, contents).unwrap();
        path
    }

    #[test]
    fn loads_valid_client_config() {
        let path = temp_file(
            r#"
            {
                "logging": {
                    "level": "info",
                    "file": false,
                    "console": true,
                    "file_path": ""
                },
                "dealer_connect_endpoint": "tcp://127.0.0.1:5555",
                "sub_connect_endpoint": "tcp://127.0.0.1:5556",
                "query_file": "query.json",
                "query_interval_sec": 60,
                "identity": "client-1",
                "request_timeout_ms": 3000,
                "answers_file": "answers.json"
            }
            "#,
        );

        let config = load_client_config(&path).unwrap();
        assert_eq!(config.query_interval_sec, 60);
        assert_eq!(config.identity, "client-1");
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn rejects_zero_interval() {
        let path = temp_file(
            r#"
            {
                "logging": {
                    "level": "info",
                    "file": false,
                    "console": true,
                    "file_path": ""
                },
                "dealer_connect_endpoint": "tcp://127.0.0.1:5555",
                "sub_connect_endpoint": "tcp://127.0.0.1:5556",
                "query_file": "query.json",
                "query_interval_sec": 0,
                "identity": "client-1",
                "request_timeout_ms": 3000,
                "answers_file": "answers.json"
            }
            "#,
        );

        let result = load_client_config(&path);
        assert!(matches!(
            result,
            Err(ConfigError::InvalidValue {
                field: "query_interval_sec",
                ..
            })
        ));
        fs::remove_file(path).unwrap();
    }
}
