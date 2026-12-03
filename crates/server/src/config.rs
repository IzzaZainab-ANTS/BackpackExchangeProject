use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub(crate) struct ServerConfig {
    pub(crate) logging: LoggingConfig,
    pub(crate) exchange_endpoints: ExchangeEndpoints,
    pub(crate) filter_file: String,
    pub(crate) request_interval_sec: u64,
    pub(crate) filter_interval_sec: u64,
    pub(crate) router_bind_endpoint: String,
    pub(crate) pub_bind_endpoint: String,
}

#[derive(Debug, Deserialize)]
pub(crate) struct LoggingConfig {
    pub(crate) level: String,
    pub(crate) file: bool,
    pub(crate) console: bool,
    pub(crate) file_path: String,
}

#[derive(Debug, Deserialize)]
pub(crate) struct ExchangeEndpoints {
    pub(crate) spot_market_info_uri: String,
    pub(crate) ws_uri: String,
}
impl ServerConfig {
    fn validate(&self, path: &std::path::Path) -> Result<(), ConfigError> {
        if self.request_interval_sec == 0 {
            return Err(ConfigError::InvalidValue {
                path: path.to_path_buf(),
                field: "request_interval_sec",
                reason: "must be greater than zero".to_string(),
            });
        }

        if self.filter_interval_sec == 0 {
            return Err(ConfigError::InvalidValue {
                path: path.to_path_buf(),
                field: "filter_interval_sec",
                reason: "must be greater than zero".to_string(),
            });
        }

        if self.filter_file.trim().is_empty() {
            return Err(ConfigError::InvalidValue {
                path: path.to_path_buf(),
                field: "filter_file",
                reason: "must not be empty".to_string(),
            });
        }

        if self
            .exchange_endpoints
            .spot_market_info_uri
            .trim()
            .is_empty()
        {
            return Err(ConfigError::InvalidValue {
                path: path.to_path_buf(),
                field: "spot_market_info_uri",
                reason: "must not be empty".to_string(),
            });
        }

        if self.exchange_endpoints.ws_uri.trim().is_empty() {
            return Err(ConfigError::InvalidValue {
                path: path.to_path_buf(),
                field: "ws_uri",
                reason: "must not be empty".to_string(),
            });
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

        if self.router_bind_endpoint.trim().is_empty() {
            return Err(ConfigError::InvalidValue {
                path: path.to_path_buf(),
                field: "router_bind_endpoint",
                reason: "must not be empty".to_string(),
            });
        }

        if self.pub_bind_endpoint.trim().is_empty() {
            return Err(ConfigError::InvalidValue {
                path: path.to_path_buf(),
                field: "pub_bind_endpoint",
                reason: "must not be empty".to_string(),
            });
        }

        Ok(())
    }
}
use std::path::PathBuf;
use thiserror::Error;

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
pub(crate) fn load_server_config(
    path: impl AsRef<std::path::Path>,
) -> Result<ServerConfig, ConfigError> {
    let path = path.as_ref();

    // Read the configuration file.
    let contents = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
        path: path.to_path_buf(),
        source,
    })?;

    // Convert JSON into our ServerConfig structure.
    let config: ServerConfig =
        serde_json::from_str(&contents).map_err(|source| ConfigError::Parse {
            path: path.to_path_buf(),
            source,
        })?;

    // Validate the configuration after deserialization.
    config.validate(path)?;

    Ok(config)
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn create_temp_file(contents: &str) -> PathBuf {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();

        let path = std::env::temp_dir().join(format!("server_config_test_{timestamp}.json"));

        fs::write(&path, contents).unwrap();

        path
    }

    #[test]
    fn loads_valid_configuration() {
        let json = r#"
        {
            "logging": {
                "level": "trace",
                "file": true,
                "console": true,

    "file_path": "logs/server.log"
            },
            "exchange_endpoints": {
                "spot_market_info_uri": "https://api.backpack.exchange/api/v1/markets",
                "ws_uri": "wss://ws.backpack.exchange"
            },
            "filter_file": "filter.json",
            "request_interval_sec": 60,
            "filter_interval_sec": 30,
            "router_bind_endpoint": "tcp://*:5555",
            "pub_bind_endpoint": "tcp://*:5556"
        }
        "#;

        let path = create_temp_file(json);

        let result = load_server_config(&path);

        assert!(result.is_ok());

        let config = result.unwrap();

        assert_eq!(config.request_interval_sec, 60);
        assert_eq!(config.filter_interval_sec, 30);
        assert_eq!(config.filter_file, "filter.json");

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn missing_file_returns_read_error() {
        let path = std::env::temp_dir().join("this_configuration_file_does_not_exist.json");

        let result = load_server_config(&path);

        assert!(matches!(result, Err(ConfigError::Read { .. })));
    }

    #[test]
    fn invalid_json_returns_parse_error() {
        let path = create_temp_file("{ invalid json }");

        let result = load_server_config(&path);

        assert!(matches!(result, Err(ConfigError::Parse { .. })));

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn zero_request_interval_returns_validation_error() {
        let json = r#"
    {
        "logging": {
            "level": "trace",
            "file": true,
            "console": true,

    "file_path": "logs/server.log"
        },
        "exchange_endpoints": {
            "spot_market_info_uri": "https://api.backpack.exchange/api/v1/markets",
            "ws_uri": "wss://ws.backpack.exchange"
        },
        "filter_file": "filter.json",
        "request_interval_sec": 0,
        "filter_interval_sec": 60,
        "router_bind_endpoint": "tcp://*:5555",
        "pub_bind_endpoint": "tcp://*:5556"
    }
    "#;

        let path = create_temp_file(json);

        let result = load_server_config(&path);

        assert!(matches!(
            result,
            Err(ConfigError::InvalidValue {
                field: "request_interval_sec",
                ..
            })
        ));

        fs::remove_file(path).unwrap();
    }
    #[test]
    fn invalid_logging_level_returns_validation_error() {
        let json = r#"
    {
        "logging": {
            "level": "verbose",
            "file": true,
            "console": true,
            "file_path": "logs/server.log"
        },
        "exchange_endpoints": {
            "spot_market_info_uri": "https://api.backpack.exchange/api/v1/markets",
            "ws_uri": "wss://ws.backpack.exchange"
        },
        "filter_file": "filter.json",
        "request_interval_sec": 60,
        "filter_interval_sec": 60,
        "router_bind_endpoint": "tcp://*:5555",
        "pub_bind_endpoint": "tcp://*:5556"
    }
    "#;

        let path = create_temp_file(json);

        let result = load_server_config(&path);

        assert!(matches!(
            result,
            Err(ConfigError::InvalidValue {
                field: "logging.level",
                ..
            })
        ));

        fs::remove_file(path).unwrap();
    }
    #[test]
    fn disabled_logging_outputs_return_validation_error() {
        let json = r#"
    {
        "logging": {
            "level": "trace",
            "file": false,
            "console": false,
            "file_path": "logs/server.log"
        },
        "exchange_endpoints": {
            "spot_market_info_uri": "https://api.backpack.exchange/api/v1/markets",
            "ws_uri": "wss://ws.backpack.exchange"
        },
        "filter_file": "filter.json",
        "request_interval_sec": 60,
        "filter_interval_sec": 60,
        "router_bind_endpoint": "tcp://*:5555",
        "pub_bind_endpoint": "tcp://*:5556"
    }
    "#;

        let path = create_temp_file(json);

        let result = load_server_config(&path);

        assert!(matches!(
            result,
            Err(ConfigError::InvalidValue {
                field: "logging",
                ..
            })
        ));

        fs::remove_file(path).unwrap();
    }
    #[test]
    fn empty_log_file_path_returns_validation_error() {
        let json = r#"
    {
        "logging": {
            "level": "trace",
            "file": true,
            "console": true,
            "file_path": ""
        },
        "exchange_endpoints": {
            "spot_market_info_uri": "https://api.backpack.exchange/api/v1/markets",
            "ws_uri": "wss://ws.backpack.exchange"
        },
        "filter_file": "filter.json",
        "request_interval_sec": 60,
        "filter_interval_sec": 60,
        "router_bind_endpoint": "tcp://*:5555",
        "pub_bind_endpoint": "tcp://*:5556"
    }
    "#;

        let path = create_temp_file(json);

        let result = load_server_config(&path);

        assert!(matches!(
            result,
            Err(ConfigError::InvalidValue {
                field: "logging.file_path",
                ..
            })
        ));

        fs::remove_file(path).unwrap();
    }
    #[test]
    fn empty_log_file_path_is_allowed_when_file_logging_is_disabled() {
        let json = r#"
    {
        "logging": {
            "level": "info",
            "file": false,
            "console": true,
            "file_path": ""
        },
        "exchange_endpoints": {
            "spot_market_info_uri": "https://api.backpack.exchange/api/v1/markets",
            "ws_uri": "wss://ws.backpack.exchange"
        },
        "filter_file": "filter.json",
        "request_interval_sec": 60,
        "filter_interval_sec": 60,
        "router_bind_endpoint": "tcp://*:5555",
        "pub_bind_endpoint": "tcp://*:5556"
    }
    "#;

        let path = create_temp_file(json);

        let result = load_server_config(&path);

        assert!(result.is_ok());

        fs::remove_file(path).unwrap();
    }
}
