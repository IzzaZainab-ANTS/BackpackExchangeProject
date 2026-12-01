use crate::config::LoggingConfig;

use log::LevelFilter;
use std::error::Error;
use std::fs;
use std::path::Path;

pub(crate) fn initialize_logging(config: &LoggingConfig) -> Result<(), Box<dyn Error>> {
    let level = match config.level.to_lowercase().as_str() {
        "error" => LevelFilter::Error,
        "warn" => LevelFilter::Warn,
        "info" => LevelFilter::Info,
        "debug" => LevelFilter::Debug,
        "trace" => LevelFilter::Trace,
        _ => unreachable!("Logging level should already be validated"),
    };

    let mut dispatch = fern::Dispatch::new()
        .level(level)
        .format(|out, message, record| {
            out.finish(format_args!(
                "[{}] [{}] {}",
                record.level(),
                record.target(),
                message
            ))
        });

    if config.console {
        dispatch = dispatch.chain(std::io::stdout());
    }

    if config.file {
        let log_path = Path::new(&config.file_path);

        if let Some(parent) = log_path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }

        dispatch = dispatch.chain(fern::log_file(log_path)?);
    }

    dispatch.apply()?;

    Ok(())
}
