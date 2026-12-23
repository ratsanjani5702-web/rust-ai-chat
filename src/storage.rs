use std::fs;
use std::path::{Path, PathBuf};

use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::models::{ChatMessage, EndpointConfig};

const CONFIG_FILE: &str = "config.json";
const HISTORY_FILE: &str = "history.json";

#[derive(Debug, Clone)]
pub struct Storage {
    base_dir: Option<PathBuf>,
}

impl Storage {
    pub fn new(base_dir: Option<PathBuf>) -> Self {
        if let Some(ref dir) = base_dir {
            if let Err(err) = fs::create_dir_all(dir) {
                log::warn!("Failed to create internal data dir {:?}: {}", dir, err);
            }
        } else {
            log::warn!("Android internal_data_path() returned None; persistence disabled.");
        }
        Self { base_dir }
    }

    pub fn load_config(&self) -> EndpointConfig {
        self.load_json(CONFIG_FILE).unwrap_or_default()
    }

    pub fn save_config(&self, config: &EndpointConfig) -> Result<(), String> {
        self.save_json(CONFIG_FILE, config)
    }

    pub fn load_history(&self) -> Vec<ChatMessage> {
        self.load_json(HISTORY_FILE).unwrap_or_default()
    }

    pub fn save_history(&self, messages: &[ChatMessage]) -> Result<(), String> {
        self.save_json(HISTORY_FILE, messages)
    }

    fn load_json<T: DeserializeOwned>(&self, filename: &str) -> Option<T> {
        let path = self.file_path(filename)?;
        let content = fs::read_to_string(&path).ok()?;
        match serde_json::from_str::<T>(&content) {
            Ok(parsed) => Some(parsed),
            Err(err) => {
                log::warn!("Failed to parse {:?}: {}", path, err);
                None
            }
        }
    }

    fn save_json<T: Serialize + ?Sized>(&self, filename: &str, value: &T) -> Result<(), String> {
        let Some(path) = self.file_path(filename) else {
            return Ok(());
        };
        let serialized = serde_json::to_string_pretty(value)
            .map_err(|e| format!("JSON serialize error: {e}"))?;
        write_atomic(&path, serialized.as_bytes())
    }

    fn file_path(&self, filename: &str) -> Option<PathBuf> {
        self.base_dir.as_ref().map(|dir| dir.join(filename))
    }
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let tmp_path = path.with_extension("json.tmp");
    fs::write(&tmp_path, bytes).map_err(|e| format!("Failed writing {:?}: {e}", tmp_path))?;
    fs::rename(&tmp_path, path).map_err(|e| format!("Failed renaming {:?}: {e}", path))
}
