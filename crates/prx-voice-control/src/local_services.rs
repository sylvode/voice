//! Addresses of the local model services used by the realtime voice path.
//!
//! Every value can be overridden through an environment variable; when the
//! variable is unset the previous hard-coded default applies.

use std::sync::LazyLock;

/// Environment variable for the ASR server base URL.
pub const ENV_ASR_URL: &str = "ASR_URL";
/// Environment variable for the OpenAI-compatible LLM server base URL.
pub const ENV_LLM_BASE_URL: &str = "LLM_BASE_URL";
/// Environment variable for the LLM model name sent in the request.
pub const ENV_LLM_MODEL: &str = "LLM_MODEL";
/// Environment variable for the optional LLM API key (sent as a Bearer token).
pub const ENV_LLM_API_KEY: &str = "LLM_API_KEY";
/// Legacy fallback for `LLM_BASE_URL` (Ollama also serves `/v1/chat/completions`).
pub const ENV_OLLAMA_URL: &str = "OLLAMA_URL";
/// Legacy fallback for `LLM_MODEL`.
pub const ENV_OLLAMA_MODEL: &str = "OLLAMA_MODEL";

/// Default LLM base URL (llama.cpp `llama-server` default port).
pub const DEFAULT_LLM_BASE_URL: &str = "http://localhost:8080";
/// Default LLM model name (llama-server ignores it; Ollama needs a pulled model).
pub const DEFAULT_LLM_MODEL: &str = "qwen2.5:1.5b";
/// Environment variable for the zh TTS server base URL.
pub const ENV_TTS_URL: &str = "TTS_URL";
/// Environment variable for the en TTS server base URL.
pub const ENV_TTS_EN_URL: &str = "TTS_EN_URL";
/// Environment variable for the voice clone TTS server base URL.
pub const ENV_TTS_CLONE_URL: &str = "TTS_CLONE_URL";

/// Resolved local service endpoints.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalServices {
    pub asr_url: String,
    /// Base URL of an OpenAI-compatible server (`{base}/v1/chat/completions`).
    pub llm_base_url: String,
    pub llm_model: String,
    /// Bearer token; `None` when unset or empty.
    pub llm_api_key: Option<String>,
    pub tts_url: String,
    pub tts_en_url: String,
    pub tts_clone_url: String,
}

impl LocalServices {
    /// Resolve every value through `lookup`, falling back to the defaults.
    /// Empty values are treated as unset.
    pub fn from_lookup<F: Fn(&str) -> Option<String>>(lookup: F) -> Self {
        let opt = |key: &str| lookup(key).filter(|v| !v.trim().is_empty());
        let get = |key: &str, default: &str| opt(key).unwrap_or_else(|| default.to_string());
        let get_with_fallback = |key: &str, legacy: &str, default: &str| {
            opt(key)
                .or_else(|| opt(legacy))
                .unwrap_or_else(|| default.to_string())
        };
        Self {
            asr_url: get(ENV_ASR_URL, "http://localhost:8765"),
            llm_base_url: get_with_fallback(ENV_LLM_BASE_URL, ENV_OLLAMA_URL, DEFAULT_LLM_BASE_URL),
            llm_model: get_with_fallback(ENV_LLM_MODEL, ENV_OLLAMA_MODEL, DEFAULT_LLM_MODEL),
            llm_api_key: opt(ENV_LLM_API_KEY).map(|k| k.trim().to_string()),
            tts_url: get(ENV_TTS_URL, "http://localhost:8766"),
            tts_en_url: get(ENV_TTS_EN_URL, "http://localhost:8767"),
            tts_clone_url: get(ENV_TTS_CLONE_URL, "http://localhost:8768"),
        }
    }

    /// Resolve from the process environment.
    pub fn from_env() -> Self {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    /// Process-wide instance, resolved once on first use.
    pub fn get() -> &'static LocalServices {
        static INSTANCE: LazyLock<LocalServices> = LazyLock::new(LocalServices::from_env);
        &INSTANCE
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn defaults_are_applied() {
        // The LLM default changed from Ollama (11434) to llama-server (8080).
        let s = LocalServices::from_lookup(|_| None);
        assert_eq!(s.asr_url, "http://localhost:8765");
        assert_eq!(s.llm_base_url, "http://localhost:8080");
        assert_eq!(s.llm_model, "qwen2.5:1.5b");
        assert_eq!(s.llm_api_key, None);
        assert_eq!(s.tts_url, "http://localhost:8766");
        assert_eq!(s.tts_en_url, "http://localhost:8767");
        assert_eq!(s.tts_clone_url, "http://localhost:8768");
    }

    #[test]
    fn overrides_are_applied() {
        let env: HashMap<&str, &str> = HashMap::from([
            (ENV_ASR_URL, "http://asr:1"),
            (ENV_LLM_BASE_URL, "http://llm:2"),
            (ENV_LLM_MODEL, "qwen3.5-9b"),
            (ENV_LLM_API_KEY, " sk-test "),
            (ENV_TTS_URL, "http://tts:3"),
            (ENV_TTS_EN_URL, "http://tts-en:4"),
            (ENV_TTS_CLONE_URL, "http://clone:5"),
        ]);
        let s = LocalServices::from_lookup(|k| env.get(k).map(|v| v.to_string()));
        assert_eq!(s.asr_url, "http://asr:1");
        assert_eq!(s.llm_base_url, "http://llm:2");
        assert_eq!(s.llm_model, "qwen3.5-9b");
        assert_eq!(s.llm_api_key.as_deref(), Some("sk-test"));
        assert_eq!(s.tts_url, "http://tts:3");
        assert_eq!(s.tts_en_url, "http://tts-en:4");
        assert_eq!(s.tts_clone_url, "http://clone:5");
    }

    #[test]
    fn empty_value_falls_back_to_default() {
        let s = LocalServices::from_lookup(|k| (k == ENV_ASR_URL).then(|| "  ".to_string()));
        assert_eq!(s.asr_url, "http://localhost:8765");
    }

    #[test]
    fn partial_override_keeps_other_defaults() {
        let s = LocalServices::from_lookup(|k| (k == ENV_TTS_URL).then(|| "http://x:9".to_string()));
        assert_eq!(s.tts_url, "http://x:9");
        assert_eq!(s.asr_url, "http://localhost:8765");
    }

    #[test]
    fn legacy_ollama_variables_are_fallbacks() {
        let env: HashMap<&str, &str> = HashMap::from([
            (ENV_OLLAMA_URL, "http://ollama:11434"),
            (ENV_OLLAMA_MODEL, "qwen2.5:7b"),
        ]);
        let s = LocalServices::from_lookup(|k| env.get(k).map(|v| v.to_string()));
        assert_eq!(s.llm_base_url, "http://ollama:11434");
        assert_eq!(s.llm_model, "qwen2.5:7b");
    }

    #[test]
    fn new_llm_variables_win_over_legacy_ones() {
        let env: HashMap<&str, &str> = HashMap::from([
            (ENV_LLM_BASE_URL, "http://new:1"),
            (ENV_LLM_MODEL, "new-model"),
            (ENV_OLLAMA_URL, "http://old:2"),
            (ENV_OLLAMA_MODEL, "old-model"),
        ]);
        let s = LocalServices::from_lookup(|k| env.get(k).map(|v| v.to_string()));
        assert_eq!(s.llm_base_url, "http://new:1");
        assert_eq!(s.llm_model, "new-model");
    }

    #[test]
    fn empty_new_variable_falls_through_to_legacy_then_default() {
        let env: HashMap<&str, &str> =
            HashMap::from([(ENV_LLM_BASE_URL, ""), (ENV_OLLAMA_URL, "http://old:2")]);
        let s = LocalServices::from_lookup(|k| env.get(k).map(|v| v.to_string()));
        assert_eq!(s.llm_base_url, "http://old:2");
        assert_eq!(s.llm_model, DEFAULT_LLM_MODEL);
    }

    #[test]
    fn empty_api_key_is_none() {
        let s = LocalServices::from_lookup(|k| (k == ENV_LLM_API_KEY).then(|| "  ".to_string()));
        assert_eq!(s.llm_api_key, None);
    }
}
