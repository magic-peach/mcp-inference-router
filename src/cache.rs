//! Exact-match prompt cache with a TTL.

use dashmap::DashMap;
use sha2::{Digest, Sha256};

use crate::config::CacheConfig;

#[derive(Debug, Clone, PartialEq)]
pub struct CachedCompletion {
    pub text: String,
    pub backend: String,
    pub input_tokens: u32,
    pub output_tokens: u32,
}

struct Entry {
    value: CachedCompletion,
    inserted_ms: u64,
}

pub struct PromptCache {
    cfg: CacheConfig,
    map: DashMap<String, Entry>,
}

impl PromptCache {
    pub fn new(cfg: CacheConfig) -> Self {
        Self {
            cfg,
            map: DashMap::new(),
        }
    }

    /// Key covers everything that changes the answer: task type, token
    /// limit and the exact prompt text.
    pub fn key(task_type: Option<&str>, max_tokens: u32, prompt: &str) -> String {
        let mut h = Sha256::new();
        h.update(task_type.unwrap_or("").as_bytes());
        h.update([0]);
        h.update(max_tokens.to_le_bytes());
        h.update([0]);
        h.update(prompt.as_bytes());
        hex::encode(h.finalize())
    }

    /// Like [`key`](Self::key), but a response schema also changes the
    /// answer, so it is part of the key. Without a schema the key is the
    /// same as `key`, so existing cache entries stay valid.
    pub fn key_with_schema(
        task_type: Option<&str>,
        max_tokens: u32,
        prompt: &str,
        schema: Option<&serde_json::Value>,
    ) -> String {
        match schema {
            None => Self::key(task_type, max_tokens, prompt),
            Some(s) => {
                let mut p = String::with_capacity(prompt.len() + 64);
                p.push_str(prompt);
                p.push('\0');
                p.push_str(&s.to_string());
                Self::key(task_type, max_tokens, &p)
            }
        }
    }

    /// Whether `key` would hit, without touching the entry.
    pub fn peek(&self, key: &str, now_ms: u64) -> bool {
        self.cfg.enabled
            && self
                .map
                .get(key)
                .is_some_and(|e| !self.expired(e.inserted_ms, now_ms))
    }

    pub fn get(&self, key: &str, now_ms: u64) -> Option<CachedCompletion> {
        if !self.cfg.enabled {
            return None;
        }
        let hit = self
            .map
            .get(key)
            .and_then(|e| (!self.expired(e.inserted_ms, now_ms)).then(|| e.value.clone()));
        if hit.is_none() {
            self.map
                .remove_if(key, |_, e| self.expired(e.inserted_ms, now_ms));
        }
        hit
    }

    pub fn put(&self, key: String, value: CachedCompletion, now_ms: u64) {
        if !self.cfg.enabled || self.cfg.max_entries == 0 {
            return;
        }
        if self.map.len() >= self.cfg.max_entries && !self.map.contains_key(&key) {
            self.evict(now_ms);
        }
        self.map.insert(
            key,
            Entry {
                value,
                inserted_ms: now_ms,
            },
        );
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Drops expired entries; if still full, drops the oldest one. Only runs
    /// when the cache is at capacity, so the linear scan is rare.
    fn evict(&self, now_ms: u64) {
        self.map.retain(|_, e| !self.expired(e.inserted_ms, now_ms));
        if self.map.len() >= self.cfg.max_entries {
            let oldest = self
                .map
                .iter()
                .min_by_key(|e| e.inserted_ms)
                .map(|e| e.key().clone());
            if let Some(k) = oldest {
                self.map.remove(&k);
            }
        }
    }

    fn expired(&self, inserted_ms: u64, now_ms: u64) -> bool {
        now_ms.saturating_sub(inserted_ms) >= self.cfg.ttl_secs * 1_000
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cache(ttl_secs: u64, max_entries: usize) -> PromptCache {
        PromptCache::new(CacheConfig {
            enabled: true,
            ttl_secs,
            max_entries,
        })
    }

    fn v(text: &str) -> CachedCompletion {
        CachedCompletion {
            text: text.into(),
            backend: "b".into(),
            input_tokens: 1,
            output_tokens: 1,
        }
    }

    #[test]
    fn hit_within_ttl_miss_after() {
        let c = cache(10, 10);
        let k = PromptCache::key(Some("chat"), 100, "hi");
        c.put(k.clone(), v("a"), 0);
        assert_eq!(c.get(&k, 9_999).unwrap().text, "a");
        assert!(c.get(&k, 10_000).is_none());
        assert!(c.is_empty());
    }

    #[test]
    fn key_depends_on_task_type_and_max_tokens() {
        let base = PromptCache::key(Some("chat"), 100, "hi");
        assert_ne!(base, PromptCache::key(Some("code"), 100, "hi"));
        assert_ne!(base, PromptCache::key(Some("chat"), 101, "hi"));
        assert_ne!(base, PromptCache::key(None, 100, "hi"));
        assert_eq!(base, PromptCache::key(Some("chat"), 100, "hi"));
    }

    #[test]
    fn evicts_oldest_at_capacity() {
        let c = cache(1_000, 2);
        c.put("a".into(), v("a"), 1);
        c.put("b".into(), v("b"), 2);
        c.put("c".into(), v("c"), 3);
        assert_eq!(c.len(), 2);
        assert!(c.get("a", 3).is_none());
        assert!(c.get("c", 3).is_some());
    }

    #[test]
    fn disabled_cache_never_hits() {
        let c = PromptCache::new(CacheConfig {
            enabled: false,
            ttl_secs: 100,
            max_entries: 10,
        });
        c.put("a".into(), v("a"), 0);
        assert!(c.get("a", 0).is_none());
    }
}
