use serde::Deserialize;

/// Read a secret value, supporting the `_FILE` convention for Docker/K8s secrets.
///
/// If the env var `{name}_FILE` is set, reads the secret from that file path.
/// Otherwise falls back to reading the env var `{name}` directly.
/// Returns empty string if neither is set.
pub fn resolve_secret(name: &str) -> String {
    let file_key = format!("{name}_FILE");
    if let Ok(path) = std::env::var(&file_key) {
        match std::fs::read_to_string(path.trim()) {
            Ok(secret) => return secret.trim().to_string(),
            Err(e) => {
                tracing::warn!(%file_key, error = %e, "failed to read secret file");
            }
        }
    }
    std::env::var(name).unwrap_or_default()
}

/// Format helper: redact secret strings in Debug output.
fn redact(s: &str) -> &str {
    if s.is_empty() {
        ""
    } else {
        "***"
    }
}

#[derive(Clone, Default, Deserialize)]
#[serde(default)]
pub struct CoreConfig {
    pub storage: StorageConfig,
    pub memory: MemoryConfig,
    pub embedding: EmbeddingConfig,
    pub rerank: RerankConfig,
    pub runtime: RuntimeConfig,
    pub query: QueryConfig,
    pub backup: BackupConfig,
}

impl CoreConfig {
    /// The defaults with the four stores in memory (episodic, state, cognition, run ledger):
    /// nothing is opened on disk and nothing survives the process. What an embedded, throw-away
    /// engine wants, and what a test wants: the defaults point at `./data/…`, a place every engine
    /// started from the same directory shares, and a store that cannot be opened stops the start.
    pub fn in_memory() -> Self {
        let mut config = Self::default();
        config.memory.episodic.db_path = ":memory:".into();
        config.memory.state.db_path = ":memory:".into();
        config.memory.cognition.db_path = ":memory:".into();
        config.runtime.db_path = ":memory:".into();
        config
    }
}

impl std::fmt::Debug for CoreConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CoreConfig")
            .field("storage", &self.storage)
            .field("memory", &self.memory)
            .field("embedding", &self.embedding)
            .field("rerank", &self.rerank)
            .field("runtime", &self.runtime)
            .field("query", &self.query)
            .field("backup", &self.backup)
            .finish()
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct StorageConfig {
    pub data_dir: String,
    pub engine: String,
    pub s3: S3Config,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            data_dir: "./data".into(),
            engine: "local".into(),
            s3: S3Config::default(),
        }
    }
}

#[derive(Clone, Deserialize, Default)]
#[serde(default)]
pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    pub access_key: String,
    pub secret_key: String,
    pub region: String,
}

impl std::fmt::Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Config")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("access_key", &redact(&self.access_key))
            .field("secret_key", &redact(&self.secret_key))
            .field("region", &self.region)
            .finish()
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct MemoryConfig {
    pub episodic: EpisodicConfig,
    pub semantic: SemanticConfig,
    pub state: StateConfig,
    pub cognition: CognitionConfig,
    pub promotion: PromotionConfig,
    pub query_log: QueryLogConfig,
    pub governance: GovernanceConfig,
    pub lexical: LexicalConfig,
    pub vector: VectorConfig,
}

/// Scalar kind a vector is stored as in the memory layer's HNSW index.
///
/// `f32` is exact; `f16` halves the vector memory for a recall loss that is usually within
/// noise; `i8` quarters it, with a measurable recall cost (see `docs/benchmarks-kb.md`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum VectorScalar {
    #[default]
    F32,
    F16,
    I8,
}

impl VectorScalar {
    pub fn as_str(self) -> &'static str {
        match self {
            VectorScalar::F32 => "f32",
            VectorScalar::F16 => "f16",
            VectorScalar::I8 => "i8",
        }
    }
}

/// The memory layer's vector index: precision and persistence.
///
/// ```toml
/// [memory.vector]
/// scalar = "f32"            # "f32" | "f16" | "i8"; a change rebuilds the index at the next start
/// persist = true            # save the index and load it at boot instead of rebuilding it
/// dir = ""                  # "" = <cognition db path>.vectors, next to the DuckDB file
/// save_interval_secs = 300  # periodic save when anything changed (0 = only on shutdown)
/// save_after_writes = 50000 # ... or as soon as this many writes accumulated (0 = never by count)
/// replay_margin_secs = 120  # rows written this close before a save are re-read at boot
/// exact_scan_below = 5000   # a filtered search that can see at most this many vectors ranks them
///                           # exactly instead of walking the graph (0 = never)
/// ```
///
/// A saved index is **advisory**: DuckDB stays the source of truth, and boot reconciles the
/// loaded index against it. A missing, truncated or mismatching file means a rebuild.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct VectorConfig {
    pub scalar: VectorScalar,
    pub persist: bool,
    pub dir: String,
    pub save_interval_secs: u64,
    pub save_after_writes: u64,
    /// A row stamped less than this many seconds before the saved watermark is re-read at boot:
    /// a write is stamped when it is planned and committed a moment later, so a row can be older
    /// than the watermark and still missing from (or stale in) the saved graph. Must exceed the
    /// longest plan-to-commit delay (an embedding call is the slow part).
    pub replay_margin_secs: u64,
    /// A filtered vector search whose visible set is bounded by at most this many entries (the ACL
    /// sets the caller holds, or the containers it names) reads those vectors back and ranks them
    /// exactly. The filtered graph walk is slowest when the caller sees a tiny share of a
    /// partition, and an exact scan of a few thousand vectors is cheaper there. 0 disables it.
    pub exact_scan_below: usize,
}

impl Default for VectorConfig {
    fn default() -> Self {
        Self {
            scalar: VectorScalar::F32,
            persist: true,
            dir: String::new(),
            save_interval_secs: 300,
            save_after_writes: 50_000,
            replay_margin_secs: 120,
            exact_scan_below: crate::memory::semantic::DEFAULT_EXACT_SCAN_BELOW,
        }
    }
}

/// Which lexical profile the keyword arm runs under.
///
/// ```toml
/// [memory.lexical]
/// profile = "multilingual"      # "default" (English, Porter) | "multilingual"
/// languages = ["fr", "en"]      # languages a query is tried in (multilingual only)
/// default_language = ""         # language of a row with no `doc_lang`; "" = try every language
/// ```
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct LexicalConfig {
    /// `default` keeps the English-only FTS5 `porter` index; `multilingual` indexes unstemmed,
    /// accent-folded tokens and stems at query time and in the second stage (Snowball).
    pub profile: crate::memory::lexical_ml::LexicalProfile,
    /// Languages (ISO 639-1) a query is expanded and matched in. Default `["fr", "en"]`.
    #[serde(deserialize_with = "de_string_or_seq")]
    pub languages: Vec<String>,
    /// Language of a row without a `doc_lang` facet. Empty (default): the row is scored under each
    /// configured language and keeps its best score. A code: that language. `none`: exact terms
    /// only (no stemming).
    pub default_language: String,
}

/// Accepts a TOML array or a comma-separated string (what an environment variable carries).
fn de_string_or_seq<'de, D>(deserializer: D) -> std::result::Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Either {
        One(String),
        Many(Vec<String>),
    }
    Ok(match Either::deserialize(deserializer)? {
        Either::One(s) => s
            .split(',')
            .map(|x| x.trim().to_string())
            .filter(|x| !x.is_empty())
            .collect(),
        Either::Many(v) => v,
    })
}

impl Default for LexicalConfig {
    fn default() -> Self {
        Self {
            profile: Default::default(),
            languages: vec!["fr".into(), "en".into()],
            default_language: String::new(),
        }
    }
}

/// What a tenant is allowed to write — attribution and fact shape.
///
/// Per tenant, because these are *editorial* rules, not engine settings: a team running a curated
/// corpus wants every memory attributable and every typed fact well formed, while the tenant next
/// to it is still importing a decade of unattributed notes. One global switch would force the
/// strictest tenant's policy on the loosest, so the global value is only the default and each
/// tenant may override it.
///
/// ```toml
/// [memory.governance]
/// require_provenance = false          # default for every tenant
/// fact_validation = "warn"
///
/// [memory.governance.tenants.acme]
/// require_provenance = true           # acme's writers must say where a fact came from
/// fact_validation = "strict"
/// ```
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct GovernanceConfig {
    /// Refuse a memory whose origin is not recorded (`metadata.provenance.source`, or
    /// `source_event_ids`). Off by default.
    pub require_provenance: bool,
    /// How hard the typed-fact schemas are enforced: `off` (default), `warn`, `strict`.
    pub fact_validation: crate::memory::facts::FactValidation,
    /// Per-tenant overrides, keyed by tenant id.
    pub tenants: std::collections::HashMap<String, TenantGovernance>,
}

/// One tenant's overrides. `None` means "inherit the global value" — which is why these are
/// `Option`s rather than plain fields with defaults: a missing key must not silently mean `false`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct TenantGovernance {
    pub require_provenance: Option<bool>,
    pub fact_validation: Option<crate::memory::facts::FactValidation>,
}

/// The rules that actually apply to one write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EffectiveGovernance {
    pub require_provenance: bool,
    pub fact_validation: crate::memory::facts::FactValidation,
}

impl EffectiveGovernance {
    /// Nothing is demanded — the default, and what every tenant gets until configured otherwise.
    pub fn permissive() -> Self {
        Self {
            require_provenance: false,
            fact_validation: crate::memory::facts::FactValidation::Off,
        }
    }

    /// Is there anything to check at all? Lets the write path skip validation entirely for the
    /// overwhelmingly common case of an unconfigured tenant.
    pub fn is_permissive(&self) -> bool {
        !self.require_provenance && self.fact_validation.is_off()
    }
}

impl GovernanceConfig {
    /// Resolve the rules for one tenant: its own override if it has one, else the global default.
    pub fn for_tenant(&self, tenant_id: &str) -> EffectiveGovernance {
        let over = self.tenants.get(tenant_id);
        EffectiveGovernance {
            require_provenance: over
                .and_then(|t| t.require_provenance)
                .unwrap_or(self.require_provenance),
            fact_validation: over
                .and_then(|t| t.fact_validation)
                .unwrap_or(self.fact_validation),
        }
    }
}

/// Recording of searches, so retrieval quality can be measured against real questions.
///
/// Off by default: a query is text a human typed, and on a shared server recording it is a decision
/// a team should make deliberately rather than discover. See [`crate::memory::query_log`].
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct QueryLogConfig {
    /// Record each `memory_search` as an episodic event under `ecphoria/query-log`.
    pub enabled: bool,
    /// Include the query text. With this off the shape is still recorded — result counts,
    /// similarity, latency, whether anything matched — which answers "how often do we come up
    /// empty" without storing what was asked.
    pub include_query: bool,
}

impl Default for QueryLogConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            include_query: true,
        }
    }
}

/// Which webhook events are additionally written as memories.
///
/// Webhooks land in the episodic store, which is SQL-queryable but invisible to `search_memory`.
/// Promotion makes the durable outcomes — tickets handled, incidents resolved — recallable through
/// the memory API. Off by default: it changes what a corpus contains, so it should be a decision.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct PromotionConfig {
    /// Write matching webhook events as memories in addition to episodic events.
    pub enabled: bool,
    /// `"<vendor>:<event_type>"` rules; either side may be `*`, and a trailing `*` on the event
    /// type matches by prefix. Defaults to closes/merges/resolutions — see
    /// [`crate::ingest::promote::default_rules`].
    pub rules: Vec<String>,
}

impl Default for PromotionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            rules: crate::ingest::promote::default_rules(),
        }
    }
}

/// Configuration for the memory-cognition layer (dedup, contradiction resolution, importance).
///
/// The deterministic core (subject-based contradiction resolution, exact/semantic dedup,
/// importance) is always on. LLM-based fact extraction is opt-in via `extraction = "llm"`.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct CognitionConfig {
    /// DuckDB path for the bi-temporal `memories` table.
    pub db_path: String,
    /// Cosine similarity at/above which a new memory is merged into an existing one
    /// (semantic dedup / consolidation) instead of inserted.
    pub dedup_threshold: f32,
    /// Fact-extraction strategy on `remember`: `none` (store as-is) or `llm` (opt-in).
    pub extraction: String,
    /// Completion provider for LLM extraction when `extraction = "llm"`: `ollama`, `openai`, or `none`.
    pub extraction_provider: String,
    /// Model used for LLM extraction (reuses embedding `ollama_url` / `openai_api_key`).
    pub extraction_model: String,
    /// Default importance assigned to a new memory (0.0..=1.0).
    pub default_importance: f32,
    /// Half-life (days) for time-decay of importance during `enforce_decay`.
    pub decay_half_life_days: f32,
    /// Memories whose time-decayed importance falls below this are forgotten (expired).
    pub forget_threshold: f32,
    /// Number of read connections (query concurrency). Min 1.
    #[serde(default = "default_read_pool_size")]
    pub read_pool_size: usize,
    /// Max active memories retained per scope (count-based forgetting + per-tenant quota). When a
    /// scope exceeds this after an add, the lowest-importance memories are evicted. 0 = unlimited.
    #[serde(default)]
    pub max_memories_per_scope: usize,
    /// Enable query-time knowledge-graph expansion in `memory_search` (read-path only): also pull
    /// memories linked by a graph edge to an entity mentioned in the query, so multi-hop facts that
    /// lexical/vector retrieval miss can surface. Off by default.
    /// Retrieval candidate width (read-path): active memories scanned for BM25 AND vector neighbors
    /// fetched — symmetric so hybrid fusion isn't BM25-dominated. Also caps graph edges scanned.
    #[serde(default = "default_retrieval_scan_cap")]
    pub retrieval_scan_cap: usize,
    /// Fused candidate pool kept after RRF (read-path) for the importance blend + rerank + top-k.
    #[serde(default = "default_retrieval_pool")]
    pub retrieval_pool: usize,
    /// Ceiling on ranked lexical matches **read** (permitted or not) while looking for
    /// `retrieval_scan_cap` candidates a caller's ACL allows. The enumeration stops early once it
    /// has enough permitted rows; this only bounds the worst case — a caller who may see almost
    /// nothing in a huge match set. Reaching it is logged and counted
    /// (`ecphoria_lexical_acl_ceiling_total`): that caller's keyword recall may be incomplete.
    #[serde(default = "default_retrieval_lexical_max_examined")]
    pub retrieval_lexical_max_examined: usize,
    #[serde(default)]
    pub graph_expansion: bool,
    /// Auto-populate knowledge-graph edges from each added memory via deterministic triple
    /// extraction (entity→relation→entity). Replication-safe (pure extraction + uuidv5 edge ids
    /// derived from the memory id, applied identically on every node). Off by default.
    #[serde(default)]
    pub auto_graph: bool,
    /// Weight of a memory's importance in the retrieval blend `rrf·(1 + w_imp·importance +
    /// w_rec·recency)` (read-path re-rank). 0 = pure relevance (no importance nudge). Default 0.3.
    #[serde(default = "default_importance_weight")]
    pub retrieval_importance_weight: f32,
    /// Weight of recency (30-day half-life) in the retrieval blend. 0 = no recency bias.
    /// Default 0.2. On recall benchmarks where any turn can hold the answer, lowering these two
    /// toward 0 lets pure relevance rank; raise them for assistants that should prefer fresh facts.
    #[serde(default = "default_recency_weight")]
    pub retrieval_recency_weight: f32,
    /// Weighted-RRF fusion weight of the **vector** arm in hybrid retrieval. Default 1.0 (equal to
    /// the lexical arm = plain RRF). Raise it when the embedding model is strong and BM25 is noisy.
    #[serde(default = "default_arm_weight")]
    pub retrieval_vector_weight: f32,
    /// Weighted-RRF fusion weight of the **lexical** (BM25) arm — also applied to the
    /// graph-expansion arm (both keyword-derived). Default 1.0.
    #[serde(default = "default_arm_weight")]
    pub retrieval_lexical_weight: f32,
    /// Human-in-the-loop contradiction review. When true, a subject contradiction does NOT
    /// auto-supersede the prior memory — both stay active and the conflict surfaces in the review
    /// queue (`memory_contradictions`) for a human to resolve. Off by default (deterministic
    /// auto-supersession, today's behavior).
    #[serde(default)]
    pub contradiction_review: bool,
    /// Background consolidation: interval (seconds) at which the leader forgets decayed memories
    /// (the "sleep-time" forgetting job). 0 = disabled (default). Replicated through Raft in
    /// cluster mode so every node forgets the same rows.
    #[serde(default)]
    pub decay_interval_secs: u64,
}

impl Default for CognitionConfig {
    fn default() -> Self {
        Self {
            db_path: "./data/memories.duckdb".into(),
            dedup_threshold: 0.92,
            extraction: "none".into(),
            extraction_provider: "none".into(),
            extraction_model: "llama3.2".into(),
            default_importance: 0.5,
            decay_half_life_days: 30.0,
            forget_threshold: 0.05,
            read_pool_size: default_read_pool_size(),
            max_memories_per_scope: 0,
            retrieval_scan_cap: default_retrieval_scan_cap(),
            retrieval_pool: default_retrieval_pool(),
            retrieval_lexical_max_examined: default_retrieval_lexical_max_examined(),
            graph_expansion: false,
            auto_graph: false,
            retrieval_importance_weight: default_importance_weight(),
            retrieval_recency_weight: default_recency_weight(),
            retrieval_vector_weight: default_arm_weight(),
            retrieval_lexical_weight: default_arm_weight(),
            contradiction_review: false,
            decay_interval_secs: 0,
        }
    }
}

/// Default weight of importance in the retrieval blend.
fn default_importance_weight() -> f32 {
    0.3
}

/// Default weight of recency in the retrieval blend.
fn default_recency_weight() -> f32 {
    0.2
}

/// Default weighted-RRF weight for a retrieval arm (1.0 = equal weight = plain RRF).
fn default_arm_weight() -> f32 {
    1.0
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct EpisodicConfig {
    pub db_path: String,
    pub default_retention_days: u32,
    /// Number of read connections (concurrency for queries). Min 1.
    #[serde(default = "default_read_pool_size")]
    pub read_pool_size: usize,
}

/// Default read-connection pool size for the DuckDB-backed stores.
fn default_read_pool_size() -> usize {
    8
}

/// Retrieval candidate width: how many active memories BM25 scans AND how many vector neighbors are
/// fetched (kept symmetric so hybrid fusion isn't dominated by one arm). Also the graph-edge cap.
fn default_retrieval_scan_cap() -> usize {
    2048
}

/// Ranked lexical matches read at most while collecting permitted candidates (10x the scan cap
/// default: a caller allowed ~10 % of the matches still fills the window).
fn default_retrieval_lexical_max_examined() -> usize {
    20_000
}

/// Fused candidates kept after RRF for the importance blend + rerank + top-k.
fn default_retrieval_pool() -> usize {
    50
}

impl Default for EpisodicConfig {
    fn default() -> Self {
        Self {
            db_path: "./data/episodic.duckdb".into(),
            default_retention_days: 365,
            read_pool_size: default_read_pool_size(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct SemanticConfig {
    pub index_dir: String,
    pub default_dimension: usize,
    pub metric: String,
}

impl Default for SemanticConfig {
    fn default() -> Self {
        Self {
            index_dir: "./data/vectors".into(),
            default_dimension: 768,
            metric: "cosine".into(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct StateConfig {
    pub db_path: String,
}

impl Default for StateConfig {
    fn default() -> Self {
        Self {
            db_path: "./data/state.db".into(),
        }
    }
}

#[derive(Clone, Deserialize)]
#[serde(default)]
pub struct EmbeddingConfig {
    pub provider: String,
    pub model: String,
    pub dimension: usize,
    pub batch_size: usize,
    pub ollama_url: String,
    pub openai_api_key: String,
    /// Base URL of the OpenAI-compatible embeddings endpoint.
    ///
    /// Anything that speaks `POST {base}/embeddings` works: OpenAI itself, a LiteLLM proxy, vLLM,
    /// Ollama's OpenAI shim. Pointing it at a gateway is how a deployment keeps **one** place
    /// where model access is priced and rate-limited.
    pub openai_base_url: String,
    /// Anthropic API key — used by the Claude completion provider (extraction / rerank / eval).
    pub anthropic_api_key: String,
    /// Task-instruction prefix for **search queries** (asymmetric retrieval). `None` → auto-derive
    /// from `model` (see [`crate::embedding::default_prefixes`]); set explicitly (incl. `""`) to
    /// override. e.g. nomic → `"search_query: "`.
    #[serde(default)]
    pub query_prefix: Option<String>,
    /// Task-instruction prefix for **indexed documents** (asymmetric retrieval). `None` →
    /// auto-derive from `model`. e.g. nomic → `"search_document: "`.
    #[serde(default)]
    pub document_prefix: Option<String>,
}

impl EmbeddingConfig {
    /// Resolve the `(query_prefix, document_prefix)` to apply: explicit config when set, else the
    /// model-derived defaults. Empty strings mean "no prefix".
    pub fn resolved_prefixes(&self) -> (String, String) {
        let (dq, dd) = crate::embedding::default_prefixes(&self.model);
        (
            self.query_prefix.clone().unwrap_or_else(|| dq.to_string()),
            self.document_prefix
                .clone()
                .unwrap_or_else(|| dd.to_string()),
        )
    }
}

impl std::fmt::Debug for EmbeddingConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EmbeddingConfig")
            .field("provider", &self.provider)
            .field("model", &self.model)
            .field("dimension", &self.dimension)
            .field("batch_size", &self.batch_size)
            .field("ollama_url", &self.ollama_url)
            .field("openai_api_key", &redact(&self.openai_api_key))
            .field("anthropic_api_key", &redact(&self.anthropic_api_key))
            .field("query_prefix", &self.query_prefix)
            .field("document_prefix", &self.document_prefix)
            .finish()
    }
}

impl Default for EmbeddingConfig {
    fn default() -> Self {
        Self {
            provider: "none".into(),
            model: "nomic-embed-text".into(),
            dimension: 768,
            batch_size: 64,
            ollama_url: "http://localhost:11434".into(),
            openai_base_url: "https://api.openai.com/v1".into(),
            openai_api_key: String::new(),
            anthropic_api_key: String::new(),
            query_prefix: None,
            document_prefix: None,
        }
    }
}

/// Configuration for optional second-stage reranking of `memory_search` results.
///
/// Reranking runs only on the read path (no Raft/determinism impact) and is off by default.
/// When `provider = "llm"` it reuses a chat-completion backend (`backend`) to score the top
/// `candidates` fused hits and reorder them; network failures degrade gracefully to the
/// unreranked order.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct RerankConfig {
    /// Reranking strategy: `none` (off) or `llm` (LLM relevance judge).
    pub provider: String,
    /// Chat-completion backend for `provider = "llm"`: `ollama` or `openai`
    /// (reuses `embedding.ollama_url` / `embedding.openai_api_key`).
    pub backend: String,
    /// Model name used by the reranker.
    pub model: String,
    /// Number of fused candidates to over-fetch and rerank before truncating to `k`.
    pub candidates: usize,
}

impl Default for RerankConfig {
    fn default() -> Self {
        Self {
            provider: "none".into(),
            backend: "ollama".into(),
            model: "llama3.2".into(),
            candidates: 50,
        }
    }
}

/// Configuration for the agentic-platform runtime (the agent-run ledger).
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct RuntimeConfig {
    /// SQLite path for the durable agent-run ledger.
    pub db_path: String,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            db_path: "./data/runs.db".into(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct QueryConfig {
    pub max_rows: usize,
    pub timeout_ms: u64,
}

impl Default for QueryConfig {
    fn default() -> Self {
        Self {
            max_rows: 10_000,
            timeout_ms: 30_000,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct BackupConfig {
    /// Enable automatic S3 backups in the background tiering task.
    pub auto_enabled: bool,
    /// Interval between automatic backups (in hours).
    pub interval_hours: u32,
    /// S3 key prefix for backup objects (e.g. "backups/").
    pub s3_prefix: String,
    /// Retention: keep at most this many local backup directories under `<data_dir>/backups`; the
    /// oldest beyond this are pruned after each new backup. `0` = keep all (unbounded — the previous
    /// behaviour). Guards against backups silently filling the disk.
    pub max_backups: u32,
}

impl Default for BackupConfig {
    fn default() -> Self {
        Self {
            auto_enabled: false,
            interval_hours: 24,
            s3_prefix: "backups/".into(),
            max_backups: 7,
        }
    }
}

/// Tenant context for multi-tenancy row-level security.
///
/// When set, all engine operations are automatically scoped to the given tenant.
/// Extracted from JWT claims (`tenant_id` field) by the gateway auth middleware.
#[derive(Debug, Clone)]
pub struct TenantContext {
    pub tenant_id: String,
}

impl TenantContext {
    pub fn new(tenant_id: impl Into<String>) -> Self {
        Self {
            tenant_id: tenant_id.into(),
        }
    }

    /// The default tenant for backwards compatibility.
    pub fn default_tenant() -> Self {
        Self {
            tenant_id: "default".into(),
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn lexical_languages_accept_array_or_comma_string() {
        let a: LexicalConfig = serde_json::from_str(r#"{"languages":["fr","de"]}"#).unwrap();
        assert_eq!(a.languages, vec!["fr", "de"]);
        let b: LexicalConfig = serde_json::from_str(r#"{"languages":"fr, en,"}"#).unwrap();
        assert_eq!(b.languages, vec!["fr", "en"]);
    }

    use super::*;

    #[test]
    fn in_memory_leaves_no_store_on_disk() {
        let c = CoreConfig::in_memory();
        for path in [
            &c.memory.episodic.db_path,
            &c.memory.state.db_path,
            &c.memory.cognition.db_path,
            &c.runtime.db_path,
        ] {
            assert_eq!(path, ":memory:");
        }
    }

    #[test]
    fn default_config() {
        let config = CoreConfig::default();
        assert_eq!(config.storage.data_dir, "./data");
        assert_eq!(config.storage.engine, "local");
        assert_eq!(config.embedding.dimension, 768);
        assert_eq!(config.embedding.provider, "none");
        assert_eq!(config.embedding.model, "nomic-embed-text");
        assert_eq!(config.embedding.batch_size, 64);
        assert_eq!(config.query.max_rows, 10_000);
        assert_eq!(config.query.timeout_ms, 30_000);
    }

    #[test]
    fn default_rerank_config() {
        let config = CoreConfig::default();
        assert_eq!(config.rerank.provider, "none");
        assert_eq!(config.rerank.backend, "ollama");
        assert_eq!(config.rerank.candidates, 50);
    }

    #[test]
    fn deserialize_rerank_from_toml() {
        let toml_str = r#"
            [rerank]
            provider = "llm"
            backend = "openai"
            model = "gpt-4o-mini"
            candidates = 30
        "#;
        let config: CoreConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.rerank.provider, "llm");
        assert_eq!(config.rerank.backend, "openai");
        assert_eq!(config.rerank.model, "gpt-4o-mini");
        assert_eq!(config.rerank.candidates, 30);
    }

    #[test]
    fn default_storage_config() {
        let config = StorageConfig::default();
        assert_eq!(config.data_dir, "./data");
        assert_eq!(config.engine, "local");
        assert!(config.s3.endpoint.is_empty());
        assert!(config.s3.bucket.is_empty());
    }

    #[test]
    fn default_memory_config() {
        let config = MemoryConfig::default();
        assert_eq!(config.episodic.default_retention_days, 365);
        assert_eq!(config.semantic.index_dir, "./data/vectors");
        assert_eq!(config.semantic.default_dimension, 768);
        assert_eq!(config.semantic.metric, "cosine");
        assert_eq!(config.state.db_path, "./data/state.db");
    }

    #[test]
    fn deserialize_from_toml() {
        let toml_str = r#"
            [storage]
            data_dir = "/custom/path"
            engine = "s3"

            [storage.s3]
            endpoint = "http://minio:9000"
            bucket = "test-bucket"

            [embedding]
            provider = "openai"
            model = "text-embedding-3-small"
            dimension = 1536

            [query]
            max_rows = 500
            timeout_ms = 5000
        "#;
        let config: CoreConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.storage.data_dir, "/custom/path");
        assert_eq!(config.storage.engine, "s3");
        assert_eq!(config.storage.s3.endpoint, "http://minio:9000");
        assert_eq!(config.storage.s3.bucket, "test-bucket");
        assert_eq!(config.embedding.provider, "openai");
        assert_eq!(config.embedding.dimension, 1536);
        assert_eq!(config.query.max_rows, 500);
        assert_eq!(config.query.timeout_ms, 5000);
    }

    #[test]
    fn deserialize_partial_toml_uses_defaults() {
        let toml_str = r#"
            [storage]
            data_dir = "/my/data"
        "#;
        let config: CoreConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.storage.data_dir, "/my/data");
        // Other fields should be defaults
        assert_eq!(config.storage.engine, "local");
        assert_eq!(config.embedding.provider, "none");
        assert_eq!(config.embedding.dimension, 768);
    }

    #[test]
    fn deserialize_empty_toml_uses_all_defaults() {
        let config: CoreConfig = toml::from_str("").unwrap();
        assert_eq!(config.storage.data_dir, "./data");
        assert_eq!(config.embedding.provider, "none");
    }

    #[test]
    fn config_is_clone() {
        let config = CoreConfig::default();
        let cloned = config.clone();
        assert_eq!(cloned.storage.data_dir, config.storage.data_dir);
    }

    #[test]
    fn config_is_debug() {
        let config = CoreConfig::default();
        let debug = format!("{:?}", config);
        assert!(debug.contains("CoreConfig"));
        assert!(debug.contains("./data"));
    }
}
