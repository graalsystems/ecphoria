//! Document-base scale benchmark with per-document permissions.
//!
//! **Synthetic corpus and synthetic vectors: these numbers size the engine, not the relevance on a
//! real corpus.** Text is drawn from a Zipf vocabulary (French and English, with accents), vectors
//! are mixtures of Gaussians (so nearest neighbours mean something), permissions and containers
//! follow skewed distributions. Everything is a pure function of `--seed` and the section number,
//! so a search run in a fresh process regenerates the same corpus without storing it.
//!
//! Phases (each its own process, so RSS and cold-start times are honest):
//!
//! ```text
//! kb_scale --phase ingest --dir D --sections 200000        # ingest, clean shutdown
//! kb_scale --phase search --dir D --sections 200000        # cold start, queries, recall, leak check
//! kb_scale --phase search --dir D --sections 200000 --drop-saved-index   # cold start without it
//! kb_scale --phase search --dir D --sections 200000 --profile multilingual
//! kb_scale --phase search --dir D --sections 200000 --threads 8   # concurrent readers: p50/p95/p99 + QPS
//! kb_scale --phase ingest --dir D --sections 200000 --save-during-ingest-every 20000
//! ```
//!
//! `--threads N` (default 1): the latency phase runs each reader class's queries from N concurrent
//! workers against the one engine and prints, per class, p50/p95/p99 and `qps` (queries over the
//! wall time of that class), labelled `threads=N`. Per-query latency includes queueing inside the
//! engine, which is the point.
//!
//! `--save-during-ingest-every DOCS` (ingest phase): every DOCS ingested documents a save of the
//! memory vector index (`persist_memory_index`, what the server's periodic hook calls) is started
//! in the background while ingestion goes on, never two at once. The run prints
//! `save_during_ingest` (number of saves, duration min/median/max) and `ingest_batch_latency`
//! (plan + apply time per batch: p50/p99/max over all batches, and the same split into batches
//! that overlapped a save and those that did not), so the pause a save causes is read as the gap
//! between the two `max_ms` values.
//!
//! `--exact-scan-below N` sets `memory.vector.exact_scan_below` (0 disables the exact scan, so the
//! same reader can be measured on the filtered graph walk and on the exact path).
//!
//! Every phase prints `KB_SCALE key=value ...` lines; the run fails (exit 1) if a single hit falls
//! outside the reader's permissions.
//!
//! The visible share of a reader is `(1 - restricted_share) + restricted_share * q`, so with the
//! default 70 % restricted sections nobody sees less than 30 % through permissions alone. The
//! 5 % and 0.1 % readers are therefore *scoped to containers* as well (a knowledge base bound to
//! some spaces of a project, the way Tranibor scopes one); the share each reader really sees is
//! measured and printed, never assumed.

use std::collections::BinaryHeap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use ecphoria_core::config::VectorScalar;
use ecphoria_core::embedding::EmbeddingProvider;
use ecphoria_core::engine::{DocumentBatchItem, DocumentFacetsIn, DocumentFilters};
use ecphoria_core::memory::acl::SearchFilter;
use ecphoria_core::memory::cognition::MemoryScope;
use ecphoria_core::memory::lexical_ml::LexicalProfile;
use ecphoria_core::{CoreConfig, EcphoriaEngine};

const TENANT: &str = "bench";
const PROJECT: &str = "kb";
const VOCAB: usize = 40_000;
const GROUPS: u64 = 5_000;
const USERS: u64 = 50_000;
const CONTAINERS: usize = 200;
const CLUSTERS: usize = 512;
const SIGMA: f32 = 0.35;

// ── Arguments ────────────────────────────────────────────────────────────────────────────────

#[derive(Clone)]
struct Args {
    phase: String,
    dir: PathBuf,
    sections: u64,
    dim: usize,
    acl_sets: usize,
    principals_per_user: usize,
    restricted_share: f64,
    seed: u64,
    sections_per_doc: u64,
    docs_per_batch: usize,
    queries: usize,
    recall_queries: usize,
    scalar: VectorScalar,
    profile: LexicalProfile,
    drop_saved_index: bool,
    replay_margin_secs: Option<u64>,
    skip_recall: bool,
    label: String,
    threads: usize,
    save_during_ingest_every: u64,
    exact_scan_below: Option<usize>,
}

fn parse_args() -> Args {
    let mut a = Args {
        phase: "all".into(),
        dir: PathBuf::from("./kb_scale_data"),
        sections: 200_000,
        dim: 384,
        acl_sets: 2_000,
        principals_per_user: 20,
        restricted_share: 0.7,
        seed: 42,
        sections_per_doc: 10,
        docs_per_batch: 250,
        queries: 200,
        recall_queries: 30,
        scalar: VectorScalar::F32,
        profile: LexicalProfile::Default,
        drop_saved_index: false,
        replay_margin_secs: None,
        skip_recall: false,
        label: String::new(),
        threads: 1,
        save_during_ingest_every: 0,
        exact_scan_below: None,
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut val = || {
            it.next().unwrap_or_else(|| {
                eprintln!("{flag} needs a value");
                std::process::exit(2)
            })
        };
        match flag.as_str() {
            "--phase" => a.phase = val(),
            "--dir" => a.dir = PathBuf::from(val()),
            "--sections" => a.sections = val().parse().expect("--sections"),
            "--dim" => a.dim = val().parse().expect("--dim"),
            "--acl-sets" => a.acl_sets = val().parse().expect("--acl-sets"),
            "--principals-per-user" => {
                a.principals_per_user = val().parse().expect("--principals-per-user")
            }
            "--restricted-share" => a.restricted_share = val().parse().expect("--restricted-share"),
            "--seed" => a.seed = val().parse().expect("--seed"),
            "--sections-per-doc" => a.sections_per_doc = val().parse().expect("--sections-per-doc"),
            "--docs-per-batch" => a.docs_per_batch = val().parse().expect("--docs-per-batch"),
            "--queries" => a.queries = val().parse().expect("--queries"),
            "--recall-queries" => a.recall_queries = val().parse().expect("--recall-queries"),
            "--scalar" => {
                a.scalar = match val().as_str() {
                    "f32" => VectorScalar::F32,
                    "f16" => VectorScalar::F16,
                    "i8" => VectorScalar::I8,
                    other => {
                        eprintln!("--scalar: f32 | f16 | i8, not {other}");
                        std::process::exit(2)
                    }
                }
            }
            "--profile" => {
                a.profile = match val().as_str() {
                    "default" => LexicalProfile::Default,
                    "multilingual" => LexicalProfile::Multilingual,
                    other => {
                        eprintln!("--profile: default | multilingual, not {other}");
                        std::process::exit(2)
                    }
                }
            }
            "--drop-saved-index" => a.drop_saved_index = true,
            "--replay-margin-secs" => {
                a.replay_margin_secs = Some(val().parse().expect("--replay-margin-secs: a number"))
            }
            "--skip-recall" => a.skip_recall = true,
            "--label" => a.label = val(),
            "--threads" => {
                a.threads = val().parse::<usize>().expect("--threads").max(1);
            }
            "--save-during-ingest-every" => {
                a.save_during_ingest_every = val().parse().expect("--save-during-ingest-every")
            }
            "--exact-scan-below" => {
                a.exact_scan_below = Some(val().parse().expect("--exact-scan-below: a number"))
            }
            other => {
                eprintln!("unknown flag {other}");
                std::process::exit(2)
            }
        }
    }
    a
}

// ── Deterministic randomness ─────────────────────────────────────────────────────────────────

fn splitmix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Rng(splitmix(seed) | 1)
    }
    fn next(&mut self) -> u64 {
        // xorshift64*
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    /// Roughly standard normal (sum of four uniforms, Irwin-Hall), cheap enough for billions.
    fn gauss(&mut self) -> f32 {
        let r = self.next();
        let u = |s: u32| ((r >> s) & 0xFFFF) as f32 / 65535.0;
        (u(0) + u(16) + u(32) + u(48) - 2.0) * 1.732_050_8
    }
}

/// Inverse-CDF sampler over `n` ranks with weight `1 / rank^s`.
struct Zipf {
    cdf: Vec<f64>,
}

impl Zipf {
    fn new(n: usize, s: f64) -> Self {
        let mut acc = 0.0;
        let mut cdf = Vec::with_capacity(n);
        for r in 1..=n {
            acc += 1.0 / (r as f64).powf(s);
            cdf.push(acc);
        }
        for c in &mut cdf {
            *c /= acc;
        }
        Zipf { cdf }
    }
    fn sample(&self, u: f64) -> usize {
        self.cdf.partition_point(|&c| c < u).min(self.cdf.len() - 1)
    }
}

// ── The synthetic world ──────────────────────────────────────────────────────────────────────

struct World {
    args: Args,
    words_fr: Vec<String>,
    words_en: Vec<String>,
    word_zipf: Zipf,
    set_zipf: Zipf,
    container_zipf: Zipf,
    centroids: Vec<Vec<f32>>,
    /// Principals of each ACL set.
    sets: Vec<Vec<String>>,
}

const STOP_FR: [&str; 24] = [
    "le", "la", "les", "de", "des", "du", "un", "une", "et", "en", "à", "au", "pour", "dans",
    "sur", "par", "avec", "est", "sont", "ce", "que", "qui", "ne", "pas",
];
const STOP_EN: [&str; 24] = [
    "the", "of", "and", "to", "a", "in", "is", "for", "on", "with", "as", "by", "at", "an", "be",
    "this", "that", "are", "from", "or", "it", "not", "was", "have",
];

fn make_words(fr: bool) -> Vec<String> {
    let syl_fr = [
        "ba", "be", "bi", "bo", "ca", "ce", "co", "da", "de", "di", "do", "fa", "fi", "ga", "la",
        "le", "li", "lo", "ma", "me", "mi", "mo", "na", "ne", "no", "pa", "pe", "pi", "po", "ra",
        "re", "ri", "ro", "sa", "se", "si", "so", "ta", "te", "ti", "to", "tion", "ment", "eur",
        "é", "è", "ou", "oi", "ç", "ai", "ée",
    ];
    let syl_en = [
        "ba", "be", "bi", "bo", "ca", "co", "da", "de", "di", "fa", "fi", "ga", "la", "le", "li",
        "ma", "me", "mi", "mo", "na", "ne", "no", "pa", "pe", "pi", "po", "ra", "re", "ri", "ro",
        "sa", "se", "si", "so", "ta", "te", "ti", "to", "ing", "er", "th", "ly", "ed", "ant",
        "ent", "ous", "con", "pre", "pro", "st", "ch", "sh", "ow", "ar", "or",
    ];
    let (syl, stop): (&[&str], &[&str; 24]) = if fr {
        (&syl_fr, &STOP_FR)
    } else {
        (&syl_en, &STOP_EN)
    };
    let mut words: Vec<String> = stop.iter().map(|s| s.to_string()).collect();
    let mut seen: std::collections::HashSet<String> = words.iter().cloned().collect();
    let mut i = 0u64;
    while words.len() < VOCAB {
        i += 1;
        let h = splitmix(i ^ if fr { 0xF4 } else { 0xE9 });
        let n = 2 + (h % 3) as usize;
        let mut w = String::new();
        let mut hh = h;
        for _ in 0..n {
            hh = splitmix(hh);
            w.push_str(syl[(hh % syl.len() as u64) as usize]);
        }
        if seen.insert(w.clone()) {
            words.push(w);
        }
    }
    words
}

impl World {
    fn new(args: &Args) -> World {
        let mut rng = Rng::new(args.seed ^ 0xC1u64);
        let centroids = (0..CLUSTERS)
            .map(|_| (0..args.dim).map(|_| rng.gauss()).collect())
            .collect();
        // ACL sets: 2-4 principals, mostly groups, some people.
        let sets = (0..args.acl_sets)
            .map(|j| {
                let mut r = Rng::new(args.seed ^ (j as u64).wrapping_mul(0x1234_5678_9ABC));
                let n = 2 + (r.next() % 3) as usize;
                (0..n)
                    .map(|_| {
                        if r.unit() < 0.85 {
                            format!("group:g{}", r.next() % GROUPS)
                        } else {
                            format!("user:u{}@x.fr", r.next() % USERS)
                        }
                    })
                    .collect()
            })
            .collect();
        World {
            words_fr: make_words(true),
            words_en: make_words(false),
            word_zipf: Zipf::new(VOCAB, 1.05),
            set_zipf: Zipf::new(args.acl_sets, 0.9),
            container_zipf: Zipf::new(CONTAINERS, 1.0),
            centroids,
            sets,
            args: args.clone(),
        }
    }

    fn docs(&self) -> u64 {
        self.args.sections.div_ceil(self.args.sections_per_doc)
    }

    fn doc_of(&self, section: u64) -> u64 {
        section / self.args.sections_per_doc
    }

    /// Per-document attributes (a pure function of the document number).
    fn doc_attrs(&self, d: u64) -> DocAttrs {
        let mut r = Rng::new(self.args.seed ^ d.wrapping_mul(0xA24B_AED4_963E_E407));
        let fr = r.unit() < 0.6;
        let container = self.container_zipf.sample(r.unit());
        let restricted = r.unit() < self.args.restricted_share;
        let set = if restricted {
            Some(self.set_zipf.sample(r.unit()))
        } else {
            None
        };
        let source = if r.unit() < 0.7 {
            "confluence"
        } else {
            "sharepoint"
        };
        let days = (r.next() % (3 * 365)) as i64;
        let cluster = (r.next() % CLUSTERS as u64) as usize;
        DocAttrs {
            fr,
            container,
            set,
            source,
            days,
            cluster,
        }
    }

    fn path_of(&self, d: u64) -> String {
        let a = self.doc_attrs(d);
        format!("confluence/bench.atlassian.net/c{:03}/{d}", a.container)
    }

    /// The words of one section (ranks), deterministic.
    fn section_words(&self, s: u64) -> Vec<usize> {
        let mut r = Rng::new(self.args.seed ^ s.wrapping_mul(0x9FB2_1C65_1E98_DF25) ^ 0x77);
        let n = 80 + (r.next() % 60) as usize;
        (0..n).map(|_| self.word_zipf.sample(r.unit())).collect()
    }

    fn section_text(&self, s: u64) -> String {
        let a = self.doc_attrs(self.doc_of(s));
        let words = if a.fr { &self.words_fr } else { &self.words_en };
        let ranks = self.section_words(s);
        let mut out = String::with_capacity(ranks.len() * 7);
        let mut r = Rng::new(self.args.seed ^ s ^ 0x55);
        let mut start = true;
        for (i, &rk) in ranks.iter().enumerate() {
            let w = &words[rk];
            if start {
                let mut cs = w.chars();
                if let Some(c) = cs.next() {
                    out.extend(c.to_uppercase());
                    out.push_str(cs.as_str());
                }
                start = false;
            } else {
                out.push_str(w);
            }
            if r.unit() < 0.04 {
                out.push_str(&format!(" PROJ-{}", r.next() % 5000));
            }
            if i % 13 == 12 {
                out.push_str(". ");
                start = true;
            } else {
                out.push(' ');
            }
        }
        out
    }

    /// The vector of one section: its document's cluster (80 %) or a random one, plus noise.
    fn vector(&self, s: u64) -> Vec<f32> {
        let a = self.doc_attrs(self.doc_of(s));
        let mut r = Rng::new(self.args.seed ^ s.wrapping_mul(0xD6E8_FEB8_6659_FD93) ^ 0x99);
        let cluster = if r.unit() < 0.8 {
            a.cluster
        } else {
            (r.next() % CLUSTERS as u64) as usize
        };
        let c = &self.centroids[cluster];
        let mut v: Vec<f32> = c.iter().map(|x| x + SIGMA * r.gauss()).collect();
        normalize(&mut v);
        v
    }

    fn document(&self, d: u64) -> DocumentBatchItem {
        let a = self.doc_attrs(d);
        let first = d * self.args.sections_per_doc;
        let last = ((d + 1) * self.args.sections_per_doc).min(self.args.sections);
        let mut md = String::new();
        for s in first..last {
            md.push_str(&format!("## sec{s}x\n\n{}\n\n", self.section_text(s)));
        }
        let modified = chrono::DateTime::from_timestamp(1_700_000_000 + a.days * 86_400, 0);
        DocumentBatchItem {
            path: self.path_of(d),
            content: md,
            valid_from: modified,
            acl: a.set.map(|j| self.sets[j].clone()),
            facets: DocumentFacetsIn {
                source: Some(a.source.into()),
                container: Some(format!("c{:03}", a.container)),
                title: Some(format!("Document {d}")),
                lang: Some(if a.fr { "fr" } else { "en" }.into()),
                modified_at: modified,
                ..Default::default()
            },
            metadata: serde_json::json!({}),
        }
    }
}

struct DocAttrs {
    fr: bool,
    container: usize,
    set: Option<usize>,
    source: &'static str,
    days: i64,
    cluster: usize,
}

fn normalize(v: &mut [f32]) {
    let n = v.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-9);
    for x in v {
        *x /= n;
    }
}

// ── The synthetic embedder ───────────────────────────────────────────────────────────────────

tokio::task_local! {
    /// The query vector of the search running in this task (set with `QUERY_VECTOR.scope`), so
    /// concurrent workers each embed their own query.
    static QUERY_VECTOR: Vec<f32>;
}

/// Returns the pre-computed vector of the section named in the text (`sec<N>x`), or the query
/// vector the running task parked in `QUERY_VECTOR`.
struct SynthEmbedding {
    world: Arc<World>,
}

fn section_in(text: &str) -> Option<u64> {
    let i = text.find("sec")?;
    let rest = &text[i + 3..];
    let end = rest.find('x')?;
    rest[..end].parse().ok()
}

#[async_trait::async_trait]
impl EmbeddingProvider for SynthEmbedding {
    async fn embed(&self, texts: &[String]) -> ecphoria_core::Result<Vec<Vec<f32>>> {
        if texts.len() == 1 {
            if let Ok(q) = QUERY_VECTOR.try_with(|q| q.clone()) {
                return Ok(vec![q]);
            }
        }
        Ok(texts
            .iter()
            .map(|t| match section_in(t) {
                Some(s) => self.world.vector(s),
                None => vec![0.0; self.world.args.dim],
            })
            .collect())
    }
    fn dimension(&self) -> usize {
        self.world.args.dim
    }
    fn model_name(&self) -> &str {
        "synthetic"
    }
}

// ── Readers ──────────────────────────────────────────────────────────────────────────────────

struct Reader {
    name: &'static str,
    target: f64,
    principals: Vec<String>,
    containers: Vec<String>,
    /// Per document: does this reader see it.
    visible_docs: Vec<bool>,
    /// Sections this reader sees / all sections.
    visible_share: f64,
}

fn reader_sees(world: &World, principals: &[String], containers: &[usize], d: u64) -> bool {
    let a = world.doc_attrs(d);
    if !containers.is_empty() && !containers.contains(&a.container) {
        return false;
    }
    match a.set {
        None => true,
        Some(j) => world.sets[j].iter().any(|p| principals.contains(p)),
    }
}

fn build_readers(world: &World) -> Vec<Reader> {
    let docs = world.docs();
    // Documents (not sections: every document has the same count but the last) per ACL set and
    // per container.
    let mut per_set = vec![0u64; world.sets.len()];
    let mut per_container = vec![0u64; CONTAINERS];
    let mut unrestricted = 0u64;
    for d in 0..docs {
        let a = world.doc_attrs(d);
        per_container[a.container] += 1;
        match a.set {
            Some(j) => per_set[j] += 1,
            None => unrestricted += 1,
        }
    }
    let total = docs as f64;
    // Greedy principal choice: the principal whose sets add the most documents, until the ACL-only
    // share reaches the target.
    let choose_principals = |target: f64| -> Vec<String> {
        let mut covered = vec![false; world.sets.len()];
        let mut share = unrestricted as f64 / total;
        let mut chosen: Vec<String> = Vec::new();
        let all: std::collections::BTreeSet<&String> = world.sets.iter().flatten().collect();
        while share < target * 0.97 && chosen.len() < world.args.principals_per_user {
            let mut best: Option<(&String, u64)> = None;
            for p in &all {
                if chosen.contains(*p) {
                    continue;
                }
                let gain: u64 = world
                    .sets
                    .iter()
                    .enumerate()
                    .filter(|(j, s)| !covered[*j] && s.contains(*p))
                    .map(|(j, _)| per_set[j])
                    .sum();
                // Do not overshoot by more than a few percent.
                if (share + gain as f64 / total) <= target * 1.06
                    && best.is_none_or(|(_, g)| gain > g)
                    && gain > 0
                {
                    best = Some((p, gain));
                }
            }
            let Some((p, gain)) = best else { break };
            for (j, s) in world.sets.iter().enumerate() {
                if s.contains(p) {
                    covered[j] = true;
                }
            }
            share += gain as f64 / total;
            chosen.push(p.clone());
        }
        chosen
    };
    // Containers (smallest first) until their combined share reaches `c`.
    let choose_containers = |c: f64| -> Vec<usize> {
        let mut order: Vec<usize> = (0..CONTAINERS).filter(|&i| per_container[i] > 0).collect();
        order.sort_by_key(|&i| per_container[i]);
        let mut acc = 0.0;
        let mut out = Vec::new();
        for i in order {
            if acc >= c {
                break;
            }
            acc += per_container[i] as f64 / total;
            out.push(i);
        }
        out
    };
    let mut readers = Vec::new();
    for (name, target, container_share) in [
        ("50pct", 0.5, 1.0),
        ("5pct", 0.05, 0.1),
        ("0.1pct", 0.001, 0.0035),
    ] {
        // Permissions alone aim at the target when they can (>= the unrestricted floor).
        let acl_target = if container_share < 1.0 { 0.5 } else { target };
        let principals = choose_principals(acl_target);
        let containers = if container_share < 1.0 {
            choose_containers(container_share)
        } else {
            Vec::new()
        };
        let visible_docs: Vec<bool> = (0..docs)
            .map(|d| reader_sees(world, &principals, &containers, d))
            .collect();
        let visible_share = visible_docs.iter().filter(|v| **v).count() as f64 / total;
        // Pad to a realistic 20 principals with groups that open nothing.
        let mut padded = principals.clone();
        let mut i = 0;
        while padded.len() < world.args.principals_per_user {
            padded.push(format!("group:pad{i}"));
            i += 1;
        }
        readers.push(Reader {
            name,
            target,
            principals: padded,
            containers: containers.iter().map(|c| format!("c{c:03}")).collect(),
            visible_docs,
            visible_share,
        });
    }
    readers
}

// ── Process measurements ─────────────────────────────────────────────────────────────────────

fn proc_kb(key: &str) -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with(key))
                .and_then(|l| l.split_whitespace().nth(1).and_then(|v| v.parse().ok()))
        })
        .unwrap_or(0)
}

fn dir_bytes(p: &Path) -> u64 {
    let mut total = 0;
    if let Ok(rd) = std::fs::read_dir(p) {
        for e in rd.flatten() {
            let path = e.path();
            match e.metadata() {
                Ok(m) if m.is_dir() => total += dir_bytes(&path),
                Ok(m) => total += m.len(),
                Err(_) => {}
            }
        }
    }
    total
}

fn mb(kb: u64) -> f64 {
    kb as f64 / 1024.0
}

fn config(args: &Args) -> CoreConfig {
    let p = |f: &str| args.dir.join(f).to_string_lossy().to_string();
    let mut c = CoreConfig::default();
    c.memory.episodic.db_path = p("episodic.duckdb");
    c.memory.state.db_path = p("state.db");
    c.memory.cognition.db_path = p("mem.duckdb");
    c.runtime.db_path = p("runtime.db");
    c.memory.semantic.index_dir = p("vectors");
    c.storage.data_dir = args.dir.to_string_lossy().to_string();
    c.embedding.dimension = args.dim;
    c.memory.vector.scalar = args.scalar;
    if let Some(n) = args.exact_scan_below {
        c.memory.vector.exact_scan_below = n;
    }
    if let Some(m) = args.replay_margin_secs {
        c.memory.vector.replay_margin_secs = m;
    }
    c.memory.lexical.profile = args.profile;
    // The periodic save is a server concern; this harness saves on its clean shutdown.
    c
}

async fn open_engine(args: &Args, world: &Arc<World>) -> (EcphoriaEngine, Arc<SynthEmbedding>) {
    let emb = Arc::new(SynthEmbedding {
        world: world.clone(),
    });
    let engine = EcphoriaEngine::new(config(args))
        .await
        .expect("engine")
        .with_embedding_provider(emb.clone());
    (engine, emb)
}

fn kv(line: &str) {
    println!("KB_SCALE {line}");
}

// ── Phase: ingest ────────────────────────────────────────────────────────────────────────────

async fn phase_ingest(args: &Args, world: Arc<World>) {
    std::fs::create_dir_all(&args.dir).expect("dir");
    let t0 = Instant::now();
    let (engine, _emb) = open_engine(args, &world).await;
    let engine = Arc::new(engine);
    kv(&format!(
        "phase=ingest open_ms={}",
        t0.elapsed().as_millis()
    ));
    let scope = MemoryScope::tenant(TENANT);
    let docs = world.docs();
    let batch = args.docs_per_batch.clamp(1, 500) as u64;
    let start = Instant::now();
    let (mut plan_secs, mut apply_secs) = (0f64, 0f64);
    let mut done_docs = 0u64;
    let mut sections = 0u64;
    let mut next_report = 0.05;
    let mut last = (Instant::now(), 0u64);
    let mut d = 0u64;
    // Saves of the vector index started in the background (--save-during-ingest-every).
    let save_active = Arc::new(AtomicBool::new(false));
    let saves_started = Arc::new(AtomicU64::new(0));
    let save_ms: Arc<Mutex<Vec<f64>>> = Arc::new(Mutex::new(Vec::new()));
    // (batch latency ms, overlapped a save)
    let mut batch_lat: Vec<(f64, bool)> = Vec::new();
    let mut since_save = 0u64;
    while d < docs {
        let end = (d + batch).min(docs);
        let was_active = save_active.load(Ordering::SeqCst);
        let started_before = saves_started.load(Ordering::SeqCst);
        let t_batch = Instant::now();
        let items: Vec<DocumentBatchItem> = (d..end).map(|i| world.document(i)).collect();
        let n_items = items.len() as u64;
        let t_plan = Instant::now();
        let plan = engine
            .document_plan_batch(&scope, PROJECT, None, items)
            .await
            .expect("plan");
        plan_secs += t_plan.elapsed().as_secs_f64();
        let ecphoria_core::engine::DocumentBatchPlan {
            results,
            errors,
            groups,
        } = plan;
        let t_apply = Instant::now();
        engine
            .document_apply_rows(groups.into_iter().flatten().collect())
            .await
            .expect("apply");
        apply_secs += t_apply.elapsed().as_secs_f64();
        batch_lat.push((
            t_batch.elapsed().as_secs_f64() * 1000.0,
            was_active
                || save_active.load(Ordering::SeqCst)
                || saves_started.load(Ordering::SeqCst) != started_before,
        ));
        let out = ecphoria_core::engine::DocumentBatchOutcome { results, errors };
        if !out.errors.is_empty() {
            eprintln!(
                "ingest errors: {:?}",
                &out.errors[..out.errors.len().min(3)]
            );
            std::process::exit(1);
        }
        sections += out.results.iter().map(|r| r.chunks as u64).sum::<u64>();
        done_docs += n_items;
        d = end;
        since_save += n_items;
        if args.save_during_ingest_every > 0
            && since_save >= args.save_during_ingest_every
            && !save_active.swap(true, Ordering::SeqCst)
        {
            since_save = 0;
            saves_started.fetch_add(1, Ordering::SeqCst);
            let (engine, active, durations) =
                (engine.clone(), save_active.clone(), save_ms.clone());
            tokio::spawn(async move {
                let t = Instant::now();
                let saved = engine.persist_memory_index().await;
                let ms = t.elapsed().as_secs_f64() * 1000.0;
                match saved {
                    Ok(Some(_)) => durations.lock().unwrap().push(ms),
                    Ok(None) => {}
                    Err(e) => eprintln!("save during ingest failed: {e}"),
                }
                active.store(false, Ordering::SeqCst);
            });
        }
        if done_docs as f64 / docs as f64 >= next_report {
            let rate = (sections - last.1) as f64 / last.0.elapsed().as_secs_f64();
            kv(&format!(
                "progress sections={sections} window_rate={:.0}/s rss_mb={:.0}",
                rate,
                mb(proc_kb("VmRSS:"))
            ));
            last = (Instant::now(), sections);
            next_report += 0.05;
        }
    }
    let ingest_secs = start.elapsed().as_secs_f64();
    // Let a save still running finish before the final one, and report on all of them.
    while save_active.load(Ordering::SeqCst) {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    {
        let mut d = save_ms.lock().unwrap().clone();
        d.sort_by(|a, b| a.total_cmp(b));
        kv(&format!(
            "save_during_ingest every_docs={} saves={} save_ms_min={:.0} save_ms_median={:.0} save_ms_max={:.0}",
            args.save_during_ingest_every,
            d.len(),
            pct(&d, 0.0),
            pct(&d, 0.5),
            pct(&d, 1.0),
        ));
        let lat = |f: &dyn Fn(&(f64, bool)) -> bool| {
            let mut v: Vec<f64> = batch_lat.iter().filter(|b| f(b)).map(|b| b.0).collect();
            v.sort_by(|a, b| a.total_cmp(b));
            v
        };
        let (all, during, outside) = (lat(&|_| true), lat(&|b| b.1), lat(&|b| !b.1));
        kv(&format!(
            "ingest_batch_latency docs_per_batch={} batches={} p50_ms={:.0} p99_ms={:.0} max_ms={:.0} \
             batches_overlapping_a_save={} max_ms_during_save={:.0} p50_ms_during_save={:.0} \
             max_ms_outside_save={:.0} p50_ms_outside_save={:.0}",
            batch,
            all.len(),
            pct(&all, 0.5),
            pct(&all, 0.99),
            pct(&all, 1.0),
            during.len(),
            pct(&during, 1.0),
            pct(&during, 0.5),
            pct(&outside, 1.0),
            pct(&outside, 0.5),
        ));
    }
    let rss_after = proc_kb("VmRSS:");
    let hwm = proc_kb("VmHWM:");
    let t = Instant::now();
    engine.persist_for_shutdown().await.expect("persist");
    let save_ms = t.elapsed().as_millis();
    kv(&format!(
        "ingest sections={sections} docs={docs} secs={ingest_secs:.1} sections_per_s={:.0} \
         rss_after_ingest_mb={:.0} peak_rss_mb={:.0} clean_shutdown_ms={save_ms} plan_secs={plan_secs:.1} apply_secs={apply_secs:.1}",
        sections as f64 / ingest_secs,
        mb(rss_after),
        mb(hwm),
    ));
    drop(engine);
    kv(&format!(
        "datadir_mb={:.0} vectors_mb={:.0} duckdb_mb={:.0} fts_mb={:.0}",
        dir_bytes(&args.dir) as f64 / 1048576.0,
        dir_bytes(&args.dir.join("mem.vectors")) as f64 / 1048576.0,
        file_len(&args.dir.join("mem.duckdb")) as f64 / 1048576.0,
        file_len(&args.dir.join("mem.fts.sqlite")) as f64 / 1048576.0,
    ));
}

fn file_len(p: &Path) -> u64 {
    std::fs::metadata(p).map(|m| m.len()).unwrap_or(0)
}

// ── Phase: search ────────────────────────────────────────────────────────────────────────────

struct Query {
    vector: Vec<f32>,
    text: String,
    reader: usize,
}

fn make_queries(world: &World, readers: &[Reader], per_reader: usize) -> Vec<Query> {
    let mut out = Vec::new();
    for (ri, rd) in readers.iter().enumerate() {
        let mut rng = Rng::new(world.args.seed ^ 0xBEEF ^ ri as u64);
        let mut made = 0;
        let mut tries = 0;
        while made < per_reader && tries < per_reader * 5_000 {
            tries += 1;
            let s = rng.next() % world.args.sections;
            if !rd.visible_docs[world.doc_of(s) as usize] {
                continue;
            }
            let a = world.doc_attrs(world.doc_of(s));
            let words = if a.fr {
                &world.words_fr
            } else {
                &world.words_en
            };
            let ranks = world.section_words(s);
            // Three words of the section that are neither stop words nor ultra rare.
            let mut picks: Vec<usize> = ranks
                .iter()
                .copied()
                .filter(|&r| (200..20_000).contains(&r))
                .collect();
            if picks.len() < 3 {
                continue;
            }
            picks.truncate(40);
            let text = (0..3)
                .map(|_| words[picks[(rng.next() % picks.len() as u64) as usize]].clone())
                .collect::<Vec<_>>()
                .join(" ");
            let mut v = world.vector(s);
            for x in v.iter_mut() {
                *x += 0.012 * rng.gauss();
            }
            normalize(&mut v);
            out.push(Query {
                vector: v,
                text,
                reader: ri,
            });
            made += 1;
        }
    }
    out
}

#[derive(PartialEq)]
struct Scored(f32, u64);
impl Eq for Scored {}
impl PartialOrd for Scored {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Scored {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        // Min-heap on score.
        o.0.total_cmp(&self.0).then(self.1.cmp(&o.1))
    }
}

/// Exact filtered top-10 (by cosine) for each of `queries`, one pass over the corpus.
fn exact_topk(world: &World, readers: &[Reader], queries: &[&Query]) -> Vec<Vec<u64>> {
    let threads = 4usize;
    let n = world.args.sections;
    let chunk = n.div_ceil(threads as u64);
    let results: Vec<Vec<BinaryHeap<Scored>>> = std::thread::scope(|sc| {
        let handles: Vec<_> = (0..threads as u64)
            .map(|t| {
                sc.spawn(move || {
                    let mut heaps: Vec<BinaryHeap<Scored>> =
                        (0..queries.len()).map(|_| BinaryHeap::new()).collect();
                    let lo = t * chunk;
                    let hi = ((t + 1) * chunk).min(n);
                    let mut cur_doc = u64::MAX;
                    let mut interested: Vec<usize> = Vec::new();
                    for s in lo..hi {
                        let d = world.doc_of(s);
                        if d != cur_doc {
                            cur_doc = d;
                            interested = (0..queries.len())
                                .filter(|&qi| readers[queries[qi].reader].visible_docs[d as usize])
                                .collect();
                        }
                        if interested.is_empty() {
                            continue;
                        }
                        let v = world.vector(s);
                        for &qi in &interested {
                            let dot: f32 =
                                v.iter().zip(&queries[qi].vector).map(|(a, b)| a * b).sum();
                            let h = &mut heaps[qi];
                            if h.len() < 10 {
                                h.push(Scored(dot, s));
                            } else if h.peek().is_some_and(|m| dot > m.0) {
                                h.pop();
                                h.push(Scored(dot, s));
                            }
                        }
                    }
                    heaps
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    (0..queries.len())
        .map(|qi| {
            let mut all: Vec<Scored> = results
                .iter()
                .flat_map(|r| r[qi].iter().map(|s| Scored(s.0, s.1)))
                .collect();
            all.sort_by(|a, b| b.0.total_cmp(&a.0));
            all.into_iter().take(10).map(|s| s.1).collect()
        })
        .collect()
}

#[derive(Default)]
struct WorkerOut {
    lat: Vec<f64>,
    empty: usize,
    hits_total: usize,
    all_hits: usize,
    leaks: usize,
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i]
}

async fn phase_search(args: &Args, world: Arc<World>) {
    if args.drop_saved_index {
        let v = args.dir.join("mem.vectors");
        if v.exists() {
            std::fs::remove_dir_all(&v).expect("drop saved index");
        }
        kv("saved_index=dropped");
    }
    let rss_before = proc_kb("VmRSS:");
    let t0 = Instant::now();
    let (engine, emb) = open_engine(args, &world).await;
    let cold_ms = t0.elapsed().as_millis();
    kv(&format!(
        "phase=search profile={} scalar={} cold_start_ms={cold_ms} vector_boot={:?} lexical_boot={:?} \
         rss_after_start_mb={:.0} (before_open_mb={:.0})",
        args.profile.as_str(),
        args.scalar.as_str(),
        engine.vector_boot(),
        engine.lexical_boot(),
        mb(proc_kb("VmRSS:")),
        mb(rss_before),
    ));

    let t = Instant::now();
    let readers = build_readers(&world);
    kv(&format!("readers_built_ms={}", t.elapsed().as_millis()));
    for r in &readers {
        kv(&format!(
            "reader={} target_visible={:.3} measured_visible={:.4} principals_real={} containers={}",
            r.name,
            r.target,
            r.visible_share,
            r.principals.iter().filter(|p| !p.starts_with("group:pad")).count(),
            r.containers.len()
        ));
    }
    let queries = make_queries(&world, &readers, args.queries);
    let scope = MemoryScope::tenant(TENANT);
    let k = 10usize;
    let threads = args.threads.max(1);
    let engine = Arc::new(engine);
    let readers = Arc::new(readers);
    let queries = Arc::new(queries);
    let scope_arc = Arc::new(scope.clone());
    let _ = &emb;

    let mut leaks = 0usize;
    let mut all_hits = 0usize;
    for ri in 0..readers.len() {
        let rd = &readers[ri];
        let filters = Arc::new(DocumentFilters {
            containers: rd.containers.clone(),
            ..Default::default()
        });
        let view = Arc::new(engine.acl_view(TENANT, &rd.principals));
        let mine: Arc<Vec<usize>> = Arc::new(
            queries
                .iter()
                .enumerate()
                .filter(|(_, q)| q.reader == ri)
                .map(|(i, _)| i)
                .collect(),
        );
        let before = ecphoria_core::memory::lexical::filtered_search_counters();
        let exact_before = engine.vector_search_counts().0;
        // `threads` workers take the class's queries round-robin and run them concurrently.
        let wall = Instant::now();
        let mut workers = Vec::new();
        for w in 0..threads {
            let (engine, world, readers, queries, mine, scope, view, filters) = (
                engine.clone(),
                world.clone(),
                readers.clone(),
                queries.clone(),
                mine.clone(),
                scope_arc.clone(),
                view.clone(),
                filters.clone(),
            );
            workers.push(tokio::spawn(async move {
                let rd = &readers[ri];
                let mut out = WorkerOut::default();
                for qi in mine.iter().skip(w).step_by(threads) {
                    let q = &queries[*qi];
                    let t = Instant::now();
                    let res = QUERY_VECTOR
                        .scope(
                            q.vector.clone(),
                            engine.document_search(&scope, PROJECT, &q.text, k, &view, &filters),
                        )
                        .await
                        .expect("search");
                    out.lat.push(t.elapsed().as_secs_f64() * 1000.0);
                    if res.hits.is_empty() {
                        out.empty += 1;
                    }
                    out.hits_total += res.hits.len();
                    for h in &res.hits {
                        out.all_hits += 1;
                        let d: u64 = h
                            .path
                            .rsplit('/')
                            .next()
                            .and_then(|x| x.parse().ok())
                            .unwrap_or(u64::MAX);
                        if d >= world.docs() || !rd.visible_docs[d as usize] {
                            out.leaks += 1;
                            eprintln!("LEAK reader={} path={}", rd.name, h.path);
                        }
                    }
                }
                out
            }));
        }
        let mut lat: Vec<f64> = Vec::new();
        let (mut empty, mut hits_total) = (0usize, 0usize);
        for w in workers {
            let o = w.await.expect("worker");
            lat.extend(o.lat);
            empty += o.empty;
            hits_total += o.hits_total;
            all_hits += o.all_hits;
            leaks += o.leaks;
        }
        let wall_s = wall.elapsed().as_secs_f64();
        let after = ecphoria_core::memory::lexical::filtered_search_counters();
        let exact_scans = engine.vector_search_counts().0 - exact_before;
        let n = lat.len();
        lat.sort_by(|a, b| a.total_cmp(b));
        let searches = (after.0 - before.0).max(1);
        kv(&format!(
            "latency reader={} profile={} threads={threads} queries={} p50_ms={:.1} p95_ms={:.1} p99_ms={:.1} \
             qps={:.1} wall_s={wall_s:.2} \
             mean_hits={:.1} empty_answers={empty} lexical_searches={} lexical_rows_examined_per_search={:.0} \
             lexical_ceiling_hits={} exact_scans={exact_scans}",
            rd.name,
            args.profile.as_str(),
            n,
            pct(&lat, 0.5),
            pct(&lat, 0.95),
            pct(&lat, 0.99),
            n as f64 / wall_s.max(1e-9),
            hits_total as f64 / n.max(1) as f64,
            after.0 - before.0,
            (after.1 - before.1) as f64 / searches as f64,
            after.2 - before.2,
        ));
    }
    kv(&format!(
        "leak_check hits={all_hits} outside_acl={leaks} result={}",
        if leaks == 0 { "PASS" } else { "FAIL" }
    ));
    kv(&format!(
        "rss_after_queries_mb={:.0} peak_rss_mb={:.0}",
        mb(proc_kb("VmRSS:")),
        mb(proc_kb("VmHWM:"))
    ));

    if !args.skip_recall {
        // Recall of the vector arm alone against exact filtered search.
        let rq: Vec<&Query> = readers
            .iter()
            .enumerate()
            .flat_map(|(ri, _)| {
                queries
                    .iter()
                    .filter(move |q| q.reader == ri)
                    .take(args.recall_queries)
            })
            .collect();
        let t = Instant::now();
        let truth = exact_topk(&world, &readers, &rq);
        kv(&format!(
            "exact_search_ms={} for {} queries",
            t.elapsed().as_millis(),
            rq.len()
        ));
        let mut per: Vec<(usize, usize)> = vec![(0, 0); readers.len()];
        let mut vlat: Vec<Vec<f64>> = vec![Vec::new(); readers.len()];
        let mut exact_scans: Vec<u64> = vec![0; readers.len()];
        for (q, want) in rq.iter().zip(&truth) {
            let rd = &readers[q.reader];
            let view = engine.acl_view(TENANT, &rd.principals);
            let filter = SearchFilter {
                project: Some(PROJECT.to_string()),
                containers: rd.containers.clone(),
                ..Default::default()
            };
            let exact_before = engine.vector_search_counts().0;
            let t = Instant::now();
            let got = engine
                .memory_vector_search(&q.vector, &scope, k, &filter, &view)
                .await
                .expect("vector search");
            vlat[q.reader].push(t.elapsed().as_secs_f64() * 1000.0);
            exact_scans[q.reader] += engine.vector_search_counts().0 - exact_before;
            let got: std::collections::HashSet<u64> = got
                .iter()
                .filter_map(|h| {
                    h.memory
                        .subject
                        .as_deref()
                        .and_then(|s| s.rsplit("sec").next())
                        .and_then(|s| s.trim_end_matches('x').parse().ok())
                })
                .collect();
            per[q.reader].0 += want.iter().filter(|s| got.contains(s)).count();
            per[q.reader].1 += want.len().min(10);
        }
        for (ri, rd) in readers.iter().enumerate() {
            vlat[ri].sort_by(|a, b| a.total_cmp(b));
            kv(&format!(
                "recall reader={} scalar={} recall_at_10={:.3} queries={} vector_arm_p50_ms={:.1} vector_arm_p95_ms={:.1} exact_scans={}",
                rd.name,
                args.scalar.as_str(),
                per[ri].0 as f64 / per[ri].1.max(1) as f64,
                vlat[ri].len(),
                pct(&vlat[ri], 0.5),
                pct(&vlat[ri], 0.95),
                exact_scans[ri],
            ));
        }
    }

    let t = Instant::now();
    engine.persist_for_shutdown().await.expect("persist");
    kv(&format!("clean_shutdown_ms={}", t.elapsed().as_millis()));
    if leaks > 0 {
        std::process::exit(1);
    }
}

static _UNUSED: AtomicU64 = AtomicU64::new(0);

#[tokio::main]
async fn main() {
    let args = parse_args();
    if !args.label.is_empty() {
        kv(&format!("label={}", args.label));
    }
    kv(&format!(
        "sections={} dim={} acl_sets={} principals_per_user={} restricted_share={} seed={} \
         sections_per_doc={} scalar={} profile={}",
        args.sections,
        args.dim,
        args.acl_sets,
        args.principals_per_user,
        args.restricted_share,
        args.seed,
        args.sections_per_doc,
        args.scalar.as_str(),
        args.profile.as_str()
    ));
    let world = Arc::new(World::new(&args));
    _UNUSED.fetch_add(0, Ordering::Relaxed);
    match args.phase.as_str() {
        "ingest" => phase_ingest(&args, world).await,
        "search" => phase_search(&args, world).await,
        other => {
            eprintln!("--phase ingest | search, not {other}");
            std::process::exit(2);
        }
    }
}
