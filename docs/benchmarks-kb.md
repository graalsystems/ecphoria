# Knowledge-base retrieval — evaluation and baseline

Companion to [`benchmarks-locomo.md`](benchmarks-locomo.md). LoCoMo measures *conversational*
memory: short personal facts, everyday vocabulary, a few hundred memories per user. An engineering
knowledge base is a different workload — long structured documents, rare and precise vocabulary
(`ECPHORIA_STORAGE__DATA_DIR`, `openraft`, `ADR-002`), and a corpus that grows to six figures.
Numbers from one do not transfer to the other, so this page measures the second directly.

Harness: [`crates/ecphoria-core/examples/kb_eval.rs`](../crates/ecphoria-core/examples/kb_eval.rs).

## Reproduce

Fully offline — no dataset download, no API key. The corpus is **this repository's own
documentation** (`docs/`, `docs/adr/`, the `CLAUDE.md` files, SDK and example READMEs, 49 files)
and the 72-question gold set is hand-written against it and version-controlled in the harness.

```bash
cargo run --release -p ecphoria-core --example kb_eval          # 49 documents
KB_PAD=200000 cargo run --release -p ecphoria-core --example kb_eval   # buried under 200k memories
```

`KB_PAD=N` injects N synthetic technical memories into the same scope **after** the real
documents, so the corpus sits below newer filler in `importance DESC, valid_from DESC` order. That
is the real failure mode of a knowledge base that keeps growing: it buries its own history. The
filler shares the corpus's domain vocabulary and register, so it genuinely competes for BM25 rather
than being trivially separable.

Questions are graded by **document identity**, not answer substring: a hit means the memory whose
`subject` is the gold document appeared in the top-k. That keeps the metric stable when
documentation is reworded. Four categories: `identifier` (env var / config key / port lookups),
`conceptual` ("why is it built this way" — what ADRs exist to answer), `temporal` (dates, status,
what changed), `multi-doc` (right answer among several plausible near-neighbours).

## The candidate-window ceiling, and its fix

Before this work, the lexical arm scored BM25 in Rust over `list_active(scope,
retrieval_scan_cap)` — the top *N* active memories by importance then recency. That is not a
latency knob but a **hard recall ceiling**: past `retrieval_scan_cap` (default 2048), everything
below the cutoff is invisible to keyword search however well it matches.

It does not degrade gracefully. It stops:

| corpus | R@1 | R@3 | R@5 | MRR | query p50 |
|---|---|---|---|---|---|
| 49 documents | 62.5% | 80.6% | 93.1% | 0.739 | 57 ms |
| + 2 000 filler | 40.3% | 72.2% | 83.3% | 0.584 | 133 ms |
| + 5 000 filler | **0.0%** | **0.0%** | **0.0%** | **0.000** | 89 ms |

At 5 049 memories the knowledge base returns nothing correct at all — the 49 real documents have
fallen out of the window entirely. (Query latency *drops*, which confirms the mechanism: it is
scanning 2 048 short filler notes instead of 2 048 long documents.)

The fix is a two-stage lexical arm ([`memory/lexical.rs`](../crates/ecphoria-core/src/memory/lexical.rs)):

1. **Candidate generation** — a SQLite FTS5 inverted index over the whole scope. No new
   dependency: `rusqlite` was already in the tree for the state store, and its bundled SQLite is
   compiled with `-DSQLITE_ENABLE_FTS5` unconditionally.
2. **Scoring** — the existing in-Rust `lexical_rank` ranks those candidates.

Both halves are load-bearing. FTS5 alone removes the ceiling but ranks this corpus a few points
worse (its tokenizer counts stop words toward document length, penalising prose against terse
reference docs). `lexical_rank` alone ranks well but cannot see past its window. Measured
separately at 49 / 5 049 documents: FTS5-only 81.9% / 76.4% R@5, two-stage **88.9% / 86.1%**.

## Bulk ingest

Retrieval was the first ceiling; write throughput was the next. `memory_add` costs ~8 ms per
memory regardless of corpus size, so loading 200k took ~30 minutes. Profiling it against this
harness (release build, 20 050 memories, no embedding provider):

| path | µs / memory | 20k total | R@5 | MRR |
|---|---|---|---|---|
| `memory_add`, one at a time | 8 323 | 167 s | 83.3% | 0.708 |
| `memory_add_batch`, transaction only | 7 161 | 144 s | 83.3% | 0.708 |
| **`memory_add_batch` + DuckDB Appender** | **1 730** | **34.7 s** | **83.3%** | **0.708** |

**4.8× faster, with retrieval metrics unchanged** — the batch path changes I/O shape, not
cognition. 200k now loads in ~6 minutes instead of ~30.

The interesting result is the middle row: wrapping the writes in one transaction bought only 14%.
Batching is not the lever — the **Appender** is. A DuckDB row `INSERT` costs ~4.3 ms against
~59 µs appended (`docs/benchmarks.md`), because DuckDB is columnar and per-row inserts are its
documented weak spot (ADR-001 lists exactly this under Negative consequences). `upsert_raw_batch`
therefore checks which ids already exist, appends the new ones, and keeps `INSERT OR REPLACE` only
for rows that genuinely replace one — the same trade the episodic ingest path already makes.

Two correctness properties are pinned by tests, because both are easy to break here:

- **In-batch contradiction resolution.** Buffering rows means memory *n*'s contradiction check
  would not see memories *0..n-1*, silently turning a `Superseded` into a second `Inserted`. The
  buffer is flushed whenever an incoming subject collides with a pending one, so the deterministic
  guarantee holds exactly as it does one-at-a-time. (`memory_add_batch_matches_sequential_semantics`
  runs the same inputs both ways and compares outcomes *and* the resulting corpus.)
- **Derived indexes are maintained.** The batch write path is separate code, so it could persist
  rows while forgetting the lexical/vector indexes — invisible until someone searched.
  (`bulk_ingested_memories_are_immediately_searchable`.)

Known limitation: *semantic* (vector) dedup still cannot see within a batch, since the vector index
updates at apply time. Two subject-less near-duplicates in one batch are both stored. Contradiction
resolution by subject is the deterministic guarantee and is preserved; vector dedup is best-effort
consolidation and is not.

Exposed as `POST /api/v1/memories/batch` (max 10 000 per request). In cluster mode it falls back to
per-memory Raft replication — correct, but without the speedup.

The index is **advisory**. It returns candidate ids; the engine re-reads them from DuckDB filtered
to `state = 'active'` and the exact scope tuple. A stale entry therefore costs one candidate slot
and can never surface a deleted, superseded or out-of-scope memory. DuckDB stays the single source
of truth — deleting the index file costs a rebuild, never data.

### After

Release build, same 72 questions, corpus grown 4 000× :

| total memories | R@1 | R@3 | R@5 | R@10 | MRR | query p50/p95 |
|---|---|---|---|---|---|---|
| 50 | 61.1% | 80.6% | 88.9% | 97.2% | 0.735 | 11 / 13 ms |
| 50 049 | 59.7% | 77.8% | 83.3% | 91.7% | 0.706 | 19 / 118 ms |
| **200 050** | **61.1%** | **77.8%** | **83.3%** | **91.7%** | **0.710** | **27 / 264 ms** |

**Recall is flat from 50k to 200k** (83.3% → 83.3%, MRR 0.706 → 0.710) — that is the property
being bought, and it was the exit criterion. Latency grows sub-linearly: 4 000× the corpus for
2.4× the median query. Every one of these rows was 0.0% before the change.

Per category at 200 050 memories:

| category | R@1 | R@5 | MRR |
|---|---|---|---|
| identifier | 85.0% | **100.0%** | 0.910 |
| conceptual | 66.7% | 87.5% | 0.752 |
| multi-doc | 44.4% | 72.2% | 0.560 |
| temporal | 30.0% | 60.0% | 0.481 |

Identifier lookups are perfect at every size measured, and actually *sharpen* with scale (MRR
0.885 at 50 documents → 0.910 at 200k) because IDF discriminates better in a larger corpus.
Temporal is the weak category — dates and "what changed when" are answered by document *content*
that BM25 has no special handle on; this is what bi-temporal `valid_from` filtering and the vector
arm are for, neither of which is exercised here.

The p95 of 264 ms is the tail where a broad query matches many candidates and re-scores 2 048 of
them in Rust. That is `retrieval_scan_cap` doing its (new) job as a work bound; lower it to trade
recall for tail latency.

Intermediate sizes (debug build, so compare shapes not milliseconds): 2 049 memories → 86.1% R@5 /
0.728 MRR; 5 049 → 86.1% / 0.727. The before-table above is also a debug build.

### Honest caveats

- **R@5 at 49 documents regressed 93.1% → 88.9%** (three questions). Below the old window the
  previous implementation ranked slightly better; R@1, R@3 and R@10 are equal or better, and MRR
  is within noise (0.739 → 0.735). The trade buys 86.1% instead of 0.0% at 5k. It is a real
  regression at a corpus size that was never the problem.
- **These are BM25-only numbers.** `embedding.provider` defaults to `none`, so the vector arm is
  inactive. Configure a provider for hybrid; the gold set deliberately includes questions sharing
  no vocabulary with their target document, which is what the vector arm is for.
- **72 questions is a small set.** Single-question swings are 1.4 points. Treat differences under
  ~3 points as noise.
- **The corpus is this repo's own docs**, written by the same people as the system under test.
  Expect it to flatter vocabulary the authors find natural.
- The gold set encodes one judgement of the "right" document per question. A few questions have a
  defensible second answer (e.g. "how do I use this from Python" matches `bindings/python/` as
  well as `sdk/`), which caps achievable recall slightly below 100%.

## Document chunking

Stored whole, a document is one memory: one vector, one BM25 document, one retrieval unit. A hit
therefore returns the *entire file*. `document_ingest` splits Markdown on its heading hierarchy
instead ([`ingest/chunk.rs`](../crates/ecphoria-core/src/ingest/chunk.rs)), one memory per section.
Same 50-document corpus, 480 sections:

| | whole-file | **chunked** |
|---|---|---|
| R@1 | 59.7% | 55.6% |
| R@5 | 87.5% | **90.3%** |
| R@10 | 97.2% | 93.1% |
| MRR | 0.726 | 0.703 |
| query p50 | 50 ms | **24 ms** |
| **context for top-5** | **44 384 chars** | **4 042 chars** |

The last row is the point, and it is the one the recall metric cannot see. Answering a single
question by pasting the top-5 results into a prompt costs ~11 000 tokens unchunked and ~1 000
chunked — an **11× reduction**. That is the difference between a retrieval layer an agent can use
in a loop and one it cannot.

Document-level recall is roughly a wash (R@5 +2.8, R@1 −4.1, R@10 −4.1): with ~10 sections per
document competing for the same top-k slots, a wrong document's section can displace a right one.
Note also that the gold set grades *document* identity, so it gives no credit for returning the
right **section** — the improvement it does show is despite the metric, not because of it.
Temporal questions gain most (R@5 70% → 90%), which fits: dates and status live in a specific
section that no longer has to out-compete the rest of its file.

### Sections are addressed, not offset

Each chunk's subject is its heading trail — `docs/deployment.md#Kubernetes > Production Values` —
not a character range. That address survives edits elsewhere in the file, which is what lets
re-import route through the existing deterministic contradiction path:

| the section is… | outcome |
|---|---|
| unchanged | `Confirmed` — importance bumped, no new row |
| edited | `Superseded` — previous text stays queryable via history / `as_of` |
| new | `Inserted` |
| deleted from the file | expired by the document sweep |

So an evolving runbook keeps history *per section*, and "what did this say about failover in March"
is answerable. No new cognition was required — only a stable subject key. Three tests pin it:
`reimporting_an_edited_document_supersedes_only_the_changed_section` (an unchanged re-import is a
no-op; one edit moves exactly one section), `removing_a_section_expires_it_without_losing_history`
(the sweep, which supersession cannot do because a deleted section produces no memory to supersede
it), and `chunked_sections_are_retrievable_individually`.

Deliberately absent: any rule merging short sections into neighbours. Size-based merging makes a
chunk's address depend on its neighbours' lengths, so editing one paragraph would silently
re-address unrelated sections — and the address is what history is keyed on. A small chunk costs
one embedding; an unstable address costs the feature. Code fences are never split, and every chunk
carries its heading trail as a prefix so a section is findable by its ancestors' words.

`valid_from` is currently ingest time. Backdating it to the source commit date — so the bi-temporal
axis reflects when the *documentation* changed rather than when it was imported — belongs with the
git connector and is not done yet.

## Hybrid retrieval, and the arm-weight cliff

Everything above is BM25-only (`embedding.provider = "none"`, the default). With an embedding
provider configured the vector arm joins the fusion. Measured on the same 72 questions, Ollama
`nomic-embed-text` (768-d), chunked corpus:

| corpus | BM25-only R@5 / MRR | hybrid R@5 / MRR |
|---|---|---|
| 501 sections | 90.3% / 0.690 | **100.0% / 0.788** |
| + 5 000 filler | 88.9% / 0.677 | 90.3% / 0.668 |
| + 20 000 filler | 87.5% / 0.678 | 79.2% / 0.497 |

Hybrid is decisively better on a small corpus — **100% recall@5 in every category** — and then
degrades past it, crossing under BM25-only somewhere between 5k and 20k. BM25-only, by contrast,
is flat (90.3 → 88.9 → 87.5).

The cause is the fusion, not the vectors. Weighted RRF gives both arms weight `1.0` by default;
the vector arm contributes a fixed ~50 nearest neighbours whose precision falls as the corpus
grows, so at scale it is injecting noise with the same authority as the lexical arm.
`retrieval_vector_weight` exists for exactly this and had never been measured:

| corpus | w = 1.0 (default) | **w = 0.5** | w = 0.25 |
|---|---|---|---|
| 501 | **100.0%** / 0.781 | 98.6% / 0.778 | — |
| 5 501 | 90.3% / 0.668 | **97.2% / 0.752** | — |
| 20 501 | 79.2% / 0.497 | **93.1% / 0.723** | 91.7% / 0.729 |

**`retrieval_vector_weight = 0.5` is the recommendation for a knowledge base.** It costs 1.4
points at toy scale and gains 7 points at 5k and 14 points at 20k, and it beats BM25-only at every
size. It is not the shipped default because the default also governs the conversational workload,
which has not been measured with this knob — see `docs/knowledge-base.md` for the config.

Cost: hybrid queries are ~115 ms against ~8 ms for BM25-only, almost entirely the query-embedding
round-trip.

> **Methodology note.** The first version of the filler drew from a single ops vocabulary. That
> competed on BM25 terms as intended, but collapsed into a handful of tight clusters in embedding
> space, so any query landed near some filler and hybrid looked far worse than it is (68.1% rather
> than 79.2% at 20k). The filler now spans six unrelated topic areas. Padding has to be diverse on
> *both* axes or it measures the padding rather than the retriever.

### Graph expansion

Re-measured here because the LoCoMo verdict (−5 pts) was taken on a different workload and the
`chunk_of` links that chunking creates are far more precise than the token-overlap matching that
regression came from. On this corpus it is **neutral**: R@5 identical at 100%, MRR 0.788 → 0.781.
No reason to enable it, but the earlier verdict does not transfer — it was not re-earned here.

## Tokenization

`cognition::tokenize` splits on every non-alphanumeric character, which shreds exactly the terms an
engineering corpus is searched by: `ECPHORIA_STORAGE__DATA_DIR` becomes four common words,
`ecphoria-core` becomes two, `PROJ-1234` becomes `proj` plus a bare number. A query for the env var
then matches any document mentioning "data" or "storage".

The FTS5 index uses `unicode61` with `tokenchars '-_.'`, so env vars, crate names, ticket keys and
dotted config paths survive as single terms — identifier recall@5 is 100% at every corpus size
measured. `porter` stems on top, applied to documents and queries alike (so it can only merge
terms, never desynchronise the two sides); measured worth ~1.5 points at 5k and costing ~1.5 at 49
documents, i.e. roughly neutral, kept for the scale case.

## Retrieval width

With FTS5 pre-filtering by relevance, `retrieval_scan_cap` no longer bounds *what is considered* —
only how many ranked candidates are carried into scoring. Measured at 5 049 memories:

| `retrieval_scan_cap` | R@5 | MRR | query p50 |
|---|---|---|---|
| 128 | 81.9% | 0.690 | 45 ms |
| 512 | 83.3% | 0.696 | 51 ms |
| **2048** (default) | **86.1%** | **0.727** | 56 ms |

Wider is still better, so the default stands. (Debug build; latency inflated ~5×.)


## Can a threshold tell "no answer" from "a weak answer"?

An agent consuming search results needs to know when the corpus simply does not cover a question.
The fused `score` cannot tell it: that score is Reciprocal Rank Fusion, so it encodes *position*,
not match strength — the top hit scores about the same whether it answered the question or merely
shared a word. Driving a live Claude Code session made the consequence concrete: five weakly-related
documents came back at 0.028 against a real answer's 0.033.

Every hit now carries the per-arm signals — `similarity` (vector cosine, comparable across queries)
and `lexical` (BM25, comparable only within one query). The question is whether a floor on
`similarity` separates the two cases. Measured on the reference corpus, comparing the 72 gold
questions against 12 plausible engineering questions this repository genuinely does not discuss:

| best top-5 similarity | p10 | p50 | p90 | n |
|---|---|---|---|---|
| question **is** answered | 0.630 | 0.703 | 0.785 | 70 |
| question **not in corpus** | 0.563 | 0.601 | 0.661 | 12 |

**They overlap.** A floor at 0.63 keeps ~90% of real answers but still admits about a quarter of the
unanswerable ones; a floor at 0.66 cuts most of the noise and loses real answers with it. There is
no clean cut.

So `min_similarity` ships **opt-in with no default**. Shipping a default would state a confidence
the measurement does not support — the kind of silent, plausible-looking failure this whole page
exists to avoid. It is a coarse floor for callers who want one, and the tool description says as
much so an agent does not over-trust it.

What does work is the caller reading the results. In the live session, asked a question with no
answer in the corpus, the agent said so plainly, explained *why* by citing what the corpus does
contain, and correctly identified a `platform/docs/runbook.md` hit as an illustrative path from a
code sample rather than a real runbook. Judgement over threshold.

Similarity is available on 355 of 360 top-5 hits with an embedding provider configured, and on none
without one — where there is no absolute relevance signal at all.


## Measuring against real questions

The eval set on this page is hand-written by the people who wrote the corpus. It is a good
regression alarm and weak evidence that a *team's* questions get answered. Turn on the query log and
after a few weeks you can replace it with the real thing:

```toml
[memory.query_log]
enabled       = true
include_query = true   # false keeps the shape without storing what was typed
```

Each search becomes an episodic event under source `ecphoria/query-log`, written from a bounded
queue by a background task — a search pays a `try_send`, not a database insert, and records are
dropped and counted rather than ever applying backpressure.

```sql
-- The questions worth acting on: asked, and the corpus had nothing.
SELECT payload->>'query' AS question, count(*) AS asked
FROM episodic
WHERE event_type = 'memory.search' AND NOT (payload->>'matched')::BOOLEAN
GROUP BY 1 ORDER BY 2 DESC LIMIT 50;

-- Coverage over time: what fraction of searches actually matched something.
SELECT date_trunc('day', ts) AS day,
       count(*) AS searches,
       round(100.0 * count(*) FILTER (WHERE (payload->>'matched')::BOOLEAN) / count(*), 1) AS matched_pct
FROM episodic WHERE event_type = 'memory.search'
GROUP BY 1 ORDER BY 1;

-- Which projects answer well, and which are thin.
SELECT payload->>'project' AS project,
       count(*) AS searches,
       round(avg((payload->>'top_similarity')::DOUBLE), 3) AS avg_top_similarity
FROM episodic WHERE event_type = 'memory.search' GROUP BY 1 ORDER BY 2 DESC;
```

Set a retention policy so the log does not outgrow the corpus it measures:
`ecphoria retention set --source ecphoria/query-log --days 90`.

### `matched` is not `results > 0`

**A search never returns empty.** When neither the lexical nor the vector arm produces anything, it
falls back to the most important and most recent memories in scope — so an unanswerable question
comes back with a full page of plausible-looking documents. Those hits are distinguishable
(`score` 0, no `similarity`, no `lexical`), but only if you look.

That is why the log keys "the corpus had no answer" on `matched` rather than on the row count, and
why the honest advice to an agent is to read the returned content rather than trust that rows came
back. It is also worth knowing when you write your own client.

## A real embedding model, on a French corpus

Everything above ran lexical-only or against this repository's English documentation. This run answers
one narrower question: **what does the vector arm add when the corpus is French and the questions do
not reuse its words**, with a real multilingual model instead of a stub.

- Corpus: the technical documentation of a private project, in French (architecture decision records
  and user guides): 107 documents, chunked into 1 097 sections. It is not published; the run is
  reproducible on any corpus with the variables under *How to run the measurement tools*.
- Questions: 42, hand-written against that corpus, in three categories. *fr-paraphrase* (16): a French
  question that avoids the rare words of its answer. *en-cross-lingual* (16): an English question
  whose answer is a French document. *fr-identifier* (10): a French question that carries an exact
  identifier (a setting, a file name).
- Model: `intfloat/multilingual-e5-small` (384 dimensions), served on CPU behind a local
  OpenAI-compatible `/v1/embeddings` endpoint; the engine adds the `query: ` / `passage: ` prefixes.
  Lexical profile `multilingual`, languages `fr,en`. No reranker.
- A hit is correct when the returned **document** is the expected one (path prefix), at k = 10.
  Code: commit `c46ec53`, `kb_eval` built in release mode.

| arm | category | n | recall@1 | recall@5 | MRR |
|---|---|---|---|---|---|
| lexical | fr-paraphrase | 16 | 56.2 % | 81.2 % | 0.684 |
| lexical | en-cross-lingual | 16 | 62.5 % | 68.8 % | 0.661 |
| lexical | fr-identifier | 10 | 90.0 % | 100.0 % | 0.950 |
| lexical | **overall** | 42 | 66.7 % | 81.0 % | 0.739 |
| vector | fr-paraphrase | 16 | 93.8 % | 93.8 % | 0.946 |
| vector | en-cross-lingual | 16 | 100.0 % | 100.0 % | 1.000 |
| vector | fr-identifier | 10 | 90.0 % | 100.0 % | 0.925 |
| vector | **overall** | 42 | 95.2 % | 97.6 % | 0.962 |
| hybrid | fr-paraphrase | 16 | 93.8 % | 100.0 % | 0.969 |
| hybrid | en-cross-lingual | 16 | 81.2 % | 100.0 % | 0.877 |
| hybrid | fr-identifier | 10 | 90.0 % | 100.0 % | 0.950 |
| hybrid | **overall** | 42 | 88.1 % | 100.0 % | 0.929 |

`lexical` is the engine with no embedding provider, `vector` the k-NN arm alone, `hybrid` the normal
`memory_search` (RRF of the two); see the header of `kb_eval.rs` for how each is obtained.

What it says:

- **Lexical alone is not enough on this workload**: one question in five has no right document in the
  first five, and an English question on a French corpus is answered in the first five 69 % of the time.
  Identifiers are where it is at its best (100 % at five).
- **Hybrid finds every answer in the first five** (42 of 42), which neither arm does alone.
- **Hybrid is not better than the vector arm at rank 1**: 88.1 % against 95.2 %. On cross-lingual
  questions the vector arm alone is right at rank 1 every time, the lexical arm 62.5 % of the time, and
  the fusion follows the lexical arm for three of the sixteen: the right document moves down, never out
  of the first five. A reranker, or a lower lexical weight for a cross-lingual deployment, is the lever;
  neither was measured here.

What it does not say: 42 questions written by one person who knows the engine are a small sample, and
the gold marks a document, not a section. One corpus, one model. Ingest took 401 s for 1 097 sections,
which is the single-threaded CPU embedding endpoint (0.37 s per section), not the engine. Query latency
(p50 108 ms, p95 180 ms) includes one embedding call per query on that same endpoint.

## Regression gate

`kb_eval` runs in CI (`.github/workflows/ci.yml`, job `retrieval`) against this repository's own
documentation — offline, BM25-only, no dataset download — and fails the build when overall recall@5
drops below `KB_MIN_RECALL5`. It runs twice, because one number was answering two questions:

| run | corpus | floor | measured (2026-12-12) | what moves it |
|---|---|---|---|---|
| ranking gate | the documentation at a pinned commit (61 documents, 627 sections) | 86 % | 87.5 % (63 of 72) | code only |
| alarm | the documentation as it stands (61 documents, 670 sections) | 80 % | 83.3 % (60 of 72) | code, and every page added |

The gate started as a single run on the living documentation, floor 85 % under a measured 90.3 %. The
documentation grew and the number went 90.3 % → 86.1 % → 83.3 % while the ranking code, on an unchanged
corpus, went up (86.1 % → 87.5 %): 43 new sections about the vector index and retrieval took the place
of three borderline answers (ranks 5 → 6, 5 → out, 2 → 6). A floor on a moving corpus ends up refusing
documentation, so the regression gate now runs where only code can move it, one question under its
measured value, and the living documentation stays what it was meant to be: an alarm, not a target.
When the alarm rings and the gate holds, the corpus grew; `KB_TRACE=1` prints the rank and the first
five subjects of every question, to compare two runs.

The unit tests pin specific properties (recall survives corpus growth, a document sweep stays within
its document, identifiers outrank prose). None of them measured *overall* recall, so a ranking
regression would have shipped silently.

## Regression guards

Three tests in `engine/tests.rs` pin the behaviour this page measures, so the ceiling cannot come
back silently:

- `memory_search_recall_survives_corpus_growth` — a memory written first, then buried under 10× the
  candidate window, must stay rank 1.
- `superseded_memories_never_resurface_from_the_index` — the advisory-index contract.
- `exact_identifier_lookup_beats_prose_that_merely_shares_words` — the tokenizer fix, end to end.

## Scale and ACLs (synthetic corpus)

**Synthetic corpus and synthetic vectors: these numbers size the engine, not the relevance on a real corpus.**

What was run: the document ingest path (`document_plan_batch` + `document_apply_rows`, the same code
the Documents API uses) over a generated corpus, then a separate process per phase so RSS and cold-start
times are honest. The corpus: 10 sections per document, a 40 000-word Zipf FR/EN vocabulary, 384-dimension
vectors drawn from a 512-cluster Gaussian mixture (sigma 0.35), 200 containers, 2 000 distinct ACL sets
drawn Zipf 0.9, 70 % of documents restricted. Readers hold 20 principals each. The embedding provider is a
stub that returns the query's generated vector, so no model is involved and **no relevance is measured**:
recall below is *approximate-vs-exact nearest neighbour inside the reader's visible set*, not answer quality.

Machine: 4 vCPU Intel Xeon @ 2.10 GHz, 15 GB RAM, ext4 on a virtual disk, shared with other processes
(one run's timings include that noise). Code: the tree of this change, on top of commit `902e325`; the rows marked *after the fix* were measured on commit `31ea0e0` (build: `cargo build --release -p ecphoria-core --example kb_scale`). Raw outputs of every run are in
the scratchpad `bench/` directory of the session that produced them; the lines below are copied from them.

**Tiers: 200k and 1M sections ran. 3M was attempted once and did not finish.** The first campaign did not
try it (12 GB of disk were free). The second did, in f16, under a guard that stops the process past 13 GB of
resident memory on this 15 GB machine: the guard stopped it after 72 minutes, past 2.85M sections (95 % of
the corpus), when the process went from about 10.0 GB to 13.3 GB. What that run did measure, on commit
`c46ec53`: 1 314 sections/s at 150k, 747 at 1.35M, 590 at 2.55M, 569 at 2.85M; resident memory 5.0 GB at
1.35M, 9.1 GB at 2.55M, 10.0 GB at 2.85M (about 3.5 MB per 1 000 sections while ingesting); on disk at the
stop, 7.0 GB of DuckDB and 4.5 GB of FTS5, the vector file not yet written. No restart and no search were
run at that size. So ingesting 3M sections in one process needs more than 13 GB of memory on this code,
even in f16; what serving them needs was not measured. Nothing else is extrapolated below; the memory
column is the only thing one can scale by hand and it is labelled where it is.

### Commands

```bash
K=target/release/examples/kb_scale
$K --phase ingest --dir D --sections 200000 --label 200k-f32          # also: --scalar f16 | i8
$K --phase ingest --dir D --sections 1000000 --label 1m-f32
$K --phase search --dir D --sections N                                # defaults: 200 queries per reader, recall on
$K --phase search --dir D --sections N --replay-margin-secs 0 --skip-recall --queries 20     # restart, steady state
$K --phase search --dir D --sections N --drop-saved-index --skip-recall --queries 20         # restart without the saved index
$K --phase search --dir D --sections N --profile multilingual --replay-margin-secs 0 --skip-recall
```

### Ingest, memory, disk

| tier | scalar | sections/s | RSS after ingest | peak RSS | data dir | of which vectors / DuckDB / FTS5 |
|---|---|---|---|---|---|---|
| 200k | f32 | 1 093 | 979 MB | 1 666 MB | 1 264 MB | 326 / 628 / 310 MB |
| 200k | f16 | 1 286 | 834 MB | 1 591 MB | 1 117 MB | 179 / 628 / 310 MB |
| 200k | i8 | 1 432 | 763 MB | 1 502 MB | 1 044 MB | 106 / 628 / 310 MB |
| 1M | f32 | 713 | 4 460 MB | 6 676 MB | 5 926 MB | 1 629 / 2 757 / 1 539 MB |

Ingest slows with size (1 093 → 713 sections/s) because the HNSW add and the DuckDB insert both grow; of the 1M
run 1 314 s were spent applying rows and 77 s planning them. The peak is about 1.5x the steady RSS (batch
buffers). Before the batched existing-section lookup the same code ran at 179 sections/s at 20k.

### Restart

| tier | start | cold start | vector boot | lexical boot | RSS after start |
|---|---|---|---|---|---|
| 200k f32 | saved index, steady state (margin 0) | 2.5 s | loaded, 0 inserted | kept | 599 MB |
| 200k f32 | saved index, right after a bulk load (120 s margin) | 75.1 s | loaded, 130 000 re-read | kept | 821 MB |
| 200k f32 | **no saved index** | **122.7 s** | rebuilt, 200 000 | kept | 910 MB |
| 200k f32 | profile changed to multilingual | 18.8 s | loaded | rebuilt, 200 000 rows | 644 MB |
| 200k f16 / i8 | saved index, steady state | 2.5 s / 2.4 s | loaded | kept | 436 / 375 MB |
| 1M f32 | saved index, steady state (margin 0) | 21.2 s | loaded, 0 inserted | kept | 2 744 MB |
| 1M f32 | saved index, right after a bulk load (120 s margin) | 116.1 s | loaded, 77 500 re-read | kept | 2 964 MB |
| 1M f32 | **no saved index** | **1 147.7 s** | rebuilt, 1 000 000 | kept | 4 394 MB |
| 1M f32 | profile changed to multilingual | 133.4 s | loaded | rebuilt, 1 000 000 rows | 2 768 MB |

Read the two "saved index" rows together. The margin (`memory.vector.replay_margin_secs`, default 120)
re-reads every row written within that window of the save, because a row can be in DuckDB and not in the
saved graph. A benchmark that bulk-loads at 700 to 1 000 rows/s and restarts at once puts 77 500 to 130 000
rows inside the window; a store that is not being bulk-loaded at the moment of the save has almost none,
which is the "steady state" row. The saved index is 49x faster than a rebuild at 200k and 54x at 1M (steady
state against no saved index). At 1M the steady-state restart is still 21 s because the reconcile pages
through every row to refresh ACL and facet attributes (they are deliberately not saved).

### Search latency

`document_search`, hybrid (lexical + vector arms, fused), k = 10, 200 queries per reader (100 for the 1M
multilingual run), one query at a time. The visible share is what the reader's ACL leaves of the corpus:
70 % restricted means an ACL alone cannot go below about 30 %, so the 5 % and 0.1 % readers also carry a
container filter (a deviation from a pure-ACL reader; measured shares are printed by the harness and
given below).

| tier | profile | reader (measured visible) | p50 | p95 | p99 | lexical rows examined / search | ceiling hits |
|---|---|---|---|---|---|---|---|
| 200k | default | 49.2 % | 439.9 ms | 538.1 ms | 544.7 ms | 1 328 | 0 |
| 200k | default | 4.95 % | 185.1 ms | 220.9 ms | 313.8 ms | 167 | 0 |
| 200k | default | 0.20 % | 334.2 ms | 374.6 ms | 395.2 ms | 8 | 0 |
| 200k | multilingual | 49.2 % | 565.1 ms | 607.1 ms | 618.3 ms | 1 617 | 0 |
| 200k | multilingual | 4.95 % | 211.1 ms | 337.1 ms | 469.1 ms | 265 | 0 |
| 200k | multilingual | 0.20 % | 359.2 ms | 411.8 ms | 480.3 ms | 14 | 0 |
| 1M | default | 48.6 % | 1 808.7 ms | 1 910.3 ms | 1 942.9 ms | 1 989 | 0 |
| 1M | default | 4.89 % | 1 095.7 ms | 1 832.4 ms | 1 893.1 ms | 805 | 0 |
| 1M | default | 0.19 % | 940.1 ms | 1 031.7 ms | 1 063.8 ms | 31 | 0 |
| 1M | multilingual | 48.6 % | 1 905.7 ms | 2 055.6 ms | 2 304.0 ms | 2 017 | 0 |
| 1M | multilingual | 4.89 % | 1 557.8 ms | 2 027.0 ms | 2 083.0 ms | 1 278 | 0 |
| 1M | multilingual | 0.19 % | 1 014.8 ms | 1 127.5 ms | 1 159.2 ms | 46 | 0 |

**These rows were measured before a fix made in the same change**, and are kept because they are what
found it. The time was not in either index: it was in re-reading the candidates from DuckDB. That query
carried the caller's ACL (`AND (acl_set IS NULL OR acl_set IN (<the caller's sets>))`), and with it DuckDB
stopped using the key for the lookup and evaluated the list on every row of the table. Measured on the 200k
store with the DuckDB client: re-reading 6 candidates took 2.3 ms without the clause, 56 ms with 20 sets,
137 ms with 300 and 307 ms with 1 000; a search makes that read two to four times. The clause is gone from
that query (every row read is still checked against the ACL it carries, in the same function) and the
wanted ids travel as one joined parameter (20 ms for 512 ids, against 44 ms as `IN (?, ?, …)`).

After the fix, same corpus, same readers, same harness:

| tier | profile | reader (measured visible) | p50 | p95 | p99 | vector arm p50 |
|---|---|---|---|---|---|---|
| 200k | default | 49.2 % | 125.1 ms | 158.2 ms | 168.5 ms | 7.7 ms |
| 200k | default | 4.95 % | 78.8 ms | 112.9 ms | 118.7 ms | 11.6 ms |
| 200k | default | 0.20 % | 236.2 ms | 277.2 ms | 299.4 ms | 99.4 ms |
| 200k | multilingual | 49.2 % | 207.1 ms | 237.9 ms | 267.7 ms | |
| 200k | multilingual | 4.95 % | 97.7 ms | 144.8 ms | 179.1 ms | |
| 200k | multilingual | 0.20 % | 242.2 ms | 278.7 ms | 302.1 ms | |
| 1M | default | 48.6 % | 308.6 ms | 378.4 ms | 476.4 ms | 10.2 ms |
| 1M | default | 4.89 % | 269.0 ms | 344.0 ms | 365.8 ms | 11.6 ms |
| 1M | default | 0.19 % | 413.9 ms | 555.3 ms | 594.5 ms | 112.9 ms |
| 1M | multilingual | 48.6 % | 406.4 ms | 516.2 ms | 595.6 ms | |
| 1M | multilingual | 4.89 % | 359.9 ms | 458.1 ms | 474.3 ms | |
| 1M | multilingual | 0.19 % | 456.4 ms | 575.3 ms | 625.3 ms | |

The 1M rows come from a new ingest of the same generated corpus on the fixed code (700 sections/s, the
same data directory size), 200 queries per reader under the default profile and 100 under the multilingual
one. Against the first table the reader who sees half the corpus goes from 1 809 ms to 309 ms at the
median. Five times the corpus costs about 2.5 times the latency for that reader (125 ms to 309 ms); the
stages were timed at 200k only, so where the 1M time goes is not broken down here. Cold starts of these
two 1M runs: 111.7 s right after the bulk load (77 500 rows re-read under the 120 s margin, lexical index
kept) and 123.2 s when the profile changed (vector index loaded, 1 000 000 rows re-indexed).

What is left, by stage, at 200k for the reader who sees half the corpus (40 queries, medians): FTS5
candidates 9 ms, candidate re-read 40 ms (1 357 rows), in-process rescoring 31 ms, vector arm with its own
re-read 26 ms. The most selective reader is now the slowest (236 ms): its time is the **filtered graph
walk**, which has to visit many nodes to find ten the reader may see. An exact scan of the reader's few
visible vectors would be faster there and is not implemented. The lexical examined-rows counter and a
ceiling-hit count of 0 say the FTS5 arm never gave up on a selective reader at either size. Leak check on
the fixed code: 6 000 hits per profile at 200k, 6 000 (default) and 3 000 (multilingual) at 1M, 0 outside
the reader's permissions, 0 empty answers.

### Leak check

For every reader and query the harness checks each returned hit against the reader's principals using the
generator's own record of each document's ACL (not the engine's): 6 000 hits at 200k, 6 000 at 1M, **0
outside the reader's permissions, 0 empty answers**. The check exits non-zero on a leak. It covers this
corpus and these readers; it is not a proof (see `docs/security.md`).

### Vector recall@10 (approximate vs exact inside the visible set) and scalar kind

30 queries per reader, exact top-10 computed by brute force over the reader's visible vectors, 4 threads.

| tier | scalar | 49 % reader | 5 % reader | 0.2 % reader | vector arm p50 (50 % reader), before the fix | RSS after start (steady) |
|---|---|---|---|---|---|---|
| 200k | f32 | 0.967 | 0.997 | 1.000 | 72.6 ms | 599 MB |
| 200k | f16 | 0.963 | 0.993 | 1.000 | 74.0 ms | 436 MB |
| 200k | i8 | 0.787 | 0.893 | 0.977 | 71.2 ms | 375 MB |
| 1M | f32 | 0.953 | 0.997 | 0.993 | 327.2 ms | 2 744 MB |

The vector arm's time in this table includes its candidate re-read and was measured before the fix described
under *Search latency*; the recall figures do not depend on it. Re-measured after, f32: 0.967 / 0.997 /
1.000 at 200k with a vector arm p50 of 7.7 ms, and 0.953 / 0.997 / 0.993 at 1M with 10.2 ms (112.9 ms for
the most selective reader). `f16` and `i8` were not run again, and never at 1M.

`f16` costs about half a point of recall and saves 27 % of RSS and 45 % of the saved vector file; `i8`
loses 18 points of recall at the least selective reader on this data and is not recommended unless memory
is the binding constraint and a re-rank follows. With 384 dimensions and synthetic clusters this says
little about a real model's embedding geometry. The scalar kind is fixed when the index is built (changing
it rebuilds at the next start), so each row above is its own ingest.

### Second campaign: concurrent readers, saves during ingest, the exact scan, f16 at 1M

**Synthetic, like everything in this section.** Same generated corpus (seed 42, 1M sections), ingested
again; code: commit `c46ec53` (the exact scan for a selective reader, the concurrent harness). Same
machine. The search runs were made one at a time on an otherwise idle machine; the two ingests shared it
with other work, which is said where it matters. 100 queries per reader, default lexical profile.

**Ingest, with and without saves.**

| run | sections/s | RSS after ingest | peak RSS | data dir | of which vectors / DuckDB / FTS5 |
|---|---|---|---|---|---|
| 1M f32, a vector-index save every 20 000 documents | 765 | 4 527 MB | 6 738 MB | 5 926 MB | 1 629 / 2 757 / 1 539 MB |
| 1M f16, no save during ingest | 911 | 3 733 MB | 6 066 MB | 5 194 MB | 897 / 2 758 / 1 539 MB |

Both shared the machine (the f32 run with a test suite on three cores), so the two rates are not a
comparison of scalar kinds. The f32 run made 5 saves while ingesting: 0.6 s, 2.0 s and 3.5 s (shortest,
median, longest; the index grows between them). A batch here is 250 documents (2 500 sections): median
2.5 s, and 4.3 s for the four batches that overlapped a save (8.6 s for the slowest of them). **A save
slows the batch it overlaps by about two seconds; it does not stop ingestion.** The slowest batches are
something else: about 1 % of batches take 30 s or more (p99 33.1 s, max 36.5 s), none of them during a
save, and the f16 run, which made no save at all, shows the same tail (p99 31.6 s, max 33.4 s). Its cause
was not investigated.

**Restart, steady state** (saved index, margin 0), six runs: 14.4 to 15.9 s, RSS after start 2 778 MB
(f32) and 2 051 MB (f16).

**Search latency, sequential and concurrent** (`--threads N`: N workers share each reader's 100 queries).

| scalar | workers | reader (measured visible) | p50 | p95 | p99 | queries/s |
|---|---|---|---|---|---|---|
| f32 | 1 | 48.6 % | 257.9 ms | 336.0 ms | 640.3 ms | 3.7 |
| f32 | 1 | 4.89 % | 208.5 ms | 266.4 ms | 280.3 ms | 4.8 |
| f32 | 1 | 0.19 % | 120.1 ms | 205.4 ms | 218.0 ms | 8.0 |
| f32 | 4 | 48.6 % | 333.4 ms | 425.7 ms | 455.2 ms | 11.5 |
| f32 | 4 | 4.89 % | 280.0 ms | 377.8 ms | 435.4 ms | 13.5 |
| f32 | 4 | 0.19 % | 170.8 ms | 272.3 ms | 290.1 ms | 22.2 |
| f32 | 8 | 48.6 % | 340.4 ms | 430.3 ms | 457.3 ms | 11.6 |
| f32 | 8 | 4.89 % | 289.5 ms | 395.0 ms | 424.6 ms | 13.9 |
| f32 | 8 | 0.19 % | 160.4 ms | 271.3 ms | 292.8 ms | 23.3 |
| f16 | 1 | 48.6 % | 245.3 ms | 303.8 ms | 347.7 ms | 4.0 |
| f16 | 1 | 4.89 % | 192.9 ms | 259.0 ms | 296.8 ms | 5.0 |
| f16 | 1 | 0.19 % | 107.6 ms | 209.4 ms | 227.1 ms | 8.4 |
| f16 | 4 | 48.6 % | 338.8 ms | 485.0 ms | 504.9 ms | 11.1 |
| f16 | 4 | 4.89 % | 297.2 ms | 408.8 ms | 446.5 ms | 13.2 |
| f16 | 4 | 0.19 % | 156.6 ms | 326.2 ms | 350.9 ms | 21.4 |

Four workers on four cores give about three times the throughput of one (3.7 to 11.5 queries/s for the
reader who sees half the corpus) for a median 30 % higher. **The eight-worker rows say nothing more than
the four-worker ones**: the harness's runtime has one worker thread per core, a query occupies its thread,
so no more than four queries were in flight and the other workers waited before their clock started. What
a ninth concurrent client sees on four cores was not measured. On this machine the engine answers 11 to
23 hybrid queries per second at 1M sections, depending on how much the reader may see.

**The exact scan for a very selective reader** (`memory.vector.exact_scan_below`, default 5 000). The
reader who sees 0.19 % of the corpus (about 1 900 sections) was the slowest of the first campaign, because
the filtered graph walk visits many nodes to find ten it may return. Same store, same queries:

| most selective reader (0.19 %) | p50 | p95 | p99 | exact scans / 100 queries |
|---|---|---|---|---|
| exact scan off (`--exact-scan-below 0`) | 330.0 ms | 435.6 ms | 459.2 ms | 0 |
| exact scan on (default) | 120.1 ms | 205.4 ms | 218.0 ms | 100 |

Its vector arm alone goes from 112.9 ms (first campaign) to 8.9 ms, and its recall is 1.000 by
construction. The two other readers see more than 5 000 vectors, never take the exact scan (0 of 100) and
are unchanged by the setting (242 and 200 ms with it off, 258 and 209 ms with it on).

**Recall@10 and f16 at 1M** (30 queries per reader, exact top-10 by brute force inside the visible set).

| scalar | 49 % reader | 5 % reader | 0.2 % reader | vector arm p50 (three readers) | RSS after start | saved vectors |
|---|---|---|---|---|---|---|
| f32 | 0.953 | 0.997 | 1.000 | 8.6 / 9.6 / 8.9 ms | 2 778 MB | 1 629 MB |
| f16 | 0.947 | 0.997 | 1.000 | 7.8 / 9.0 / 9.3 ms | 2 051 MB | 897 MB |

At 1M, f16 costs 0.6 point of recall for the least selective reader and nothing measurable for the
others, saves 26 % of the resident memory and 45 % of the saved vector file (12 % of the data directory,
which the DuckDB file dominates). Latency is the same within the noise of 100 queries.

**Leak check**: 3 000 hits in each of the six search runs, 0 outside the reader's permissions, 0 empty
answers.

**Write throughput through the HTTP API** (`ops/bench/http_ingest.py`: 5 000 documents of 10 sections,
100 documents per `POST /documents/batch`, 4 concurrent requests, 70 % of documents restricted, API keys
on). No embedding provider is configured, so these rows measure the HTTP path, the plan, the DuckDB write
and the lexical index, **not** the vector index: that is why one node here is ten times faster than the
harness above, which also adds a vector per section to the graph. The cluster is three processes on this
one machine (TLS between client and nodes, and for leader forwarding), so the three nodes share four cores.

| target | sections/s | request p50 | p95 | max | failed requests |
|---|---|---|---|---|---|
| one node | 9 906 to 10 186 (two runs) | 328 to 347 ms | 565 to 583 ms | 853 ms | 0 of 50 |
| three nodes, every request to the leader, **before the fix below** | **77** | 42.5 s | 51.4 s | 52.8 s | **20 of 50** |
| three nodes, requests spread over the three, before the fix | 89 | 45.2 s | 50.4 s | 59.4 s | 0 of 50 |
| three nodes, every request to the leader, after | 4 355 and 4 373 (two runs) | 835 and 876 ms | 1.2 s | 1.3 s | 0 of 50 |
| three nodes, requests spread over the three, after | 5 120 and 4 999 | 686 and 682 ms | 1.5 s | 1.7 s | 0 of 50 |

This measurement found two defects, fixed in the change that added these rows. A replicated write was
applied **one row at a time** on every node (each row its own DuckDB transaction), where a single node
applied the same rows as one batch: a request of 100 documents (1 000 rows, three Raft entries) took 42 s
at the median. The leadership also moved in the middle of the first run (the error names the new leader),
most likely because an apply that long keeps the leader from sending heartbeats within the election
timeout (1.5 to 3 s); that was not instrumented. The requests the old leader had already accepted were
then answered `500 CLUSTER_WRITE_ERROR` instead of the retryable `503 NOT_LEADER`, because the "has to
forward request to" answer of the consensus library was not recognised: 20 of 50 requests failed that way.
Both are fixed (a multi-row change-set is applied as one batch on every node; a write that lost the
leadership is `NotLeader`). After the fix the three nodes hold the same counts (5 000 documents, 50 000
sections, 3 506 restricted, per run, on each node), no request failed and no server log has an `ERROR`
line. The "before" row of the spread run shared the machine with a compilation; the other rows ran alone.

What the "after" rows do not say: the rate with an embedding model (the vector then travels in the Raft
entry and each node inserts it in its own graph), the rate on three machines (here the nodes compete for
four cores, a network adds latency), and anything about a cluster of 1M sections.

### What this does and does not establish

- The saved index works at the sizes tested: restart is 2.5 s (200k) and 21 s (1M) against 123 s and 1 148 s
  without it, and the rows written, expired or re-permissioned after a save are reconciled (tests in
  `engine/vector_persist_tests.rs`).
- RSS is about 2.7 MB per 1 000 sections at f32 in steady state, 4.5 MB right after ingest, and the data
  directory 6 MB per 1 000 sections. Scaling these to 3M by hand gives roughly 8 GB steady, 18 GB on disk,
  *labelled as an extrapolation from two points*, not a measurement. The one attempt at 3M (f16) was
  stopped at 13 GB of resident memory during ingest, at 95 % of the corpus: see the tiers paragraph above.
- Concurrency and the HTTP write path were measured in the second campaign above (four concurrent readers;
  one node and three nodes on one machine, without an embedding model).
- Not established: relevance at this scale (the real-model evaluation above is 1 097 sections); more
  concurrent readers than cores; behaviour across a real cluster restart at this size; the write rate of a
  cluster with an embedding model, or on separate machines; the cause of the 30 s ingest batches (about
  1 % of them); `document_prune_plan`, which loads every chunk of a project, was not exercised at scale.

## How to run the measurement tools

No figures here: these are the commands, so a run can be reproduced and its output pasted above.

- **Concurrent readers** (`kb_scale`, search phase): `--threads N` runs each reader class's queries
  from N concurrent workers against one engine and prints p50/p95/p99 and `qps`, labelled
  `threads=N`. `--threads 1` (default) is the sequential run.
- **Pause of a periodic vector-index save** (`kb_scale`, ingest phase):
  `--save-during-ingest-every <docs>` starts a save of the memory vector index in the background
  every `<docs>` ingested documents (never two at once) and prints `save_during_ingest` (saves,
  duration min/median/max) and `ingest_batch_latency` (p50/p99/max of the batch time, split into
  batches that overlapped a save and those that did not).
- **HTTP write throughput**: `ops/bench/http_ingest.py` (see `ops/bench/README.md`), several
  `--url` for a cluster, `ECPHORIA_BENCH_KEY` for the key.
- **Another corpus, a real embedding model** (`kb_eval`): `KB_ROOT`, `KB_INCLUDE`, `KB_EXCLUDE`,
  `KB_GOLD`, `KB_LEXICAL_PROFILE`, `KB_LANGUAGES` and the `ECPHORIA_EMBEDDING__*` variables; it prints
  lexical / vector / hybrid per category. See the header of `crates/ecphoria-core/examples/kb_eval.rs`.
