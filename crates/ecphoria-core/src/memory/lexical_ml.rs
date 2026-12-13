//! The lexical profiles, and everything the `multilingual` one needs.
//!
//! ## Two profiles
//!
//! * `default` — the FTS5 tokenizer is `porter unicode61 tokenchars '-_.'`: English Porter
//!   stemming inside the index, accents kept. The in-Rust second stage
//!   ([`super::cognition::lexical_rank`]) is English-minded too.
//! * `multilingual` — the tokenizer is `unicode61 remove_diacritics 2 tokenchars '-_.'`: **no**
//!   stemmer, accents folded. The index therefore stores one token per distinct written form, and
//!   language lives in the two places that can know it:
//!   - **stage one, query expansion** ([`build_match_expr_ml`]): each non-identifier query term is
//!     OR-ed with a *prefix* on its Snowball stem (`factures` → `"factures" OR "factur"*`), for
//!     every configured language. The prefix is a recall device only: it also matches words that
//!     merely start the same way, which stage two throws away.
//!   - **stage two, ranking** ([`lexical_rank_ml`]): Snowball stemming per language
//!     (`rust-stemmers`), stop words per language, the same accent folding as the tokenizer.
//!
//! ## Which language a row is read in
//!
//! The row's `doc_lang` facet when it names a language this build can stem; otherwise
//! `memory.lexical.default_language`. When that is empty (the default) a row of unknown language is
//! scored once **under each configured language** — its tokens and the query's are stemmed with
//! that language's stemmer on both sides — and it keeps its best score.
//!
//! False friends are contained by construction: two terms agree only if they have the *same stem
//! under the same language's stemmer*; a French stem is never compared with an English one; scores
//! of different language passes are not added up, only the best is kept; and a stem shorter than
//! three characters falls back to the surface form, so a short stem cannot merge unrelated words.
//!
//! ## Edge punctuation (both profiles)
//!
//! `tokenchars '-_.'` keeps `PROJ-1234`, `v1.2.3`, `config.toml` and `ECPHORIA_STORAGE__DATA_DIR`
//! whole, and also glues a sentence's full stop to its last word (`facture.` is the token
//! `facture.`). FTS5 cannot say "only inside a token", so the text handed to it is normalised
//! first ([`trim_edge_punct`]): a run of `.`, `-`, `_` survives only between two alphanumerics,
//! anywhere else it becomes spaces. The same rule gives the second stage its terms.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use rust_stemmers::{Algorithm, Stemmer};
use serde::Deserialize;

use super::cognition::Memory;
use super::stopwords;

/// Which tokenizer and ranker the lexical arm uses. Changing it rebuilds the index on boot.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LexicalProfile {
    #[default]
    Default,
    Multilingual,
}

impl LexicalProfile {
    /// The value stored beside the index to detect a profile change.
    pub fn as_str(self) -> &'static str {
        match self {
            LexicalProfile::Default => "default",
            LexicalProfile::Multilingual => "multilingual",
        }
    }

    /// The FTS5 `tokenize = '…'` clause of this profile.
    pub fn tokenizer(self) -> &'static str {
        match self {
            LexicalProfile::Default => "porter unicode61 tokenchars '-_.'",
            LexicalProfile::Multilingual => "unicode61 remove_diacritics 2 tokenchars '-_.'",
        }
    }
}

/// A language this build can stem.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Lang {
    Arabic,
    Danish,
    Dutch,
    English,
    Finnish,
    French,
    German,
    Greek,
    Hungarian,
    Italian,
    Norwegian,
    Portuguese,
    Romanian,
    Russian,
    Spanish,
    Swedish,
    Tamil,
    Turkish,
}

impl Lang {
    /// ISO 639-1 code (`fr`, `en-GB`, `fr_CA`) or English name; the region is ignored.
    pub fn from_code(code: &str) -> Option<Lang> {
        let lower = code.trim().to_lowercase();
        let primary = lower.split(['-', '_']).next().unwrap_or("");
        Some(match primary {
            "ar" | "arabic" => Lang::Arabic,
            "da" | "danish" => Lang::Danish,
            "nl" | "dutch" => Lang::Dutch,
            "en" | "english" => Lang::English,
            "fi" | "finnish" => Lang::Finnish,
            "fr" | "french" => Lang::French,
            "de" | "german" => Lang::German,
            "el" | "greek" => Lang::Greek,
            "hu" | "hungarian" => Lang::Hungarian,
            "it" | "italian" => Lang::Italian,
            "no" | "nb" | "nn" | "norwegian" => Lang::Norwegian,
            "pt" | "portuguese" => Lang::Portuguese,
            "ro" | "romanian" => Lang::Romanian,
            "ru" | "russian" => Lang::Russian,
            "es" | "spanish" => Lang::Spanish,
            "sv" | "swedish" => Lang::Swedish,
            "ta" | "tamil" => Lang::Tamil,
            "tr" | "turkish" => Lang::Turkish,
            _ => return None,
        })
    }

    fn algorithm(self) -> Algorithm {
        match self {
            Lang::Arabic => Algorithm::Arabic,
            Lang::Danish => Algorithm::Danish,
            Lang::Dutch => Algorithm::Dutch,
            Lang::English => Algorithm::English,
            Lang::Finnish => Algorithm::Finnish,
            Lang::French => Algorithm::French,
            Lang::German => Algorithm::German,
            Lang::Greek => Algorithm::Greek,
            Lang::Hungarian => Algorithm::Hungarian,
            Lang::Italian => Algorithm::Italian,
            Lang::Norwegian => Algorithm::Norwegian,
            Lang::Portuguese => Algorithm::Portuguese,
            Lang::Romanian => Algorithm::Romanian,
            Lang::Russian => Algorithm::Russian,
            Lang::Spanish => Algorithm::Spanish,
            Lang::Swedish => Algorithm::Swedish,
            Lang::Tamil => Algorithm::Tamil,
            Lang::Turkish => Algorithm::Turkish,
        }
    }

    fn stemmer(self) -> Stemmer {
        Stemmer::create(self.algorithm())
    }
}

/// What to do with a row that has no (usable) `doc_lang`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefaultLanguage {
    /// Score it under each configured language, keep the best.
    Any,
    /// Read it in this language.
    Fixed(Lang),
    /// Exact terms only, no stemming.
    Exact,
}

/// The parsed `memory.lexical` settings the multilingual code runs on.
#[derive(Debug, Clone)]
pub struct MlConfig {
    pub languages: Vec<Lang>,
    pub default_language: DefaultLanguage,
}

impl Default for MlConfig {
    fn default() -> Self {
        Self {
            languages: vec![Lang::French, Lang::English],
            default_language: DefaultLanguage::Any,
        }
    }
}

impl MlConfig {
    /// Parse the config; an unknown language code is logged and skipped, never fatal.
    pub fn from_config(c: &crate::config::LexicalConfig) -> Self {
        let mut languages = Vec::new();
        for code in &c.languages {
            match Lang::from_code(code) {
                Some(l) if !languages.contains(&l) => languages.push(l),
                Some(_) => {}
                None => tracing::warn!(
                    language = %code,
                    "memory.lexical.languages: no stemmer for this language — ignored"
                ),
            }
        }
        let default_language = match c.default_language.trim().to_lowercase().as_str() {
            "" | "any" => DefaultLanguage::Any,
            "none" | "exact" => DefaultLanguage::Exact,
            other => match Lang::from_code(other) {
                Some(l) => DefaultLanguage::Fixed(l),
                None => {
                    tracing::warn!(
                        language = %c.default_language,
                        "memory.lexical.default_language: no stemmer for this language — rows of \
                         unknown language will not be stemmed"
                    );
                    DefaultLanguage::Exact
                }
            },
        };
        Self {
            languages,
            default_language,
        }
    }

    /// The language passes a row is scored in. `None` = exact terms, no stemming.
    fn passes_for(&self, doc_lang: Option<&str>) -> Vec<Option<Lang>> {
        match doc_lang.map(str::trim).filter(|l| !l.is_empty()) {
            Some(code) => vec![Lang::from_code(code)],
            None => match self.default_language {
                DefaultLanguage::Fixed(l) => vec![Some(l)],
                DefaultLanguage::Exact => vec![None],
                DefaultLanguage::Any if self.languages.is_empty() => vec![None],
                DefaultLanguage::Any => self.languages.iter().map(|l| Some(*l)).collect(),
            },
        }
    }
}

// ── Text normalisation shared by both profiles ───────────────────────────────────────────────

fn is_inner_punct(c: char) -> bool {
    matches!(c, '.' | '-' | '_')
}

/// Keep a run of `.`/`-`/`_` only when it sits between two alphanumerics; elsewhere turn it into
/// spaces. `facture.` → `facture `, `- item` → `  item`, `(word_)` → `(word )`, while `PROJ-1234`,
/// `v1.2.3`, `config.toml`, `ECPHORIA_STORAGE__DATA_DIR` are returned untouched.
///
/// Applied to the text FTS5 indexes (both profiles) and to the second stage's terms.
pub fn trim_edge_punct(text: &str) -> Cow<'_, str> {
    if !text.contains(is_inner_punct) {
        return Cow::Borrowed(text);
    }
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    let mut changed = false;
    while i < chars.len() {
        if !is_inner_punct(chars[i]) {
            out.push(chars[i]);
            i += 1;
            continue;
        }
        let start = i;
        while i < chars.len() && is_inner_punct(chars[i]) {
            i += 1;
        }
        let before = start > 0 && chars[start - 1].is_alphanumeric();
        let after = i < chars.len() && chars[i].is_alphanumeric();
        if before && after {
            out.extend(&chars[start..i]);
        } else {
            changed = true;
            out.extend(std::iter::repeat_n(' ', i - start));
        }
    }
    if changed {
        Cow::Owned(out)
    } else {
        Cow::Borrowed(text)
    }
}

/// Fold one lower-case character the way FTS5's `remove_diacritics 2` does (verified against
/// SQLite by a test): letters that decompose into a base letter and a mark lose the mark.
fn fold_char(c: char) -> char {
    if c.is_ascii() {
        return c;
    }
    match c {
        'à' | 'á' | 'â' | 'ã' | 'ä' | 'å' | 'ā' | 'ă' | 'ą' | 'ǎ' | 'ȁ' | 'ȃ' | 'ȧ' | 'ǟ' | 'ǻ' => {
            'a'
        }
        'ç' | 'ć' | 'ĉ' | 'ċ' | 'č' => 'c',
        'ď' => 'd',
        'è' | 'é' | 'ê' | 'ë' | 'ē' | 'ĕ' | 'ė' | 'ę' | 'ě' | 'ȅ' | 'ȇ' | 'ȩ' => 'e',
        'ĝ' | 'ğ' | 'ġ' | 'ģ' | 'ǧ' | 'ǵ' => 'g',
        'ĥ' | 'ȟ' => 'h',
        'ì' | 'í' | 'î' | 'ï' | 'ĩ' | 'ī' | 'ĭ' | 'į' | 'ǐ' | 'ȉ' | 'ȋ' => 'i',
        'ĵ' | 'ǰ' => 'j',
        'ķ' | 'ǩ' => 'k',
        'ĺ' | 'ļ' | 'ľ' => 'l',
        'ñ' | 'ń' | 'ņ' | 'ň' | 'ǹ' => 'n',
        'ò' | 'ó' | 'ô' | 'õ' | 'ö' | 'ō' | 'ŏ' | 'ő' | 'ǒ' | 'ȍ' | 'ȏ' | 'ȯ' | 'ơ' | 'ǫ' | 'ǭ'
        | 'ȫ' | 'ȭ' | 'ȱ' => 'o',
        'ŕ' | 'ŗ' | 'ř' | 'ȑ' | 'ȓ' => 'r',
        'ś' | 'ŝ' | 'ş' | 'š' | 'ș' | 'ſ' => 's',
        'ţ' | 'ť' | 'ț' => 't',
        'ù' | 'ú' | 'û' | 'ü' | 'ũ' | 'ū' | 'ŭ' | 'ů' | 'ű' | 'ų' | 'ǔ' | 'ȕ' | 'ȗ' | 'ư' | 'ǖ'
        | 'ǘ' | 'ǚ' | 'ǜ' => 'u',
        'ŵ' => 'w',
        'ý' | 'ÿ' | 'ŷ' | 'ȳ' => 'y',
        'ź' | 'ż' | 'ž' => 'z',
        other => other,
    }
}

/// Lower-case-aware accent folding of a string already in lower case.
pub fn fold(s: &str) -> String {
    s.chars()
        .filter(|c| !('\u{300}'..='\u{36f}').contains(c))
        .map(fold_char)
        .collect()
}

/// One term of a text: lower case (accents intact) plus whether it is an identifier.
#[derive(Debug, Clone)]
struct Tok {
    lower: String,
    ident: bool,
}

/// An identifier is never stemmed or prefixed: anything with a digit or an inner `-`, `_`, `.`, or
/// mixed case with two capitals (`HTTPServer`, `McDonald`). An all-capitals word is *not* one, so a
/// shouted query is still stemmed.
fn is_identifier(raw: &str) -> bool {
    if raw.chars().any(|c| c.is_ascii_digit() || is_inner_punct(c)) {
        return true;
    }
    let upper = raw.chars().filter(|c| c.is_uppercase()).count();
    let lower = raw.chars().filter(|c| c.is_lowercase()).count();
    upper >= 2 && lower >= 1
}

/// A lone letter is an elision fragment (`l'accès`, `d'un`), not a term.
fn is_fragment(lower: &str) -> bool {
    let mut it = lower.chars();
    matches!((it.next(), it.next()), (Some(c), None) if c.is_alphabetic())
}

/// Split text into terms, with the same edge rule as the index.
fn tokenize_terms(text: &str) -> Vec<Tok> {
    let norm = trim_edge_punct(text);
    norm.split(|c: char| !(c.is_alphanumeric() || is_inner_punct(c)))
        .map(|t| t.trim_matches(is_inner_punct))
        .filter(|t| !t.is_empty())
        .map(|raw| Tok {
            ident: is_identifier(raw),
            lower: raw.to_lowercase(),
        })
        .filter(|t| !is_fragment(&t.lower))
        .collect()
}

/// The analysed form of a term under a language (`None` = exact): identifiers are only folded; a
/// word is folded then stemmed; a stem under three characters falls back to the surface form.
///
/// The accents go **before** the stemmer, on both sides. Snowball is accent-sensitive, so stemming
/// `accès` and `acces` separately gives two stems; folding first makes the two spellings one term,
/// at the price of a stemmer that sees slightly less (measured acceptable for French).
fn analyze(tok: &Tok, stemmer: Option<&Stemmer>) -> String {
    if tok.ident {
        return fold(&tok.lower);
    }
    match stemmer {
        Some(s) => {
            let folded = fold(&tok.lower);
            let stem = s.stem(&folded);
            if stem.chars().count() < 3 {
                folded
            } else {
                stem.into_owned()
            }
        }
        None => fold(&tok.lower),
    }
}

// ── Stage one: query expansion ───────────────────────────────────────────────────────────────

/// A stem shorter than this is not turned into a prefix (`car*` would match `card`, `carbon`…).
pub const MIN_PREFIX_CHARS: usize = 4;

fn common_prefix(a: &str, b: &str) -> String {
    a.chars()
        .zip(b.chars())
        .take_while(|(x, y)| x == y)
        .map(|(x, _)| x)
        .collect()
}

fn quote(t: &str) -> String {
    format!("\"{}\"", t.replace('"', "\"\""))
}

/// The FTS5 `MATCH` expression of a multilingual query: every usable term, OR-ed with the forms
/// that share its stem. `None` when nothing usable survives.
///
/// For a term `t` that is not an identifier, and each configured language: let `p` be the longest
/// common prefix of `fold(t)` and `fold(stem(t))`. If `p` has at least [`MIN_PREFIX_CHARS`]
/// characters the clause `"p"*` is added; for a three-character stem the exact stem and its
/// plural `stem + s` are added instead. The exact term is always there.
pub fn build_match_expr_ml(query: &str, cfg: &MlConfig) -> Option<String> {
    let stemmers: Vec<(Lang, Stemmer)> = cfg.languages.iter().map(|l| (*l, l.stemmer())).collect();
    let mut clauses: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut push = |c: String, clauses: &mut Vec<String>| {
        if seen.insert(c.clone()) {
            clauses.push(c);
        }
    };
    for tok in tokenize_terms(query) {
        if stopwords::is_stop_in_any(&cfg.languages, &tok.lower) {
            continue;
        }
        let surface = fold(&tok.lower);
        push(quote(&surface), &mut clauses);
        if tok.ident {
            continue;
        }
        for (_, st) in &stemmers {
            let stem = fold(&st.stem(&surface));
            let p = common_prefix(&surface, &stem);
            let n = p.chars().count();
            if n >= MIN_PREFIX_CHARS {
                push(format!("{}*", quote(&p)), &mut clauses);
            } else if n == 3 {
                push(quote(&p), &mut clauses);
                push(quote(&format!("{p}s")), &mut clauses);
            }
        }
    }
    if clauses.is_empty() {
        None
    } else {
        Some(clauses.join(" OR "))
    }
}

// ── Stage two: ranking ───────────────────────────────────────────────────────────────────────

const K1: f32 = 1.2;
const B: f32 = 0.75;

/// BM25 of `q_terms` over `docs` (the same formula as [`super::cognition::lexical_rank`]).
fn bm25(docs: &[Vec<String>], q_terms: &HashSet<String>) -> Vec<f32> {
    let n = docs.len() as f32;
    let avgdl = (docs.iter().map(Vec::len).sum::<usize>() as f32 / n.max(1.0)).max(1.0);
    let mut df: HashMap<&str, f32> = HashMap::new();
    for d in docs {
        let unique: HashSet<&str> = d.iter().map(String::as_str).collect();
        for t in q_terms {
            if unique.contains(t.as_str()) {
                *df.entry(t.as_str()).or_insert(0.0) += 1.0;
            }
        }
    }
    docs.iter()
        .map(|d| {
            let dl = d.len() as f32;
            let mut score = 0.0;
            for t in q_terms {
                let f = d.iter().filter(|w| w.as_str() == t.as_str()).count() as f32;
                if f == 0.0 {
                    continue;
                }
                let n_q = *df.get(t.as_str()).unwrap_or(&0.0);
                let idf = ((n - n_q + 0.5) / (n_q + 0.5) + 1.0).ln();
                let denom = f + K1 * (1.0 - B + B * dl / avgdl);
                score += idf * (f * (K1 + 1.0)) / denom.max(1e-6);
            }
            score
        })
        .collect()
}

/// BM25 ranking of `candidates` against `query` under the multilingual profile. Returns
/// `(index_into_candidates, score)`, best first, positive scores only — the contract of
/// [`super::cognition::lexical_rank`].
pub fn lexical_rank_ml(query: &str, candidates: &[Memory], cfg: &MlConfig) -> Vec<(usize, f32)> {
    if candidates.is_empty() {
        return Vec::new();
    }
    let cand_passes: Vec<Vec<Option<Lang>>> = candidates
        .iter()
        .map(|m| cfg.passes_for(m.facets.lang.as_deref()))
        .collect();
    let mut passes: Vec<Option<Lang>> = Vec::new();
    for p in cand_passes.iter().flatten() {
        if !passes.contains(p) {
            passes.push(*p);
        }
    }
    // Stop words of every language in play, for the query (its language is unknown).
    let mut stop_langs = cfg.languages.clone();
    for l in passes.iter().flatten() {
        if !stop_langs.contains(l) {
            stop_langs.push(*l);
        }
    }
    let q_toks: Vec<Tok> = tokenize_terms(query)
        .into_iter()
        .filter(|t| !stopwords::is_stop_in_any(&stop_langs, &t.lower))
        .collect();
    if q_toks.is_empty() {
        return Vec::new();
    }
    let doc_toks: Vec<Vec<Tok>> = candidates
        .iter()
        .map(|m| tokenize_terms(&m.content))
        .collect();

    let mut best = vec![0.0f32; candidates.len()];
    for pass in passes {
        let stemmer = pass.map(Lang::stemmer);
        let q_terms: HashSet<String> = q_toks
            .iter()
            .map(|t| analyze(t, stemmer.as_ref()))
            .collect();
        let members: Vec<usize> = (0..candidates.len())
            .filter(|i| cand_passes[*i].contains(&pass))
            .collect();
        let docs: Vec<Vec<String>> = members
            .iter()
            .map(|&i| {
                doc_toks[i]
                    .iter()
                    .filter(|t| match pass {
                        Some(l) => !stopwords::is_stop(l, &t.lower),
                        None => !stopwords::is_stop_in_any(&stop_langs, &t.lower),
                    })
                    .map(|t| analyze(t, stemmer.as_ref()))
                    .collect()
            })
            .collect();
        for (j, score) in bm25(&docs, &q_terms).into_iter().enumerate() {
            let i = members[j];
            if score > best[i] {
                best[i] = score;
            }
        }
    }
    let mut scored: Vec<(usize, f32)> = best
        .into_iter()
        .enumerate()
        .filter(|(_, s)| *s > 0.0)
        .collect();
    scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    scored
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edge_punctuation_is_separated_and_inner_punctuation_kept() {
        for (input, want) in [
            ("la facture.", "la facture "),
            ("(word_)", "(word )"),
            ("-x-", " x "),
            ("...", "   "),
            ("PROJ-1234.", "PROJ-1234 "),
            ("v1.2.3", "v1.2.3"),
            ("config.toml,", "config.toml,"),
            ("ECPHORIA_STORAGE__DATA_DIR!", "ECPHORIA_STORAGE__DATA_DIR!"),
            ("- item", "  item"),
            ("a--b", "a--b"),
            ("fin.\nSuite", "fin \nSuite"),
        ] {
            assert_eq!(trim_edge_punct(input), want, "input {input:?}");
        }
    }

    #[test]
    fn fold_matches_what_sqlite_unicode61_stores() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE VIRTUAL TABLE t USING fts5(x, tokenize = \"unicode61 remove_diacritics 2\");
             CREATE VIRTUAL TABLE v USING fts5vocab(t, 'row');",
        )
        .unwrap();
        let mut checked = 0;
        let mut bad: Vec<String> = Vec::new();
        for cp in 0xC0u32..=0x24F {
            let Some(c) = char::from_u32(cp) else {
                continue;
            };
            let lower: String = c.to_lowercase().collect();
            let word = format!("a{lower}b");
            conn.execute("DELETE FROM t", []).unwrap();
            conn.execute("INSERT INTO t(x) VALUES(?1)", [&word])
                .unwrap();
            let terms: Vec<String> = conn
                .prepare("SELECT term FROM v")
                .unwrap()
                .query_map([], |r| r.get(0))
                .unwrap()
                .map(Result::unwrap)
                .collect();
            if terms.len() == 1 {
                if terms[0] != fold(&word) {
                    bad.push(format!(
                        "U+{cp:04X} {c}: sqlite {:?} ours {:?}",
                        terms[0],
                        fold(&word)
                    ));
                }
                checked += 1;
            }
        }
        assert!(bad.is_empty(), "{bad:#?}");
        assert!(checked > 200, "only {checked} characters compared");
    }

    #[test]
    fn identifiers_are_recognised_and_shouting_is_not_one() {
        for id in [
            "PROJ-1234",
            "v2.3.1",
            "ECPHORIA_STORAGE__DATA_DIR",
            "mp3",
            "HTTPServer",
        ] {
            assert!(is_identifier(id), "{id}");
        }
        for w in ["FACTURES", "Factures", "factures", "réseau"] {
            assert!(!is_identifier(w), "{w}");
        }
    }

    #[test]
    fn elision_fragments_are_not_terms() {
        let t: Vec<String> = tokenize_terms("l'accès d'un qu'il")
            .into_iter()
            .map(|t| t.lower)
            .collect();
        assert_eq!(t, vec!["accès", "un", "qu", "il"]);
    }

    #[test]
    fn match_expression_expands_stems_and_keeps_identifiers_exact() {
        let cfg = MlConfig::default();
        let e = build_match_expr_ml("factures PROJ-1234 réseaux", &cfg).unwrap();
        assert!(e.contains("\"factures\" OR \"factur\"*"), "{e}");
        assert!(e.contains("\"proj-1234\""), "{e}");
        assert!(
            !e.contains("\"proj\"*") && !e.contains("\"proj-1234\"*"),
            "{e}"
        );
        assert!(e.contains("\"reseau\"*"), "{e}");
        // Stop words and fragments vanish; nothing usable → no expression.
        assert_eq!(build_match_expr_ml("l' d' de la", &cfg), None);
        // A trailing full stop on the query is not part of the term.
        assert!(build_match_expr_ml("facture.", &cfg)
            .unwrap()
            .starts_with("\"facture\""));
    }

    #[test]
    fn language_resolution() {
        assert_eq!(Lang::from_code("fr-CA"), Some(Lang::French));
        assert_eq!(Lang::from_code("EN"), Some(Lang::English));
        assert_eq!(Lang::from_code("ja"), None);
        let cfg = MlConfig::default();
        assert_eq!(cfg.passes_for(Some("fr")), vec![Some(Lang::French)]);
        assert_eq!(cfg.passes_for(Some("ja")), vec![None]);
        assert_eq!(
            cfg.passes_for(None),
            vec![Some(Lang::French), Some(Lang::English)]
        );
    }
}
