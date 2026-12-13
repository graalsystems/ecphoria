//! Stop-word lists for the multilingual lexical profile.
//!
//! Small and explicit on purpose: function words that carry no retrieval signal and would
//! otherwise dominate document length. A list per language the profile knows; any other language
//! has none (a stop word we do not list costs a little IDF weight, never a missed document).
//!
//! Words are compared in lower case, **before** accent folding, so the lists keep their accents
//! (`à`, `été`, `où`). Elision fragments (`l'accès` → `l` + `accès`, `d'un` → `d` + `un`,
//! `qu'il` → `qu` + `il`) are listed as well: the tokenizer splits on the apostrophe, so the
//! fragment is what reaches the list.

use super::lexical_ml::Lang;

/// French function words, pronouns, auxiliaries and elision fragments.
const FR: &[&str] = &[
    "à", "a", "ai", "aux", "au", "aussi", "avec", "avait", "avoir", "c", "ça", "ce", "ces", "cet",
    "cette", "ceci", "cela", "comme", "d", "dans", "de", "des", "du", "donc", "dont", "elle",
    "elles", "en", "es", "est", "et", "été", "étaient", "était", "être", "eu", "il", "ils", "j",
    "je", "jusqu", "l", "la", "le", "les", "leur", "leurs", "lorsqu", "lui", "m", "ma", "mais",
    "me", "mes", "moi", "mon", "n", "ne", "ni", "nos", "notre", "nous", "on", "ont", "ou", "où",
    "par", "pas", "plus", "pour", "puisqu", "qu", "que", "quel", "quelle", "qui", "s", "sa",
    "sans", "se", "ses", "si", "son", "sont", "sous", "sur", "t", "ta", "te", "tes", "toi", "ton",
    "tu", "un", "une", "vers", "vos", "votre", "vous", "y",
];

/// Whether `word` (lower case, accents intact) is a stop word of `lang`.
pub fn is_stop(lang: Lang, word: &str) -> bool {
    match lang {
        Lang::French => FR.contains(&word),
        Lang::English => crate::memory::cognition::is_stop_word(word),
        _ => false,
    }
}

/// Stop word of any of `langs` — what a query term is checked against, because the query's
/// language is not known.
pub fn is_stop_in_any(langs: &[Lang], word: &str) -> bool {
    langs.iter().any(|l| is_stop(*l, word))
}
