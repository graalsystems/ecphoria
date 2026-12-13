//! Architecture guard: every read of memories in the gateway names its [`AclView`].
//!
//! The engine keeps its legacy read methods (`memory_search`, `memory_get`, `query_sql`, ...) for
//! internal callers and embedders; they read as [`AclView::Bypass`]. A gateway handler that called
//! one of them would be an ACL bypass that compiles, so this test fails the build when any
//! non-test gateway source does. A view is built in exactly one place
//! ([`resolve_view`](super::principals::resolve_view) and its siblings in `auth/principals.rs`);
//! the few deliberate uses of `AclView::Bypass` elsewhere are listed below with their reason.

#![cfg(test)]

use std::path::{Path, PathBuf};

/// Engine methods that read memories as an internal caller. The `*_with_view` variant of each takes
/// the caller's view explicitly.
const BYPASSING_READS: &[&str] = &[
    "memory_search",
    "memory_search_filtered",
    "memory_search_in_project",
    "memory_search_shared",
    "memory_get",
    "memory_get_scoped",
    "memory_all",
    "memory_list",
    "memory_history",
    "memory_as_of",
    "memory_pending",
    "memory_provenance",
    "memory_contradictions",
    "memory_neighbors",
    "memory_neighbors_as_of",
    "memory_edges",
    "memory_subgraph",
    "memory_scopes",
    "query_sql",
    "query_sql_for_tenant",
    "attachment_get",
    "attachment_list",
    "attachment_search_image",
    "graph_centrality",
    "graph_path",
    "graph_communities",
];

/// Where `AclView::Bypass` may appear in non-test code, and how many times. Each is an internal or
/// administrative look-up whose result is not returned to the caller, or the one rule itself.
const BYPASS_ALLOWED: &[(&str, usize, &str)] = &[
    (
        "auth/principals.rs",
        3,
        "resolve_view (admin / dev mode, no principals), the tenant look-up of a by-id request, sql_view",
    ),
    (
        "rest/handlers/mod.rs",
        1,
        "tenant provisioning: one boolean (does the tenant already hold a memory)",
    ),
    (
        "rest/handlers/documents.rs",
        1,
        "GET /documents/stats for writer, service, admin (and no auth): counts only, the whole tenant by design; a reader gets the unrestricted-only view",
    ),
    (
        "mcp/transport.rs",
        1,
        "delete_memory (cluster): is the id this tenant's; the row is never returned",
    ),
    (
        "pg_wire/handler.rs",
        1,
        "an admin (or dev-mode) connection, decided at authentication",
    ),
];

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).expect("read src dir") {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

/// The file without its `#[cfg(test)] mod ...` blocks and its comment lines.
fn production_lines(text: &str) -> Vec<(usize, String)> {
    let lines: Vec<&str> = text.lines().collect();
    let mut keep = Vec::new();
    let mut i = 0;
    while i < lines.len() {
        let is_test_mod = lines[i].trim() == "#[cfg(test)]"
            && lines.get(i + 1).is_some_and(|l| {
                l.trim_start().starts_with("mod ") || l.trim_start().starts_with("pub mod ")
            });
        if is_test_mod {
            // Test modules in this crate run to the end of the file or to the next top-level item
            // at column 0 that is not part of them; they are always last, so skip the rest.
            break;
        }
        let t = lines[i].trim_start();
        if !t.starts_with("//") {
            keep.push((i + 1, lines[i].to_string()));
        }
        i += 1;
    }
    keep
}

fn sources() -> Vec<(String, Vec<(usize, String)>)> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    rust_files(&root, &mut files);
    files.sort();
    files
        .into_iter()
        // Files that are test-only as a whole (`#![cfg(test)]`): not production code.
        .filter(|p| {
            p.file_name()
                .is_some_and(|n| n != "acl_guard.rs" && n != "acl_leak_tests.rs")
        })
        .map(|p| {
            let rel = p
                .strip_prefix(&root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            let text = std::fs::read_to_string(&p).expect("read source");
            (rel, production_lines(&text))
        })
        .collect()
}

#[test]
fn no_gateway_code_calls_a_view_less_memory_read() {
    let mut offenders = Vec::new();
    for (file, lines) in sources() {
        for (n, line) in &lines {
            for name in BYPASSING_READS {
                if line.contains(&format!(".{name}(")) {
                    offenders.push(format!(
                        "{file}:{n}: .{name}( — use .{name}_with_view(.., &view)"
                    ));
                }
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "gateway code reads memories without naming an AclView:\n{}",
        offenders.join("\n")
    );
}

#[test]
fn views_are_built_only_by_the_one_rule() {
    let mut offenders = Vec::new();
    for (file, lines) in sources() {
        for (n, line) in &lines {
            // Constructing a view by hand, or asking the engine for one, is the rule's job.
            let by_hand = line.contains("AclView::Allowed(") || line.contains(".acl_view(");
            if by_hand && file != "auth/principals.rs" {
                offenders.push(format!("{file}:{n}: {}", line.trim()));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "an AclView is built outside auth/principals.rs (resolve_view):\n{}",
        offenders.join("\n")
    );
}

#[test]
fn bypass_is_used_only_where_listed() {
    let mut found: std::collections::BTreeMap<String, usize> = Default::default();
    for (file, lines) in sources() {
        let n = lines
            .iter()
            .filter(|(_, l)| l.contains("AclView::Bypass"))
            .count();
        if n > 0 {
            found.insert(file, n);
        }
    }
    for (file, n) in &found {
        let allowed = BYPASS_ALLOWED
            .iter()
            .find(|(f, _, _)| f == file)
            .map(|(_, max, _)| *max);
        assert!(
            allowed.is_some_and(|max| *n <= max),
            "{file} uses AclView::Bypass {n} time(s); allowed: {allowed:?}. A new use needs a \
             reason in BYPASS_ALLOWED and a review"
        );
    }
}
