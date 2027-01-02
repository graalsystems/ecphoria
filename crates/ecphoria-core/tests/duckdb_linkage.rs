//! Which DuckDB this build links, and that it behaves the same either way.
//!
//! The suite runs in both builds: with `bundled-duckdb` (default) DuckDB is compiled into the
//! binary; without it the prebuilt `libduckdb` is linked. Only the linkage assertion differs.

use duckdb::{Config, Connection};

/// The DuckDB release `libduckdb-sys` pins (its `.duckdb-release` file). The bundled sources and the
/// prebuilt library are the same version. Update this with the `duckdb` dependency in `Cargo.toml`.
const EXPECTED_DUCKDB_VERSION: &str = "v2.0.0";

/// An in-memory connection that may neither install nor load an extension by itself, so anything
/// that works here is built into the library.
fn connection() -> Connection {
    let config = Config::default()
        .with("autoinstall_known_extensions", "false")
        .unwrap()
        .with("autoload_known_extensions", "false")
        .unwrap();
    Connection::open_in_memory_with_flags(config).unwrap()
}

#[test]
fn library_version_is_the_pinned_one() {
    let version: String = connection()
        .query_row("SELECT library_version FROM pragma_version()", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(version, EXPECTED_DUCKDB_VERSION);
}

#[test]
fn json_functions_work_without_install_or_load() {
    let conn = connection();

    let value: String = conn
        .query_row(
            r#"SELECT json_extract_string('{"a":{"b":"x"}}', '$.a.b')"#,
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(value, "x");

    let missing: Option<String> = conn
        .query_row(
            r#"SELECT json_extract_string('{"a":{"b":"x"}}', '$.a.c')"#,
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(missing, None);

    let valid: bool = conn
        .query_row(r#"SELECT json_valid('{"a":1}')"#, [], |r| r.get(0))
        .unwrap();
    let invalid: bool = conn
        .query_row("SELECT json_valid('{not json')", [], |r| r.get(0))
        .unwrap();
    assert!(valid);
    assert!(!invalid);
}

#[test]
fn json_column_round_trips() {
    let conn = connection();
    conn.execute_batch("CREATE TABLE t (id INTEGER, doc JSON)")
        .unwrap();
    conn.execute(
        "INSERT INTO t VALUES (1, ?)",
        [r#"{"k":[1,2,{"n":null}],"s":"é"}"#],
    )
    .unwrap();
    let (doc, k0): (String, String) = conn
        .query_row(
            "SELECT doc::VARCHAR, json_extract_string(doc, '$.k[0]') FROM t WHERE id = 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&doc).unwrap();
    assert_eq!(parsed["k"][2]["n"], serde_json::Value::Null);
    assert_eq!(parsed["s"], "é");
    assert_eq!(k0, "1");
}

#[test]
fn json_extension_is_reported_loaded() {
    let conn = connection();
    // Touch a JSON function first: what is built in must be loaded before any query needs it.
    let _: bool = conn
        .query_row("SELECT json_valid('{}')", [], |r| r.get(0))
        .unwrap();
    let loaded: bool = conn
        .query_row(
            "SELECT loaded FROM duckdb_extensions() WHERE extension_name = 'json'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(loaded, "the json extension must be built into this DuckDB");
}

/// The build under test is the one asked for: `libduckdb` is mapped into the process exactly when
/// `bundled-duckdb` is off.
#[cfg(target_os = "linux")]
#[test]
fn libduckdb_is_mapped_only_in_the_prebuilt_build() {
    // Use DuckDB first, so the library is certainly loaded when it is linked dynamically.
    let _ = connection();

    let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
    let mapped = maps
        .lines()
        .filter_map(|line| line.split_whitespace().nth(5))
        .filter_map(|path| path.rsplit('/').next())
        .any(|name| name.starts_with("libduckdb"));

    assert_eq!(
        mapped,
        !cfg!(feature = "bundled-duckdb"),
        "libduckdb mapped = {mapped}, but bundled-duckdb = {}",
        cfg!(feature = "bundled-duckdb")
    );
}
