//! The module source printed in `docs/modules.md` is the example module the tests run.

#[test]
fn the_documented_module_is_the_tested_one() {
    let page = include_str!("../../docs/modules.md");
    let source = include_str!("support/example_module.rs");
    assert!(
        page.contains(&format!("```rust\n{source}```")),
        "docs/modules.md must contain tests/support/example_module.rs verbatim in a ```rust block"
    );
}
