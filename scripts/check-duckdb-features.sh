#!/bin/sh
# Guard for the DuckDB build switch: which DuckDB does each build link?
#
# The `bundled-duckdb` Cargo feature (on by default, declared in ecphoria-core and forwarded by every
# member) compiles DuckDB and its JSON extension into the binary. Without it the workspace links the
# prebuilt library that `libduckdb-sys` downloads. Cargo features are additive, so one member that
# forgets to forward the feature, or one dependency line that asks for `bundled`, silently changes
# what a build links. This script resolves the features (`cargo tree`, no compile) and fails on any
# mismatch.
#
#   scripts/check-duckdb-features.sh                              run every check
#   scripts/check-duckdb-features.sh --assert-bundled -- <cargo args>
#                                                                 one resolution must be bundled
#                                                                 (the Dockerfile uses this)
#
# "Bundled" = `libduckdb-sys` has `bundled` and `json`. "Prebuilt" = neither, with `download-lib` on.
# It needs the crate index once (cargo tree reads the manifests of every dependency).

set -eu

cd "$(dirname "$0")/.."

# `--locked` keeps the checks from rewriting Cargo.lock.
LOCKED=--locked

MEMBERS="ecphoria-core ecphoria-gateway ecphoria-cluster ecphoria-cli ecphoria-server ecphoria-integration-tests"

fail() {
    printf 'FAIL  %s\n' "$*" >&2
    exit 1
}

# Print the resolved features of libduckdb-sys for the given `cargo tree` arguments.
sys_features() {
    cargo tree $LOCKED -e features -i libduckdb-sys "$@" 2>&1 ||
        fail "cargo tree failed for: $*"
}

has_feature() { # has_feature <cargo tree output> <feature>
    printf '%s\n' "$1" | grep -q "libduckdb-sys feature \"$2\""
}

assert_bundled() { # assert_bundled <label> <cargo tree args...>
    label=$1
    shift
    out=$(sys_features "$@")
    has_feature "$out" bundled || fail "$label: not bundled (libduckdb-sys lacks 'bundled')"
    has_feature "$out" json || fail "$label: JSON is not linked statically (libduckdb-sys lacks 'json')"
    printf 'ok    bundled   %s\n' "$label"
}

assert_prebuilt() { # assert_prebuilt <label> <cargo tree args...>
    label=$1
    shift
    out=$(sys_features "$@")
    if has_feature "$out" bundled; then fail "$label: 'bundled' is on, it must be prebuilt"; fi
    if has_feature "$out" json; then fail "$label: 'json' is on (it turns 'bundled' on), it must be prebuilt"; fi
    has_feature "$out" download-lib || fail "$label: 'download-lib' is off, nothing would link the prebuilt library"
    printf 'ok    prebuilt  %s\n' "$label"
}

# The agent runtime is absent from a memory-only resolution and present in a full one.
assert_agentic() { # assert_agentic <yes|no> <label> <cargo tree args...>
    want=$1
    label=$2
    shift 2
    out=$(cargo tree $LOCKED -e features -i ecphoria-core "$@" 2>&1) ||
        fail "cargo tree failed for: $*"
    if printf '%s\n' "$out" | grep -q 'ecphoria-core feature "agentic"'; then got=yes; else got=no; fi
    [ "$got" = "$want" ] || fail "$label: agentic is '$got', expected '$want'"
    printf 'ok    agentic=%s %s\n' "$want" "$label"
}

if [ "${1:-}" = "--assert-bundled" ]; then
    shift
    [ "${1:-}" = "--" ] && shift
    assert_bundled "cargo tree $*" "$@"
    exit 0
fi

if [ "${1:-}" = "-h" ] || [ "${1:-}" = "--help" ]; then
    sed -n '2,19p' "$0" | sed 's/^# \{0,1\}//'
    exit 0
fi

# The switch is declared once. `json` in the duckdb crate turns `bundled` on, so no other manifest
# may list either of them.
declaring=$(grep -lE '^[^#]*duckdb/(bundled|json)' crates/*/Cargo.toml ecphoria-server/Cargo.toml \
    tests/integration/Cargo.toml || true)
[ "$declaring" = "crates/ecphoria-core/Cargo.toml" ] ||
    fail "only ecphoria-core may declare duckdb/bundled and duckdb/json, found: ${declaring:-none}"
if grep -E '^duckdb *=' Cargo.toml | grep -q 'bundled\|json'; then
    fail "[workspace.dependencies] duckdb must not list 'bundled' or 'json'"
fi
printf 'ok    declared  only in ecphoria-core\n'

# 1. Default features are bundled, for the workspace and for every member.
assert_bundled "default: --workspace" --workspace
for m in $MEMBERS; do
    assert_bundled "default: -p $m" -p "$m"
done
# bindings/python is a separate workspace whose lockfile can lag behind core's dependencies, so it is
# resolved without --locked and its lockfile is put back afterwards.
cp bindings/python/Cargo.lock bindings/python/Cargo.lock.guard
trap 'mv -f bindings/python/Cargo.lock.guard bindings/python/Cargo.lock' EXIT
(cd bindings/python && LOCKED= && assert_bundled "default: bindings/python")

# 2. Without the feature (the full edition), nothing brings `bundled` back.
assert_prebuilt "no bundled-duckdb: --workspace (full edition)" \
    --workspace --no-default-features --features agentic,llm-proxy
for m in $MEMBERS; do
    assert_prebuilt "no bundled-duckdb: -p $m --no-default-features" -p "$m" --no-default-features
done

# 3 and 4. The one feature, forwarded down to core, from any member. `--no-default-features` keeps
# meaning "memory-only", and adding the feature makes that shape bundled again.
assert_agentic no "memory-only: --workspace --no-default-features" --workspace --no-default-features
assert_agentic yes "full: --workspace" --workspace
assert_bundled "memory-only + feature: --workspace" \
    --workspace --no-default-features --features bundled-duckdb
for m in $MEMBERS; do
    assert_bundled "feature forwarded: -p $m" -p "$m" --no-default-features --features bundled-duckdb
done

# 9. The three FEATURES shapes of the Dockerfile, with the flag it always adds.
for shape in "" "--no-default-features" "--no-default-features --features llm-proxy"; do
    # shellcheck disable=SC2086
    {
        assert_bundled "image FEATURES='$shape': --workspace" --workspace $shape --features bundled-duckdb
        assert_bundled "image FEATURES='$shape': -p ecphoria-server" -p ecphoria-server $shape --features bundled-duckdb
    }
done

printf 'All DuckDB feature checks passed.\n'
