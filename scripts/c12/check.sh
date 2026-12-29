#!/usr/bin/env bash
# Historical 1.1.1 vs 1.2.0 comparison. The consumer fixtures use the old API.
# Run only at 69cf878f3884134e858db51522a7ac9ae154af36 with the v1.1.1 object.
# See docs/testing.md for current measurements.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../.." && pwd)"
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
baseline=5e66d31779fa507d8d444ee2ff0e0c4b27da5ad6
mkdir "$work/source"
git -C "$root" archive "$baseline" | tar -x -C "$work/source"
target="${CARGO_TARGET_DIR:-$work/target}"
if [[ $target != /* ]]; then target="$PWD/$target"; fi

# Both programs start with the same dependency versions and consumer sources.
# Cargo discards the library's dev dependencies when resolving the fresh app.
for build in before after; do
    export CARGO_TARGET_DIR="$target/$build"
    source="$work/source"
    if [[ $build == after ]]; then
        source="${TSINK_CANDIDATE:-$root}"
    fi
    mkdir -p "$work/$build/src/bin"
    cd "$work/$build"
    cp "$work/source/Cargo.lock" .
    cp "$here/consumer.rs" src/main.rs
    cp "$work/source/examples/basic.rs" "$here/reads.rs" "$here/rollback.rs" src/bin/
    cat > Cargo.toml <<TOML
[package]
name = "tsink_consumer"
version = "0.1.0"
edition = "2021"

[dependencies]
tsink = { path = '$source' }

[features]
candidate = []

[profile.release]
lto = true
codegen-units = 1
TOML
    cargo run --quiet --bin basic > "$work/$build.basic"
    cargo run --quiet --locked --bin tsink_consumer -- "$work/$build.db" > "$work/$build.results"
done
# Only the tsink path dependency may advance from 1.1.1 to 1.2.0.
# Compare a copy so Cargo still checks the real lock on every later run.
sed '/^name = "tsink"$/ {
    n
    s/^version = "1\.2\.0"$/version = "1.1.1"/
}' "$work/after/Cargo.lock" > "$work/after.compare.lock"
diff -u "$work/before/Cargo.lock" "$work/after.compare.lock"
diff -u "$work/before.basic" "$work/after.basic"
diff -u "$work/before.results" "$work/after.results"
cat "$work/after.results"
cp -R "$work/before.db" "$work/copy"
cp "$here/verify_copy.rs" src/bin/
cargo run --quiet --locked --bin verify_copy -- "$work/copy"
echo "Unchanged consumers and two opens of the v1.1.1 copy passed."
cargo run --quiet --locked --features candidate --bin rollback -- "$work/rollback"
cp -R "$work/rollback" "$work/old-reader"
cd "$work/before"
export CARGO_TARGET_DIR="$target/before"
cargo run --quiet --locked --bin rollback -- "$work/old-reader"
echo "v1.1.1 read the candidate checkpoint and replayed the new binding."

run=()
if [[ -n "${TSINK_CPU:-}" ]]; then run=(taskset -c "$TSINK_CPU"); fi
churn_runs="${TSINK_CHURN_RUNS:-0}"
if (( churn_runs > 0 )); then
    # The old engine can complete only the unlimited control. Add the
    # candidate's test module to the disposable tag archive, never the tree.
    candidate="${TSINK_CANDIDATE:-$root}"
    tests="$work/source/src/engine/tests"
    mkdir -p "$tests/performance"
    printf '\nmod churn;\n' >> "$tests/performance.rs"
    cp "$candidate/src/engine/storage_engine/tests/performance/churn.rs" "$tests/performance/"
    cat >> "$tests/performance/churn.rs" <<'RUST'

#[test]
#[ignore]
fn previous_unlimited_control() -> Result<()> {
    for disk in [false, true] {
        for (stable, hot) in [(1, 1), (2048, 1), (16, 64)] {
            exercise(disk, false, stable, hot)?;
        }
    }
    Ok(())
}
RUST
    for build in before after; do
        source="$candidate"
        if [[ $build == before ]]; then source="$work/source"; fi
        CARGO_TARGET_DIR="$target/$build" cargo test --quiet --locked --release \
            --manifest-path "$source/Cargo.toml" --lib --no-run
    done
    for (( i=1; i<=churn_runs; i++ )); do
        order=(before after)
        if (( i % 2 == 0 )); then order=(after before); fi
        for build in "${order[@]}"; do
            source="$candidate"
            filter=measure_retention_churn
            if [[ $build == before ]]; then
                source="$work/source"
                filter=previous_unlimited_control
            fi
            echo "$build churn run $i"
            CARGO_TARGET_DIR="$target/$build" "${run[@]}" cargo test --quiet --locked \
                --manifest-path "$source/Cargo.toml" --release --lib "$filter" \
                -- --ignored --nocapture --test-threads=1
        done
    done
fi

runs="${TSINK_READ_RUNS:-0}"
if (( runs == 0 )); then exit 0; fi
cargo build --quiet --locked --release --bin reads
cp "$CARGO_TARGET_DIR/release/reads" "$work/before.reads"
cd "$work/after"
export CARGO_TARGET_DIR="$target/after"
cargo build --quiet --locked --release --bin reads --features candidate
cp "$CARGO_TARGET_DIR/release/reads" "$work/after.reads"
for (( i=1; i<=runs; i++ )); do
    order=(before after)
    if (( i % 2 == 0 )); then order=(after before); fi
    for build in "${order[@]}"; do
        echo "$build run $i"
        "${run[@]}" "$work/$build.reads"
    done
done
