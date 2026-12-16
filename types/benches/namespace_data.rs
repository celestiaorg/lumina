//! Wall-time benchmark for decoding `NamespaceData` from JSON, as a node
//! returns it for `share.GetNamespaceData`.
//!
//! Uses the namespace data of two Mocha-5 blocks: the single share at height
//! 1194000, and the first 4 of 42 rows (512 shares) at height 1193993. The
//! second is cut down to keep the fixture small; throughput is reported in
//! JSON bytes per second so the result can be scaled to bigger responses.
//!
//! ```sh
//! cargo bench -p celestia-types --bench namespace_data -- --save-baseline before
//! # ...apply the change...
//! cargo bench -p celestia-types --bench namespace_data -- --baseline before
//! ```

#[cfg(not(target_arch = "wasm32"))]
fn main() {
    use std::hint::black_box;

    use celestia_types::namespace_data::NamespaceData;

    let mut criterion = criterion::Criterion::default().configure_from_args();
    let mut group = criterion.benchmark_group("namespace_data_decode_json");

    for (name, json) in [
        (
            "1193993_rows_0_3",
            include_str!("namespace_data/mocha5_1193993_rows_0_3.json"),
        ),
        (
            "1194000",
            include_str!("namespace_data/mocha5_1194000.json"),
        ),
    ] {
        group.throughput(criterion::Throughput::Bytes(json.len() as u64));
        group.bench_function(name, |b| {
            b.iter(|| serde_json::from_str::<NamespaceData>(black_box(json)).unwrap())
        });
    }

    group.finish();
    criterion.final_summary();
}

// Keep `cargo clippy --all-targets --target wasm32-unknown-unknown` working.
#[cfg(target_arch = "wasm32")]
fn main() {}
