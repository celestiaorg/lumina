//! Wall-time benchmarks for receiving an `ExtendedHeader`.
//!
//! `extended_header_validate` times `ExtendedHeader::validate` alone.
//! `extended_header_decode_json` times decoding a header from JSON, as a node
//! returns it over RPC. Decoding validates the header, so the cost of parsing
//! is the difference between the two groups.
//!
//! Both use four saved headers, named `<network>_<height>`. They differ in how
//! many commit signatures are verified before quorum is reached and in the
//! width of the data availability header:
//!
//! | Header            | Validators | Signatures | Row roots |
//! |-------------------|------------|------------|-----------|
//! | `mainnet_9670781` | 100        | 57         | 32        |
//! | `mocha5_1193993`  | 82         | 47         | 256       |
//! | `mocha5_1194000`  | 82         | 40         | 8         |
//! | `mocha4_9815642`  | 63         | 12         | 256       |
//!
//! ```sh
//! cargo bench -p celestia-types --bench extended_header -- --save-baseline before
//! # ...apply the change...
//! cargo bench -p celestia-types --bench extended_header -- --baseline before
//! ```
//!
//! Put a group name before the flags to run that group only.

#[cfg(not(target_arch = "wasm32"))]
fn main() {
    use std::hint::black_box;

    use celestia_types::ExtendedHeader;

    const HEADERS: [(&str, &str); 4] = [
        (
            "mainnet_9670781",
            include_str!("extended_header/mainnet_9670781.json"),
        ),
        (
            "mocha5_1193993",
            include_str!("extended_header/mocha5_1193993.json"),
        ),
        (
            "mocha5_1194000",
            include_str!("extended_header/mocha5_1194000.json"),
        ),
        (
            "mocha4_9815642",
            include_str!("extended_header/mocha4_9815642.json"),
        ),
    ];

    let mut criterion = criterion::Criterion::default().configure_from_args();

    let mut group = criterion.benchmark_group("extended_header_validate");
    for (name, json) in HEADERS {
        let header: ExtendedHeader = serde_json::from_str(json).unwrap();
        header.validate().unwrap();

        group.bench_function(name, |b| b.iter(|| black_box(&header).validate().unwrap()));
    }
    group.finish();

    let mut group = criterion.benchmark_group("extended_header_decode_json");
    for (name, json) in HEADERS {
        group.bench_function(name, |b| {
            b.iter(|| serde_json::from_str::<ExtendedHeader>(black_box(json)).unwrap())
        });
    }
    group.finish();

    criterion.final_summary();
}

// Keep `cargo clippy --all-targets --target wasm32-unknown-unknown` working.
#[cfg(target_arch = "wasm32")]
fn main() {}
