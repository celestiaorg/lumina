#![no_main]

use arbitrary::Arbitrary;
use celestia_types::consts::appconsts::SHARE_SIZE;
use celestia_types::nmt::{NS_SIZE, Namespace};
use celestia_types::{Blob, Share, ShareSequences};
use libfuzzer_sys::fuzz_target;

#[derive(Arbitrary, Debug)]
enum SequenceLen {
    /// Up to a few shares, so that sequences fit in the input.
    Small(u16),
    Any(u32),
}

#[derive(Arbitrary, Debug)]
struct ShareSpec {
    namespace: u8,
    /// The sequence start flag and share versions 0 to 3, the last one unsupported.
    info_byte: u8,
    /// Payload of a continuation share.
    sequence_len: SequenceLen,
    fill: u8,
}

impl ShareSpec {
    fn share(&self) -> Share {
        let namespace = match self.namespace % 5 {
            0 | 1 => Namespace::const_v0([1; 10]),
            2 => Namespace::const_v0([2; 10]),
            3 => Namespace::TAIL_PADDING,
            _ => return Share::parity(&[self.fill; SHARE_SIZE]).unwrap(),
        };
        let sequence_len = match self.sequence_len {
            SequenceLen::Small(len) => u32::from(len % 2048),
            SequenceLen::Any(len) => len,
        };

        let mut share = [self.fill; SHARE_SIZE];
        share[..NS_SIZE].copy_from_slice(namespace.as_bytes());
        share[NS_SIZE] = self.info_byte & 0b111;
        share[NS_SIZE + 1..NS_SIZE + 5].copy_from_slice(&sequence_len.to_be_bytes());
        Share::from_raw(&share).unwrap()
    }
}

// Shares with any namespace, info byte and sequence length, split into sequences.
fuzz_target!(|specs: Vec<ShareSpec>| {
    let shares: Vec<_> = specs.iter().take(64).map(ShareSpec::share).collect();
    let sequences: Vec<_> = ShareSequences::new(&shares).collect();

    let mut end = 0;
    for sequence in sequences.iter().flatten() {
        assert!(sequence.range.start >= end, "sequences must not overlap");
        end = sequence.range.end;
        assert_eq!(
            sequence.shares,
            shares[sequence.range.clone()].iter().collect::<Vec<_>>()
        );
        assert!(sequence.shares[0].sequence_length().is_some());
        assert!(!sequence.shares[0].namespace().is_reserved());
    }

    // without malformed sequences, no share is left out and blobs are the same
    // as from `Blob::reconstruct_all`
    if let Ok(sequences) = sequences.into_iter().collect::<Result<Vec<_>, _>>() {
        let in_sequences: usize = sequences.iter().map(|seq| seq.shares.len()).sum();
        let not_reserved = shares
            .iter()
            .filter(|share| !share.namespace().is_reserved())
            .count();
        assert_eq!(in_sequences, not_reserved);

        let blobs: Result<Vec<_>, _> = sequences
            .into_iter()
            .filter(|seq| !seq.is_padding())
            .map(|seq| Blob::reconstruct(seq.shares))
            .collect();
        assert_eq!(blobs.ok(), Blob::reconstruct_all(&shares).ok());
    }
});
