use std::iter::{Enumerate, Peekable};
use std::ops::Range;

use crate::blob::shares_needed_for_blob;
use crate::consts::appconsts;
use crate::{Error, Result, Share};

/// A sequence of shares, i.e. all the shares of a single blob or a padding share.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareSequence<'a> {
    /// Indexes of the shares of the sequence among all the iterated shares.
    ///
    /// The shares of a sequence are contiguous, so `range.len() == shares.len()`.
    pub range: Range<usize>,
    /// Shares of the sequence. The first one is the start of the sequence.
    pub shares: Vec<&'a Share>,
}

impl ShareSequence<'_> {
    /// Returns true if the sequence is a padding share.
    pub fn is_padding(&self) -> bool {
        self.shares.first().is_some_and(|share| share.is_padding())
    }
}

/// An iterator over the [`ShareSequence`]s found in shares.
///
/// The length of each sequence is taken from its first share, as sequences have
/// no end marker. Shares within reserved namespaces between sequences are
/// ignored, but they are counted in [`ShareSequence::range`]. A share within a
/// reserved namespace inside a sequence makes it malformed, so iterate over the
/// original data square, not the [`ExtendedDataSquare`] where parity shares
/// interrupt sequences wrapping a row.
///
/// A malformed sequence yields an error and the iteration continues from the
/// next share that starts a sequence.
///
/// Not every sequence is a blob holding the data of its author. Anyone can
/// cause both of these to appear in any namespace:
///
/// - padding shares, see [`ShareSequence::is_padding`]. [`Blob::reconstruct`]
///   rejects them.
/// - blobs of share version 2, which hold a Fibre commitment instead of the
///   data. [`Blob::reconstruct`] accepts them, so check [`Blob::share_version`]
///   or [`Blob::fibre_commitment`].
///
/// # Example
///
/// ```
/// use celestia_types::{Blob, ShareSequences};
/// # use celestia_types::nmt::Namespace;
/// # let namespace = Namespace::new_v0(&[1, 2, 3, 4, 5]).expect("Invalid namespace");
///
/// let blobs = [
///     Blob::new(namespace, vec![1; 1000], None).unwrap(),
///     Blob::new(namespace, vec![2; 10], None).unwrap(),
/// ];
/// let shares: Vec<_> = blobs.iter().flat_map(|blob| blob.to_shares().unwrap()).collect();
///
/// let sequences: Vec<_> = ShareSequences::new(&shares).collect::<Result<_, _>>().unwrap();
///
/// assert_eq!(sequences[0].range, 0..3);
/// assert_eq!(sequences[1].range, 3..4);
/// assert_eq!(Blob::reconstruct(sequences[1].shares.clone()).unwrap(), blobs[1]);
/// ```
///
/// [`ExtendedDataSquare`]: crate::ExtendedDataSquare
/// [`Blob::reconstruct`]: crate::Blob::reconstruct
/// [`Blob::share_version`]: crate::Blob::share_version
/// [`Blob::fibre_commitment`]: crate::Blob::fibre_commitment
pub struct ShareSequences<I: Iterator> {
    shares: Peekable<Enumerate<I>>,
}

impl<'a, I> ShareSequences<I>
where
    I: Iterator<Item = &'a Share>,
{
    /// Create an iterator over the sequences of the given shares.
    pub fn new(shares: impl IntoIterator<IntoIter = I>) -> Self {
        ShareSequences {
            shares: shares.into_iter().enumerate().peekable(),
        }
    }

    /// Peek the next share which is not in a reserved namespace.
    fn peek(&mut self) -> Option<(usize, &'a Share)> {
        while let Some(&(idx, share)) = self.shares.peek() {
            if !share.namespace().is_reserved() {
                return Some((idx, share));
            }
            self.shares.next();
        }
        None
    }

    fn sequence(&mut self, start: usize, first: &'a Share) -> Result<ShareSequence<'a>> {
        let len = first
            .sequence_length()
            .ok_or(Error::ExpectedShareWithSequenceStart)?;
        let version = first.info_byte().expect("non parity").version();
        // the layout of the first share is known only for those
        if !matches!(
            version,
            appconsts::SHARE_VERSION_ZERO
                | appconsts::SHARE_VERSION_ONE
                | appconsts::SHARE_VERSION_TWO
        ) {
            return Err(Error::UnsupportedShareVersion(version));
        }

        let shares_needed = shares_needed_for_blob(len as usize, first.signer().is_some());
        let mut shares = vec![first];
        let mut end = start + 1;

        for _ in 1..shares_needed {
            // reserved shares are not skipped, so that the sequence stays contiguous
            let &(idx, share) = self.shares.peek().ok_or(Error::MissingShares)?;
            if share.sequence_length().is_some() {
                return Err(Error::UnexpectedSequenceStart);
            }
            if share.namespace() != first.namespace() {
                return Err(Error::BlobSharesMetadataMismatch(format!(
                    "expected namespace ({:?}) got ({:?})",
                    first.namespace(),
                    share.namespace()
                )));
            }
            let share_version = share.info_byte().expect("non parity").version();
            if share_version != version {
                return Err(Error::BlobSharesMetadataMismatch(format!(
                    "expected share version ({version}) got ({share_version})"
                )));
            }
            self.shares.next();
            shares.push(share);
            end = idx + 1;
        }

        Ok(ShareSequence {
            range: start..end,
            shares,
        })
    }
}

impl<'a, I> Iterator for ShareSequences<I>
where
    I: Iterator<Item = &'a Share>,
{
    type Item = Result<ShareSequence<'a>>;

    fn next(&mut self) -> Option<Self::Item> {
        let (start, first) = self.peek()?;
        self.shares.next();

        let sequence = self.sequence(start, first);
        if sequence.is_err() {
            // continue from the next share that starts a sequence
            while self
                .peek()
                .is_some_and(|(_, share)| share.sequence_length().is_none())
            {
                self.shares.next();
            }
        }
        Some(sequence)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nmt::{NS_SIZE, Namespace};
    use crate::test_utils::random_bytes;
    use crate::{Blob, ExtendedDataSquare};

    #[cfg(target_arch = "wasm32")]
    use wasm_bindgen_test::wasm_bindgen_test as test;

    fn ns(id: u8) -> Namespace {
        Namespace::const_v0([id; 10])
    }

    /// Blob of the given length in shares.
    fn blob(ns: Namespace, shares: usize, signer: Option<[u8; 20]>) -> Blob {
        let len = appconsts::CONTINUATION_SPARSE_SHARE_CONTENT_SIZE * (shares - 1) + 1;
        let blob = Blob::new(ns, random_bytes(len), signer.map(Into::into)).unwrap();
        assert_eq!(blob.shares_len(), shares);
        blob
    }

    /// Share which starts a sequence of the given length.
    fn sequence_start(ns: Namespace, len: u32) -> Share {
        let mut share = vec![0; appconsts::SHARE_SIZE];
        share[..NS_SIZE].copy_from_slice(ns.as_bytes());
        share[NS_SIZE] = 1;
        share[NS_SIZE + 1..NS_SIZE + 5].copy_from_slice(&len.to_be_bytes());
        Share::from_raw(&share).unwrap()
    }

    fn sequences(shares: &[Share]) -> Vec<Result<ShareSequence<'_>>> {
        ShareSequences::new(shares).collect()
    }

    #[test]
    fn blobs_and_padding() {
        let blobs = [
            blob(ns(1), 3, None),
            blob(ns(1), 1, Some([7; 20])),
            blob(ns(2), 2, Some([8; 20])),
        ];
        let shares = [
            blobs[0].to_shares().unwrap(),
            vec![sequence_start(ns(1), 0), sequence_start(ns(1), 0)],
            blobs[1].to_shares().unwrap(),
            blobs[2].to_shares().unwrap(),
        ]
        .concat();

        let sequences: Vec<_> = sequences(&shares)
            .into_iter()
            .collect::<Result<_>>()
            .unwrap();

        let ranges: Vec<_> = sequences.iter().map(|seq| seq.range.clone()).collect();
        assert_eq!(ranges, [0..3, 3..4, 4..5, 5..6, 6..8]);

        let padding: Vec<_> = sequences.iter().map(|seq| seq.is_padding()).collect();
        assert_eq!(padding, [false, true, true, false, false]);

        for seq in &sequences {
            assert_eq!(
                seq.shares,
                shares[seq.range.clone()].iter().collect::<Vec<_>>()
            );
        }
        for (seq, blob) in [(0, &blobs[0]), (3, &blobs[1]), (4, &blobs[2])] {
            let reconstructed = Blob::reconstruct(sequences[seq].shares.clone()).unwrap();
            assert_eq!(&reconstructed, blob);
        }
    }

    #[test]
    fn reserved_namespaces_are_ignored() {
        let blob = blob(ns(1), 2, None);
        let shares = [
            vec![
                sequence_start(Namespace::PAY_FOR_BLOB, 700),
                sequence_start(Namespace::PRIMARY_RESERVED_PADDING, 0),
            ],
            blob.to_shares().unwrap(),
            vec![
                sequence_start(Namespace::TAIL_PADDING, 0),
                Share::parity(&[1; appconsts::SHARE_SIZE]).unwrap(),
            ],
        ]
        .concat();

        let sequences = sequences(&shares);

        assert_eq!(sequences.len(), 1);
        assert_eq!(sequences[0].as_ref().unwrap().range, 2..4);
    }

    #[test]
    fn reserved_share_inside_sequence_is_an_error() {
        // 4x4 ODS with a 6 share blob wrapping its first row
        let ods = [
            blob(ns(1), 2, None).to_shares().unwrap(),
            blob(ns(2), 6, None).to_shares().unwrap(),
            vec![sequence_start(Namespace::TAIL_PADDING, 0); 8],
        ]
        .concat();
        let eds =
            ExtendedDataSquare::from_ods(ods.iter().map(|share| share.as_ref().to_vec()).collect())
                .unwrap();

        let sequences = sequences(eds.data_square());

        assert_eq!(sequences.len(), 2);
        assert_eq!(sequences[0].as_ref().unwrap().range, 0..2);
        assert!(
            matches!(sequences[1], Err(Error::BlobSharesMetadataMismatch(_))),
            "parity shares of the first row must not be swallowed into the blob, got range {:?}",
            sequences[1].as_ref().map(|seq| &seq.range)
        );
    }

    #[test]
    fn missing_shares() {
        let shares = blob(ns(1), 3, None).to_shares().unwrap();

        let sequences = sequences(&shares[..2]);

        assert_eq!(sequences.len(), 1);
        assert!(matches!(sequences[0], Err(Error::MissingShares)));
    }

    #[test]
    fn continues_after_shares_without_sequence_start() {
        let shares = [
            blob(ns(1), 3, None).to_shares().unwrap()[1..].to_vec(),
            blob(ns(1), 2, None).to_shares().unwrap(),
        ]
        .concat();

        let sequences = sequences(&shares);

        assert_eq!(sequences.len(), 2);
        assert!(matches!(
            sequences[0],
            Err(Error::ExpectedShareWithSequenceStart)
        ));
        assert_eq!(sequences[1].as_ref().unwrap().range, 2..4);
    }

    #[test]
    fn continues_after_unexpected_sequence_start() {
        let shares = [
            blob(ns(1), 3, None).to_shares().unwrap()[..2].to_vec(),
            blob(ns(1), 2, None).to_shares().unwrap(),
        ]
        .concat();

        let sequences = sequences(&shares);

        assert_eq!(sequences.len(), 2);
        assert!(matches!(sequences[0], Err(Error::UnexpectedSequenceStart)));
        assert_eq!(sequences[1].as_ref().unwrap().range, 2..4);
    }

    #[test]
    fn continues_after_unsupported_share_version() {
        let mut shares = [
            blob(ns(1), 3, None).to_shares().unwrap(),
            blob(ns(1), 2, None).to_shares().unwrap(),
        ]
        .concat();
        for share in &mut shares[..3] {
            share.as_mut()[NS_SIZE] |= 3 << 1;
        }

        let sequences = sequences(&shares);

        assert_eq!(sequences.len(), 2);
        assert!(matches!(
            sequences[0],
            Err(Error::UnsupportedShareVersion(3))
        ));
        assert_eq!(sequences[1].as_ref().unwrap().range, 3..5);
    }

    #[test]
    fn continues_after_metadata_mismatch() {
        let other_version = {
            let mut shares = blob(ns(1), 2, None).to_shares().unwrap();
            shares[1].as_mut()[NS_SIZE] |= 1 << 1;
            shares
        };
        let shares = [
            // continued in other namespace
            blob(ns(1), 3, None).to_shares().unwrap()[..1].to_vec(),
            blob(ns(2), 3, None).to_shares().unwrap()[1..].to_vec(),
            // continued in other share version
            other_version,
            blob(ns(2), 1, None).to_shares().unwrap(),
        ]
        .concat();

        let sequences = sequences(&shares);

        assert_eq!(sequences.len(), 3);
        assert!(matches!(
            sequences[0],
            Err(Error::BlobSharesMetadataMismatch(_))
        ));
        assert!(matches!(
            sequences[1],
            Err(Error::BlobSharesMetadataMismatch(_))
        ));
        assert_eq!(sequences[2].as_ref().unwrap().range, 5..6);
    }
}
