use std::ops::Range;

use serde::{Deserialize, Serialize};

use crate::blob::shares_needed_for_blob;
use crate::namespace_data::NamespaceData;
use crate::nmt::{EMPTY_LEAVES, Namespace, NamespaceProof};
use crate::row_namespace_data::RowNamespaceData;
use crate::share::SequenceMetadata;
use crate::state::AccAddress;
use crate::{
    DataAvailabilityHeader, Error, Result, Share, ShareSequence, ValidateBasic, bail_verification,
};

/// A proof of all the sequences of a [`Namespace`] in a block, which reveals only
/// the first shares of each of them.
///
/// A sequence is a blob or a padding share. For each sequence of the namespace the
/// proof holds its first share and as many of the following ones as its creator
/// wanted, e.g. only those a rollup has read. The shares not held by the proof are
/// not hashed during verification, which is what makes it cheaper to verify than
/// [`NamespaceData`], e.g. in a zk program.
///
/// # What is proven
///
/// [`NamespaceReadProof::verify`] returns a [`ProvenSequence`] for every sequence of
/// the namespace, in the order they have in the block, and none is missing. For each
/// of them, share version, signer, length and the returned shares are those from
/// the block.
///
/// # What is not proven
///
/// - The shares of a sequence which are not in the proof. The amount of shares a
///   sequence occupies is computed from the length in its first share. That the
///   shares right after it start the next sequence is guaranteed by the validators
///   of the network, which reject blocks built in any other way, not by this proof.
/// - That the [`DataAvailabilityHeader`] belongs to the block. Verification checks
///   its shape, but the caller must compare its hash with a trusted header's data hash.
/// - Commitments of the blobs, as they need all the shares of a blob.
///
/// Anyone can publish blobs in any namespace, so the caller has to decide which of
/// the proven sequences are of interest, e.g. by their signer. That includes blobs
/// of share version 2, which hold a Fibre commitment instead of the data, see
/// [`ProvenSequence::share_version`].
///
/// A sequence with a share version unknown to this library makes the verification
/// fail, because the amount of shares it occupies is not known.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NamespaceReadProof {
    /// Proofs of the first shares of each sequence, a range for each row they are in.
    sequences: Vec<Vec<RowRangeProof>>,
    /// Proof of the last share of the namespace, or of the namespace not being in
    /// its row if the namespace has no shares.
    end: Option<RowRangeProof>,
}

/// Consecutive shares of a namespace in a single row with a proof of their inclusion.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct RowRangeProof {
    shares: Vec<Share>,
    proof: NamespaceProof,
}

/// A sequence of shares, i.e. a blob or a padding share, proven by [`NamespaceReadProof`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProvenSequence<'a> {
    range: Range<u64>,
    shares: Vec<&'a Share>,
    metadata: SequenceMetadata,
}

impl<'a> ProvenSequence<'a> {
    /// Indexes of all the shares of the sequence in the original data square.
    pub fn range(&self) -> Range<u64> {
        self.range.clone()
    }

    /// The proven shares. Those are the first shares of the sequence, at least one
    /// and at most all of them.
    pub fn shares(&self) -> &[&'a Share] {
        &self.shares
    }

    /// Returns true if the sequence is a padding share.
    pub fn is_padding(&self) -> bool {
        self.metadata.length == 0
    }

    /// Share version of the sequence.
    pub fn share_version(&self) -> u8 {
        self.metadata.version
    }

    /// Signer of the blob, if its share version has one.
    ///
    /// A padding share of such a share version has one too, but nobody signed it,
    /// see [`ProvenSequence::is_padding`].
    pub fn signer(&self) -> Option<AccAddress> {
        self.metadata.signer
    }

    /// Length of the data of the sequence in bytes.
    pub fn sequence_length(&self) -> u32 {
        self.metadata.length
    }

    /// The proven data of the sequence, a chunk for each of the proven shares.
    ///
    /// This is the beginning of the data, or all of it if all the shares were proven.
    pub fn data(&self) -> impl Iterator<Item = &'a [u8]> {
        let mut left = self.metadata.length as usize;
        self.shares.iter().map(move |&share| {
            let payload = share.payload().unwrap_or_default();
            let chunk = &payload[..payload.len().min(left)];
            left -= chunk.len();
            chunk
        })
    }
}

impl NamespaceReadProof {
    /// Create a proof of all the sequences in the namespace data.
    ///
    /// `read` is called for each sequence and tells how many bytes of its data
    /// the proof has to cover. The first share of a sequence is always covered.
    ///
    /// The namespace data has to be the one of the block the [`DataAvailabilityHeader`]
    /// is of, as the created proof is verified against it.
    ///
    /// # Errors
    ///
    /// This function will return an error if the namespace is reserved, the namespace
    /// data has a malformed sequence or the one with an unsupported share version,
    /// or if the created proof doesn't verify.
    pub fn new(
        data: &NamespaceData,
        namespace: Namespace,
        dah: &DataAvailabilityHeader,
        mut read: impl FnMut(&ShareSequence<'_>) -> usize,
    ) -> Result<Self> {
        if namespace.is_reserved() {
            return Err(Error::UnexpectedReservedNamespace);
        }

        let rows = data.rows();
        let width = dah.row_roots().len() / 2;
        if rows.iter().any(|row| row.proof.end_idx() as usize > width) {
            bail_verification!("namespace proof extends beyond the original row");
        }
        let mut sequences = Vec::new();
        // the last share of the namespace and if it is proven with its sequence
        let mut last_share = None;

        for sequence in data.sequences() {
            let sequence = sequence?;
            let first = sequence.shares.first().ok_or(Error::MissingShares)?;
            let sequence_length = first.sequence_length().unwrap_or_default() as usize;
            let shares = shares_needed_for_blob(
                read(&sequence).min(sequence_length),
                first.signer().is_some(),
            );
            let start = sequence.range.start;

            sequences.push(prove_shares(rows, start..start + shares, namespace)?);
            last_share = Some((sequence.range.end - 1, shares == sequence.shares.len()));
        }

        let end = match (last_share, rows) {
            (Some((last, false)), [.., row]) if (row.proof.end_idx() as usize) < width => {
                prove_shares(rows, last..last + 1, namespace)?.pop()
            }
            // the only row which could have the namespace proves it doesn't
            (None, [row]) => Some(RowRangeProof {
                shares: Vec::new(),
                proof: row.proof.clone(),
            }),
            _ => None,
        };

        let proof = NamespaceReadProof { sequences, end };
        proof.verify(namespace, dah)?;

        Ok(proof)
    }

    /// Verify the proof against the row roots from [`DataAvailabilityHeader`] and
    /// get all the sequences of the namespace.
    ///
    /// See [`NamespaceReadProof`] for what the verification does and doesn't prove.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use celestia_types::namespace_data::NamespaceReadProof;
    /// use celestia_types::nmt::Namespace;
    /// use celestia_types::DataAvailabilityHeader;
    /// # fn get_proof() -> NamespaceReadProof {
    /// #    unimplemented!()
    /// # }
    /// # fn get_trusted_dah() -> DataAvailabilityHeader {
    /// #    unimplemented!()
    /// # }
    /// #
    /// let namespace = Namespace::new_v0(&[1, 2, 3]).unwrap();
    /// let dah = get_trusted_dah();
    /// let proof = get_proof();
    ///
    /// for sequence in proof.verify(namespace, &dah).unwrap() {
    ///     if sequence.is_padding() {
    ///         continue;
    ///     }
    ///     let proven: usize = sequence.data().map(|chunk| chunk.len()).sum();
    ///     println!(
    ///         "blob of {} bytes signed by {:?}, {proven} bytes proven",
    ///         sequence.sequence_length(),
    ///         sequence.signer(),
    ///     );
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// This function will return an error if the namespace is reserved, or if the proof
    /// - doesn't start with the first share of the namespace
    /// - has a range of shares which is not in the row root or is not where it has to be
    /// - doesn't have a proof for each sequence following the previous one
    /// - has a malformed sequence or the one with an unsupported share version
    /// - doesn't reach the last share of the namespace
    pub fn verify(
        &self,
        namespace: Namespace,
        dah: &DataAvailabilityHeader,
    ) -> Result<Vec<ProvenSequence<'_>>> {
        // reserved namespaces hold compact shares, which have a different layout
        if namespace.is_reserved() {
            return Err(Error::UnexpectedReservedNamespace);
        }

        dah.validate_basic()?;
        // rows of the original data square are the first half of all the rows
        let width = (dah.row_roots().len() / 2) as u64;
        // all the rows which can have the shares of the namespace
        let rows: Vec<_> = dah
            .rows_containing(namespace)
            .filter(|(row, _)| u64::from(*row) < width)
            .collect();

        let Some(&(first_row, _)) = rows.first() else {
            if !self.sequences.is_empty() || self.end.is_some() {
                bail_verification!("proof of a namespace which is not in the block");
            }
            return Ok(Vec::new());
        };
        // each row with the shares of the namespace has it in the root, so they are consecutive
        let consecutive = rows
            .iter()
            .zip(u64::from(first_row)..)
            .all(|((row, _), expected)| u64::from(*row) == expected);
        if !consecutive {
            bail_verification!("rows of the namespace are not consecutive");
        }

        if self.sequences.is_empty() {
            // the namespace has no shares only if the only row which could have them doesn't
            let (Some(end), [(_, root)]) = (&self.end, rows.as_slice()) else {
                bail_verification!(
                    "proof without sequences needs a proof of absence in a single row"
                );
            };
            if !end.shares.is_empty() || !end.proof.is_of_absence() {
                bail_verification!("proof without sequences needs a proof of absence");
            }
            if u64::from(end.proof.start_idx()) >= width {
                bail_verification!("absence witness outside the original row");
            }
            end.proof
                .verify_complete_namespace(root, EMPTY_LEAVES, *namespace)
                .map_err(Error::RangeProofError)?;

            return Ok(Vec::new());
        }

        // Positions of the shares are counted from the first share of the first row
        // which can have the namespace, in the original data square.
        let total = rows.len() as u64 * width;
        let first_row_start = u64::from(first_row) * width;

        let mut sequences = Vec::with_capacity(self.sequences.len());
        // Where the next sequence starts. Before the first range is verified it is
        // not known yet, and after that it only depends on the verified shares.
        let mut next = None;
        // End of the last verified range and whether it is complete on the right.
        let mut last_range = (0, false);

        for ranges in &self.sequences {
            let mut shares: Vec<&Share> = Vec::new();
            let mut sequence_start = None;
            let mut position: Option<u64> = next;

            for range in ranges {
                let column = u64::from(range.proof.start_idx());
                let len = range.shares.len() as u64;
                // the first range of the proof is where the namespace starts in its first row
                let start = position.unwrap_or(column);

                if len == 0 {
                    bail_verification!("range without shares");
                }
                if start % width != column {
                    bail_verification!(
                        "range starts in column ({column}), expected ({})",
                        start % width
                    );
                }
                if column + len > width {
                    bail_verification!("range extends into parity data");
                }
                let row = usize::try_from(start / width).unwrap_or(usize::MAX);
                let Some((_, root)) = rows.get(row) else {
                    bail_verification!("range is outside of the rows of the namespace");
                };

                let completeness = range
                    .proof
                    .verify_range_completeness(root, &range.shares, *namespace)
                    .map_err(Error::RangeProofError)?;

                if position.is_none() && !completeness.left {
                    bail_verification!("proof doesn't start with the first share of the namespace");
                }

                sequence_start.get_or_insert(start);
                position = Some(start + len);
                last_range = (start + len, completeness.right);
                shares.extend(&range.shares);
            }

            let (Some(start), Some(&first)) = (sequence_start, shares.first()) else {
                bail_verification!("sequence without shares");
            };
            let metadata = first.sequence_metadata()?;
            let shares_needed = metadata.shares_needed() as u64;
            if shares.len() as u64 > shares_needed {
                bail_verification!(
                    "proof has ({}) shares, sequence of ({}) bytes occupies ({shares_needed})",
                    shares.len(),
                    metadata.length,
                );
            }
            for share in &shares[1..] {
                if share.sequence_length().is_some() {
                    return Err(Error::UnexpectedSequenceStart);
                }
                let version = share.info_byte().map(|info_byte| info_byte.version());
                if version != Some(metadata.version) {
                    return Err(Error::BlobSharesMetadataMismatch(format!(
                        "expected share version ({}) got ({version:?})",
                        metadata.version
                    )));
                }
            }

            let end = start + shares_needed;
            if end > total {
                bail_verification!("sequence doesn't fit in the rows of the namespace");
            }

            sequences.push(ProvenSequence {
                range: first_row_start + start..first_row_start + end,
                shares,
                metadata,
            });
            next = Some(end);
        }

        let Some(end) = next else {
            bail_verification!("proof without sequences");
        };
        // The last sequence has to end in the last row which can have the namespace,
        // otherwise the following rows have more of it.
        let last_row = rows.len() - 1;
        if (end - 1) / width != last_row as u64 {
            bail_verification!("proof doesn't reach the last row of the namespace");
        }

        let complete = match &self.end {
            // the proven share has to be the last one of the last sequence
            Some(range) => {
                if range.shares.len() != 1
                    || u64::from(range.proof.start_idx()) != (end - 1) % width
                {
                    bail_verification!(
                        "proof of the end is not for the last share of the last sequence"
                    );
                }
                range
                    .proof
                    .verify_range_completeness(rows[last_row].1, &range.shares, *namespace)
                    .map_err(Error::RangeProofError)?
                    .right
            }
            // The last sequence ends with the row, and the next one can't have
            // the namespace, or its last share was proven with the sequence.
            None => end == total || last_range == (end, true),
        };
        if !complete {
            bail_verification!("proof doesn't reach the last share of the namespace");
        }

        Ok(sequences)
    }
}

/// Prove the shares at given indexes among all the shares of the rows, for each row they are in.
fn prove_shares(
    rows: &[RowNamespaceData],
    shares: Range<usize>,
    namespace: Namespace,
) -> Result<Vec<RowRangeProof>> {
    let mut ranges = Vec::new();
    let mut row_start = 0;

    for row in rows {
        let row_end = row_start + row.shares.len();
        let start = shares.start.max(row_start);
        let end = shares.end.min(row_end);

        if start < end {
            let (start, end) = (start - row_start, end - row_start);
            let proof = if (start, end) == (0, row.shares.len()) {
                row.proof.clone()
            } else {
                row.proof
                    .narrow_range(&row.shares[..start], &row.shares[end..], *namespace)
                    .map_err(Error::RangeProofError)?
                    .into()
            };
            ranges.push(RowRangeProof {
                shares: row.shares[start..end].to_vec(),
                proof,
            });
        }
        row_start = row_end;
    }

    Ok(ranges)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ExtendedDataSquare;
    use crate::blob::Commitment;
    use crate::consts::appconsts;
    use crate::namespace_data::NamespaceDataId;
    use crate::nmt::NS_SIZE;
    use crate::test_utils::random_bytes;

    #[cfg(target_arch = "wasm32")]
    use wasm_bindgen_test::wasm_bindgen_test as test;

    const SIGNER: [u8; 20] = [7; 20];

    enum Entry {
        /// Namespace, length in shares and if it is signed.
        Blob(Namespace, usize, bool),
        Padding(Namespace),
        /// Signed blob of share version 2, which holds a Fibre commitment in place of the data.
        Fibre(Namespace),
        /// Sequence start with given share version and length in bytes, with no data.
        Start(Namespace, u8, u32),
    }
    use Entry::*;

    struct Square {
        eds: ExtendedDataSquare,
        dah: DataAvailabilityHeader,
        blobs: Vec<crate::Blob>,
    }

    impl Square {
        /// Square of given width of original data, filled with tail padding after the entries.
        fn new(width: usize, entries: &[Entry]) -> Self {
            let sequence_start = |ns: Namespace, version: u8, len: u32| {
                let mut share = vec![0; appconsts::SHARE_SIZE];
                share[..NS_SIZE].copy_from_slice(ns.as_bytes());
                share[NS_SIZE] = (version << 1) | 1;
                share[NS_SIZE + 1..NS_SIZE + 5].copy_from_slice(&len.to_be_bytes());
                share
            };
            let mut ods = Vec::new();
            let mut blobs = Vec::new();

            for entry in entries {
                match *entry {
                    Blob(ns, shares, signed) => {
                        let len =
                            appconsts::CONTINUATION_SPARSE_SHARE_CONTENT_SIZE * (shares - 1) + 1;
                        let signer = signed.then(|| SIGNER.into());
                        let blob = crate::Blob::new(ns, random_bytes(len), signer).unwrap();
                        assert_eq!(blob.shares_len(), shares);
                        ods.extend(blob.to_shares().unwrap().iter().map(Share::to_vec));
                        blobs.push(blob);
                    }
                    Padding(ns) => ods.push(sequence_start(ns, 0, 0)),
                    Fibre(ns) => {
                        let data = random_bytes(36);
                        let signer = Some(SIGNER.into());
                        let version = appconsts::SHARE_VERSION_TWO;
                        let blob = crate::Blob {
                            namespace: ns,
                            commitment: Commitment::from_blob(ns, &data, version, signer.as_ref())
                                .unwrap(),
                            data,
                            share_version: version,
                            index: None,
                            signer,
                        };
                        ods.extend(blob.to_shares().unwrap().iter().map(Share::to_vec));
                        blobs.push(blob);
                    }
                    Start(ns, version, len) => ods.push(sequence_start(ns, version, len)),
                }
            }
            assert!(ods.len() <= width * width);
            ods.resize(width * width, sequence_start(Namespace::TAIL_PADDING, 0, 0));

            let eds = ExtendedDataSquare::from_ods(ods).unwrap();
            let dah = DataAvailabilityHeader::from_eds(&eds);

            Square { eds, dah, blobs }
        }

        fn namespace_data(&self, ns: Namespace) -> NamespaceData {
            let rows = self
                .eds
                .get_namespace_data(ns, &self.dah, 1)
                .unwrap()
                .into_iter()
                .map(|(_, row)| row)
                .collect();
            let data = NamespaceData::new(rows);
            data.verify(NamespaceDataId::new(ns, 1).unwrap(), &self.dah)
                .unwrap();
            data
        }

        /// Proof covering given amount of bytes of each sequence.
        fn proof(&self, ns: Namespace, read: usize) -> NamespaceReadProof {
            NamespaceReadProof::new(&self.namespace_data(ns), ns, &self.dah, |_| read).unwrap()
        }

        fn blobs(&self, ns: Namespace) -> Vec<&crate::Blob> {
            self.blobs.iter().filter(|b| b.namespace == ns).collect()
        }
    }

    fn ns(id: u8) -> Namespace {
        Namespace::const_v0([id; 10])
    }

    /// Namespace 2 spans three rows. With a one-share last blob the square is
    ///
    /// ```text
    /// | 1 1 a a |
    /// | a p b b |
    /// | c 3 3 t |
    /// | t t t t |
    /// ```
    fn square_with_last_blob(last_blob_shares: usize) -> Square {
        Square::new(
            4,
            &[
                Blob(ns(1), 2, false),
                Blob(ns(2), 3, false),
                Padding(ns(2)),
                Blob(ns(2), 2, true),
                Blob(ns(2), last_blob_shares, true),
                Blob(ns(3), 2, false),
            ],
        )
    }

    #[track_caller]
    fn assert_err(
        proof: &NamespaceReadProof,
        ns: Namespace,
        dah: &DataAvailabilityHeader,
        expected: &str,
    ) {
        let err = proof.verify(ns, dah).unwrap_err().to_string();
        assert!(err.contains(expected), "{err}");
    }

    fn ranges(sequences: &[ProvenSequence]) -> Vec<Range<u64>> {
        sequences.iter().map(|seq| seq.range()).collect()
    }

    fn proven_shares(sequences: &[ProvenSequence]) -> Vec<usize> {
        sequences.iter().map(|seq| seq.shares().len()).collect()
    }

    #[test]
    fn all_shares_proven() {
        let square = square_with_last_blob(1);
        let proof = square.proof(ns(2), usize::MAX);
        // last share of the namespace is proven with the last sequence
        assert!(proof.end.is_none());

        let sequences = proof.verify(ns(2), &square.dah).unwrap();

        assert_eq!(ranges(&sequences), [2..5, 5..6, 6..8, 8..9]);
        assert_eq!(proven_shares(&sequences), [3, 1, 2, 1]);
        assert!(sequences[1].is_padding());

        let blobs: Vec<_> = sequences
            .iter()
            .filter(|seq| !seq.is_padding())
            .map(|seq| crate::Blob::reconstruct(seq.shares().iter().copied()).unwrap())
            .collect();
        assert_eq!(blobs.iter().collect::<Vec<_>>(), square.blobs(ns(2)));
    }

    #[test]
    fn first_shares_proven() {
        let square = square_with_last_blob(2);
        let proof = square.proof(ns(2), 0);
        assert!(proof.end.is_some());

        let sequences = proof.verify(ns(2), &square.dah).unwrap();

        assert_eq!(ranges(&sequences), [2..5, 5..6, 6..8, 8..10]);
        assert_eq!(proven_shares(&sequences), [1, 1, 1, 1]);

        let blobs = square.blobs(ns(2));
        let sequences: Vec<_> = sequences.iter().filter(|seq| !seq.is_padding()).collect();
        for (sequence, blob) in sequences.iter().zip(&blobs) {
            assert_eq!(sequence.share_version(), blob.share_version);
            assert_eq!(sequence.signer(), blob.signer);
            assert_eq!(sequence.sequence_length() as usize, blob.data.len());
        }
        assert_eq!(sequences[0].signer(), None);
        assert_eq!(sequences[1].signer(), Some(SIGNER.into()));
    }

    #[test]
    fn data_read_is_proven() {
        let square = square_with_last_blob(2);
        let blobs = square.blobs(ns(2));
        let data = square.namespace_data(ns(2));

        for read in [1, 458, 459, 478, 479, 700, usize::MAX] {
            let proof = NamespaceReadProof::new(&data, ns(2), &square.dah, |_| read).unwrap();
            let sequences = proof.verify(ns(2), &square.dah).unwrap();
            let sequences = sequences.iter().filter(|seq| !seq.is_padding());

            for (sequence, blob) in sequences.zip(&blobs) {
                let proven = sequence.data().collect::<Vec<_>>().concat();
                let read = read.min(blob.data.len());

                assert!(proven.len() >= read);
                assert_eq!(proven, blob.data[..proven.len()]);
                // no more shares than needed for the data which was read
                assert_eq!(
                    sequence.shares().len(),
                    shares_needed_for_blob(read, blob.signer.is_some())
                );
            }
        }
    }

    #[test]
    fn each_sequence_proven_differently() {
        let square = square_with_last_blob(2);
        let data = square.namespace_data(ns(2));
        let mut read = [usize::MAX, 0, 1, usize::MAX].into_iter();

        let proof =
            NamespaceReadProof::new(&data, ns(2), &square.dah, |_| read.next().unwrap()).unwrap();
        let sequences = proof.verify(ns(2), &square.dah).unwrap();

        assert_eq!(proven_shares(&sequences), [3, 1, 1, 2]);
    }

    #[test]
    fn namespace_not_in_first_row() {
        // | 1 1 1 1 |
        // | 1 2 2 3 |
        let square = Square::new(
            4,
            &[
                Blob(ns(1), 5, false),
                Blob(ns(2), 2, true),
                Blob(ns(3), 1, false),
            ],
        );

        for read in [0, usize::MAX] {
            let proof = square.proof(ns(2), read);
            let sequences = proof.verify(ns(2), &square.dah).unwrap();
            assert_eq!(sequences.len(), 1);
            assert_eq!(sequences[0].range(), 5..7);
        }
    }

    #[test]
    fn namespace_ends_with_row() {
        // | 1 2 2 2 |
        // | 3 3 t t |
        let square = Square::new(
            4,
            &[
                Blob(ns(1), 1, false),
                Blob(ns(2), 3, false),
                Blob(ns(3), 2, false),
            ],
        );
        let proof = square.proof(ns(2), 0);
        assert!(proof.end.is_none());
        let sequences = proof.verify(ns(2), &square.dah).unwrap();
        assert_eq!(sequences.len(), 1);
        assert_eq!(sequences[0].range(), 1..4);
    }

    #[test]
    fn namespace_continues_in_next_row() {
        // | 1 2 2 2 |
        // | 2 2 3 t |
        let square = Square::new(
            4,
            &[
                Blob(ns(1), 1, false),
                Blob(ns(2), 3, false),
                Blob(ns(2), 2, false),
                Blob(ns(3), 1, false),
            ],
        );
        let data = square.namespace_data(ns(2));
        let proof = square.proof(ns(2), 0);
        proof.verify(ns(2), &square.dah).unwrap();

        // the second blob is hidden, the first one ends where its row does
        let mut hidden = proof.clone();
        hidden.sequences.pop();
        hidden.end = None;
        assert_err(&hidden, ns(2), &square.dah, "last row of the namespace");

        // parity shares follow the last share of the first blob in its row
        hidden.end = prove_shares(data.rows(), 2..3, ns(2)).unwrap().pop();
        assert_err(&hidden, ns(2), &square.dah, "last row of the namespace");
    }

    #[test]
    fn namespace_without_shares() {
        let square = square_with_last_blob(1);
        // third row is the only one which could have it
        let between = Namespace::const_v0([2, 2, 2, 2, 2, 2, 2, 2, 2, 3]);
        assert!(ns(2) < between && between < ns(3));

        let mut proof = square.proof(between, 0);
        assert!(proof.sequences.is_empty());
        assert!(proof.verify(between, &square.dah).unwrap().is_empty());

        // absence of other namespace
        assert_err(&proof, ns(2), &square.dah, "absence in a single row");

        proof.end = None;
        assert_err(&proof, between, &square.dah, "absence in a single row");

        // presence proof of a share of other namespace
        proof.end = square.proof(ns(2), 0).sequences.pop().unwrap().pop();
        assert_err(&proof, between, &square.dah, "needs a proof of absence");
    }

    #[test]
    fn empty_proof_rejects_repartitioned_roots() {
        let square = square_with_last_blob(1);
        let dah = &square.dah;
        let roots = dah
            .row_roots()
            .iter()
            .chain(dah.column_roots())
            .cloned()
            .collect();
        let malformed = DataAvailabilityHeader::new_unchecked(vec![], roots);
        assert_eq!(malformed.hash(), dah.hash());

        let empty = NamespaceReadProof {
            sequences: vec![],
            end: None,
        };
        assert!(matches!(
            empty.verify(ns(2), &malformed),
            Err(Error::Validation(_))
        ));
    }

    #[test]
    fn oversized_dah() {
        // the index of the last row of the original data square doesn't fit in u16
        let root = |ns: Namespace| crate::nmt::NamespacedHash::with_min_and_max_ns(*ns, *ns);
        let last_row = usize::from(u16::MAX) + 1;
        let mut roots = vec![root(ns(1)); 2 * (last_row + 1)];
        roots[last_row] = root(ns(2));
        let dah = DataAvailabilityHeader::new_unchecked(roots.clone(), roots);

        let empty = NamespaceReadProof {
            sequences: vec![],
            end: None,
        };
        assert!(matches!(
            empty.verify(ns(2), &dah),
            Err(Error::Validation(_))
        ));
    }

    #[test]
    fn absence_witness_outside_row() {
        let square = Square::new(2, &[Blob(ns(1), 1, false), Blob(ns(3), 1, false)]);
        let mut proof = square.proof(ns(2), 0);
        let end = &mut proof.end.as_mut().unwrap().proof;
        let nmt_rs::NamespaceProof::AbsenceProof { proof: inner, .. } = &mut **end else {
            panic!("expected an absence proof");
        };
        inner.range = 2..3;
        assert_err(&proof, ns(2), &square.dah, "absence witness outside");
    }

    #[test]
    fn namespace_not_in_any_row() {
        let square = square_with_last_blob(1);
        let before = Namespace::const_v0([0, 0, 0, 0, 0, 0, 0, 0, 1, 0]);
        assert!(!before.is_reserved() && before < ns(1));

        let proof = square.proof(before, 0);
        assert_eq!(
            proof,
            NamespaceReadProof {
                sequences: vec![],
                end: None
            }
        );
        assert!(proof.verify(before, &square.dah).unwrap().is_empty());

        assert_err(
            &square.proof(ns(2), 0),
            before,
            &square.dah,
            "not in the block",
        );
    }

    #[test]
    fn reserved_namespace() {
        let square = square_with_last_blob(1);
        let proof = square.proof(ns(2), 0);

        for ns in [
            Namespace::PAY_FOR_BLOB,
            Namespace::TAIL_PADDING,
            Namespace::PARITY_SHARE,
        ] {
            let err = proof.verify(ns, &square.dah).unwrap_err();
            assert!(matches!(err, Error::UnexpectedReservedNamespace));
        }

        let data = square.namespace_data(ns(2));
        NamespaceReadProof::new(&data, Namespace::TAIL_PADDING, &square.dah, |_| 0).unwrap_err();
    }

    #[test]
    fn other_namespace_or_block() {
        let square = square_with_last_blob(1);
        let proof = square.proof(ns(2), 0);

        proof.verify(ns(1), &square.dah).unwrap_err();
        proof.verify(ns(3), &square.dah).unwrap_err();
        proof
            .verify(ns(2), &square_with_last_blob(2).dah)
            .unwrap_err();
    }

    #[test]
    fn missing_sequence() {
        for read in [0, usize::MAX] {
            let square = square_with_last_blob(2);
            let proof = square.proof(ns(2), read);

            for missing in 0..proof.sequences.len() {
                let mut proof = proof.clone();
                proof.sequences.remove(missing);
                proof.verify(ns(2), &square.dah).unwrap_err();

                proof.end = None;
                proof.verify(ns(2), &square.dah).unwrap_err();
            }
        }
    }

    #[test]
    fn sequence_hidden_in_the_row_of_proven_ones() {
        // | 1 2 2 3 |
        let square = Square::new(
            4,
            &[
                Blob(ns(1), 1, false),
                Blob(ns(2), 1, false),
                Blob(ns(2), 1, true),
                Blob(ns(3), 1, false),
            ],
        );
        let proof = square.proof(ns(2), usize::MAX);
        proof.verify(ns(2), &square.dah).unwrap();

        // all the shares of the proof are in the row, where they should be
        let mut first_hidden = proof.clone();
        first_hidden.sequences.remove(0);
        assert_err(
            &first_hidden,
            ns(2),
            &square.dah,
            "first share of the namespace",
        );

        let mut last_hidden = proof.clone();
        last_hidden.sequences.pop();
        assert_err(
            &last_hidden,
            ns(2),
            &square.dah,
            "last share of the namespace",
        );

        // proof of the last proven share doesn't make it the last one of the namespace
        last_hidden.end = last_hidden.sequences[0].first().cloned();
        assert_err(
            &last_hidden,
            ns(2),
            &square.dah,
            "last share of the namespace",
        );
    }

    #[test]
    fn missing_proof_of_last_share() {
        let square = square_with_last_blob(2);
        let mut proof = square.proof(ns(2), 0);

        proof.end = None;
        assert_err(&proof, ns(2), &square.dah, "last share of the namespace");
    }

    #[test]
    fn proof_of_other_share_as_last() {
        let square = square_with_last_blob(2);
        let data = square.namespace_data(ns(2));
        let mut proof = square.proof(ns(2), 0);

        // each share of the namespace but the last one
        for share in 0..7 {
            proof.end = prove_shares(data.rows(), share..share + 1, ns(2))
                .unwrap()
                .pop();
            proof.verify(ns(2), &square.dah).unwrap_err();
        }
    }

    #[test]
    fn reordered_or_repeated_sequences() {
        for read in [0, usize::MAX] {
            let square = square_with_last_blob(2);
            let proof = square.proof(ns(2), read);

            let mut swapped = proof.clone();
            swapped.sequences.swap(1, 2);
            assert_err(&swapped, ns(2), &square.dah, "range starts in column");

            for repeated in 0..proof.sequences.len() {
                let mut proof = proof.clone();
                let sequence = proof.sequences[repeated].clone();
                proof.sequences.insert(repeated, sequence.clone());
                proof.verify(ns(2), &square.dah).unwrap_err();

                proof.sequences.remove(repeated);
                proof.sequences.push(sequence);
                proof.verify(ns(2), &square.dah).unwrap_err();
            }
        }
    }

    #[test]
    fn proof_not_from_first_share() {
        let square = square_with_last_blob(1);
        let data = square.namespace_data(ns(2));
        let mut proof = square.proof(ns(2), usize::MAX);

        // second share of the first blob, in the first row
        proof.sequences[0] = prove_shares(data.rows(), 1..3, ns(2)).unwrap();
        assert_err(&proof, ns(2), &square.dah, "first share of the namespace");

        // and the one in the second row
        proof.sequences[0] = prove_shares(data.rows(), 2..3, ns(2)).unwrap();
        proof.verify(ns(2), &square.dah).unwrap_err();
    }

    #[test]
    fn tampered_shares() {
        let square = square_with_last_blob(2);
        let proof = square.proof(ns(2), usize::MAX);
        let signed = &proof.sequences[2][0].shares[0];
        assert_eq!(signed.signer(), Some(SIGNER.into()));

        // sequence length, signer, first and last byte of data
        for byte in [
            NS_SIZE + 4,
            NS_SIZE + 5,
            NS_SIZE + 25,
            appconsts::SHARE_SIZE - 1,
        ] {
            let mut proof = proof.clone();
            proof.sequences[2][0].shares[0].as_mut()[byte] ^= 1;
            proof.verify(ns(2), &square.dah).unwrap_err();
        }

        // info byte of a share which continues the sequence
        let mut continued = proof.clone();
        continued.sequences[3][0].shares[1].as_mut()[NS_SIZE] ^= 1;
        continued.verify(ns(2), &square.dah).unwrap_err();
    }

    #[test]
    fn flipped_ignore_max_ns() {
        let square = square_with_last_blob(1);
        let proof = square.proof(ns(2), usize::MAX);

        for sequence in 0..proof.sequences.len() {
            let mut proof = proof.clone();
            let range = &mut proof.sequences[sequence][0].proof;
            let nmt_rs::NamespaceProof::PresenceProof { ignore_max_ns, .. } = &mut **range else {
                panic!("expected a presence proof");
            };
            *ignore_max_ns = false;

            // parity shares are not ignored, so the root gets their namespace as its max one
            assert!(matches!(
                proof.verify(ns(2), &square.dah),
                Err(Error::RangeProofError(
                    nmt_rs::simple_merkle::error::RangeProofError::InvalidRoot
                ))
            ));
        }
    }

    #[test]
    fn range_of_other_row() {
        let square = square_with_last_blob(1);
        let data = square.namespace_data(ns(2));
        let mut proof = square.proof(ns(2), usize::MAX);

        // first two shares of the namespace are in the columns of the third blob, a row above it
        proof.sequences[2] = prove_shares(data.rows(), 0..2, ns(2)).unwrap();

        assert!(matches!(
            proof.verify(ns(2), &square.dah),
            Err(Error::RangeProofError(
                nmt_rs::simple_merkle::error::RangeProofError::InvalidRoot
            ))
        ));
    }

    #[test]
    fn malformed_ranges() {
        let square = square_with_last_blob(1);
        let data = square.namespace_data(ns(2));
        let proof = square.proof(ns(2), usize::MAX);

        let mut no_ranges = proof.clone();
        no_ranges.sequences[1].clear();
        assert_err(&no_ranges, ns(2), &square.dah, "sequence without shares");

        let mut no_shares = proof.clone();
        no_shares.sequences[1][0].shares.clear();
        assert_err(&no_shares, ns(2), &square.dah, "range without shares");

        // more shares than the range is of
        let mut more_shares = proof.clone();
        let share = more_shares.sequences[0][1].shares[0].clone();
        more_shares.sequences[0][1].shares.push(share);
        more_shares.verify(ns(2), &square.dah).unwrap_err();

        // more shares than the row has
        let mut into_parity = proof.clone();
        let share = into_parity.sequences[2][0].shares[0].clone();
        into_parity.sequences[2][0].shares.push(share);
        assert_err(&into_parity, ns(2), &square.dah, "extends into parity");

        // first blob and the padding as a single sequence
        let mut two_in_one = proof.clone();
        two_in_one.sequences[0] = prove_shares(data.rows(), 0..4, ns(2)).unwrap();
        two_in_one.sequences.remove(1);
        assert_err(&two_in_one, ns(2), &square.dah, "proof has (4) shares");

        // the row of the second range proven as a whole, in place of a part of it
        let mut wrong_column = proof.clone();
        wrong_column.sequences[2][0] = prove_shares(data.rows(), 2..6, ns(2)).unwrap().remove(0);
        assert_err(&wrong_column, ns(2), &square.dah, "range starts in column");
    }

    #[test]
    fn unsupported_share_version() {
        // | 1 2 2 t |
        let square = Square::new(
            4,
            &[
                Blob(ns(1), 1, false),
                Start(ns(2), 3, 10),
                Blob(ns(2), 1, false),
            ],
        );
        let data = square.namespace_data(ns(2));

        let err = NamespaceReadProof::new(&data, ns(2), &square.dah, |_| 0).unwrap_err();
        assert!(matches!(err, Error::UnsupportedShareVersion(3)));

        let proof = NamespaceReadProof {
            sequences: vec![
                prove_shares(data.rows(), 0..1, ns(2)).unwrap(),
                prove_shares(data.rows(), 1..2, ns(2)).unwrap(),
            ],
            end: None,
        };
        let err = proof.verify(ns(2), &square.dah).unwrap_err();
        assert!(matches!(err, Error::UnsupportedShareVersion(3)));
    }

    #[test]
    fn share_version_two() {
        // | 1 f p 3 |
        let square = Square::new(
            4,
            &[
                Blob(ns(1), 1, false),
                Fibre(ns(2)),
                Start(ns(2), appconsts::SHARE_VERSION_TWO, 0),
                Blob(ns(3), 1, false),
            ],
        );
        let blob = square.blobs(ns(2))[0];

        for read in [0, usize::MAX] {
            let proof = square.proof(ns(2), read);
            let sequences = proof.verify(ns(2), &square.dah).unwrap();

            assert_eq!(ranges(&sequences), [1..2, 2..3]);

            assert_eq!(sequences[0].share_version(), appconsts::SHARE_VERSION_TWO);
            assert_eq!(sequences[0].signer(), blob.signer);
            assert_eq!(sequences[0].data().collect::<Vec<_>>().concat(), blob.data);

            assert!(sequences[1].is_padding());
            assert_eq!(sequences[1].share_version(), appconsts::SHARE_VERSION_TWO);
        }
    }

    #[test]
    fn sequence_longer_than_namespace() {
        // a sequence which says it has more shares than rows of the namespace do
        let square = Square::new(
            4,
            &[
                Blob(ns(1), 1, false),
                Start(ns(2), 0, 100_000),
                Blob(ns(3), 1, false),
            ],
        );
        let data = square.namespace_data(ns(2));
        let proof = NamespaceReadProof {
            sequences: vec![prove_shares(data.rows(), 0..1, ns(2)).unwrap()],
            end: None,
        };

        assert_err(&proof, ns(2), &square.dah, "doesn't fit in the rows");
    }

    #[test]
    fn serde_roundtrip() {
        let square = square_with_last_blob(2);
        let proof = square.proof(ns(2), 500);

        let json = serde_json::to_string(&proof).unwrap();
        let decoded: NamespaceReadProof = serde_json::from_str(&json).unwrap();

        assert_eq!(decoded, proof);
        decoded.verify(ns(2), &square.dah).unwrap();
    }
}
