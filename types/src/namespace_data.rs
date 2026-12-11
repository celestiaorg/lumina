//! Types related to namespace data
//!
//! Namespace data in Celestia is understood as all the [`Share`]s in a particular
//! namespace inside the [`ExtendedDataSquare`]. It may span over multiple rows.
//!
//! [`Share`]: crate::Share
//! [`ExtendedDataSquare`]: crate::eds::ExtendedDataSquare

use bytes::{BufMut, BytesMut};
use celestia_proto::shwap::RowNamespaceData as RawRowNamespaceData;
use serde::{Deserialize, Serialize};

use crate::eds::{EDS_ID_SIZE, EdsId};
use crate::nmt::{NS_SIZE, Namespace};
use crate::row_namespace_data::{RowNamespaceData, RowNamespaceDataId};
use crate::{DataAvailabilityHeader, Error, Result, Share, ShareSequences, bail_verification};

mod read_proof;

pub use self::read_proof::{NamespaceReadProof, ProvenSequence};

/// Number of bytes needed to represent [`RowNamespaceDataId`] in `multihash`.
pub const NAMESPACE_DATA_ID_SIZE: usize = EDS_ID_SIZE + NS_SIZE;

/// Identifies [`Share`]s within a [`Namespace`] located on block's [`ExtendedDataSquare`].
///
/// [`Share`]: crate::Share
/// [`ExtendedDataSquare`]: crate::eds::ExtendedDataSquare
#[derive(Debug, PartialEq, Clone, Copy)]
pub struct NamespaceDataId {
    eds_id: EdsId,
    namespace: Namespace,
}

/// A collection of rows of [`Share`]s from a particular [`Namespace`].
///
/// [`Share`]: crate::Share
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct NamespaceData {
    rows: Vec<RowNamespaceData>,
}

impl NamespaceData {
    /// Create namespace data from one or many rows.
    pub fn new(rows: Vec<RowNamespaceData>) -> Self {
        NamespaceData { rows }
    }

    /// All rows containing shares within some namespace.
    pub fn rows(&self) -> &[RowNamespaceData] {
        &self.rows[..]
    }

    /// Extract inner rows namespace data
    pub fn into_inner(self) -> Vec<RowNamespaceData> {
        self.rows
    }

    /// Iterate over the sequences of shares in all the rows, i.e. over the blobs
    /// and the padding shares of the namespace. See [`ShareSequences`] for what a
    /// sequence can be. Yields nothing for a reserved namespace.
    ///
    /// [`ShareSequence::range`] counts the shares of the namespace across its rows,
    /// starting from 0. It is not a position in the [`ExtendedDataSquare`].
    ///
    /// This doesn't prove anything about the shares, see [`NamespaceData::verify`].
    ///
    /// [`ShareSequence::range`]: crate::ShareSequence::range
    /// [`ExtendedDataSquare`]: crate::eds::ExtendedDataSquare
    pub fn sequences(&self) -> ShareSequences<impl Iterator<Item = &Share>> {
        ShareSequences::new(self.rows.iter().flat_map(|row| &row.shares))
    }

    /// Verify the namespace data against roots from DAH
    ///
    /// Successful verification proves that the rows hold all the shares of the
    /// namespace in the square `dah` commits to, in order. The block height of `id`
    /// is not used, and `dah` has to come from a verified header.
    ///
    /// All the blobs published in the namespace and their signers can then be read
    /// from the shares.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use celestia_types::namespace_data::{NamespaceData, NamespaceDataId};
    /// use celestia_types::nmt::Namespace;
    /// use celestia_types::{Blob, ExtendedHeader};
    /// # fn get_namespace_data(height: u64, namespace: Namespace) -> NamespaceData {
    /// #    unimplemented!()
    /// # }
    /// # fn get_extended_header(height: u64) -> ExtendedHeader {
    /// #    unimplemented!()
    /// # }
    /// #
    /// let block_height = 100;
    /// let namespace = Namespace::new_v0(&[1, 2, 3]).unwrap();
    /// let header = get_extended_header(block_height);
    /// let data = get_namespace_data(block_height, namespace);
    ///
    /// let id = NamespaceDataId::new(namespace, block_height).unwrap();
    /// data.verify(id, &header.dah).unwrap();
    ///
    /// for sequence in data.sequences() {
    ///     // an error means that the sequence is malformed or has an unsupported share version
    ///     let Ok(sequence) = sequence else { continue };
    ///     // fails on a padding share, or e.g. on a share version 2 blob of the wrong length
    ///     let Ok(blob) = Blob::reconstruct(sequence.shares) else { continue };
    ///     if blob.fibre_commitment().is_some() {
    ///         // share version 2: `blob.data` is a Fibre commitment, not the data
    ///         continue;
    ///     }
    ///     println!("blob of {} bytes signed by {:?}", blob.data.len(), blob.signer);
    /// }
    /// ```
    pub fn verify(&self, id: NamespaceDataId, dah: &DataAvailabilityHeader) -> Result<()> {
        if self.rows.len() > u16::MAX as usize {
            return Err(Error::NamespaceDataTooLarge);
        }

        // `square_width` panics on such a header, which is not validated on decoding
        if dah.row_roots().len() > usize::from(u16::MAX) {
            bail_verification!(
                "data availability header has too many rows: {}",
                dah.row_roots().len()
            );
        }

        let row_idxs = (0..dah.square_width())
            .filter(|&row| dah.row_contains(row, id.namespace).unwrap_or(false))
            .collect::<Vec<_>>();

        if row_idxs.len() != self.rows.len() {
            bail_verification!(
                "expected {} rows, found {} rows",
                row_idxs.len(),
                self.rows.len()
            );
        }

        for (row, row_index) in self.rows.iter().zip(row_idxs) {
            let ns_row_id = RowNamespaceDataId::new(id.namespace, row_index, id.block_height())?;
            row.verify(ns_row_id, dah)?;
        }

        Ok(())
    }

    /// Recover namespace data from it's raw representation.
    pub fn from_raw(id: NamespaceDataId, namespace_data: Vec<RawRowNamespaceData>) -> Result<Self> {
        if namespace_data.len() > u16::MAX as usize {
            return Err(Error::NamespaceDataTooLarge);
        }

        let mut rows = Vec::with_capacity(namespace_data.len());

        for (row_index, raw_ns_data) in namespace_data.into_iter().enumerate() {
            let ns_row_id =
                RowNamespaceDataId::new(id.namespace, row_index as u16, id.block_height())?;
            let ns_data = RowNamespaceData::from_raw(ns_row_id, raw_ns_data)?;
            rows.push(ns_data);
        }

        Ok(NamespaceData::new(rows))
    }
}

impl NamespaceDataId {
    /// Create a new [`NamespaceDataId`] for given block and the [`Namespace`].
    ///
    /// # Errors
    ///
    /// This function will return an error if the block height is invalid.
    pub fn new(namespace: Namespace, block_height: u64) -> Result<Self> {
        Ok(Self {
            eds_id: EdsId::new(block_height)?,
            namespace,
        })
    }

    /// A height of the block which contains the shares.
    pub fn block_height(&self) -> u64 {
        self.eds_id.block_height()
    }

    /// A namespace of the [`Share`]s.
    ///
    /// [`Share`]: crate::Share
    pub fn namespace(&self) -> Namespace {
        self.namespace
    }

    /// Encode row namespace data id into the byte representation.
    pub fn encode(&self, bytes: &mut BytesMut) {
        bytes.reserve(NAMESPACE_DATA_ID_SIZE);
        self.eds_id.encode(bytes);
        bytes.put(self.namespace.as_bytes());
    }

    /// Decode namespace data id from the byte representation.
    pub fn decode(buffer: &[u8]) -> Result<Self> {
        if buffer.len() != NAMESPACE_DATA_ID_SIZE {
            return Err(Error::InvalidLength(buffer.len(), NAMESPACE_DATA_ID_SIZE));
        }

        let (eds_bytes, ns_bytes) = buffer.split_at(EDS_ID_SIZE);
        let eds_id = EdsId::decode(eds_bytes)?;
        let namespace = Namespace::from_raw(ns_bytes)?;

        Ok(Self { eds_id, namespace })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blob::Commitment;
    use crate::consts::appconsts;
    use crate::state::AccAddress;
    use crate::test_utils::{generate_dummy_eds, random_bytes};
    use crate::{Blob, ExtendedDataSquare};

    #[test]
    fn id_encode_decode() {
        let id = NamespaceDataId::new(Namespace::new_v0(&[1]).unwrap(), 64).unwrap();
        let mut bytes = BytesMut::new();
        id.encode(&mut bytes);

        // Size MUST be 37 by the spec.
        assert_eq!(bytes.len(), 37);
        assert_eq!(NamespaceDataId::decode(&bytes).unwrap(), id);
        NamespaceDataId::decode(&bytes[1..]).unwrap_err();
    }

    #[test]
    fn verify() {
        let eds = generate_dummy_eds(8);
        let dah = DataAvailabilityHeader::from_eds(&eds);
        let namespace = eds.share(1, 1).unwrap().namespace();
        let id = NamespaceDataId::new(namespace, 1).unwrap();
        let rows = eds
            .get_namespace_data(namespace, &dah, 1)
            .unwrap()
            .into_iter()
            .map(|(_, row)| row)
            .collect();
        let mut data = NamespaceData::new(rows);

        data.verify(id, &dah).unwrap();

        data.rows.pop();
        data.verify(id, &dah).unwrap_err();
    }

    #[test]
    fn verify_oversized_dah() {
        let roots = vec![vec![0; crate::nmt::NAMESPACED_HASH_SIZE]; usize::from(u16::MAX) + 1];
        let dah = DataAvailabilityHeader::try_from(
            celestia_proto::celestia::core::v1::da::DataAvailabilityHeader {
                row_roots: roots.clone(),
                column_roots: roots,
            },
        )
        .unwrap();
        let id = NamespaceDataId::new(Namespace::new_v0(&[1]).unwrap(), 1).unwrap();

        NamespaceData::new(vec![]).verify(id, &dah).unwrap_err();
    }

    /// Namespace data of the second of three namespaces in a square, spanning three rows.
    ///
    /// The namespace holds an unsigned blob of 3 shares, a padding share, signed
    /// blobs of 2 and 1 shares, and a share version 2 blob with its padding share.
    fn namespace_data_with_blobs() -> (
        NamespaceData,
        NamespaceDataId,
        DataAvailabilityHeader,
        Vec<Blob>,
    ) {
        let ns = |id| Namespace::const_v0([id; 10]);
        let blob = |ns, shares: usize, signer: Option<[u8; 20]>| {
            let len = appconsts::CONTINUATION_SPARSE_SHARE_CONTENT_SIZE * (shares - 1) + 1;
            Blob::new(ns, random_bytes(len), signer.map(Into::into)).unwrap()
        };
        // namespace padding has the share version of the blob preceding it
        let padding = |ns: Namespace, version: u8, amount| {
            let share = [
                ns.as_bytes(),
                &[(version << 1) | 1],
                &[0; appconsts::SHARE_SIZE - NS_SIZE - 1],
            ]
            .concat();
            vec![share; amount]
        };
        let to_raw = |blob: &Blob| -> Vec<_> {
            blob.to_shares()
                .unwrap()
                .iter()
                .map(Share::to_vec)
                .collect()
        };

        let fibre = {
            let data = random_bytes(36);
            let signer = Some(AccAddress::from([9; 20]));
            let version = appconsts::SHARE_VERSION_TWO;
            Blob {
                namespace: ns(2),
                commitment: Commitment::from_blob(ns(2), &data, version, signer.as_ref()).unwrap(),
                data,
                share_version: version,
                index: None,
                signer,
            }
        };

        let blobs = vec![
            blob(ns(2), 3, None),
            blob(ns(2), 2, Some([7; 20])),
            blob(ns(2), 1, Some([8; 20])),
            fibre,
        ];
        let ods = [
            to_raw(&blob(ns(1), 2, None)),
            to_raw(&blobs[0]),
            padding(ns(2), appconsts::SHARE_VERSION_ZERO, 1),
            to_raw(&blobs[1]),
            to_raw(&blobs[2]),
            to_raw(&blobs[3]),
            padding(ns(2), appconsts::SHARE_VERSION_TWO, 1),
            to_raw(&blob(ns(3), 2, None)),
            padding(Namespace::TAIL_PADDING, appconsts::SHARE_VERSION_ZERO, 3),
        ]
        .concat();

        let eds = ExtendedDataSquare::from_ods(ods).unwrap();
        let dah = DataAvailabilityHeader::from_eds(&eds);
        let id = NamespaceDataId::new(ns(2), 1).unwrap();
        let rows = eds
            .get_namespace_data(ns(2), &dah, 1)
            .unwrap()
            .into_iter()
            .map(|(_, row)| row)
            .collect();

        (NamespaceData::new(rows), id, dah, blobs)
    }

    #[test]
    fn verified_blobs_with_signers() {
        let (data, id, dah, blobs) = namespace_data_with_blobs();
        assert_eq!(data.rows().len(), 3);

        data.verify(id, &dah).unwrap();

        let sequences: Vec<_> = data.sequences().collect::<Result<_>>().unwrap();
        let ranges: Vec<_> = sequences.iter().map(|seq| seq.range.clone()).collect();
        assert_eq!(ranges, [0..3, 3..4, 4..6, 6..7, 7..8, 8..9]);

        let reconstructed: Vec<_> = sequences
            .into_iter()
            .filter(|seq| !seq.is_padding())
            .map(|seq| Blob::reconstruct(seq.shares).unwrap())
            .collect();
        assert_eq!(reconstructed, blobs);
        assert_eq!(reconstructed[0].signer, None);
        assert_eq!(reconstructed[1].signer, Some([7; 20].into()));
        assert_eq!(reconstructed[2].signer, Some([8; 20].into()));
        // a share version 2 blob comes out like any other, holding a commitment instead of the data
        assert_eq!(reconstructed[3].share_version, appconsts::SHARE_VERSION_TWO);
        assert_eq!(reconstructed[3].signer, Some([9; 20].into()));
        assert_eq!(reconstructed[3].data.len(), 36);
    }

    #[test]
    fn verify_incomplete_or_tampered() {
        let (data, id, dah, _) = namespace_data_with_blobs();

        let mut missing_row = data.clone();
        missing_row.rows.remove(0);
        missing_row.verify(id, &dah).unwrap_err();

        // the padding share
        let mut missing_share = data.clone();
        missing_share.rows[1].shares.remove(1);
        missing_share.verify(id, &dah).unwrap_err();

        // signer of the second blob
        let mut tampered_signer = data.clone();
        let share = &mut tampered_signer.rows[1].shares[2];
        assert_eq!(share.signer(), Some([7; 20].into()));
        share.as_mut()[NS_SIZE + 5] ^= 1;
        tampered_signer.verify(id, &dah).unwrap_err();
    }

    #[test]
    fn decode_namespaced_shares() {
        let get_shares_by_namespace_response = r#"[
          {
            "shares": [
              "AAAAAAAAAAAAAAAAAAAAAAAAAAAADCBNOWAP3dMBAAAAG/HyDKgAfpEKO/iy5h2g8mvKB+94cXpupUFl9QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
            ],
            "proof": {
              "start": 1,
              "end": 2,
              "nodes": [
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABFmTiyJVvgoyHdw7JGii/wyMfMbSdN3Nbi6Uj0Lcprk+",
                "/////////////////////////////////////////////////////////////////////////////0WE8jz9lbFjpXWj9v7/QgdAxYEqy4ew9TMdqil/UFZm"
              ],
              "leaf_hash": null,
              "is_max_namespace_ignored": true
            }
          }
        ]"#;

        let ns_shares: NamespaceData =
            serde_json::from_str(get_shares_by_namespace_response).unwrap();

        assert_eq!(ns_shares.rows()[0].shares.len(), 1);
        assert!(!ns_shares.rows()[0].proof.is_of_absence());
    }
}
