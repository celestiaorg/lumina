use bytes::{BufMut, BytesMut};
use celestia_proto::shwap::{
    Row as RawRow, RowNamespaceData as RawRowNamespaceData, Sample as RawSample,
};
use celestia_types::DataAvailabilityHeader;
use celestia_types::consts::appconsts::SHARE_SIZE;
use celestia_types::eds::{EdsId, ExtendedDataSquare};
use celestia_types::namespace_data::{NamespaceData, NamespaceDataId};
use celestia_types::nmt::NAMESPACED_HASH_SIZE;
use celestia_types::row::{Row, RowId};
use celestia_types::sample::{Sample, SampleId};
use integer_encoding::VarInt;
use prost::Message;
use std::fmt::Display;

type Result<T, E = CodecError> = std::result::Result<T, E>;

/// Headroom for one protobuf field tag and length varint.
const FIELD_OVERHEAD: usize = 16;

#[derive(Debug, thiserror::Error)]
pub(crate) enum CodecError {
    #[error("Request decode failed: {0}")]
    RequestDecode(String),
    #[error("Response decode failed: {0}")]
    ResponseDecode(String),
    #[error("Response verification failed: {0}")]
    ResponseVerification(String),
}

impl CodecError {
    #[allow(dead_code)]
    fn request_decode(s: impl Display) -> CodecError {
        CodecError::RequestDecode(s.to_string())
    }

    fn response_decode(s: impl Display) -> CodecError {
        CodecError::ResponseDecode(s.to_string())
    }

    fn response_verification(s: impl Display) -> CodecError {
        CodecError::ResponseVerification(s.to_string())
    }
}

pub(crate) trait RequestCodec: Send + Sized {
    fn encode(&self) -> Vec<u8>;

    #[allow(dead_code)]
    fn decode(raw_data: &[u8]) -> Result<Self>;
}

pub(crate) trait ResponseCodec: Send + Sized {
    type Request;

    #[allow(dead_code)]
    fn encode(&self) -> Vec<u8>;

    fn decode_and_verify(
        raw_data: &[u8],
        req: &Self::Request,
        dah: &DataAvailabilityHeader,
    ) -> Result<Self>;

    /// Upper bound on the size of an honest response for a square with this `dah`.
    fn max_response_size(dah: &DataAvailabilityHeader) -> usize;
}

fn ods_width(dah: &DataAvailabilityHeader) -> usize {
    usize::from(dah.square_width() / 2)
}

fn max_proof_size(dah: &DataAvailabilityHeader) -> usize {
    let levels = dah.square_width().checked_ilog2().unwrap_or(0) as usize + 1;
    // A range proof has at most 2 siblings per tree level.
    2 * levels * (NAMESPACED_HASH_SIZE + FIELD_OVERHEAD) + NAMESPACED_HASH_SIZE + 4 * FIELD_OVERHEAD
}

impl RequestCodec for RowId {
    fn encode(&self) -> Vec<u8> {
        let mut bytes = BytesMut::new();
        self.encode(&mut bytes);
        bytes.into()
    }

    fn decode(raw_data: &[u8]) -> Result<RowId> {
        RowId::decode(raw_data).map_err(CodecError::request_decode)
    }
}

impl ResponseCodec for Row {
    type Request = RowId;

    fn encode(&self) -> Vec<u8> {
        let raw = RawRow::from(self.clone());
        raw.encode_length_delimited_to_vec()
    }

    fn decode_and_verify(
        raw_data: &[u8],
        req: &RowId,
        dah: &DataAvailabilityHeader,
    ) -> Result<Row> {
        let raw_row =
            RawRow::decode_length_delimited(raw_data).map_err(CodecError::response_decode)?;

        if raw_row.shares_half.len() != ods_width(dah) {
            return Err(CodecError::response_decode(
                "Number of shares doesn't match square width",
            ));
        }

        if raw_row
            .shares_half
            .iter()
            .any(|share| share.data.len() != SHARE_SIZE)
        {
            return Err(CodecError::response_decode("Invalid share size"));
        }

        let row = Row::from_raw(req.to_owned(), raw_row).map_err(CodecError::response_decode)?;

        row.verify(req.to_owned(), dah)
            .map_err(CodecError::response_verification)?;

        Ok(row)
    }

    fn max_response_size(dah: &DataAvailabilityHeader) -> usize {
        ods_width(dah) * (SHARE_SIZE + 2 * FIELD_OVERHEAD) + 2 * FIELD_OVERHEAD
    }
}

impl RequestCodec for SampleId {
    fn encode(&self) -> Vec<u8> {
        let mut bytes = BytesMut::new();
        self.encode(&mut bytes);
        bytes.into()
    }

    fn decode(raw_data: &[u8]) -> Result<SampleId> {
        SampleId::decode(raw_data).map_err(CodecError::request_decode)
    }
}

impl ResponseCodec for Sample {
    type Request = SampleId;

    fn encode(&self) -> Vec<u8> {
        let raw = RawSample::from(self.clone());
        raw.encode_length_delimited_to_vec()
    }

    fn decode_and_verify(
        raw_data: &[u8],
        req: &SampleId,
        dah: &DataAvailabilityHeader,
    ) -> Result<Sample> {
        let raw_sample =
            RawSample::decode_length_delimited(raw_data).map_err(CodecError::response_decode)?;

        let sample =
            Sample::from_raw(req.to_owned(), raw_sample).map_err(CodecError::response_decode)?;

        sample
            .verify(req.to_owned(), dah)
            .map_err(CodecError::response_verification)?;

        Ok(sample)
    }

    fn max_response_size(dah: &DataAvailabilityHeader) -> usize {
        SHARE_SIZE + max_proof_size(dah) + 4 * FIELD_OVERHEAD
    }
}

impl RequestCodec for EdsId {
    fn encode(&self) -> Vec<u8> {
        let mut bytes = BytesMut::new();
        self.encode(&mut bytes);
        bytes.into()
    }

    fn decode(raw_data: &[u8]) -> Result<EdsId> {
        EdsId::decode(raw_data).map_err(CodecError::request_decode)
    }
}

impl ResponseCodec for ExtendedDataSquare {
    type Request = EdsId;

    fn encode(&self) -> Vec<u8> {
        let ods_width = self.square_width() / 2;
        let mut bytes =
            BytesMut::with_capacity(usize::from(ods_width) * usize::from(ods_width) * SHARE_SIZE);

        for row in 0..ods_width {
            for col in 0..ods_width {
                let share = self.share(row, col).expect("Invalid square_width");
                debug_assert!(!share.is_parity());
                bytes.put_slice(&share.data()[..]);
            }
        }

        bytes.into()
    }

    fn decode_and_verify(
        raw_data: &[u8],
        _req: &EdsId,
        dah: &DataAvailabilityHeader,
    ) -> Result<ExtendedDataSquare> {
        if raw_data.len() != Self::max_response_size(dah) {
            return Err(CodecError::response_decode(
                "Length of raw data doesn't match square width",
            ));
        }

        let mut ods_shares = Vec::with_capacity(raw_data.len() / SHARE_SIZE);

        for raw_share in raw_data.chunks(SHARE_SIZE) {
            ods_shares.push(raw_share.to_vec());
        }

        let eds = ExtendedDataSquare::from_ods(ods_shares).map_err(CodecError::response_decode)?;

        let computed_dah = DataAvailabilityHeader::from_eds(&eds);

        if &computed_dah != dah {
            return Err(CodecError::response_decode(
                "EDS verification failed: DAH missmatch",
            ));
        }

        Ok(eds)
    }

    fn max_response_size(dah: &DataAvailabilityHeader) -> usize {
        ods_width(dah) * ods_width(dah) * SHARE_SIZE
    }
}

impl RequestCodec for NamespaceDataId {
    fn encode(&self) -> Vec<u8> {
        let mut bytes = BytesMut::new();
        self.encode(&mut bytes);
        bytes.into()
    }

    fn decode(raw_data: &[u8]) -> Result<NamespaceDataId> {
        NamespaceDataId::decode(raw_data).map_err(CodecError::request_decode)
    }
}

impl ResponseCodec for NamespaceData {
    type Request = NamespaceDataId;

    fn encode(&self) -> Vec<u8> {
        let mut bytes = BytesMut::new();

        for row in self.rows() {
            let raw_row = RawRowNamespaceData::from(row.to_owned());

            let encoded_len = raw_row.encoded_len();
            let varint_len = encoded_len.required_space();
            bytes.reserve(varint_len + encoded_len);

            raw_row
                .encode_length_delimited(&mut bytes)
                .expect("need more capacity");
        }

        bytes.into()
    }

    fn decode_and_verify(
        mut raw_data: &[u8],
        req: &NamespaceDataId,
        dah: &DataAvailabilityHeader,
    ) -> Result<NamespaceData> {
        let mut raw_rows = Vec::new();

        while !raw_data.is_empty() {
            let raw_row = RawRowNamespaceData::decode_length_delimited(&mut raw_data)
                .map_err(CodecError::response_decode)?;

            raw_rows.push(raw_row);
        }

        let ns_data =
            NamespaceData::from_raw(*req, raw_rows).map_err(CodecError::response_decode)?;

        ns_data
            .verify(*req, dah)
            .map_err(CodecError::response_verification)?;

        Ok(ns_data)
    }

    fn max_response_size(dah: &DataAvailabilityHeader) -> usize {
        let ods_width = ods_width(dah);
        ods_width * ods_width * (SHARE_SIZE + 2 * FIELD_OVERHEAD)
            + ods_width * (max_proof_size(dah) + 2 * FIELD_OVERHEAD)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use celestia_proto::shwap::{Share as RawShare, row::HalfSide as RawHalfSide};
    use celestia_types::AxisType;
    use celestia_types::nmt::Namespace;
    use celestia_types::test_utils::{SquareEntry, generate_dummy_eds, generate_eds_with_layout};

    fn encode_raw_row(shares: &[Vec<u8>], half_side: RawHalfSide) -> Vec<u8> {
        RawRow {
            shares_half: shares
                .iter()
                .map(|data| RawShare { data: data.clone() })
                .collect(),
            half_side: half_side.into(),
        }
        .encode_length_delimited_to_vec()
    }

    #[test]
    fn row_accepts_both_halves() {
        let eds = generate_dummy_eds(8);
        let dah = DataAvailabilityHeader::from_eds(&eds);

        for index in 0..eds.square_width() {
            let id = RowId::new(index, 1).unwrap();
            let shares: Vec<_> = eds.row(index).unwrap().iter().map(|s| s.to_vec()).collect();
            let (left, right) = shares.split_at(4);

            for (half, side) in [(left, RawHalfSide::Left), (right, RawHalfSide::Right)] {
                let raw = encode_raw_row(half, side);
                let row = Row::decode_and_verify(&raw, &id, &dah).unwrap();
                assert_eq!(row.shares, eds.row(index).unwrap());
            }
        }
    }

    #[test]
    fn row_rejects_wrong_share_count() {
        let eds = generate_dummy_eds(8);
        let dah = DataAvailabilityHeader::from_eds(&eds);
        let id = RowId::new(0, 1).unwrap();
        let shares: Vec<_> = eds.row(0).unwrap().iter().map(|s| s.to_vec()).collect();

        for count in [2, 8] {
            let raw = encode_raw_row(&shares[..count], RawHalfSide::Left);
            assert!(matches!(
                Row::decode_and_verify(&raw, &id, &dah).unwrap_err(),
                CodecError::ResponseDecode(_)
            ));
        }
    }

    #[test]
    fn row_rejects_wrong_share_size() {
        let eds = generate_dummy_eds(8);
        let dah = DataAvailabilityHeader::from_eds(&eds);
        let id = RowId::new(0, 1).unwrap();
        let mut shares: Vec<_> = eds.row(0).unwrap()[..4]
            .iter()
            .map(|s| s.to_vec())
            .collect();
        shares[1].resize(2 * SHARE_SIZE, 0);

        let raw = encode_raw_row(&shares, RawHalfSide::Left);
        assert!(matches!(
            Row::decode_and_verify(&raw, &id, &dah).unwrap_err(),
            CodecError::ResponseDecode(_)
        ));
    }

    #[test]
    fn eds_roundtrip() {
        let eds = generate_dummy_eds(8);
        let dah = DataAvailabilityHeader::from_eds(&eds);
        let id = EdsId::new(1).unwrap();

        let raw = ResponseCodec::encode(&eds);
        let decoded = ExtendedDataSquare::decode_and_verify(&raw, &id, &dah).unwrap();
        assert_eq!(decoded, eds);
    }

    #[test]
    fn eds_rejects_wrong_width() {
        let dah = DataAvailabilityHeader::from_eds(&generate_dummy_eds(8));
        let id = EdsId::new(1).unwrap();

        for width in [4, 16] {
            let raw = ResponseCodec::encode(&generate_dummy_eds(width));
            assert!(matches!(
                ExtendedDataSquare::decode_and_verify(&raw, &id, &dah).unwrap_err(),
                CodecError::ResponseDecode(msg) if msg.contains("square width")
            ));
        }
    }

    #[test]
    fn responses_fit_max_size() {
        for width in [2, 4, 8, 16, 32, 64] {
            let ns = Namespace::const_v0([7; 10]);
            let ods_shares = (width / 2) * (width / 2);
            let (eds, _) = generate_eds_with_layout(width, &[SquareEntry::Blob(ns, ods_shares)]);
            let dah = DataAvailabilityHeader::from_eds(&eds);
            let square_width = eds.square_width();

            assert_eq!(
                ResponseCodec::encode(&eds).len(),
                ExtendedDataSquare::max_response_size(&dah)
            );

            for index in 0..square_width {
                let row = Row::new(index, &eds).unwrap();
                assert!(ResponseCodec::encode(&row).len() <= Row::max_response_size(&dah));

                for axis in [AxisType::Row, AxisType::Col] {
                    let col = square_width - 1 - index;
                    let sample = Sample::new(index, col, axis, &eds).unwrap();
                    assert!(
                        ResponseCodec::encode(&sample).len() <= Sample::max_response_size(&dah)
                    );
                }
            }

            assert_namespace_data_fits(&eds, &dah, ns);

            if width >= 4 {
                // An absent namespace between two that share a row needs absence proofs.
                let [lo, mid, hi] = [[1; 10], [2; 10], [3; 10]].map(Namespace::const_v0);
                let (eds, _) = generate_eds_with_layout(
                    width,
                    &[
                        SquareEntry::Blob(lo, ods_shares / 2 + 1),
                        SquareEntry::Blob(hi, ods_shares / 2 - 1),
                    ],
                );
                let dah = DataAvailabilityHeader::from_eds(&eds);
                assert_namespace_data_fits(&eds, &dah, mid);
            }
        }
    }

    fn assert_namespace_data_fits(
        eds: &ExtendedDataSquare,
        dah: &DataAvailabilityHeader,
        ns: Namespace,
    ) {
        let rows: Vec<_> = eds
            .get_namespace_data(ns, dah, 1)
            .unwrap()
            .into_iter()
            .map(|(_, row)| row)
            .collect();
        assert!(!rows.is_empty());
        let data = NamespaceData::new(rows);
        assert!(ResponseCodec::encode(&data).len() <= NamespaceData::max_response_size(dah));
    }
}
