#[cfg(feature = "serde")]
use crate::maybestd::vec::Vec;
use crate::maybestd::{cmp, fmt, marker::PhantomData};
use sha2::{Digest, Sha256};

use crate::simple_merkle::{error::RangeProofError, tree::MerkleHash};
/// The length of a hash in bytes
pub const HASH_LEN: usize = 32;
/// The default hasher. Currently sha256
pub type DefaultHasher = Sha256;

/// A domain separator indicating that a node is a leaf
pub const LEAF_DOMAIN_SEPARATOR: [u8; 1] = [0u8];
/// A domain separator indicating that a node is internal
pub const INTERNAL_NODE_DOMAIN_SEPARATOR: [u8; 1] = [1u8];

/// A sha256 hasher which also supports namespacing
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct NamespacedSha2Hasher<const NS_ID_SIZE: usize> {
    ignore_max_ns: bool,
    _data: PhantomData<[u8; NS_ID_SIZE]>,
}

impl<const NS_ID_SIZE: usize> NamespaceMerkleHasher<NS_ID_SIZE>
    for NamespacedSha2Hasher<NS_ID_SIZE>
{
    fn with_ignore_max_ns(ignore_max_ns: bool) -> Self {
        Self {
            ignore_max_ns,
            _data: PhantomData,
        }
    }

    fn ignores_max_ns(&self) -> bool {
        self.ignore_max_ns
    }

    fn hash_leaf_with_namespace(
        &self,
        data: &[u8],
        namespace: NamespaceId<NS_ID_SIZE>,
    ) -> <Self as MerkleHash>::Output {
        let mut output = NamespacedHash::with_min_and_max_ns(namespace, namespace);
        let mut hasher = Sha256::new_with_prefix(LEAF_DOMAIN_SEPARATOR);
        hasher.update(namespace.as_ref());
        hasher.update(data.as_ref());
        output.set_hash(hasher.finalize().as_ref());
        output
    }
}

// For tests, we add a default constructor which ignores the max namespace.
// For actual use, this default be set at the tree level, not the hasher level.
#[cfg(test)]
impl<const NS_ID_SIZE: usize> Default for NamespacedSha2Hasher<NS_ID_SIZE> {
    fn default() -> Self {
        Self {
            ignore_max_ns: true,
            _data: PhantomData,
        }
    }
}

/// An extension of [`MerkleHash`] indicating that the hasher is namespace aware. This allows for the creation of
/// namespaced merkle trees and namespaced merkle proofs.
pub trait NamespaceMerkleHasher<const NS_ID_SIZE: usize>: MerkleHash {
    /// Create a new hasher which ignores the max namespace
    fn with_ignore_max_ns(ignore_max_ns: bool) -> Self;
    /// Check whether the hasher ignores the max namespace
    fn ignores_max_ns(&self) -> bool;
    /// Hash the given data and namespace
    fn hash_leaf_with_namespace(
        &self,
        data: &[u8],
        namespace: NamespaceId<NS_ID_SIZE>,
    ) -> <Self as MerkleHash>::Output;
}

impl<const NS_ID_SIZE: usize> MerkleHash for NamespacedSha2Hasher<NS_ID_SIZE> {
    type Output = NamespacedHash<NS_ID_SIZE>;

    const EMPTY_ROOT: NamespacedHash<NS_ID_SIZE> = NamespacedHash {
        min_ns: NamespaceId([0; NS_ID_SIZE]),
        max_ns: NamespaceId([0; NS_ID_SIZE]),
        hash: [
            227, 176, 196, 66, 152, 252, 28, 20, 154, 251, 244, 200, 153, 111, 185, 36, 39, 174,
            65, 228, 100, 155, 147, 76, 164, 149, 153, 27, 120, 82, 184, 85,
        ],
    };

    fn hash_leaf(&self, data: &[u8]) -> Self::Output {
        let namespace_bytes = data[..NS_ID_SIZE].try_into().expect("Leaf of invalid size");
        let namespace = NamespaceId(namespace_bytes);

        let mut output = NamespacedHash::with_min_and_max_ns(namespace, namespace);
        let mut hasher = DefaultHasher::new_with_prefix(LEAF_DOMAIN_SEPARATOR);
        hasher.update(data.as_ref());
        output.set_hash(hasher.finalize().as_ref());
        output
    }

    fn hash_nodes(&self, left: &Self::Output, right: &Self::Output) -> Self::Output {
        self.try_hash_nodes(left, right)
            .expect("Invalid nodes: left max namespace must be <= right min namespace")
    }

    fn try_hash_nodes(
        &self,
        left: &Self::Output,
        right: &Self::Output,
    ) -> Result<Self::Output, RangeProofError> {
        if left.max_namespace() > right.min_namespace() {
            return Err(RangeProofError::MalformedTree);
        }
        let mut hasher = DefaultHasher::new_with_prefix(INTERNAL_NODE_DOMAIN_SEPARATOR);
        let max_nsid = NamespaceId::<NS_ID_SIZE>::max_id();

        let min_ns = cmp::min(left.min_namespace(), right.min_namespace());
        let max_ns = if self.ignore_max_ns && left.min_namespace() == max_nsid {
            max_nsid
        } else if self.ignore_max_ns && right.min_namespace() == max_nsid {
            left.max_namespace()
        } else {
            cmp::max(left.max_namespace(), right.max_namespace())
        };

        let mut output = NamespacedHash::with_min_and_max_ns(min_ns, max_ns);

        for node in [left, right] {
            hasher.update(node.min_ns.0);
            hasher.update(node.max_ns.0);
            hasher.update(node.hash);
        }

        output.set_hash(hasher.finalize().as_ref());
        Ok(output)
    }
}

/// A namespace identifier
#[derive(Debug, PartialEq, PartialOrd, Eq, Ord, Copy, Clone, Hash)]
#[cfg_attr(any(test, feature = "borsh"), derive(borsh::BorshSerialize))]
pub struct NamespaceId<const NS_ID_SIZE: usize>(pub [u8; NS_ID_SIZE]);

impl<const NS_ID_SIZE: usize> Default for NamespaceId<NS_ID_SIZE> {
    fn default() -> Self {
        Self([0; NS_ID_SIZE])
    }
}

impl<const NS_ID_SIZE: usize> NamespaceId<NS_ID_SIZE> {
    /// The maximum possible namespace id
    pub const MAX_ID: NamespaceId<NS_ID_SIZE> = NamespaceId([0xff; NS_ID_SIZE]);
    /// In celestia, 256 namespaces are reserved for "system" data. This is the maximum reserved namespace.
    pub const MAX_RESERVED_ID_ON_CELESTIA: NamespaceId<NS_ID_SIZE> = {
        let mut max_reserved = [0; NS_ID_SIZE];
        max_reserved[NS_ID_SIZE - 1] = 255;
        Self(max_reserved)
    };

    /// Returns maximum possible namespace id
    pub const fn max_id() -> Self {
        Self::MAX_ID
    }

    /// Indicates whether the namespace is reserved for system data on Celestia.
    pub fn is_reserved_on_celestia(&self) -> bool {
        self <= &Self::MAX_RESERVED_ID_ON_CELESTIA
    }
}

impl<const NS_ID_SIZE: usize> AsRef<[u8]> for NamespaceId<NS_ID_SIZE> {
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

/// An error indicating that a namespace is invalid
#[derive(Debug, PartialEq, Copy, Clone)]
pub struct InvalidNamespace;

impl fmt::Display for InvalidNamespace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("InvalidNamespace")
    }
}

#[cfg(feature = "std")]
impl std::error::Error for InvalidNamespace {}

impl<const NS_ID_SIZE: usize> TryFrom<&[u8]> for NamespaceId<NS_ID_SIZE> {
    type Error = InvalidNamespace;

    fn try_from(value: &[u8]) -> Result<Self, Self::Error> {
        if value.len() != NS_ID_SIZE {
            return Err(InvalidNamespace);
        }
        Ok(Self(value.try_into().unwrap()))
    }
}

/// A hash of some data, together with a namespace range
#[derive(Debug, PartialEq, Clone, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(any(test, feature = "borsh"), derive(borsh::BorshSerialize))]
pub struct NamespacedHash<const NS_ID_SIZE: usize> {
    min_ns: NamespaceId<NS_ID_SIZE>,
    max_ns: NamespaceId<NS_ID_SIZE>,
    hash: [u8; HASH_LEN],
}

#[cfg(any(test, feature = "borsh"))]
impl<const NS_ID_SIZE: usize> borsh::BorshDeserialize for NamespacedHash<NS_ID_SIZE> {
    fn deserialize_reader<R: borsh::io::Read>(reader: &mut R) -> borsh::io::Result<Self> {
        let mut min_ns = NamespaceId([0u8; NS_ID_SIZE]);
        reader.read_exact(&mut min_ns.0)?;

        let mut max_ns = NamespaceId([0u8; NS_ID_SIZE]);
        reader.read_exact(&mut max_ns.0)?;

        let mut hash = [0u8; HASH_LEN];
        reader.read_exact(&mut hash)?;

        Ok(NamespacedHash {
            min_ns,
            max_ns,
            hash,
        })
    }
}

#[cfg(feature = "serde")]
impl<const NS_ID_SIZE: usize> serde::Serialize for NamespacedHash<NS_ID_SIZE> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeTuple;
        let mut seq = serializer.serialize_tuple(NamespacedHash::<NS_ID_SIZE>::size())?;
        for byte in self.iter() {
            seq.serialize_element(&byte)?;
        }
        seq.end()
    }
}

#[cfg(feature = "serde")]
impl<'de, const NS_ID_SIZE: usize> serde::Deserialize<'de> for NamespacedHash<NS_ID_SIZE> {
    fn deserialize<D>(deserializer: D) -> Result<Self, <D as serde::Deserializer<'de>>::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct ArrayVisitor<T, const NS_ID_SIZE: usize> {
            element: PhantomData<[T; NS_ID_SIZE]>,
        }

        impl<'de, T, const NS_ID_SIZE: usize> serde::de::Visitor<'de> for ArrayVisitor<T, NS_ID_SIZE>
        where
            T: Default + Copy + serde::Deserialize<'de>,
        {
            type Value = NamespacedHash<NS_ID_SIZE>;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str(&crate::maybestd::format!(
                    "an array of length {}",
                    NamespacedHash::<NS_ID_SIZE>::size()
                ))
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                let seq: Vec<u8> = (0..NamespacedHash::<NS_ID_SIZE>::size())
                    .map(|i| {
                        seq.next_element()?
                            .ok_or_else(|| serde::de::Error::invalid_length(i, &self))
                    })
                    .collect::<Result<_, _>>()?;
                let ns_hash = seq
                    .as_slice()
                    .try_into()
                    .map_err(|e: InvalidNamespacedHash| {
                        serde::de::Error::custom(crate::maybestd::string::ToString::to_string(&e))
                    })?;
                Ok(ns_hash)
            }
        }

        let visitor = ArrayVisitor {
            element: PhantomData::<[u8; NS_ID_SIZE]>,
        };

        deserializer.deserialize_tuple(NamespacedHash::<NS_ID_SIZE>::size(), visitor)
    }
}

impl<const NS_ID_SIZE: usize> Default for NamespacedHash<NS_ID_SIZE> {
    fn default() -> Self {
        Self {
            min_ns: NamespaceId::default(),
            max_ns: NamespaceId::default(),
            hash: [0u8; HASH_LEN],
        }
    }
}

impl<const NS_ID_SIZE: usize> NamespacedHash<NS_ID_SIZE> {
    /// Returns the size of the hash in bytes
    pub const fn size() -> usize {
        2 * NS_ID_SIZE + HASH_LEN
    }

    /// Construct a new namespaced hash from the provided components
    pub const fn new(
        min_ns: NamespaceId<NS_ID_SIZE>,
        max_ns: NamespaceId<NS_ID_SIZE>,
        hash: [u8; HASH_LEN],
    ) -> Self {
        Self {
            min_ns,
            max_ns,
            hash,
        }
    }

    /// Construct a namespaced hash with the provided namespace range and the zero hash
    pub fn with_min_and_max_ns(
        min_ns: NamespaceId<NS_ID_SIZE>,
        max_ns: NamespaceId<NS_ID_SIZE>,
    ) -> Self {
        Self {
            min_ns,
            max_ns,
            ..Default::default()
        }
    }

    /// Returns the min namespace id of the hash
    pub fn min_namespace(&self) -> NamespaceId<NS_ID_SIZE> {
        self.min_ns
    }

    /// Returns the max namespace id of the hash
    pub fn max_namespace(&self) -> NamespaceId<NS_ID_SIZE> {
        self.max_ns
    }

    /// Returns the hash without the namespace range
    pub fn hash(&self) -> [u8; HASH_LEN] {
        self.hash
    }

    fn set_hash(&mut self, new_hash: &[u8; HASH_LEN]) {
        self.hash.copy_from_slice(new_hash)
    }

    /// Check if the given hash includes the provided namespace under the given hasher
    pub fn contains<M: NamespaceMerkleHasher<NS_ID_SIZE, Output = Self>>(
        &self,
        namespace: NamespaceId<NS_ID_SIZE>,
    ) -> bool {
        self.min_namespace() <= namespace
            && self.max_namespace() >= namespace
            && !self.is_empty_root::<M>()
    }

    /// Check if the hash is the empty root under the given hasher
    pub fn is_empty_root<M: NamespaceMerkleHasher<NS_ID_SIZE, Output = Self>>(&self) -> bool {
        self == &M::EMPTY_ROOT
    }

    /// Returns an iterator of the bytes of the namespaced hash
    pub fn iter(&self) -> impl Iterator<Item = u8> {
        self.min_ns
            .0
            .into_iter()
            .chain(self.max_ns.0)
            .chain(self.hash)
    }
}

/// The error returned when failing to convert a slice to a namespaced hash
#[derive(Debug, PartialEq, Copy, Clone)]
pub struct InvalidNamespacedHash;

impl fmt::Display for InvalidNamespacedHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("InvalidNamespacedHash")
    }
}
#[cfg(feature = "std")]
impl std::error::Error for InvalidNamespacedHash {}

impl<const NS_ID_SIZE: usize> TryFrom<&[u8]> for NamespacedHash<NS_ID_SIZE> {
    type Error = InvalidNamespacedHash;

    fn try_from(value: &[u8]) -> Result<Self, Self::Error> {
        if value.len() != NamespacedHash::<NS_ID_SIZE>::size() {
            return Err(InvalidNamespacedHash);
        }
        Ok(Self {
            min_ns: value[..NS_ID_SIZE].try_into().unwrap(),
            max_ns: value[NS_ID_SIZE..2 * NS_ID_SIZE].try_into().unwrap(),
            hash: value[2 * NS_ID_SIZE..].try_into().unwrap(),
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::simple_merkle::db::LeafWithHash;
    use crate::simple_merkle::tree::MerkleHash;
    use crate::{
        InvalidNamespace, InvalidNamespacedHash, NamespaceId, NamespaceMerkleHasher,
        NamespacedHash, NamespacedSha2Hasher,
    };
    use borsh::de::BorshDeserialize;

    #[test]
    fn test_namespaced_hash_borsh() {
        let hash = NamespacedHash::<8>::try_from([8u8; 48].as_ref()).unwrap();

        let serialized = borsh::to_vec(&hash).expect("Serialization to vec must succeed");

        let got =
            NamespacedHash::deserialize(&mut &serialized[..]).expect("serialized hash is correct");

        assert_eq!(got, hash);
    }

    #[cfg(feature = "serde")]
    #[test]
    fn test_namespaced_hash_serde_json() {
        let hash = NamespacedHash::<8>::try_from([8u8; 48].as_ref()).unwrap();

        let serialized = serde_json::to_vec(&hash).expect("Serialization to vec must succeed");

        let got: NamespacedHash<8> =
            serde_json::from_slice(&serialized[..]).expect("serialized hash is correct");

        assert_eq!(got, hash);
    }

    #[cfg(feature = "serde")]
    #[test]
    fn test_namespaced_hash_serde_postcard() {
        use crate::maybestd::vec::Vec;

        let hash = NamespacedHash::<8>::try_from([8u8; 48].as_ref()).unwrap();

        let serialized: Vec<u8> =
            postcard::to_allocvec(&hash).expect("Serialization to vec must succeed");
        let got: NamespacedHash<8> =
            postcard::from_bytes(&serialized[..]).expect("serialized hash is correct");

        assert_eq!(got, hash);
    }

    // Port of Go's TestComputeNsRange:
    // https://github.com/celestiaorg/nmt/blob/a94d705f3ec953f848cfcfb0cc048c0e690f00d8/hasher_test.go#L794-L899
    #[test]
    fn test_hash_nodes_namespace_range() {
        const MAX: u8 = 0xff;
        // (ignore_max_ns, left min, left max, right min, right max, expected min, expected max)
        let cases = [
            (true, MAX, MAX, MAX, MAX, MAX, MAX),
            (true, 0x00, MAX, MAX, MAX, 0x00, MAX),
            (true, 0x00, 0x01, MAX, MAX, 0x00, 0x01),
            (true, 0x00, 0x01, 0x02, MAX, 0x00, MAX),
            (true, 0x00, 0x01, 0x02, 0x03, 0x00, 0x03),
            (false, MAX, MAX, MAX, MAX, MAX, MAX),
            (false, 0x00, MAX, MAX, MAX, 0x00, MAX),
            (false, 0x00, 0x01, MAX, MAX, 0x00, MAX),
            (false, 0x00, 0x01, 0x02, MAX, 0x00, MAX),
            (false, 0x00, 0x01, 0x02, 0x03, 0x00, 0x03),
        ];
        let node = |min: u8, max: u8| {
            NamespacedHash::<1>::with_min_and_max_ns(NamespaceId([min]), NamespaceId([max]))
        };

        for (ignore_max_ns, l_min, l_max, r_min, r_max, min, max) in cases {
            let hasher = NamespacedSha2Hasher::<1>::with_ignore_max_ns(ignore_max_ns);
            let parent = hasher.hash_nodes(&node(l_min, l_max), &node(r_min, r_max));
            assert_eq!(parent.min_namespace(), NamespaceId([min]));
            assert_eq!(parent.max_namespace(), NamespaceId([max]));
        }
    }

    #[test]
    fn test_hash_leaf_reads_namespace_prefix() {
        let namespace = NamespaceId([7u8; 8]);
        let data = b"leaf data";
        let prefixed = [namespace.as_ref(), data].concat();

        for ignore_max_ns in [true, false] {
            let hasher = NamespacedSha2Hasher::<8>::with_ignore_max_ns(ignore_max_ns);
            let expected = hasher.hash_leaf_with_namespace(data, namespace);
            assert_eq!(hasher.hash_leaf(&prefixed), expected);
            assert_eq!(
                LeafWithHash::<NamespacedSha2Hasher<8>>::new_with_namespace(
                    data.to_vec(),
                    namespace,
                    ignore_max_ns
                )
                .hash(),
                &expected
            );
        }
        let leaf = LeafWithHash::<NamespacedSha2Hasher<8>>::new(prefixed.clone());
        assert_eq!(leaf.data(), prefixed);
        assert_eq!(
            leaf.hash(),
            &NamespacedSha2Hasher::<8>::default().hash_leaf_with_namespace(data, namespace)
        );
    }

    #[test]
    fn test_is_reserved_on_celestia() {
        assert!(NamespaceId::<29>::default().is_reserved_on_celestia());
        assert!(NamespaceId::<29>::MAX_RESERVED_ID_ON_CELESTIA.is_reserved_on_celestia());

        // MAX_RESERVED_ID_ON_CELESTIA is 0x00..00FF, so the first unreserved ID is 0x00..0100
        let mut first_unreserved = NamespaceId::<29>::MAX_RESERVED_ID_ON_CELESTIA;
        first_unreserved.0[27] = 1;
        first_unreserved.0[28] = 0;
        assert!(!first_unreserved.is_reserved_on_celestia());
        assert!(!NamespaceId::<29>::max_id().is_reserved_on_celestia());
    }

    #[test]
    fn test_try_from_rejects_wrong_length() {
        for len in [7, 9] {
            assert_eq!(
                NamespaceId::<8>::try_from(&[0u8; 9][..len]),
                Err(InvalidNamespace)
            );
        }
        for len in [47, 49] {
            assert_eq!(
                NamespacedHash::<8>::try_from(&[0u8; 49][..len]),
                Err(InvalidNamespacedHash)
            );
        }
        assert_eq!(InvalidNamespace.to_string(), "InvalidNamespace");
        assert_eq!(InvalidNamespacedHash.to_string(), "InvalidNamespacedHash");
    }

    #[cfg(feature = "serde")]
    #[test]
    fn test_namespaced_hash_serde_json_rejects_short_array() {
        let short = serde_json::to_vec(&[8u8; 47][..]).unwrap();

        let err = serde_json::from_slice::<NamespacedHash<8>>(&short).unwrap_err();
        assert!(
            err.to_string()
                .contains("invalid length 47, expected an array of length 48"),
            "{err}"
        );
    }
}
