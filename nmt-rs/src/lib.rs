#![cfg_attr(not(feature = "std"), no_std)]
#![deny(missing_docs)]
//! This crate implements a Namespaced Merkle Tree compatible with <https://github.com/celestiaorg/nmt>. To quote from their documentation:
//!
//! > A Namespaced Merkle Tree is an ordered Merkle tree that uses a modified hash function so that each node in the tree
//! > includes the range of namespaces of the messages in all of the descendants of each node. The leafs in the tree are
//! > ordered by the namespace identifiers of the messages. In a namespaced Merkle tree, each non-leaf node in the tree contains
//! > the lowest and highest namespace identifiers found in all the leaf nodes that are descendants of the non-leaf node, in addition
//! > to the hash of the concatenation of the children of the node. This enables Merkle inclusion proofs to be created that prove to
//! > a verifier that all the elements of the tree for a specific namespace have been included in a Merkle inclusion proof.
//! >
//! > The concept was first introduced by [@musalbas](https://github.com/musalbas) in the [LazyLedger academic paper](https://arxiv.org/abs/1905.09274).
//!
//! This implementation was developed independently by [Sovereign Labs](https://www.sovereign.xyz/), and is not endorsed by the Celestia foundation.

#[cfg(not(feature = "std"))]
extern crate alloc;

mod maybestd {
    #[cfg(not(feature = "std"))]
    pub use alloc::{boxed, vec};
    #[cfg(all(not(feature = "std"), feature = "serde"))]
    pub use alloc::{format, string};
    #[cfg(not(feature = "std"))]
    pub use core::{cmp, fmt, marker, mem, ops};
    #[cfg(feature = "std")]
    pub use std::{boxed, cmp, fmt, marker, mem, ops, vec};
    #[cfg(all(feature = "std", feature = "serde"))]
    pub use std::{format, string};
}

use crate::maybestd::{ops::Range, vec::Vec};

pub use nmt_proof::NamespaceProof;
use simple_merkle::{
    db::LeafWithHash,
    error::RangeProofError,
    proof::Proof,
    tree::{MerkleHash, MerkleTree},
    utils::compute_num_left_siblings,
};

mod namespaced_hash;
pub use namespaced_hash::*;

mod tendermint_hash;
pub use tendermint_hash::*;

pub mod nmt_proof;
pub mod simple_merkle;

const CELESTIA_NS_ID_SIZE: usize = 29;
/// A namespaced merkle tree as used in Celestia. Uses a sha256 hasher and 29 byte namespace IDs.
pub type CelestiaNmt =
    NamespaceMerkleTree<NamespacedSha2Hasher<CELESTIA_NS_ID_SIZE>, CELESTIA_NS_ID_SIZE>;

/// Checks, for each side of a range, whether the proof shows that no leaf of the range's boundary namespace lies
/// beyond it. Must only be called after the range proof has been verified: verification ensures `siblings`
/// holds exactly one left sibling per set bit of `leaves_start_idx`.
fn check_proof_completeness<const NS_ID_SIZE: usize>(
    siblings: &[NamespacedHash<NS_ID_SIZE>],
    leaves_start_idx: usize,
    first_leaf_min_ns: NamespaceId<NS_ID_SIZE>,
    last_leaf_max_ns: NamespaceId<NS_ID_SIZE>,
) -> RangeCompleteness {
    let num_left_siblings = compute_num_left_siblings(leaves_start_idx);
    let left = num_left_siblings == 0
        || siblings[num_left_siblings - 1].max_namespace() < first_leaf_min_ns;
    let right = siblings.len() == num_left_siblings
        || siblings[num_left_siblings].min_namespace() > last_leaf_max_ns;
    RangeCompleteness { left, right }
}

/// A namespaced merkle tree, implemented as a wrapper around a simple merkle tree.
pub struct NamespaceMerkleTree<M: MerkleHash, const NS_ID_SIZE: usize> {
    /// Each namespace in the tree with the index of its first leaf, in namespace order.
    namespace_starts: Vec<(NamespaceId<NS_ID_SIZE>, usize)>,
    highest_ns: NamespaceId<NS_ID_SIZE>,
    inner: MerkleTree<M>,
}

impl<M, const NS_ID_SIZE: usize> NamespaceMerkleTree<M, NS_ID_SIZE>
where
    M: NamespaceMerkleHasher<NS_ID_SIZE, Output = NamespacedHash<NS_ID_SIZE>> + Default,
{
    /// Creates a new tree with the default hasher
    pub fn new() -> Self {
        Default::default()
    }
}

impl<M, const NS_ID_SIZE: usize> NamespaceMerkleTree<M, NS_ID_SIZE>
where
    M: NamespaceMerkleHasher<NS_ID_SIZE, Output = NamespacedHash<NS_ID_SIZE>>,
{
    /// Creates a new nmt with the provided hasher
    pub fn with_hasher(hasher: M) -> Self {
        Self {
            namespace_starts: Default::default(),
            highest_ns: NamespaceId([0u8; NS_ID_SIZE]),
            inner: MerkleTree::<M>::with_hasher(hasher),
        }
    }

    fn ignore_max_ns(&self) -> bool {
        self.inner.hasher().ignores_max_ns()
    }

    /// Adds a leaf to the namespaced merkle tree. Leaves must be pushed in namespace order.
    pub fn push_leaf(
        &mut self,
        raw_data: &[u8],
        namespace: NamespaceId<NS_ID_SIZE>,
    ) -> Result<(), &'static str> {
        // Force leaves to be pushed in order
        if namespace < self.highest_ns {
            return Err("Leaves' namespaces should be inserted in ascending order");
        }
        let leaf = LeafWithHash::with_namespace_and_hasher(
            raw_data.to_vec(),
            namespace,
            self.inner.hasher(),
        );
        self.highest_ns = namespace;
        self.inner.push_leaf_with_hash(leaf);
        // Leaves are pushed in namespace order, so a new namespace can only follow the last one
        if self.namespace_starts.last().map(|(ns, _)| ns) != Some(&namespace) {
            self.namespace_starts
                .push((namespace, self.leaves().len() - 1));
        }
        Ok(())
    }

    /// Returns the range of leaves in the given namespace, which is empty if the namespace has no
    /// leaves. In that case, the range starts at the index the namespace would be inserted at.
    fn namespace_range(&self, namespace: NamespaceId<NS_ID_SIZE>) -> Range<usize> {
        let start_of = |idx: usize| {
            self.namespace_starts
                .get(idx)
                .map_or(self.leaves().len(), |&(_, start)| start)
        };
        let first = self
            .namespace_starts
            .partition_point(|(ns, _)| *ns < namespace);
        let end = self
            .namespace_starts
            .partition_point(|(ns, _)| *ns <= namespace);
        start_of(first)..start_of(end)
    }

    /// Returns the root of the tree, computing it if necessary. Repeated calls return a cached root.
    pub fn root(&mut self) -> NamespacedHash<NS_ID_SIZE> {
        self.inner.root()
    }

    /// Checks a given range proof
    fn check_range_proof(
        &self,
        root: &NamespacedHash<NS_ID_SIZE>,
        leaves: &[NamespacedHash<NS_ID_SIZE>],
        proof: &[NamespacedHash<NS_ID_SIZE>],
        leaves_start_idx: usize,
    ) -> Result<RangeProofType, RangeProofError> {
        // As an optimization, the internal call doesn't recurse into subtrees of size smaller than 2
        // so we need to ensure that the root has size 2 or greater.
        match leaves.len() {
            0 => {
                if root == &M::EMPTY_ROOT && proof.is_empty() {
                    return Ok(RangeProofType::Complete);
                }
                return Err(RangeProofError::NoLeavesProvided);
            }
            1 if proof.is_empty() => {
                if &leaves[0] == root && leaves_start_idx == 0 {
                    return Ok(RangeProofType::Complete);
                }
                return Err(RangeProofError::TreeDoesNotContainLeaf);
            }
            _ => {}
        };

        // Check that the leaf hashes are well-formed
        for hash in proof.iter() {
            if hash.min_namespace() > hash.max_namespace() {
                return Err(RangeProofError::MalformedTree);
            }
        }

        // The inner check ensures the proof contains every left sibling, which the completeness check relies on
        self.inner
            .check_range_proof(root, leaves, proof, leaves_start_idx)?;

        let completeness = check_proof_completeness(
            proof,
            leaves_start_idx,
            leaves[0].min_namespace(),
            leaves
                .last()
                .expect("leaves has already been checked to be non-empty")
                .max_namespace(),
        );
        if completeness.left && completeness.right {
            Ok(RangeProofType::Complete)
        } else {
            Ok(RangeProofType::Partial)
        }
    }

    /// Creates a range proof providing the sibling hashes required to show that a set of values really does occur in
    /// the merkle tree at some half-open range of indices. Intermediate hashes are identified by an in-order traversal
    /// and are returned in that same order. Panics if the range to prove is larger than the tree's leaf array.
    ///
    /// Example: consider the following merkle tree with leaves [C, D, E, F]
    /// ```ascii
    ///          root
    ///        /      \
    ///       A        B
    ///      / \      /  \
    ///     C   D    E    F
    ///
    /// ```
    ///
    /// A range proof of build_range_proof(1..3) would return the vector [C, F], since those two hashes, together
    /// with the two leaves in the range, are sufficient to reconstruct the tree
    pub fn build_range_proof(&mut self, leaf_range: Range<usize>) -> Proof<M> {
        self.inner.build_range_proof(leaf_range)
    }

    /// Fetch a range of leaves from the tree, along with a proof of their inclusion.
    pub fn get_range_with_proof(
        &mut self,
        leaf_range: Range<usize>,
    ) -> (Vec<Vec<u8>>, NamespaceProof<M, NS_ID_SIZE>) {
        let (leaves, proof) = self.inner.get_range_with_proof(leaf_range);
        (
            leaves,
            NamespaceProof::PresenceProof {
                proof,
                ignore_max_ns: self.ignore_max_ns(),
            },
        )
    }

    /// Get the leaf at a given index in the tree, along with a proof of its inclusion.
    pub fn get_index_with_proof(&mut self, idx: usize) -> (Vec<u8>, Proof<M>) {
        self.inner.get_index_with_proof(idx)
    }

    /// Get an entire namespace from the tree, along with an inclusion proof for that range.
    ///
    /// When the tree ignores the max namespace and also contains other namespaces, the max namespace
    /// lies outside the root's namespace range. Its leaves are still returned, but the proof is an empty
    /// absence proof which only verifies against no leaves: leaves of the max namespace can't be proven
    /// to be complete. Use [`NamespaceMerkleTree::get_range_with_proof`] and
    /// [`NamespaceProof::verify_range`] to prove their inclusion instead.
    pub fn get_namespace_with_proof(
        &mut self,
        namespace: NamespaceId<NS_ID_SIZE>,
    ) -> (Vec<Vec<u8>>, NamespaceProof<M, NS_ID_SIZE>) {
        let leaves = self.inner.get_leaves(self.namespace_range(namespace));

        (leaves, self.get_namespace_proof(namespace))
    }

    /// Return all the leaves from the tree.
    pub fn leaves(&self) -> &[LeafWithHash<M>] {
        self.inner.leaves()
    }

    /// Get a proof for the given namespace.
    pub fn get_namespace_proof(
        &mut self,
        namespace: NamespaceId<NS_ID_SIZE>,
    ) -> NamespaceProof<M, NS_ID_SIZE> {
        // If the namespace is outside the range covered by the root, we're done
        if !self.root().contains::<M>(namespace) {
            return NamespaceProof::AbsenceProof {
                proof: Default::default(),
                ignore_max_ns: self.ignore_max_ns(),
                leaf: None,
            };
        }

        // If the namespace has data, just look up that namespace range and prove it by index
        let leaf_range = self.namespace_range(namespace);
        if !leaf_range.is_empty() {
            return NamespaceProof::PresenceProof {
                proof: self.inner.build_range_proof(leaf_range),
                ignore_max_ns: self.ignore_max_ns(),
            };
        }

        // Otherwise, the namespace is within the range covered by the tree, but doesn't actually exist.
        // To prove this, we can prove that for some index `i`, leaves[i-1].namespace() < namespace < leaves[i].namespace().
        // Since a range proof for the range [i, i+1) includes the namespaced hash of the left sibling
        // of the leaf i, which must include the namespace of the leaf i-1, then
        // proving this range is sufficient to establish that the namespace doesn't exist.
        // The empty range starts where the namespace would be inserted, which is the index of the leaf we want to prove.
        let idx = leaf_range.start;

        let proof = self.build_range_proof(idx..idx + 1);

        let mut proof = NamespaceProof::PresenceProof {
            proof,
            ignore_max_ns: self.ignore_max_ns(),
        };
        proof.convert_to_absence_proof(self.inner.leaves()[idx].hash().clone());
        proof
    }

    fn verify_namespace(
        &self,
        root: &NamespacedHash<NS_ID_SIZE>,
        raw_leaves: &[impl AsRef<[u8]>],
        namespace: NamespaceId<NS_ID_SIZE>,
        proof: &NamespaceProof<M, NS_ID_SIZE>,
    ) -> Result<(), RangeProofError> {
        // The empty tree can only be proven by an empty proof with no leaves
        if root.is_empty_root::<M>() {
            if proof.is_empty_proof() && raw_leaves.is_empty() {
                return Ok(());
            }
            return Err(RangeProofError::MalformedProof(
                "the empty tree must be proven by an empty proof with no leaves",
            ));
        }

        match proof {
            NamespaceProof::AbsenceProof { leaf, .. } => {
                // Check that they haven't provided an absence proof for a non-empty namespace
                if !raw_leaves.is_empty() {
                    return Err(RangeProofError::MalformedProof(
                        "provided an absence proof for a non-empty namespace",
                    ));
                }
                // A namespace outside the range covered by the root is absent by definition
                if !root.contains::<M>(namespace) {
                    if proof.is_empty_proof() {
                        return Ok(());
                    }
                    return Err(RangeProofError::MalformedProof(
                        "absence proof for a namespace outside the root's range must be empty",
                    ));
                }
                let leaf = leaf.clone().ok_or(RangeProofError::MalformedProof(
                    "Absence proof was inside tree range but did not contain a leaf",
                ))?;
                // Check that the proof covers exactly the provided leaf
                if proof.start_idx().checked_add(1) != Some(proof.end_idx()) {
                    return Err(RangeProofError::MalformedProof(
                        "absence proof must cover exactly one leaf",
                    ));
                }
                // Check that the provided namespace actually precedes the leaf
                if namespace >= leaf.min_namespace() {
                    return Err(RangeProofError::MalformedProof(
                        "provided leaf must have namespace greater than the namespace which is being proven absent",
                    ));
                }
                // Check that the root is real, which also ensures the proof contains every left sibling
                self.inner.check_range_proof(
                    root,
                    &[leaf],
                    proof.siblings(),
                    proof.start_idx() as usize,
                )?;
                // Then, check that the namespace actually follows the closest sibling
                if let Some(rightmost_left_sibling) = proof.rightmost_left_sibling()
                    && rightmost_left_sibling.max_namespace() >= namespace
                {
                    return Err(RangeProofError::MalformedProof(
                        "proven namespace must be greater than the namespace of the rightmost left sibling",
                    ));
                }
            }
            NamespaceProof::PresenceProof { .. } => {
                if !root.contains::<M>(namespace) {
                    return Err(RangeProofError::TreeDoesNotContainLeaf);
                }
                let leaf_hashes: Vec<NamespacedHash<NS_ID_SIZE>> = raw_leaves
                    .iter()
                    .map(|data| {
                        self.inner
                            .hasher()
                            .hash_leaf_with_namespace(data.as_ref(), namespace)
                    })
                    .collect();
                let proof_type = self.check_range_proof(
                    root,
                    &leaf_hashes,
                    proof.siblings(),
                    proof.start_idx() as usize,
                )?;
                if proof_type == RangeProofType::Partial {
                    return Err(RangeProofError::MissingLeaf);
                }
            }
        }
        Ok(())
    }
}

impl<M, const NS_ID_SIZE: usize> Default for NamespaceMerkleTree<M, NS_ID_SIZE>
where
    M: MerkleHash + Default,
{
    fn default() -> Self {
        Self {
            namespace_starts: Default::default(),
            highest_ns: NamespaceId::default(),
            inner: Default::default(),
        }
    }
}

/// Indicates whether the proof includes all leaves from every namespace it covers.
#[derive(Debug, PartialEq, Clone, Copy)]
pub enum RangeProofType {
    /// A range proof over a single namespace is complete if it includes all the leaves
    /// in that namespace. A range proof over several namespaces is complete if all
    /// individual namespaces are complete.
    Complete,
    /// A range proof over a single namespace is partial if it omits at least one leaf from that namespace.
    /// A range proof over several namespaces is partial if it includes at least one namespace that is partial.
    ///
    /// Note that (since ranges are contiguous) only the first or last namespace covered by a range proof may be partial.
    Partial,
}

/// Whether a verified range of leaves from a single namespace is complete on each side, i.e. whether the proof shows
/// that no leaf of that namespace exists in the tree to the left or to the right of the range.
///
/// Returned by [`NamespaceProof::verify_range_completeness`], which doesn't report the completeness of a range in
/// the max namespace when the tree ignores the max namespace.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct RangeCompleteness {
    /// No leaf of the namespace lies to the left of the range.
    pub left: bool,
    /// No leaf of the namespace lies to the right of the range.
    ///
    /// When the tree ignores the max namespace, a right sibling made only of max namespace leaves counts as
    /// complete. For a Celestia EDS row, this means that no more leaves of the namespace exist in this row,
    /// not that the namespace ends in the block.
    pub right: bool,
}

#[cfg(test)]
mod tests {
    use crate::NamespaceMerkleHasher;
    use crate::maybestd::vec::Vec;
    use crate::simple_merkle::error::RangeProofError;
    use crate::{
        CELESTIA_NS_ID_SIZE, NamespaceMerkleTree, NamespacedHash, RangeCompleteness,
        RangeProofType,
        namespaced_hash::{NamespaceId, NamespacedSha2Hasher},
        nmt_proof::NamespaceProof,
        simple_merkle::proof::Proof,
    };

    type DefaultNmt<const NS_ID_SIZE: usize> =
        NamespaceMerkleTree<NamespacedSha2Hasher<NS_ID_SIZE>, NS_ID_SIZE>;

    fn ns_id_from_u64<const NS_ID_SIZE: usize>(val: u64) -> NamespaceId<NS_ID_SIZE> {
        // make sure the namespace id can hold the provided value
        assert!(NS_ID_SIZE >= 8);
        let mut namespace = NamespaceId::default();
        namespace.0[NS_ID_SIZE - 8..].copy_from_slice(&val.to_be_bytes());
        namespace
    }

    /// Builds a tree from provided namespace ids
    fn tree_from_namespace_ids<const NS_ID_SIZE: usize>(
        ns_ids: impl AsRef<[u64]>,
    ) -> DefaultNmt<NS_ID_SIZE> {
        let mut tree = DefaultNmt::new();
        for (i, &ns_id) in ns_ids.as_ref().iter().enumerate() {
            let data = format!("leaf_{i}");
            let namespace = ns_id_from_u64(ns_id);
            tree.push_leaf(data.as_bytes(), namespace)
                .expect("Failed to push the leaf");
        }
        tree
    }

    fn tree_from_one_namespace<const NS_ID_SIZE: usize>(
        leaves: u64,
        namespace: u64,
    ) -> DefaultNmt<NS_ID_SIZE> {
        let mut tree = DefaultNmt::new();
        let namespace = ns_id_from_u64(namespace);
        for i in 0..leaves {
            let data = format!("leaf_{i}");
            tree.push_leaf(data.as_bytes(), namespace)
                .expect("Failed to push the leaf");
        }
        tree
    }

    /// Builds a tree with N leaves
    fn tree_with_n_leaves<const NS_ID_SIZE: usize>(n: usize) -> DefaultNmt<NS_ID_SIZE> {
        tree_from_namespace_ids((0..n as u64).collect::<Vec<_>>())
    }

    #[test]
    fn test_absence_proof_leaf_advances_the_namespace() {
        let mut tree = tree_from_namespace_ids::<8>(&[1, 2, 3, 4, 6, 7, 8, 9]);
        let namespace = ns_id_from_u64(5);
        let proof = tree.get_namespace_proof(namespace);
        let no_leaves: &[&[u8]] = &[];

        proof
            .verify_complete_namespace(&tree.root(), no_leaves, namespace)
            .unwrap();

        let NamespaceProof::AbsenceProof {
            leaf: Some(leaf), ..
        } = proof
        else {
            unreachable!();
        };

        // https://github.com/celestiaorg/nmt/blob/master/docs/spec/nmt.md#verification-of-nmt-absence-proof
        assert!(leaf.min_namespace() > namespace);
    }

    #[test]
    fn test_absence_proof_return_err_if_leaf_doesnt_follow_rightmost_left_sibling() {
        let mut tree = tree_from_namespace_ids::<8>(&[1, 2, 3, 4, 6, 7, 8, 9]);
        let namespace = ns_id_from_u64(5);
        let proof = tree.get_namespace_proof(namespace);
        let no_leaves: &[&[u8]] = &[];

        for i in [3, 4, 6, 7] {
            let mut proof = proof.clone();
            let NamespaceProof::AbsenceProof { leaf, .. } = &mut proof else {
                unreachable!();
            };
            let data = format!("leaf_{i}").as_bytes().to_vec();
            *leaf = Some(
                NamespacedSha2Hasher::default().hash_leaf_with_namespace(&data, ns_id_from_u64(i)),
            );
            proof
                .verify_complete_namespace(&tree.root(), no_leaves, ns_id_from_u64(2))
                .unwrap_err();
        }
    }

    #[test]
    fn test_absence_proof_doesnt_include_leaf_if_namespace_is_out_of_root_ns_range() {
        let mut tree = tree_from_namespace_ids::<8>(&[2, 3, 4, 5]);
        for namespace in [1, 6] {
            let namespace = ns_id_from_u64(namespace);
            let proof = tree.get_namespace_proof(namespace);

            proof
                .clone()
                .verify_complete_namespace(&tree.root(), &Vec::<Vec<u8>>::new(), namespace)
                .unwrap();

            assert!(matches!(
                proof,
                NamespaceProof::AbsenceProof { leaf: None, .. }
            ));
        }
    }

    #[test]
    fn test_absence_proof_rejected_for_other_namespaces() {
        let mut tree = tree_from_namespace_ids::<8>(&[1, 2, 3, 4, 6, 7, 8, 9]);
        let root = tree.root();
        // A valid absence proof for namespace 5, built around the leaf of namespace 6
        let proof = tree.get_namespace_proof(ns_id_from_u64(5));
        let no_leaves: &[&[u8]] = &[];

        // A present namespace preceding the leaf is caught by the rightmost left sibling
        assert_eq!(
            proof.verify_complete_namespace(&root, no_leaves, ns_id_from_u64(3)),
            Err(RangeProofError::MalformedProof(
                "proven namespace must be greater than the namespace of the rightmost left sibling"
            ))
        );
        // The proof's leaf must have a namespace greater than the one being proven absent
        for namespace in [6, 7] {
            assert_eq!(
                proof.verify_complete_namespace(&root, no_leaves, ns_id_from_u64(namespace)),
                Err(RangeProofError::MalformedProof(
                    "provided leaf must have namespace greater than the namespace which is being proven absent"
                ))
            );
        }
        // Namespaces outside the root's range must be proven absent by an empty proof
        for namespace in [0, 10] {
            assert_eq!(
                proof.verify_complete_namespace(&root, no_leaves, ns_id_from_u64(namespace)),
                Err(RangeProofError::MalformedProof(
                    "absence proof for a namespace outside the root's range must be empty"
                ))
            );
        }
    }

    #[test]
    fn test_presence_proof_rejected_for_namespace_outside_root() {
        let mut tree = tree_from_namespace_ids::<8>(&[1, 2, 3, 4]);
        let root = tree.root();
        let (leaves, proof) = tree.get_range_with_proof(0..1);

        assert_eq!(
            proof.verify_complete_namespace(&root, &leaves, ns_id_from_u64(5)),
            Err(RangeProofError::TreeDoesNotContainLeaf)
        );
    }

    #[test]
    fn test_proof_with_unordered_sibling_namespaces_is_rejected() {
        let mut tree = tree_from_namespace_ids::<8>(&[1, 2, 3, 4]);
        let root = tree.root();
        let (leaves, mut proof) = tree.get_range_with_proof(0..1);
        let NamespaceProof::PresenceProof { proof: inner, .. } = &mut proof else {
            unreachable!();
        };
        inner.siblings[0] =
            NamespacedHash::with_min_and_max_ns(ns_id_from_u64(3), ns_id_from_u64(2));

        assert_eq!(
            proof.verify_complete_namespace(&root, &leaves, ns_id_from_u64(1)),
            Err(RangeProofError::MalformedTree)
        );
    }

    #[test]
    fn test_absence_proof_cannot_be_used_as_range_proof() {
        let mut tree = tree_from_namespace_ids::<8>(&[1, 2, 3, 4, 6, 7, 8, 9]);
        let root = tree.root();
        let namespace = ns_id_from_u64(5);
        let proof = tree.get_namespace_proof(namespace);
        let no_leaves: &[&[u8]] = &[];

        assert_eq!(
            proof.verify_range(&root, no_leaves, namespace),
            Err(RangeProofError::MalformedProof(
                "Cannot prove that a partial namespace is absent"
            ))
        );
        assert_eq!(
            proof.narrow_range(no_leaves, no_leaves, namespace),
            Err(RangeProofError::MalformedProof(
                "Cannot narrow the range of an absence proof"
            ))
        );

        // Converting an absence proof again leaves it untouched
        let mut converted = proof.clone();
        converted.convert_to_absence_proof(tree.leaves()[0].hash().clone());
        assert_eq!(converted, proof);
    }

    #[test]
    fn test_namespace_proof_edge_siblings() {
        let mut tree = tree_with_n_leaves::<8>(8);
        let leaf_hash = |tree: &DefaultNmt<8>, i: usize| tree.leaves()[i].hash().clone();

        let (_, first) = tree.get_range_with_proof(0..1);
        assert_eq!(first.rightmost_left_sibling(), None);
        assert_eq!(first.leftmost_right_sibling(), Some(&leaf_hash(&tree, 1)));

        let (_, last) = tree.get_range_with_proof(7..8);
        assert_eq!(last.rightmost_left_sibling(), Some(&leaf_hash(&tree, 6)));
        assert_eq!(last.leftmost_right_sibling(), None);

        let (_, all) = tree.get_range_with_proof(0..8);
        assert_eq!(all.rightmost_left_sibling(), None);
        assert_eq!(all.leftmost_right_sibling(), None);
    }

    #[test]
    fn test_get_index_with_proof() {
        let mut tree = tree_with_n_leaves::<8>(5);
        let root = tree.root();
        for idx in 0..5 {
            let (data, proof) = tree.get_index_with_proof(idx);
            assert_eq!(data, format!("leaf_{idx}").as_bytes());
            let leaf_hash = tree.leaves()[idx].hash().clone();
            assert_eq!(
                tree.check_range_proof(&root, &[leaf_hash], proof.siblings(), idx),
                Ok(RangeProofType::Complete)
            );
        }
    }

    #[test]
    fn test_push_leaf_rejects_decreasing_namespace() {
        let mut tree = tree_from_namespace_ids::<8>(&[1, 3]);
        assert!(tree.push_leaf(b"leaf", ns_id_from_u64(2)).is_err());
        assert!(tree.push_leaf(b"leaf", ns_id_from_u64(3)).is_ok());
        assert_eq!(tree.leaves().len(), 3);
    }

    #[test]
    fn test_wrong_amount_of_leaves() {
        let mut tree = tree_from_namespace_ids::<8>(&[1, 2, 2, 2, 3, 4, 5, 6]);
        let namespace = ns_id_from_u64(2);
        let proof = tree.get_namespace_proof(namespace);

        let leaves = [b"leaf_1", b"leaf_2", b"leaf_3", b"leaf_4"];

        for leaves in [&leaves[..], &leaves[..2]] {
            proof
                .verify_complete_namespace(&tree.root(), leaves, namespace)
                .unwrap_err();
            proof
                .verify_range(&tree.root(), leaves, namespace)
                .unwrap_err();
        }

        proof
            .verify_complete_namespace(&tree.root(), &leaves[..3], namespace)
            .unwrap();
        proof
            .verify_range(&tree.root(), &leaves[..3], namespace)
            .unwrap();
    }

    /// Builds a tree with n leaves, and then creates and checks proofs of all
    /// valid ranges.
    fn test_range_proof_roundtrip_with_n_leaves<const NS_ID_SIZE: usize>(n: usize) {
        let mut tree = tree_with_n_leaves::<NS_ID_SIZE>(n);
        let root = tree.root();
        for i in 1..=n {
            for j in 0..=i {
                let proof = tree.build_range_proof(j..i);
                let leaf_hashes: Vec<_> = tree.leaves()[j..i]
                    .iter()
                    .map(|l| l.hash().clone())
                    .collect();
                let res = tree.check_range_proof(&root, &leaf_hashes, proof.siblings(), j);
                if i != j {
                    assert!(res.is_ok());
                    assert_eq!(res.unwrap(), RangeProofType::Complete)
                } else {
                    // Cannot prove the empty range!
                    assert!(res.is_err())
                }
            }
        }
        test_min_and_max_ns_against(&mut tree)
    }

    #[test]
    fn test_range_proof_roundtrip() {
        for x in 0..20 {
            test_range_proof_roundtrip_with_n_leaves::<8>(x);
            test_range_proof_roundtrip_with_n_leaves::<17>(x);
            test_range_proof_roundtrip_with_n_leaves::<24>(x);
            test_range_proof_roundtrip_with_n_leaves::<CELESTIA_NS_ID_SIZE>(x);
            test_range_proof_roundtrip_with_n_leaves::<32>(x);
        }
    }

    fn test_range_proof_narrowing_within_namespace<const NS_ID_SIZE: usize>(n: usize) {
        let ns_id = 4;
        let mut tree = tree_from_one_namespace::<NS_ID_SIZE>(n as u64, ns_id); // since there's a single namespace, the actual ID shouldn't matter
        let root = tree.root();
        for i in 1..=n {
            for j in 0..=i {
                let proof_nmt = NamespaceProof::PresenceProof {
                    proof: tree.build_range_proof(j..i),
                    ignore_max_ns: tree.ignore_max_ns(),
                };
                for k in (j + 1)..=i {
                    for l in j..=k {
                        let left_leaf_datas: Vec<_> =
                            tree.leaves()[j..l].iter().map(|l| l.data()).collect();
                        let right_leaf_datas: Vec<_> =
                            tree.leaves()[k..i].iter().map(|l| l.data()).collect();
                        let narrowed_proof_nmt = proof_nmt.narrow_range(
                            &left_leaf_datas,
                            &right_leaf_datas,
                            ns_id_from_u64(ns_id),
                        );
                        if k == l {
                            // Cannot prove the empty range!
                            assert!(narrowed_proof_nmt.is_err());
                            assert_eq!(
                                narrowed_proof_nmt.unwrap_err(),
                                RangeProofError::NoLeavesProvided
                            );
                            continue;
                        } else {
                            assert!(narrowed_proof_nmt.is_ok());
                        }
                        let narrowed_proof = narrowed_proof_nmt.unwrap();
                        let new_leaves: Vec<_> = tree.leaves()[l..k]
                            .iter()
                            .map(|l| l.hash().clone())
                            .collect();
                        tree.check_range_proof(&root, &new_leaves, narrowed_proof.siblings(), l)
                            .unwrap();
                    }
                }
            }
        }
        test_min_and_max_ns_against(&mut tree)
    }

    #[test]
    fn test_range_proof_narrowing_nmt() {
        for x in 0..20 {
            test_range_proof_narrowing_within_namespace::<8>(x);
            test_range_proof_narrowing_within_namespace::<17>(x);
            test_range_proof_narrowing_within_namespace::<24>(x);
            test_range_proof_narrowing_within_namespace::<CELESTIA_NS_ID_SIZE>(x);
            test_range_proof_narrowing_within_namespace::<32>(x);
        }
    }

    /// Builds a tree with n leaves, and then creates and checks proofs of all valid
    /// ranges, and attempts to narrow every proof and re-check it for the narrowed range
    fn test_range_proof_narrowing_with_n_leaves<const NS_ID_SIZE: usize>(n: usize) {
        let mut tree = tree_with_n_leaves::<NS_ID_SIZE>(n);
        let root = tree.root();
        for i in 1..=n {
            for j in 0..=i {
                let proof = tree.build_range_proof(j..i);
                for k in (j + 1)..=i {
                    for l in j..=k {
                        let left_hashes: Vec<_> = tree.leaves()[j..l]
                            .iter()
                            .map(|l| l.hash().clone())
                            .collect();
                        let right_hashes: Vec<_> = tree.leaves()[k..i]
                            .iter()
                            .map(|l| l.hash().clone())
                            .collect();
                        let narrowed_proof_simple = proof.narrow_range_with_hasher(
                            &left_hashes,
                            &right_hashes,
                            NamespacedSha2Hasher::with_ignore_max_ns(tree.ignore_max_ns()),
                        );
                        if k == l {
                            // Cannot prove the empty range!
                            assert!(narrowed_proof_simple.is_err());
                            assert_eq!(
                                narrowed_proof_simple.unwrap_err(),
                                RangeProofError::NoLeavesProvided
                            );
                            continue;
                        } else {
                            assert!(narrowed_proof_simple.is_ok());
                        }
                        let narrowed_proof = narrowed_proof_simple.unwrap();
                        let new_leaves: Vec<_> = tree.leaves()[l..k]
                            .iter()
                            .map(|l| l.hash().clone())
                            .collect();
                        tree.check_range_proof(&root, &new_leaves, narrowed_proof.siblings(), l)
                            .unwrap();
                    }
                }
            }
        }
        test_min_and_max_ns_against(&mut tree)
    }

    #[test]
    fn test_range_proof_narrowing_simple() {
        for x in 0..20 {
            test_range_proof_narrowing_with_n_leaves::<8>(x);
            test_range_proof_narrowing_with_n_leaves::<17>(x);
            test_range_proof_narrowing_with_n_leaves::<24>(x);
            test_range_proof_narrowing_with_n_leaves::<CELESTIA_NS_ID_SIZE>(x);
            test_range_proof_narrowing_with_n_leaves::<32>(x);
        }
    }

    #[test]
    fn test_range_proof_narrowing_is_logarithmic_in_claimed_range() {
        use crate::TmSha2Hasher;
        use crate::simple_merkle::proof::Proof;

        // Found by fuzzing: narrowing used to visit every leaf of the claimed range, which
        // took minutes for a proof claiming 2^32 leaves
        let proof = Proof::<TmSha2Hasher> {
            siblings: Vec::new(),
            range: 0..u32::MAX,
        };
        let narrowed = proof
            .narrow_range_with_hasher(&[], &[], TmSha2Hasher::new())
            .unwrap();
        assert!(narrowed.siblings.is_empty());
    }

    fn test_completeness_check_impl<const NS_ID_SIZE: usize>() {
        // Build a tree with 32 leaves spread evenly across 8 namespaces
        let mut tree = DefaultNmt::<NS_ID_SIZE>::new();
        for x in 0..32 {
            let namespace = ns_id_from_u64(x / 4);
            let _ = tree.push_leaf(x.to_be_bytes().as_ref(), namespace);
        }
        let root = tree.root();
        let leaf_hashes: Vec<_> = tree.leaves().iter().map(|x| x.hash().clone()).collect();

        // For each potential range of size four, build and check a range proof
        for i in 0..=28 {
            let leaf_range = i..i + 4;
            let proof = tree.build_range_proof(leaf_range.clone());

            let result =
                tree.check_range_proof(&root, &leaf_hashes[leaf_range], proof.siblings(), i);
            assert!(result.is_ok());

            // We've set up our tree to have four leaves in each namespace, so a
            // range of leaves covers a complete namespace only if and only if the start index
            // is divisible by four
            let should_be_complete = (i % 4) == 0;
            if should_be_complete {
                assert_eq!(result, Ok(RangeProofType::Complete))
            } else {
                assert_eq!(result, Ok(RangeProofType::Partial))
            }
        }
        for nid in 0..100u64 {
            let namespace = ns_id_from_u64(nid);
            let (leaves, proof) = tree.get_namespace_with_proof(namespace);

            let pf = proof.verify_complete_namespace(&root, &leaves, namespace);
            assert!(pf.is_ok());
        }
    }

    #[test]
    fn test_completeness_check() {
        test_completeness_check_impl::<8>();
        test_completeness_check_impl::<17>();
        test_completeness_check_impl::<24>();
        test_completeness_check_impl::<CELESTIA_NS_ID_SIZE>();
        test_completeness_check_impl::<32>();
    }

    // Try building and checking a proof of the min namespace, and the max namespace.
    // Then, add a node to the max namespace and check the max again.
    fn test_min_and_max_ns_against<const NS_ID_SIZE: usize>(tree: &mut DefaultNmt<NS_ID_SIZE>) {
        let root = tree.root();
        let min_namespace = NamespaceId([0; NS_ID_SIZE]);
        let max_namespace = NamespaceId([0xff; NS_ID_SIZE]);
        let (leaves, proof) = tree.get_namespace_with_proof(min_namespace);
        assert!(
            proof
                .verify_complete_namespace(&root, &leaves, min_namespace)
                .is_ok()
        );

        let (leaves, proof) = tree.get_namespace_with_proof(max_namespace);
        assert!(
            proof
                .verify_complete_namespace(&root, &leaves, max_namespace)
                .is_ok()
        );

        tree.push_leaf(b"some_leaf", max_namespace)
            .expect("can always push max namespace");

        let root = tree.root();
        let (leaves, proof) = tree.get_namespace_with_proof(max_namespace);
        if root.contains::<NamespacedSha2Hasher<NS_ID_SIZE>>(max_namespace) {
            // The tree contains only max namespace leaves, so the root's namespace range covers them
            assert!(
                proof
                    .verify_complete_namespace(&root, &leaves, max_namespace)
                    .is_ok()
            );
        } else {
            // The max namespace is ignored when computing the root's namespace range, so its leaves
            // can't be proven: only an empty proof with no leaves verifies, matching celestiaorg/nmt.
            assert!(proof.is_empty_proof());
            assert!(
                proof
                    .verify_complete_namespace(&root, &leaves, max_namespace)
                    .is_err()
            );
            assert!(
                proof
                    .verify_complete_namespace(&root, &[] as &[&[u8]], max_namespace)
                    .is_ok()
            );
        }
    }

    fn test_namespace_verification_impl<const NS_ID_SIZE: usize>() {
        let mut tree = DefaultNmt::<NS_ID_SIZE>::new();
        // Put a bunch of data in the tree
        for x in 0..33 {
            // Ensure that some namespaces are skipped, including the zero namespace
            let namespace = ns_id_from_u64(((x / 5) * 3) + 1);
            let _ = tree.push_leaf(x.to_be_bytes().as_ref(), namespace);
        }
        let root = tree.root();
        let raw_leaves: Vec<Vec<u8>> = tree.leaves().iter().map(|x| x.data().to_vec()).collect();

        // Build proofs for each range that's actually included, and check that the range can be retrieved correctly
        let namespaces: Vec<_> = tree.namespace_starts.iter().map(|(ns, _)| *ns).collect();
        for namespace in namespaces {
            let range = tree.namespace_range(namespace);
            let proof = tree.build_range_proof(range.clone());
            assert!(!range.is_empty());

            let proof = NamespaceProof::PresenceProof {
                proof,
                ignore_max_ns: true,
            };

            assert!(
                tree.verify_namespace(&root, &raw_leaves[range.clone()], namespace, &proof)
                    .is_ok()
            );
        }

        // Build and check proofs for a bunch of namespaces, including some that are present and some that are absent.
        for nid in 0..100u64 {
            let namespace = ns_id_from_u64(nid);
            let (leaves, proof) = tree.get_namespace_with_proof(namespace);
            let pf = proof.verify_complete_namespace(&root, &leaves, namespace);
            assert!(pf.is_ok());
        }

        test_min_and_max_ns_against(&mut tree)
    }

    #[test]
    fn test_namespace_verification() {
        test_namespace_verification_impl::<8>();
        test_namespace_verification_impl::<17>();
        test_namespace_verification_impl::<24>();
        test_namespace_verification_impl::<CELESTIA_NS_ID_SIZE>();
        test_namespace_verification_impl::<32>();
    }

    fn range_completeness(
        ns_ids: &[u64],
        range: core::ops::Range<usize>,
        namespace: u64,
    ) -> Result<RangeCompleteness, RangeProofError> {
        let mut tree = tree_from_namespace_ids::<8>(ns_ids);
        let (leaves, proof) = tree.get_range_with_proof(range);
        proof.verify_range_completeness(&tree.root(), &leaves, ns_id_from_u64(namespace))
    }

    #[test]
    fn test_range_completeness() {
        let max = u64::MAX;
        // (leaf namespaces, proven range, range namespace, left complete, right complete)
        type Case<'a> = (&'a [u64], core::ops::Range<usize>, u64, bool, bool);
        let cases: &[Case] = &[
            // both sides complete, partial left, partial right
            (&[1, 2, 2, 2, 3], 1..4, 2, true, true),
            (&[1, 2, 2, 2, 3], 2..4, 2, false, true),
            (&[1, 2, 2, 2, 3], 1..3, 2, true, false),
            // partial on both sides
            (&[1, 2, 2, 2, 2, 3], 2..4, 2, false, false),
            // range starting at index 0
            (&[2, 2, 3, 4], 0..2, 2, true, true),
            (&[2, 2, 3, 4], 0..1, 2, true, false),
            // range ending at the last leaf
            (&[1, 2, 3, 3], 3..4, 3, false, true),
            (&[1, 2, 3, 3], 2..4, 3, true, true),
            // single leaf tree, whose proof is empty
            (&[5], 0..1, 5, true, true),
            // max namespace leaves to the right of the range are ignored
            (&[1, 2, 2, max, max, max], 1..3, 2, true, true),
            (&[1, 2, 2, 2, max, max], 1..3, 2, true, false),
        ];
        for (ns_ids, range, namespace, left, right) in cases {
            assert_eq!(
                range_completeness(ns_ids, range.clone(), *namespace),
                Ok(RangeCompleteness {
                    left: *left,
                    right: *right
                }),
                "ns_ids: {ns_ids:?}, range: {range:?}"
            );
        }
    }

    #[test]
    fn test_range_completeness_rejects_max_namespace_when_ignored() {
        let max = u64::MAX;
        let namespace = ns_id_from_u64(max);

        // The left sibling of 2..4 covers a leaf of namespace 1 and a leaf of the max namespace. Since the max
        // namespace is ignored, its namespace range is 1..=1, which hides the max namespace leaf at index 1.
        let mut tree = tree_from_namespace_ids::<8>([1, max, max, max]);
        let (leaves, proof) = tree.get_range_with_proof(2..4);
        assert_eq!(
            proof.rightmost_left_sibling().unwrap().max_namespace(),
            ns_id_from_u64(1)
        );
        proof
            .verify_range(&tree.root(), &leaves, namespace)
            .unwrap();
        assert!(matches!(
            proof.verify_range_completeness(&tree.root(), &leaves, namespace),
            Err(RangeProofError::MalformedProof(_))
        ));

        // The max namespace is rejected whatever the shape of the tree
        for (ns_ids, range) in [
            (&[1, 2, 2, max, max, max][..], 3..4),
            (&[1, 2, 2, max, max, max][..], 3..6),
            (&[max, max][..], 0..2),
        ] {
            assert!(
                matches!(
                    range_completeness(ns_ids, range.clone(), max),
                    Err(RangeProofError::MalformedProof(_))
                ),
                "ns_ids: {ns_ids:?}, range: {range:?}"
            );
        }
    }

    #[test]
    fn test_range_completeness_of_max_namespace_when_not_ignored() {
        let max = u64::MAX;
        let namespace = ns_id_from_u64(max);
        let mut tree = NamespaceMerkleTree::<NamespacedSha2Hasher<8>, 8>::with_hasher(
            NamespacedSha2Hasher::with_ignore_max_ns(false),
        );
        for (i, ns_id) in [1, max, max, max].into_iter().enumerate() {
            let data = format!("leaf_{i}");
            tree.push_leaf(data.as_bytes(), ns_id_from_u64(ns_id))
                .unwrap();
        }
        let root = tree.root();

        // (proven range, left complete, right complete)
        for (range, left, right) in [(2..4, false, true), (1..4, true, true), (1..3, true, false)] {
            let (leaves, proof) = tree.get_range_with_proof(range.clone());
            assert_eq!(
                proof.verify_range_completeness(&root, &leaves, namespace),
                Ok(RangeCompleteness { left, right }),
                "range: {range:?}"
            );
        }
    }

    #[test]
    fn test_range_completeness_rejects_flipped_ignore_max_ns() {
        let max = u64::MAX;
        let namespace = ns_id_from_u64(max);
        let mut tree = tree_from_namespace_ids::<8>([1, max, max, max]);
        let root = tree.root();

        // Claiming that the tree does not ignore the max namespace doesn't get around the rejection:
        // the recomputed root then covers the max namespace, which the real root does not.
        let (leaves, mut proof) = tree.get_range_with_proof(2..4);
        let NamespaceProof::PresenceProof { ignore_max_ns, .. } = &mut proof else {
            unreachable!();
        };
        *ignore_max_ns = false;
        assert_eq!(
            proof.verify_range_completeness(&root, &leaves, namespace),
            Err(RangeProofError::InvalidRoot)
        );
    }

    #[test]
    fn test_range_completeness_single_leaf_proof_is_empty() {
        let mut tree = tree_from_namespace_ids::<8>([5]);
        let (_, proof) = tree.get_range_with_proof(0..1);
        assert!(proof.siblings().is_empty());
    }

    #[test]
    fn test_range_completeness_rejects_tampered_sibling_bounds() {
        let mut tree = tree_from_namespace_ids::<8>([1, 2, 2, 2, 3]);
        let root = tree.root();
        let namespace = ns_id_from_u64(2);

        // Range 2..4 is partial on the left: its rightmost left sibling covers leaves 0..2, in namespaces 1..=2.
        // Range 1..3 is partial on the right: its leftmost right sibling is leaf 3, in namespace 2.
        // Narrow the namespace range of that sibling as if it held no leaf of namespace 2.
        for (range, sibling_idx, (min_ns, max_ns)) in [(2..4, 0, (1, 1)), (1..3, 1, (3, 3))] {
            let (leaves, mut proof) = tree.get_range_with_proof(range);
            let NamespaceProof::PresenceProof { proof: inner, .. } = &mut proof else {
                unreachable!();
            };
            let sibling = &mut inner.siblings[sibling_idx];
            assert!(sibling.min_namespace() <= namespace && namespace <= sibling.max_namespace());
            *sibling = NamespacedHash::new(
                ns_id_from_u64(min_ns),
                ns_id_from_u64(max_ns),
                sibling.hash(),
            );

            assert_eq!(
                proof.verify_range_completeness(&root, &leaves, namespace),
                Err(RangeProofError::InvalidRoot)
            );
            assert_eq!(
                proof.verify_range(&root, &leaves, namespace),
                Err(RangeProofError::InvalidRoot)
            );
        }
    }

    #[test]
    fn test_range_completeness_rejects_absence_and_empty_proofs() {
        let mut tree = tree_from_namespace_ids::<8>([1, 2, 4]);
        let namespace = ns_id_from_u64(3);
        let proof = tree.get_namespace_proof(namespace);
        assert!(proof.is_of_absence());
        let leaf: &[&[u8]] = &[b"leaf_2"];
        assert!(matches!(
            proof.verify_range_completeness(&tree.root(), leaf, namespace),
            Err(RangeProofError::MalformedProof(_))
        ));

        // An empty range verifies against the empty root, but its completeness is not reported
        let mut empty = DefaultNmt::<8>::new();
        let proof = NamespaceProof::<NamespacedSha2Hasher<8>, 8>::PresenceProof {
            proof: Proof {
                siblings: Vec::new(),
                range: core::ops::Range { start: 7, end: 3 },
            },
            ignore_max_ns: true,
        };
        let no_leaves: &[&[u8]] = &[];
        proof
            .verify_range(&empty.root(), no_leaves, namespace)
            .unwrap();
        assert_eq!(
            proof.verify_range_completeness(&empty.root(), no_leaves, namespace),
            Err(RangeProofError::NoLeavesProvided)
        );
    }

    #[test]
    fn compilation_test_nmt_is_send() {
        fn is_send<T: Send>(_t: T) {}

        is_send(DefaultNmt::<1>::new());
    }

    #[test]
    fn compilation_test_nmt_is_sync() {
        fn is_sync<T: Sync>(_t: T) {}

        is_sync(DefaultNmt::<1>::new());
    }

    #[cfg(feature = "borsh")]
    #[test]
    fn test_proofs_borsh_roundtrip() {
        use crate::TmSha2Hasher;
        use crate::simple_merkle::{proof::Proof, tree::MerkleTree};

        let mut tree = tree_from_namespace_ids::<8>([1, 2, 2, 4]);
        let root = tree.root();
        for namespace in [2, 3] {
            let namespace = ns_id_from_u64(namespace);
            let (leaves, proof) = tree.get_namespace_with_proof(namespace);
            let bytes = borsh::to_vec(&proof).unwrap();
            let decoded: NamespaceProof<NamespacedSha2Hasher<8>, 8> =
                borsh::from_slice(&bytes).unwrap();
            assert_eq!(decoded, proof);
            decoded
                .verify_complete_namespace(&root, &leaves, namespace)
                .unwrap();
        }

        let mut tree = MerkleTree::<TmSha2Hasher>::new();
        for leaf in [b"a", b"b", b"c"] {
            tree.push_raw_leaf(leaf);
        }
        let proof = tree.build_range_proof(1..3);
        let decoded: Proof<TmSha2Hasher> =
            borsh::from_slice(&borsh::to_vec(&proof).unwrap()).unwrap();
        assert_eq!(decoded, proof);
    }
}
