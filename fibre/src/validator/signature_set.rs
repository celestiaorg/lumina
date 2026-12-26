//! Signature collection and threshold detection for blob uploads.
//!
//! [`SignatureSet`] collects ed25519 validator signatures during blob upload,
//! tracks accumulated voting power, and detects when the required threshold
//! is met. It is safe for concurrent use from multiple tasks.

use std::collections::HashMap;
use std::sync::Mutex;

use ed25519_dalek::{Signature as Ed25519Signature, Verifier};

use crate::config::Fraction;
use crate::error::FibreError;
use crate::validator::{ValidatorInfo, ValidatorSet};

/// Collects and validates ed25519 signatures from validators.
///
/// Thread-safe. Signatures are returned in validator-set order by
/// [`SignatureSet::signatures`], with `None` entries for validators that did not sign.
pub struct SignatureSet {
    /// The bytes that each validator must have signed.
    required_bytes_signed: Vec<u8>,
    /// Minimum accumulated voting power to consider the threshold met.
    min_required_voting_power: u64,
    /// Ordered validator list (determines output ordering).
    validators: Vec<ValidatorInfo>,
    /// Mutable state protected by a mutex.
    inner: Mutex<SignatureSetInner>,
}

/// Mutable interior of [`SignatureSet`], protected by a [`Mutex`].
struct SignatureSetInner {
    /// Accumulated voting power from accepted signatures.
    voting_power: u64,
    /// Map from validator address to their signature bytes.
    signatures: HashMap<[u8; 20], Vec<u8>>,
}

impl SignatureSet {
    /// Creates a new `SignatureSet`.
    ///
    /// # Arguments
    ///
    /// * `validators` - The full ordered validator list.
    /// * `target_voting_power` - Fraction of total voting power to exceed (e.g. 2/3).
    /// * `required_bytes_signed` - The exact bytes each signature must cover.
    fn new(
        validators: Vec<ValidatorInfo>,
        target_voting_power: Fraction,
        required_bytes_signed: Vec<u8>,
    ) -> Self {
        let total_voting_power: u64 = validators.iter().map(ValidatorInfo::voting_power).sum();
        let target = (total_voting_power as u128) * (target_voting_power.numerator.get() as u128)
            / (target_voting_power.denominator.get() as u128);
        // The collected power must exceed the target, as in a block commit. A target
        // of the total voting power or more cannot be exceeded, so it requires all of it.
        let min_required_voting_power = u64::try_from(target + 1)
            .unwrap_or(u64::MAX)
            .min(total_voting_power.max(1));

        let capacity = validators.len();
        Self {
            required_bytes_signed,
            min_required_voting_power,
            validators,
            inner: Mutex::new(SignatureSetInner {
                voting_power: 0,
                signatures: HashMap::with_capacity(capacity),
            }),
        }
    }

    /// Validates and records a signature from the given validator.
    ///
    /// Returns `Ok(true)` if the voting power threshold has been met,
    /// `Ok(false)` if more signatures are still needed.
    pub fn add(&self, validator: &ValidatorInfo, signature: &[u8]) -> Result<bool, FibreError> {
        // Parse the raw signature bytes into an ed25519 Signature.
        let ed_sig = Ed25519Signature::from_slice(signature).map_err(|e| {
            FibreError::InvalidValidatorSignature {
                validator: validator.address,
                source: e,
            }
        })?;

        validator
            .pubkey
            .verify(&self.required_bytes_signed, &ed_sig)
            .map_err(|e| FibreError::InvalidValidatorSignature {
                validator: validator.address,
                source: e,
            })?;

        // Lock, record, and check threshold.
        let mut inner = self.inner.lock().expect("SignatureSet mutex poisoned");
        // Only count voting power once per validator (idempotent on duplicates).
        if !inner.signatures.contains_key(&validator.address) {
            inner.voting_power += validator.voting_power();
        }
        inner
            .signatures
            .insert(validator.address, signature.to_vec());

        Ok(inner.voting_power >= self.min_required_voting_power)
    }

    /// Returns the collected signatures ordered by validator-set position.
    ///
    /// Each entry is `Some(signature)` if the validator signed, or `None` if
    /// not. Returns `Err(FibreError::NotEnoughSignatures)` if the accumulated
    /// voting power is below the required threshold.
    pub fn signatures(&self) -> Result<Vec<Option<Vec<u8>>>, FibreError> {
        let inner = self.inner.lock().expect("SignatureSet mutex poisoned");

        let ordered: Vec<Option<Vec<u8>>> = self
            .validators
            .iter()
            .map(|v| inner.signatures.get(&v.address).cloned())
            .collect();

        if inner.voting_power < self.min_required_voting_power {
            return Err(FibreError::NotEnoughSignatures {
                collected: inner.voting_power,
                required: self.min_required_voting_power,
            });
        }

        Ok(ordered)
    }
}

impl ValidatorSet {
    /// Creates a new signature set from this validator set.
    pub fn new_signature_set(
        &self,
        target_voting_power: Fraction,
        required_bytes_signed: Vec<u8>,
    ) -> SignatureSet {
        SignatureSet::new(
            self.validators.clone(),
            target_voting_power,
            required_bytes_signed,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::SigningKey;

    use crate::test_utils::{fraction, make_validator};

    /// Helper: sign data with a signing key.
    fn sign(key: &SigningKey, data: &[u8]) -> Vec<u8> {
        use ed25519_dalek::Signer;
        let sig: Ed25519Signature = key.sign(data);
        sig.to_bytes().to_vec()
    }

    #[test]
    fn add_valid_signature() {
        let (sk, val) = make_validator(10, 1);
        let data = b"hello world";
        let sig = sign(&sk, data);

        let ss = SignatureSet::new(vec![val.clone()], fraction(1, 2), data.to_vec());

        let result = ss.add(&val, &sig);
        assert!(result.is_ok(), "valid signature should be accepted");
    }

    #[test]
    fn add_invalid_signature() {
        let (_sk, val) = make_validator(10, 1);
        let data = b"hello world";
        // Sign with a different key to produce an invalid signature.
        let (wrong_sk, _) = make_validator(10, 2);
        let bad_sig = sign(&wrong_sk, data);

        let ss = SignatureSet::new(vec![val.clone()], fraction(1, 2), data.to_vec());

        let result = ss.add(&val, &bad_sig);
        assert!(result.is_err(), "invalid signature should be rejected");
        match result.unwrap_err() {
            FibreError::InvalidValidatorSignature { validator, .. } => {
                assert_eq!(validator, val.address);
            }
            other => panic!("expected InvalidValidatorSignature, got: {other}"),
        }
    }

    #[test]
    fn add_malformed_signature() {
        let (_, val) = make_validator(10, 1);
        let ss = SignatureSet::new(vec![val.clone()], fraction(1, 2), b"data".to_vec());

        assert!(matches!(
            ss.add(&val, &[0u8; 63]),
            Err(FibreError::InvalidValidatorSignature { validator, .. })
                if validator == val.address
        ));
    }

    #[test]
    fn threshold_detection() {
        // Three validators with powers 10, 20, 30. Total = 60.
        // Threshold = 2/3 => min_required = 60 * 2 / 3 + 1 = 41.
        let (sk1, v1) = make_validator(10, 1);
        let (sk2, v2) = make_validator(20, 2);
        let (sk3, v3) = make_validator(30, 3);

        let data = b"threshold test";

        let ss = SignatureSet::new(
            vec![v1.clone(), v2.clone(), v3.clone()],
            fraction(2, 3),
            data.to_vec(),
        );

        // v1 (10): total = 10 < 41 => false
        let met = ss.add(&v1, &sign(&sk1, data)).unwrap();
        assert!(!met, "10 < 41, threshold not met");

        // v2 (20): total = 30 < 41 => false
        let met = ss.add(&v2, &sign(&sk2, data)).unwrap();
        assert!(!met, "30 < 41, threshold not met");

        // v3 (30): total = 60 >= 41 => true
        let met = ss.add(&v3, &sign(&sk3, data)).unwrap();
        assert!(met, "60 >= 41, threshold should be met");
    }

    #[test]
    fn signatures_returns_ordered() {
        let (sk1, v1) = make_validator(10, 1);
        let (sk2, v2) = make_validator(20, 2);
        let (_sk3, v3) = make_validator(30, 3);

        let data = b"order test";

        let ss = SignatureSet::new(
            vec![v1.clone(), v2.clone(), v3.clone()],
            fraction(1, 3),
            data.to_vec(),
        );

        let sig1 = sign(&sk1, data);
        let sig2 = sign(&sk2, data);

        // Add v2 first, then v1 (out of validator-set order).
        ss.add(&v2, &sig2).unwrap();
        ss.add(&v1, &sig1).unwrap();

        let ordered = ss.signatures().unwrap();
        assert_eq!(ordered.len(), 3);
        // v1 is index 0
        assert_eq!(ordered[0].as_deref(), Some(sig1.as_slice()));
        // v2 is index 1
        assert_eq!(ordered[1].as_deref(), Some(sig2.as_slice()));
        // v3 is index 2 — did not sign
        assert!(ordered[2].is_none());
    }

    #[test]
    fn signatures_fails_below_threshold() {
        let (sk1, v1) = make_validator(10, 1);
        let (_sk2, v2) = make_validator(20, 2);

        let data = b"fail test";

        let ss = SignatureSet::new(vec![v1.clone(), v2.clone()], fraction(2, 3), data.to_vec());

        // Only v1 signs. Total power = 10, required = 30 * 2 / 3 + 1 = 21.
        ss.add(&v1, &sign(&sk1, data)).unwrap();

        let result = ss.signatures();
        assert!(result.is_err());
        match result.unwrap_err() {
            FibreError::NotEnoughSignatures {
                collected,
                required,
            } => {
                assert_eq!(collected, 10);
                assert_eq!(required, 21);
            }
            other => panic!("expected NotEnoughSignatures, got: {other}"),
        }
    }

    #[test]
    fn threshold_is_strictly_more_than_the_target() {
        let (sk1, v1) = make_validator(20, 1);
        let (sk2, v2) = make_validator(1, 2);
        let (_sk3, v3) = make_validator(9, 3);
        let data = b"strict test";
        let ss = SignatureSet::new(
            vec![v1.clone(), v2.clone(), v3],
            fraction(2, 3),
            data.to_vec(),
        );

        let met = ss.add(&v1, &sign(&sk1, data)).unwrap();
        assert!(!met, "20 is exactly 2/3 of 30");
        let met = ss.add(&v2, &sign(&sk2, data)).unwrap();
        assert!(met, "21 is more than 2/3 of 30");
    }

    #[test]
    fn full_target_requires_all_voting_power() {
        let (sk1, v1) = make_validator(20, 1);
        let (sk2, v2) = make_validator(10, 2);
        let data = b"full test";
        let ss = SignatureSet::new(vec![v1.clone(), v2.clone()], fraction(1, 1), data.to_vec());

        assert!(!ss.add(&v1, &sign(&sk1, data)).unwrap());
        assert!(ss.add(&v2, &sign(&sk2, data)).unwrap());
    }

    #[test]
    fn threshold_requires_one_signature_when_floor_is_zero() {
        let (sk, validator) = make_validator(1, 1);
        let data = b"minimum threshold";
        let ss = SignatureSet::new(vec![validator.clone()], fraction(2, 3), data.to_vec());

        assert!(matches!(
            ss.signatures(),
            Err(FibreError::NotEnoughSignatures {
                collected: 0,
                required: 1
            })
        ));
        assert!(ss.add(&validator, &sign(&sk, data)).unwrap());
    }

    #[test]
    fn duplicate_add_is_idempotent() {
        // Adding the same validator twice does NOT double-count voting power.
        // The signature map entry is overwritten but voting_power stays the same.
        let (sk, v) = make_validator(25, 1);
        let data = b"dup test";

        let ss = SignatureSet::new(vec![v.clone()], fraction(2, 3), data.to_vec());

        // min_required = 25 * 2 / 3 + 1 = 17 (integer division).
        // First add: power = 25 >= 17 => true
        let met = ss.add(&v, &sign(&sk, data)).unwrap();
        assert!(met, "first add: 25 >= 17, threshold met");

        // Second add: power still 25 (not accumulated) >= 16 => true
        let met = ss.add(&v, &sign(&sk, data)).unwrap();
        assert!(met, "second add: 25 >= 17, threshold still met");

        // Verify the signature map has exactly one entry (overwritten).
        let sigs = ss.signatures().unwrap();
        assert_eq!(sigs.len(), 1);
        assert!(sigs[0].is_some());
    }
}
