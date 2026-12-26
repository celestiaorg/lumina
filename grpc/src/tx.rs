use serde::{Deserialize, Serialize};

use celestia_types::hash::Hash;

use crate::Error;
use crate::grpc::{AsyncGrpcCall, TxPriority};

pub use celestia_proto::cosmos::tx::v1beta1::SignDoc;

/// A result of correctly submitted transaction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "uniffi", derive(uniffi::Record))]
pub struct TxInfo {
    /// Hash of the transaction.
    pub hash: Hash,
    /// Height at which transaction was submitted.
    pub height: u64,
}

/// Broadcasted, but still not confirmed transaction.
#[derive(Debug)]
pub struct SubmittedTx {
    broadcasted_tx: BroadcastedTx,
    confirm_tx: AsyncGrpcCall<TxInfo>,
}

impl SubmittedTx {
    pub(crate) fn new(tx: BroadcastedTx, confirm_tx: AsyncGrpcCall<TxInfo>) -> SubmittedTx {
        SubmittedTx {
            broadcasted_tx: tx,
            confirm_tx,
        }
    }

    /// Get reference to [`BroadcastedTx`]
    pub fn tx_ref(&self) -> &BroadcastedTx {
        &self.broadcasted_tx
    }

    /// Confirm the transaction once its application state is queryable and return [`TxInfo`].
    pub async fn confirm(self) -> Result<TxInfo, Error> {
        self.confirm_tx.await
    }
}

/// A transaction that was broadcasted
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "uniffi", derive(uniffi::Record))]
pub struct BroadcastedTx {
    /// Broadcasted bytes
    pub tx: Vec<u8>,
    /// Transaction hash
    pub hash: Hash,
    /// Transaction sequence
    pub sequence: u64,
}

const DEFAULT_CONFIRMATION_INTERVAL_MS: u64 = 500;

/// Default for [`TxConfig::max_gas_price`], in `utia`.
///
/// It is 100 times the default minimum gas price of celestia-app, same as in celestia-node.
pub const DEFAULT_MAX_GAS_PRICE: f64 = 0.4;

/// Default for [`TxConfig::max_fee`], in `utia`. It equals 10 TIA.
///
/// It is over 30 times the fee of the biggest possible blob transaction (8 MiB) at the default
/// minimum gas price of celestia-app.
///
/// Both limits apply to estimated values, and this one is reached first for big blobs. At
/// [`DEFAULT_MAX_GAS_PRICE`] that is the case above about 3 MB, and an 8 MiB blob reaches it
/// at a gas price of about 0.14 `utia`. Raise [`TxConfig::max_fee`] to pay more for such blobs.
pub const DEFAULT_MAX_FEE: u64 = 10_000_000;

fn default_confirmation_interval_ms() -> u64 {
    DEFAULT_CONFIRMATION_INTERVAL_MS
}

/// Configuration for the transaction.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "uniffi", derive(uniffi::Record))]
pub struct TxConfig {
    /// Custom gas limit for the transaction (in `utia`). By default, client will
    /// query gas estimation service to get estimate gas limit.
    pub gas_limit: Option<u64>,
    /// Custom gas price for fee calculation. By default, client will query gas
    /// estimation service to get gas price estimate.
    pub gas_price: Option<f64>,
    /// Maximum gas price accepted from the gas estimation service (in `utia`).
    /// Defaults to [`DEFAULT_MAX_GAS_PRICE`]. Not applied if `gas_price` is set.
    #[cfg_attr(feature = "uniffi", uniffi(default = None))]
    pub max_gas_price: Option<f64>,
    /// Maximum fee for the transaction (in `utia`). Defaults to [`DEFAULT_MAX_FEE`].
    /// Not applied if both `gas_limit` and `gas_price` are set, as nothing is estimated then.
    #[cfg_attr(feature = "uniffi", uniffi(default = None))]
    pub max_fee: Option<u64>,
    /// Memo for the transaction
    pub memo: Option<String>,
    /// Priority of the transaction, used with gas estimation service
    pub priority: TxPriority,
    /// Interval between confirmation polling attempts, in milliseconds.
    /// Defaults to 500ms.
    #[serde(default = "default_confirmation_interval_ms")]
    pub confirmation_interval_ms: u64,
}

impl TxConfig {
    /// Attach gas limit to this config.
    pub fn with_gas_limit(mut self, gas_limit: u64) -> Self {
        self.gas_limit = Some(gas_limit);
        self
    }

    /// Attach gas price to this config.
    pub fn with_gas_price(mut self, gas_price: f64) -> Self {
        self.gas_price = Some(gas_price);
        self
    }

    /// Set the maximum gas price accepted from the gas estimation service.
    pub fn with_max_gas_price(mut self, max_gas_price: f64) -> Self {
        self.max_gas_price = Some(max_gas_price);
        self
    }

    /// Set the maximum fee accepted when gas limit or gas price is estimated.
    pub fn with_max_fee(mut self, max_fee: u64) -> Self {
        self.max_fee = Some(max_fee);
        self
    }

    /// Compute the transaction fee, from values that were either estimated or set in this config.
    ///
    /// Returns an error if an estimated value exceeds the limits of this config.
    pub(crate) fn compute_fee(&self, gas_limit: u64, gas_price: f64) -> Result<u64, Error> {
        let max_gas_price = self.max_gas_price.unwrap_or(DEFAULT_MAX_GAS_PRICE);
        // `NaN` is rejected too
        let is_price_allowed = gas_price <= max_gas_price;
        if self.gas_price.is_none() && !is_price_allowed {
            return Err(Error::GasPriceTooHigh {
                estimated: gas_price,
                max: max_gas_price,
            });
        }

        let fee = (gas_limit as f64 * gas_price).ceil() as u64;
        let max_fee = self.max_fee.unwrap_or(DEFAULT_MAX_FEE);
        let is_estimated = self.gas_limit.is_none() || self.gas_price.is_none();
        if is_estimated && fee > max_fee {
            return Err(Error::FeeTooHigh {
                estimated: fee,
                max: max_fee,
            });
        }

        Ok(fee)
    }

    /// Attach memo to this config.
    pub fn with_memo(mut self, memo: impl Into<String>) -> Self {
        self.memo = Some(memo.into());
        self
    }

    /// Specify transaction priority to be used when using gas estimation service
    pub fn with_priority(mut self, priority: TxPriority) -> Self {
        self.priority = priority;
        self
    }

    /// Specify the confirmation polling interval in milliseconds.
    pub fn with_confirmation_interval_ms(mut self, confirmation_interval_ms: u64) -> Self {
        self.confirmation_interval_ms = confirmation_interval_ms;
        self
    }
}

impl Default for TxConfig {
    fn default() -> Self {
        TxConfig {
            gas_limit: None,
            gas_price: None,
            max_gas_price: None,
            max_fee: None,
            memo: None,
            priority: TxPriority::default(),
            confirmation_interval_ms: DEFAULT_CONFIRMATION_INTERVAL_MS,
        }
    }
}

#[cfg(all(target_arch = "wasm32", feature = "wasm-bindgen"))]
pub use wbg::*;

#[cfg(all(target_arch = "wasm32", feature = "wasm-bindgen"))]
mod wbg {
    use super::{BroadcastedTx, TxConfig, TxInfo, TxPriority};
    use js_sys::{BigInt, Uint8Array};
    use lumina_utils::make_object;
    use wasm_bindgen::{JsCast, prelude::*};

    #[wasm_bindgen(typescript_custom_section)]
    const _: &str = "
    /**
     * Transaction info
     */
    export interface TxInfo {
      /**
       * Hash of the transaction.
       */
      hash: string;
      /**
       * Height at which transaction was submitted.
       */
      height: bigint;
    }

    /**
     * A transaction that was broadcasted
     */
    export interface BroadcastedTx {
      /**
       * Broadcasted bytes
       */
      tx: Uint8Array;
      /**
       * Transaction hash
       */
      hash: string;
      /**
       * Transaction sequence
       */
      sequence: bigint;
    }

    /**
     * Transaction config.
     */
    export interface TxConfig {
      /**
       * Custom gas limit for the transaction (in `utia`). By default, client will
       * query gas estimation service to get estimate gas limit.
       */
      gasLimit?: bigint; // utia
      /**
       * Custom gas price for fee calculation. By default, client will query gas
       * estimation service to get gas price estimate.
       */
      gasPrice?: number;
      /**
       * Maximum gas price accepted from the gas estimation service (in `utia`).
       * Defaults to 0.4. Not applied if `gasPrice` is set.
       */
      maxGasPrice?: number;
      /**
       * Maximum fee for the transaction (in `utia`). Defaults to 10 TIA.
       * Not applied if both `gasLimit` and `gasPrice` are set, as nothing is estimated then.
       * For blobs above about 3 MB, it can be reached at gas prices below `maxGasPrice`.
       */
      maxFee?: bigint; // utia
      /**
       * Memo for the transaction
       */
      memo?: string;
      /**
       * Priority of the transaction, used with gas estimation service
       */
      priority?: TxPriority;
      /**
       * Interval between confirmation polling attempts, in milliseconds.
       */
      confirmationIntervalMs?: bigint;
    }
    ";

    #[wasm_bindgen]
    extern "C" {
        /// TxInfo exposed to javascript
        #[wasm_bindgen(typescript_type = "TxInfo")]
        pub type JsTxInfo;

        /// BroadcastedTx exposed to javascript
        #[wasm_bindgen(typescript_type = "BroadcastedTx")]
        pub type JsBroadcastedTx;

        #[wasm_bindgen(method, getter, js_name = tx)]
        pub fn tx(this: &JsBroadcastedTx) -> Vec<u8>;

        #[wasm_bindgen(method, getter, js_name = hash)]
        pub fn hash(this: &JsBroadcastedTx) -> String;

        #[wasm_bindgen(method, getter, js_name = sequence)]
        pub fn sequence(this: &JsBroadcastedTx) -> BigInt;

        /// TxConfig exposed to javascript
        #[wasm_bindgen(typescript_type = "TxConfig")]
        pub type JsTxConfig;

        #[wasm_bindgen(method, getter, js_name = gasLimit)]
        pub fn gas_limit(this: &JsTxConfig) -> Option<u64>;

        #[wasm_bindgen(method, getter, js_name = gasPrice)]
        pub fn gas_price(this: &JsTxConfig) -> Option<f64>;

        #[wasm_bindgen(method, getter, js_name = maxGasPrice)]
        pub fn max_gas_price(this: &JsTxConfig) -> Option<f64>;

        #[wasm_bindgen(method, getter, js_name = maxFee)]
        pub fn max_fee(this: &JsTxConfig) -> Option<u64>;

        #[wasm_bindgen(method, getter, js_name = memo)]
        pub fn memo(this: &JsTxConfig) -> Option<String>;

        #[wasm_bindgen(method, getter, js_name = priority)]
        pub fn priority(this: &JsTxConfig) -> Option<TxPriority>;

        #[wasm_bindgen(method, getter, js_name = confirmationIntervalMs)]
        pub fn confirmation_interval_ms(this: &JsTxConfig) -> Option<u64>;
    }

    impl From<TxInfo> for JsTxInfo {
        fn from(value: TxInfo) -> JsTxInfo {
            let obj = make_object!(
                "hash" => value.hash.to_string().into(),
                "height" => BigInt::from(value.height)
            );

            obj.unchecked_into()
        }
    }

    impl From<BroadcastedTx> for JsBroadcastedTx {
        fn from(value: BroadcastedTx) -> JsBroadcastedTx {
            let tx_bytes = Uint8Array::from(value.tx.as_slice());
            let obj = make_object!(
                "tx" => tx_bytes.into(),
                "hash" => value.hash.to_string().into(),
                "sequence" => BigInt::from(value.sequence)
            );

            obj.unchecked_into()
        }
    }

    impl TryFrom<JsBroadcastedTx> for BroadcastedTx {
        type Error = crate::Error;

        fn try_from(value: JsBroadcastedTx) -> Result<BroadcastedTx, Self::Error> {
            Ok(BroadcastedTx {
                tx: value.tx(),
                hash: value.hash().parse()?,
                sequence: value.sequence().try_into().map_err(|i| {
                    crate::Error::InvalidBroadcastedTx(format!("invalid sequence: {i}"))
                })?,
            })
        }
    }

    impl From<JsTxConfig> for TxConfig {
        fn from(value: JsTxConfig) -> TxConfig {
            TxConfig {
                gas_limit: value.gas_limit(),
                gas_price: value.gas_price(),
                max_gas_price: value.max_gas_price(),
                max_fee: value.max_fee(),
                memo: value.memo(),
                priority: value.priority().unwrap_or_default(),
                confirmation_interval_ms: value
                    .confirmation_interval_ms()
                    .unwrap_or(TxConfig::default().confirmation_interval_ms),
            }
        }
    }
}

impl From<SubmittedTx> for BroadcastedTx {
    fn from(value: SubmittedTx) -> Self {
        value.broadcasted_tx
    }
}

impl From<SubmittedTx> for AsyncGrpcCall<TxInfo> {
    fn from(value: SubmittedTx) -> Self {
        value.confirm_tx
    }
}

impl From<SubmittedTx> for (BroadcastedTx, AsyncGrpcCall<TxInfo>) {
    fn from(
        SubmittedTx {
            broadcasted_tx,
            confirm_tx,
        }: SubmittedTx,
    ) -> Self {
        (broadcasted_tx, confirm_tx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn estimated_gas_price_is_limited() {
        let cfg = TxConfig::default();

        assert_eq!(cfg.compute_fee(100, DEFAULT_MAX_GAS_PRICE).unwrap(), 40);
        for price in [DEFAULT_MAX_GAS_PRICE + 0.001, f64::INFINITY, f64::NAN] {
            assert!(matches!(
                cfg.compute_fee(100, price),
                Err(Error::GasPriceTooHigh { .. })
            ));
        }

        let cfg = cfg.with_max_gas_price(1.0);
        assert_eq!(cfg.compute_fee(100, 1.0).unwrap(), 100);
        cfg.compute_fee(100, 1.1).unwrap_err();
    }

    #[test]
    fn estimated_fee_is_limited() {
        // Gas limit was estimated
        let cfg = TxConfig::default().with_gas_price(2.0);
        let max_gas = DEFAULT_MAX_FEE / 2;
        assert_eq!(cfg.compute_fee(max_gas, 2.0).unwrap(), DEFAULT_MAX_FEE);
        for gas_limit in [max_gas + 1, u64::MAX] {
            assert!(matches!(
                cfg.compute_fee(gas_limit, 2.0),
                Err(Error::FeeTooHigh { .. })
            ));
        }

        // Gas price was estimated
        let cfg = TxConfig::default().with_gas_limit(1000).with_max_fee(100);
        assert_eq!(cfg.compute_fee(1000, 0.1).unwrap(), 100);
        assert!(matches!(
            cfg.compute_fee(1000, 0.2),
            Err(Error::FeeTooHigh {
                estimated: 200,
                max: 100
            })
        ));
    }

    #[test]
    fn explicit_gas_params_are_not_limited() {
        let cfg = TxConfig::default()
            .with_gas_limit(DEFAULT_MAX_FEE)
            .with_gas_price(2.0);

        let fee = cfg.compute_fee(DEFAULT_MAX_FEE, 2.0).unwrap();
        assert_eq!(fee, 2 * DEFAULT_MAX_FEE);
    }

    #[test]
    fn deserialize_config_without_limits() {
        let json = r#"{"gas_limit":null,"gas_price":null,"memo":null,"priority":"Medium"}"#;
        let cfg: TxConfig = serde_json::from_str(json).unwrap();
        assert_eq!(cfg, TxConfig::default());
    }
}
