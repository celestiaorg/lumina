#![doc = include_str!("../README.md")]

mod abci_proofs;
/// Boxed transport types for type-erased gRPC connections.
pub mod boxed;
mod builder;
mod client;
mod error;
pub mod grpc;
#[cfg(all(target_arch = "wasm32", feature = "wasm-bindgen"))]
mod js_client;
mod multi_account_tx;
#[cfg(not(target_arch = "wasm32"))]
mod reconnect;
pub mod signer;
#[cfg(test)]
mod test_utils;
mod tx;
mod tx_client_impl;
pub mod tx_client_v2;
#[cfg(all(not(target_arch = "wasm32"), feature = "uniffi"))]
pub mod uniffi_client;
pub(crate) mod utils;

pub use crate::boxed::BoxedTransport;
pub use crate::builder::{Endpoint, GrpcClientBuilder};
pub use crate::client::GrpcClient;
pub use crate::error::{Error, GrpcClientBuilderError, Result};
pub use crate::multi_account_tx::{MultiAccountTxService, MultiAccountTxServiceConfig};
pub use crate::signer::{AccountSigner, DocSigner};
pub use crate::tx::{
    BroadcastedTx, DEFAULT_MAX_FEE, DEFAULT_MAX_GAS_PRICE, SignDoc, SubmittedTx, TxConfig, TxInfo,
};
/// Warning: [`TransactionService`] is experimental and not recommended for use yet.
pub use crate::tx_client_impl::{ConfirmHandle, TransactionService, TxServiceConfig};
pub use crate::tx_client_v2::{NodeId, TxHandle, TxRequest};
pub use celestia_types::any::IntoProtobufAny;

#[cfg(feature = "uniffi")]
uniffi::setup_scaffolding!();

#[cfg(all(test, target_arch = "wasm32"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_browser);
