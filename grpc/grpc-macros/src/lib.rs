#![doc = include_str!("../README.md")]

extern crate proc_macro;

use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::{TokenStreamExt, quote};
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::{Attribute, FnArg, Ident, Signature, Token, parse_macro_input};

#[derive(Debug)]
struct GrpcMethod {
    outer_attrs: Vec<Attribute>,
    inner_attrs: Vec<Attribute>,
    signature: Signature,
    _terminating_semi: Token![;],
}

impl Parse for GrpcMethod {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        Ok(GrpcMethod {
            outer_attrs: input.call(Attribute::parse_outer)?,
            inner_attrs: input.call(Attribute::parse_inner)?,
            signature: input.parse()?,
            _terminating_semi: input.parse()?,
        })
    }
}

impl GrpcMethod {
    fn instantiate_method(&self, tonic_method: GrpcMethodAttribute) -> TokenStream2 {
        let mut tokens = TokenStream2::new();

        tokens.append_all(&self.inner_attrs);
        tokens.append_all(&self.outer_attrs);

        let grpc_client_struct = tonic_method.client;
        let grpc_method_name = tonic_method.method;
        let latest_height = tonic_method.latest_height.then(|| {
            quote! { merged_context.metadata.remove("x-cosmos-block-height"); }
        });

        let signature = self.signature.clone();
        let method_name = self.signature.ident.to_string();
        let params: Vec<_> = self
            .signature
            .inputs
            .iter()
            .filter_map(|arg| {
                let FnArg::Typed(arg) = arg else {
                    return None;
                };
                Some(&arg.pat)
            })
            .collect();

        let method = quote! {
            pub #signature {
                let failover = self.inner.failover.clone();
                let param = crate::grpc::IntoGrpcParam::into_parameter(( #( #params ),* ));

                crate::grpc::AsyncGrpcCall::new(move |call_context: crate::grpc::Context| async move {
                    // 256 mb, future proof as celestia blocks grow
                    const MAX_MSG_SIZE: usize = 256 * 1024 * 1024;

                    // Failover (and switch-back) is handled by the shared engine;
                    // this closure performs a single request against one endpoint
                    // and is replayed across endpoints on network errors.
                    failover.run(move |transport: ::std::sync::Arc<crate::boxed::BoxedTransport>| {
                        let param = ::std::clone::Clone::clone(&param);
                        let call_context = call_context.clone();
                        async move {
                            // Endpoint-specific context (metadata, timeout).
                            let transport_context = &transport.metadata.context;

                            let mut client = #grpc_client_struct::new((*transport).clone())
                                .max_decoding_message_size(MAX_MSG_SIZE)
                                .max_encoding_message_size(MAX_MSG_SIZE);

                            // Merge transport context with per-call context.
                            let mut merged_context = transport_context.clone();
                            merged_context.extend(&call_context);
                            #latest_height
                            let request_timeout = merged_context
                                .timeout
                                .unwrap_or_else(|| ::std::time::Duration::from_secs(30));

                            let mut request = ::tonic::Request::from_parts(
                                merged_context.metadata.clone(),
                                ::tonic::Extensions::new(),
                                param,
                            );
                            request.set_timeout(request_timeout);
                            let client_request_id =
                                crate::grpc::set_client_request_id(#method_name, &mut request);

                            // Taken before waiting for readiness, which the
                            // timeout below also covers.
                            let reconnect_token = transport.metadata.reconnect_token();
                            let fut = client.#grpc_method_name(request);

                            #[cfg(target_arch = "wasm32")]
                            let fut = ::send_wrapper::SendWrapper::new(fut);

                            let result = match ::lumina_utils::time::timeout(request_timeout, fut).await {
                                Ok(Ok(resp)) => crate::grpc::FromGrpcResponse::try_from_response(resp.into_inner()),
                                Ok(Err(e)) => Err(crate::Error::from(e)),
                                Err(_) => {
                                    // The connection may be stalled: open a new one.
                                    if let Some(token) = reconnect_token {
                                        token.reconnect();
                                    }
                                    Err(crate::Error::from(::tonic::Status::deadline_exceeded(
                                        "request timed out",
                                    )))
                                }
                            };
                            if let Err(error) = &result {
                                crate::grpc::log_failed_request(#method_name, client_request_id, error);
                            }
                            result
                        }
                    })
                    .await
                })
            }
        };

        tokens.extend(method);

        tokens
    }
}

#[derive(Debug)]
struct GrpcMethodAttribute {
    method: Ident,
    client: Punctuated<Ident, Token![::]>,
    latest_height: bool,
}

impl Parse for GrpcMethodAttribute {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut parsed = Punctuated::<Ident, Token![::]>::parse_separated_nonempty(input)?;

        let method = parsed.pop().expect("expected client method").into_value();
        parsed.pop_punct();
        let client = parsed;

        let latest_height = if input.is_empty() {
            false
        } else {
            input.parse::<Token![,]>()?;
            let option: Ident = input.parse()?;
            if option != "latest_height" {
                return Err(syn::Error::new(option.span(), "expected `latest_height`"));
            }
            true
        };

        Ok(GrpcMethodAttribute {
            method,
            client,
            latest_height,
        })
    }
}

/// Annotate a function signature passing ServiceClient method to be called
///
/// Add `, latest_height` to ignore block-height metadata from both the endpoint and the call.
#[proc_macro_attribute]
pub fn grpc_method(attr: TokenStream, item: TokenStream) -> TokenStream {
    let attributes = parse_macro_input!(attr as GrpcMethodAttribute);
    let method_sig = parse_macro_input!(item as GrpcMethod);

    let method = method_sig.instantiate_method(attributes);

    method.into()
}
