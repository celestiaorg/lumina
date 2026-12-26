use std::collections::HashMap;
use std::fmt::{Debug, Display};
use std::hash::Hash as StdHash;
use std::sync::Arc;
use std::task::{Context, Poll};

use celestia_proto::p2p::pb::{HeaderRequest, HeaderResponse, header_request};
use celestia_types::hash::Hash;
use futures::future::{AbortHandle, Abortable, BoxFuture};
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use libp2p::PeerId;
use libp2p::request_response::{InboundFailure, InboundRequestId, ResponseChannel};
use prost::Message;
use tracing::{debug, instrument, trace};

use crate::p2p::header_ex::utils::{ExtendedHeaderExt, HeaderRequestExt, HeaderResponseExt};
use crate::p2p::header_ex::{RESPONSE_SIZE_LIMIT, ReqRespBehaviour, ResponseType};
use crate::store::Store;

const MAX_HEADERS_AMOUNT_RESPONSE: u64 = 512;
/// Maximum number of requests that are served at the same time.
///
/// Each of them can hold a response of up to `RESPONSE_SIZE_LIMIT`, so all responses
/// together are limited to 640 MiB.
const MAX_CONCURRENT_REQUESTS: usize = 64;
/// Maximum number of requests of a single peer that are served at the same time.
///
/// A syncing client sends up to 8 range requests at once, the rest is for its head requests.
const MAX_CONCURRENT_REQUESTS_PER_PEER: usize = 10;

/// Prepares the response that is then sent on the channel.
type Task<Channel> = BoxFuture<'static, (Channel, ResponseType)>;

pub(super) struct HeaderExServerHandler<S, R = ReqRespBehaviour>
where
    S: Store,
    R: ResponseSender,
{
    store: Arc<S>,
    stopping: bool,
    /// Requests that were accepted and are not yet answered or failed.
    in_flight: HashMap<R::RequestId, InFlightRequest>,
    tasks: FuturesUnordered<Abortable<BoxFuture<'static, PreparedResponse<R>>>>,
}

struct PreparedResponse<R: ResponseSender> {
    request_id: R::RequestId,
    channel: R::Channel,
    response: ResponseType,
}

struct InFlightRequest {
    peer: PeerId,
    task: AbortHandle,
}

pub(super) trait ResponseSender {
    type Channel: Send + 'static;
    type RequestId: Copy + Eq + StdHash + Debug + Display + Send + 'static;

    /// Sends the response, returns `false` if the channel is already closed.
    fn send_response(&mut self, channel: Self::Channel, response: ResponseType) -> bool;
}

impl ResponseSender for ReqRespBehaviour {
    type Channel = ResponseChannel<ResponseType>;
    type RequestId = InboundRequestId;

    fn send_response(&mut self, channel: Self::Channel, response: ResponseType) -> bool {
        // response was prepared specifically for the request, we can drop it
        self.send_response(channel, response).is_ok()
    }
}

impl<S, R> HeaderExServerHandler<S, R>
where
    S: Store + 'static,
    R: ResponseSender,
{
    pub(super) fn new(store: Arc<S>) -> Self {
        HeaderExServerHandler {
            store,
            stopping: false,
            in_flight: HashMap::new(),
            tasks: FuturesUnordered::new(),
        }
    }

    #[instrument(level = "trace", skip(self, response_sender, response_channel))]
    pub(super) fn on_request_received(
        &mut self,
        peer: PeerId,
        request_id: R::RequestId,
        request: HeaderRequest,
        response_sender: &mut R,
        response_channel: R::Channel,
    ) {
        if self.stopping {
            return;
        }

        let Some((amount, data)) = parse_request(request) else {
            self.handle_invalid_request(response_sender, response_channel);
            return;
        };

        if !self.has_capacity_for(&peer) {
            // Dropping the channel closes the stream, so the peer can retry elsewhere.
            debug!("Too many concurrent requests, dropping {request_id} from {peer}");
            return;
        }

        let task = match data {
            header_request::Data::Origin(0) => self.handle_request_current_head(response_channel),
            header_request::Data::Origin(height) => {
                self.handle_request_by_height(response_channel, height, amount)
            }
            header_request::Data::Hash(hash) => {
                let Ok(hash) = hash.try_into().map(Hash::Sha256) else {
                    self.handle_invalid_request(response_sender, response_channel);
                    return;
                };
                self.handle_request_by_hash(response_channel, hash)
            }
        };

        let task = task
            .map(move |(channel, response)| PreparedResponse {
                request_id,
                channel,
                response,
            })
            .boxed();

        let (abort_handle, abort_registration) = AbortHandle::new_pair();
        self.in_flight.insert(
            request_id,
            InFlightRequest {
                peer,
                task: abort_handle,
            },
        );
        self.tasks.push(Abortable::new(task, abort_registration));
    }

    fn has_capacity_for(&self, peer: &PeerId) -> bool {
        let peer_requests = self
            .in_flight
            .values()
            .filter(|request| request.peer == *peer)
            .count();

        self.in_flight.len() < MAX_CONCURRENT_REQUESTS
            && peer_requests < MAX_CONCURRENT_REQUESTS_PER_PEER
    }

    pub(super) fn on_response_sent(&mut self, peer: PeerId, request_id: R::RequestId) {
        trace!("response_sent; request_id: {request_id}, peer: {peer}");
        self.in_flight.remove(&request_id);
    }

    pub(super) fn on_failure(
        &mut self,
        peer: PeerId,
        request_id: R::RequestId,
        error: InboundFailure,
    ) {
        trace!("on_failure; request_id: {request_id}, peer: {peer}, error: {error:?}");
        if let Some(request) = self.in_flight.remove(&request_id) {
            request.task.abort();
        }
    }

    pub(super) fn on_stop(&mut self) {
        self.stopping = true;
        self.in_flight.clear();
        self.tasks.clear();
    }

    fn handle_request_current_head(&self, channel: R::Channel) -> Task<R::Channel> {
        let store = self.store.clone();

        async move {
            let response = store
                .get_head()
                .await
                .map(|head| head.to_header_response())
                .unwrap_or_else(|_| HeaderResponse::not_found());

            (channel, vec![response])
        }
        .boxed()
    }

    fn handle_request_by_hash(&self, channel: R::Channel, hash: Hash) -> Task<R::Channel> {
        let store = self.store.clone();

        async move {
            let response = store
                .get_by_hash(&hash)
                .await
                .map(|head| head.to_header_response())
                .unwrap_or_else(|_| HeaderResponse::not_found());

            (channel, vec![response])
        }
        .boxed()
    }

    fn handle_request_by_height(
        &self,
        channel: R::Channel,
        origin: u64,
        amount: u64,
    ) -> Task<R::Channel> {
        let store = self.store.clone();

        async move {
            let amount = amount.min(MAX_HEADERS_AMOUNT_RESPONSE);
            let mut responses = vec![];
            let mut size = 0;

            for i in origin..origin.saturating_add(amount) {
                let Ok(header) = store.get_by_height(i).await else {
                    break;
                };
                let response = header.to_header_response();
                let len = response.encoded_len();
                size += prost::length_delimiter_len(len) + len;

                // Peers request the missing headers again when they get a shorter range.
                if size > RESPONSE_SIZE_LIMIT {
                    break;
                }

                responses.push(response);
            }

            if responses.is_empty() {
                responses.push(HeaderResponse::not_found());
            }

            (channel, responses)
        }
        .boxed()
    }

    fn handle_invalid_request(&self, sender: &mut R, channel: R::Channel) {
        sender.send_response(channel, vec![HeaderResponse::invalid()]);
    }

    pub fn poll(&mut self, cx: &mut Context<'_>, sender: &mut R) -> Poll<()> {
        if let Poll::Ready(Some(result)) = self.tasks.poll_next_unpin(cx) {
            // `Err` means that the request failed and its task was aborted.
            if let Ok(prepared) = result
                && !sender.send_response(prepared.channel, prepared.response)
            {
                // `on_failure` might have been called before the request was received,
                // so it can't be relied on to free the slot.
                self.in_flight.remove(&prepared.request_id);
            }
            return Poll::Ready(());
        }

        Poll::Pending
    }
}

fn parse_request(request: HeaderRequest) -> Option<(u64, header_request::Data)> {
    if !request.is_valid() {
        return None;
    }

    request.data.map(|data| (request.amount, data))
}

#[cfg(test)]
mod tests {
    use super::{ResponseSender, *};
    use crate::p2p::header_ex::RESPONSE_SIZE_LIMIT;
    use crate::store::InMemoryStore;
    use crate::test_utils::gen_filled_store;
    use celestia_proto::p2p::pb::StatusCode;
    use celestia_proto::p2p::pb::header_request::Data;
    use celestia_types::nmt::{NamespacedHash, NamespacedHashExt};
    use celestia_types::test_utils::ExtendedHeaderGenerator;
    use celestia_types::{DataAvailabilityHeader, ExtendedHeader};
    use lumina_utils::test_utils::async_test;
    use std::future::poll_fn;
    use tendermint_proto::Protobuf;
    use tokio::select;
    use tokio::sync::oneshot::{self, error::TryRecvError};

    #[async_test]
    async fn request_head_test() {
        let (store, _) = gen_filled_store(4).await;
        let expected_head = store.get_head().await.unwrap();
        let (mut handler, mut sender) = mocked_server_handler(store);

        let (tx, rx) = oneshot::channel();
        handler.on_request_received(
            PeerId::random(),
            0,
            HeaderRequest::head_request(),
            &mut sender,
            tx,
        );

        let received = poll_handler_for_result(&mut handler, &mut sender, rx).await;

        assert_eq!(received.len(), 1);
        assert_eq!(received[0].status_code, i32::from(StatusCode::Ok));
        let decoded_header = ExtendedHeader::decode(&received[0].body[..]).unwrap();
        assert_eq!(decoded_header, expected_head);
    }

    #[async_test]
    async fn request_header_test() {
        let (store, _) = gen_filled_store(3).await;
        let expected_genesis = store.get_by_height(1).await.unwrap();
        let (mut handler, mut sender) = mocked_server_handler(store);

        let (tx, rx) = oneshot::channel();
        handler.on_request_received(
            PeerId::random(),
            0,
            HeaderRequest::with_origin(1, 1),
            &mut sender,
            tx,
        );

        let received = poll_handler_for_result(&mut handler, &mut sender, rx).await;

        assert_eq!(received.len(), 1);
        assert_eq!(received[0].status_code, i32::from(StatusCode::Ok));
        let decoded_header = ExtendedHeader::decode(&received[0].body[..]).unwrap();
        assert_eq!(decoded_header, expected_genesis);
    }

    #[async_test]
    async fn invalid_amount_request_test() {
        let (store, _) = gen_filled_store(1).await;
        let (mut handler, mut sender) = mocked_server_handler(store);

        let (tx, rx) = oneshot::channel();
        handler.on_request_received(
            PeerId::random(),
            0,
            HeaderRequest::with_origin(0, 0),
            &mut sender,
            tx,
        );

        let received = poll_handler_for_result(&mut handler, &mut sender, rx).await;

        assert_eq!(received.len(), 1);
        assert_eq!(received[0].status_code, i32::from(StatusCode::Invalid));
    }

    #[async_test]
    async fn none_data_request_test() {
        let (store, _) = gen_filled_store(1).await;
        let (mut handler, mut sender) = mocked_server_handler(store);

        let request = HeaderRequest {
            data: None,
            amount: 1,
        };
        let (tx, rx) = oneshot::channel();
        handler.on_request_received(PeerId::random(), 0, request, &mut sender, tx);

        let received = poll_handler_for_result(&mut handler, &mut sender, rx).await;

        assert_eq!(received.len(), 1);
        assert_eq!(received[0].status_code, i32::from(StatusCode::Invalid));
    }

    #[async_test]
    async fn request_hash_test() {
        let (store, _) = gen_filled_store(1).await;
        let stored_header = store.get_head().await.unwrap();
        let (mut handler, mut sender) = mocked_server_handler(store);

        let (tx, rx) = oneshot::channel();
        handler.on_request_received(
            PeerId::random(),
            0,
            HeaderRequest::with_hash(stored_header.hash()),
            &mut sender,
            tx,
        );

        let received = poll_handler_for_result(&mut handler, &mut sender, rx).await;

        assert_eq!(received.len(), 1);
        assert_eq!(received[0].status_code, i32::from(StatusCode::Ok));
        let decoded_header = ExtendedHeader::decode(&received[0].body[..]).unwrap();
        assert_eq!(decoded_header, stored_header);
    }

    #[async_test]
    async fn request_malformed_hash_test() {
        let (store, _) = gen_filled_store(1).await;
        let (mut handler, mut sender) = mocked_server_handler(store);

        let request = HeaderRequest {
            data: Some(header_request::Data::Hash(vec![0; 31])),
            amount: 1,
        };

        let (tx, rx) = oneshot::channel();
        handler.on_request_received(PeerId::random(), 0, request, &mut sender, tx);

        let received = poll_handler_for_result(&mut handler, &mut sender, rx).await;

        assert_eq!(received.len(), 1);
        assert_eq!(received[0].status_code, i32::from(StatusCode::Invalid));
    }

    #[async_test]
    async fn request_range_test() {
        let (store, _) = gen_filled_store(10).await;
        let expected_headers = [
            store.get_by_height(5).await.unwrap(),
            store.get_by_height(6).await.unwrap(),
            store.get_by_height(7).await.unwrap(),
        ];
        let (mut handler, mut sender) = mocked_server_handler(store);

        let request = HeaderRequest {
            data: Some(Data::Origin(5)),
            amount: u64::try_from(expected_headers.len()).unwrap(),
        };
        let (tx, rx) = oneshot::channel();
        handler.on_request_received(PeerId::random(), 0, request, &mut sender, tx);

        let received = poll_handler_for_result(&mut handler, &mut sender, rx).await;

        for (rec, exp) in received.iter().zip(expected_headers.iter()) {
            assert_eq!(rec.status_code, i32::from(StatusCode::Ok));
            let decoded_header = ExtendedHeader::decode(&rec.body[..]).unwrap();
            assert_eq!(&decoded_header, exp);
        }
    }

    #[async_test]
    async fn request_range_beyond_head_test() {
        let (store, _) = gen_filled_store(5).await;
        let expected_hashes = [store.get_by_height(5).await.ok()];
        let expected_status_codes = [StatusCode::Ok];
        assert_eq!(expected_hashes.len(), expected_status_codes.len());

        let (mut handler, mut sender) = mocked_server_handler(store);

        let request = HeaderRequest::with_origin(5, 10);
        let (tx, rx) = oneshot::channel();
        handler.on_request_received(PeerId::random(), 0, request, &mut sender, tx);

        let received = poll_handler_for_result(&mut handler, &mut sender, rx).await;

        assert_eq!(received.len(), expected_hashes.len());
        for (rec, (exp_status, exp_header)) in received
            .iter()
            .zip(expected_status_codes.iter().zip(expected_hashes.iter()))
        {
            assert_eq!(rec.status_code, i32::from(*exp_status));
            if let Some(exp_header) = exp_header {
                let decoded_header = ExtendedHeader::decode(&rec.body[..]).unwrap();
                assert_eq!(&decoded_header, exp_header);
            }
        }
    }

    #[async_test]
    async fn response_fits_size_limit() {
        let store = InMemoryStore::new();
        let roots = vec![NamespacedHash::empty_root(); 2048];

        for mut header in ExtendedHeaderGenerator::new().next_many(40) {
            header.dah = DataAvailabilityHeader::new_unchecked(roots.clone(), roots.clone());
            store.insert(header).await.unwrap();
        }
        let (mut handler, mut sender) = mocked_server_handler(store);

        let (tx, rx) = oneshot::channel();
        let request = HeaderRequest::with_origin(1, 40);
        handler.on_request_received(PeerId::random(), 0, request, &mut sender, tx);

        let received = poll_handler_for_result(&mut handler, &mut sender, rx).await;

        let size: usize = received
            .iter()
            .map(|response| response.encode_length_delimited_to_vec().len())
            .sum();
        assert!(size <= RESPONSE_SIZE_LIMIT);
        assert!((2..40).contains(&received.len()));
        for response in received {
            assert_eq!(response.status_code, i32::from(StatusCode::Ok));
        }
    }

    #[async_test]
    async fn concurrent_requests_per_peer_are_limited() {
        let (store, _) = gen_filled_store(1).await;
        let (mut handler, mut sender) = mocked_server_handler(store);
        let peer = PeerId::random();

        let mut rxs: Vec<_> = (0..=MAX_CONCURRENT_REQUESTS_PER_PEER as u64)
            .map(|id| send_head_request(&mut handler, &mut sender, peer, id))
            .collect();

        // Requests above the limit are dropped
        assert!(is_dropped(&mut rxs.pop().unwrap()));
        assert!(!rxs.iter_mut().any(is_dropped));

        // Other peers are still served
        let rx = send_head_request(&mut handler, &mut sender, PeerId::random(), 1000);
        let received = poll_handler_for_result(&mut handler, &mut sender, rx).await;
        assert_eq!(received[0].status_code, i32::from(StatusCode::Ok));
    }

    #[async_test]
    async fn concurrent_requests_are_limited() {
        let (store, _) = gen_filled_store(1).await;
        let (mut handler, mut sender) = mocked_server_handler(store);

        let mut rxs: Vec<_> = (0..=MAX_CONCURRENT_REQUESTS as u64)
            .map(|id| send_head_request(&mut handler, &mut sender, PeerId::random(), id))
            .collect();

        assert!(is_dropped(&mut rxs.pop().unwrap()));
        assert!(!rxs.iter_mut().any(is_dropped));
    }

    #[async_test]
    async fn few_peers_do_not_use_all_slots() {
        const CLIENT_REQUESTS: u64 = 8;

        let (store, _) = gen_filled_store(1).await;
        let (mut handler, mut sender) = mocked_server_handler(store);

        let busy_peers = [PeerId::random(), PeerId::random()];
        let _busy: Vec<_> = (0..200)
            .map(|id| {
                let peer = busy_peers[id as usize % busy_peers.len()];
                send_head_request(&mut handler, &mut sender, peer, id)
            })
            .collect();

        // Other clients can still send all of their requests
        let mut rxs = vec![];
        for client in 1..=4 {
            let peer = PeerId::random();
            for id in 0..CLIENT_REQUESTS {
                let id = client * 1000 + id;
                rxs.push(send_head_request(&mut handler, &mut sender, peer, id));
            }
        }
        assert!(!rxs.iter_mut().any(is_dropped));
    }

    #[async_test]
    async fn requests_with_closed_channel_free_their_slot() {
        let (store, _) = gen_filled_store(1).await;
        let (mut handler, mut sender) = mocked_server_handler(store);
        let peer = PeerId::random();

        // Failures can be reported before the request itself is received
        for id in 0..MAX_CONCURRENT_REQUESTS_PER_PEER as u64 {
            handler.on_failure(peer, id, InboundFailure::Timeout);
            drop(send_head_request(&mut handler, &mut sender, peer, id));
        }
        poll_handler_until_idle(&mut handler, &mut sender).await;

        let rx = send_head_request(&mut handler, &mut sender, peer, 100);
        let received = poll_handler_for_result(&mut handler, &mut sender, rx).await;
        assert_eq!(received[0].status_code, i32::from(StatusCode::Ok));
    }

    #[async_test]
    async fn finished_requests_free_their_slot() {
        let (store, _) = gen_filled_store(1).await;
        let (mut handler, mut sender) = mocked_server_handler(store);
        let peer = PeerId::random();

        let mut rxs: Vec<_> = (0..MAX_CONCURRENT_REQUESTS_PER_PEER as u64)
            .map(|id| send_head_request(&mut handler, &mut sender, peer, id))
            .collect();

        // A prepared response holds its slot until it is sent
        let rx = rxs.remove(0);
        poll_handler_for_result(&mut handler, &mut sender, rx).await;
        let mut rx = send_head_request(&mut handler, &mut sender, peer, 100);
        assert!(is_dropped(&mut rx));

        handler.on_response_sent(peer, 0);
        let mut rx = send_head_request(&mut handler, &mut sender, peer, 101);
        assert!(!is_dropped(&mut rx));

        handler.on_failure(peer, 101, InboundFailure::Timeout);
        let mut rx2 = send_head_request(&mut handler, &mut sender, peer, 102);
        assert!(!is_dropped(&mut rx2));

        // Task of the failed request is aborted, others are served
        poll_handler_for_result(&mut handler, &mut sender, rx2).await;
        poll_handler_until_idle(&mut handler, &mut sender).await;
        assert!(is_dropped(&mut rx));
    }

    fn send_head_request(
        handler: &mut HeaderExServerHandler<InMemoryStore, TestResponseSender>,
        sender: &mut TestResponseSender,
        peer: PeerId,
        request_id: u64,
    ) -> oneshot::Receiver<ResponseType> {
        let (tx, rx) = oneshot::channel();
        handler.on_request_received(peer, request_id, HeaderRequest::head_request(), sender, tx);
        rx
    }

    async fn poll_handler_until_idle(
        handler: &mut HeaderExServerHandler<InMemoryStore, TestResponseSender>,
        sender: &mut TestResponseSender,
    ) {
        while poll_fn(|cx| Poll::Ready(handler.poll(cx, sender)))
            .await
            .is_ready()
        {}
    }

    fn is_dropped(rx: &mut oneshot::Receiver<ResponseType>) -> bool {
        rx.try_recv() == Err(TryRecvError::Closed)
    }

    #[derive(Debug)]
    struct TestResponseSender;

    impl ResponseSender for TestResponseSender {
        type Channel = oneshot::Sender<ResponseType>;
        type RequestId = u64;

        fn send_response(&mut self, channel: Self::Channel, response: ResponseType) -> bool {
            channel.send(response).is_ok()
        }
    }

    fn mocked_server_handler(
        store: InMemoryStore,
    ) -> (
        HeaderExServerHandler<InMemoryStore, TestResponseSender>,
        TestResponseSender,
    ) {
        (
            HeaderExServerHandler::new(Arc::new(store)),
            TestResponseSender,
        )
    }

    // helper which waits for result over the test channel, while continuously polling the handler.
    async fn poll_handler_for_result<S>(
        handler: &mut HeaderExServerHandler<S, TestResponseSender>,
        response_sender: &mut TestResponseSender,
        mut response_channel: oneshot::Receiver<ResponseType>,
    ) -> Vec<HeaderResponse>
    where
        S: Store + 'static,
    {
        loop {
            select! {
                _ = poll_fn(|cx| handler.poll(cx, response_sender)) => continue,
                r = &mut response_channel => return r.unwrap(),
            }
        }
    }
}
