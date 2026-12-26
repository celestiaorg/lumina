//! Pool tracking for ShrEx protocol
//!
//! This module implements pool tracking with hash-specific pools and validation-based promotion.
//! When peers announce data availability via ShrEx/Sub, they are added to hash-specific pools.
//! Once a header is received and validated, the pool is promoted and peers are added to the
//! general discovered peers pool.

use std::collections::{HashMap, VecDeque};
use std::slice::Iter;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use celestia_proto::share::p2p::shrex::sub::RecentEdsNotification;
use celestia_types::{ExtendedHeader, hash::Hash};
use futures::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use libp2p::PeerId;
use lumina_utils::time::{Elapsed, timeout};
use prost::Message;
use tracing::{debug, trace, warn};

use crate::p2p::shrex::{EMPTY_EDS_DATA_HASH, Event};
use crate::store::{Store, StoreError};

const ROOT_HASH_WINDOW: u64 = 10;
// The same value as in go implementation
// https://github.com/celestiaorg/celestia-node/blob/da3b0d37488305051b6c8d2144a2caadfeadcc7d/share/shwap/p2p/shrex/peers/options.go#L54
const POOL_VALIDATION_TIMEOUT: Duration = Duration::from_secs(120);

/// Maximum number of heights for which notifications of one [`Origin`] are tracked.
///
/// Peers announce every height once. Heights are tracked while they are within
/// `ROOT_HASH_WINDOW`, or while they wait for a header for `POOL_VALIDATION_TIMEOUT`.
/// This is enough for block times down to 0.5 seconds.
const MAX_HEIGHTS_PER_ORIGIN: usize =
    2 * POOL_VALIDATION_TIMEOUT.as_secs() as usize + ROOT_HASH_WINDOW as usize;
/// Maximum number of notifications of one [`Origin`] that are tracked for a height.
///
/// There is no limit for all origins together, it grows with the number of connected peers.
const MAX_NOTIFICATIONS_PER_HEIGHT: usize = 64;

/// Pool tracker for managing hash-specific and discovered peer pools
pub struct PoolTracker<S> {
    /// Height-specific pools: height -> peer pool
    hash_pools: HashMap<u64, PeerPool>,
    /// Pools that were successfully validated
    validated_pools: HashMap<Hash, Vec<PeerId>>,
    /// Number of notifications per tracked height, for each origin
    notifications: HashMap<Origin, HashMap<u64, usize>>,
    /// Highest known validated store height
    subjective_head: Option<u64>,
    /// Header store
    store: Arc<S>,

    new_headers_tasks:
        FuturesUnordered<BoxFuture<'static, Result<ExtendedHeader, HeaderTaskError>>>,
    pending_events: VecDeque<Event>,
}

/// Origin of ShrEx/Sub notifications, each one has its own limits.
///
/// Notifications are signed by their source and are delivered only once, by the first peer
/// that sends them. Notifications of connected peers are therefore counted for the source,
/// so that they are not affected by the limits of the peer that delivered them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Origin {
    /// Notifications made by this connected peer
    Source(PeerId),
    /// Notifications made by peers that aren't connected to us, delivered by this peer
    Relay(PeerId),
}

#[derive(Debug, Clone, PartialEq)]
enum PeerPool {
    /// Candidates: height hasn't been validated yet, stores potential matches by hash
    /// The HashMap<PeerId, Hash> tracks each peer's vote to detect conflicting votes.
    Candidates((HashMap<PeerId, Hash>, HashMap<Hash, Vec<PeerId>>)),
    /// Validated: hash for this height has been accepted, all peers moved to discovered
    Validated(Hash),
}

impl Default for PeerPool {
    fn default() -> Self {
        PeerPool::Candidates((HashMap::new(), HashMap::new()))
    }
}

pub(super) struct EdsNotification {
    /// Block height this EDS belongs to
    pub height: u64,
    /// Data hash
    pub data_hash: Hash,
}

#[derive(thiserror::Error, Debug)]
pub enum NotifcationValidationError {
    /// Error deserializing received notification
    #[error("Error deserializing message: {0}")]
    ErrorDeserializingMessage(#[from] prost::DecodeError),
    /// Invalid notification with wrong hash length
    #[error("Invalid hash length, expected 32, got {0}")]
    InvalidHashLength(usize),
    /// Invalid notification with empty block's data hash
    #[error("Invalid notification about empty block")]
    InvalidEmptyBlockDataHash,
    /// Invalid notification with all-zero hash
    #[error("Received notification with zero hash")]
    InvalidZeroHash,
    /// Invalid notification with zero height
    #[error("Received notification with zero height")]
    InvalidZeroHeight,
}

#[derive(thiserror::Error, Debug)]
enum HeaderTaskError {
    /// Timeout occurred before header was received and validated by the node
    #[error("Timeout waiting for header at height {0}")]
    Timeout(u64),
    /// Propagated from the [`Store`]
    #[error("Store error when waiting for header at {height}: {source}")]
    StoreError { height: u64, source: StoreError },
}

#[derive(thiserror::Error, Debug)]
pub(crate) enum GetPoolError {
    #[error("Pool candidates exist but aren't validated yet")]
    CandidatesNotValidated,

    #[error("Pool for given height is old and was likely already pruned")]
    HeightTooOld,

    #[error("Height not tracked, either from future, or no notifications received")]
    HeightNotTracked,
}

impl EdsNotification {
    pub fn deserialize_and_validate(data: &[u8]) -> Result<Self, NotifcationValidationError> {
        let RecentEdsNotification { height, data_hash } = RecentEdsNotification::decode(data)?;
        if height == 0 {
            return Err(NotifcationValidationError::InvalidZeroHeight);
        }
        if data_hash.iter().all(|v| *v == 0) {
            return Err(NotifcationValidationError::InvalidZeroHash);
        }
        let data_hash = Hash::Sha256(
            data_hash
                .try_into()
                .map_err(|v: Vec<_>| NotifcationValidationError::InvalidHashLength(v.len()))?,
        );
        if data_hash == *EMPTY_EDS_DATA_HASH {
            return Err(NotifcationValidationError::InvalidEmptyBlockDataHash);
        }
        Ok(EdsNotification { height, data_hash })
    }
}

impl<S> PoolTracker<S>
where
    S: Store + 'static,
{
    /// Create a new PoolTracker with custom stored heights amount
    pub fn new(store: Arc<S>) -> Self {
        let s = store.clone();
        let get_subjective_head = async move {
            let header = match s.get_head().await {
                Err(StoreError::NotFound) => {
                    // empty store returns NotFound for head, wait for first header
                    s.wait_new_head().await;
                    s.get_head().await
                }
                other => other,
            }
            // Height is used only for cleaning up pools so it's ok to pass dummy value
            // here as we don't have any yet.
            .map_err(|source| HeaderTaskError::StoreError { height: 0, source })?;
            Ok(header)
        }
        .boxed();

        Self {
            hash_pools: HashMap::new(),
            validated_pools: HashMap::new(),
            notifications: HashMap::new(),
            subjective_head: None,
            store,
            new_headers_tasks: FuturesUnordered::from_iter([get_subjective_head]),
            pending_events: VecDeque::new(),
        }
    }

    /// Handle a ShrEx/Sub notification of `source` that was delivered by `propagation_source`.
    ///
    /// Notifications above the limits of their origin are ignored.
    pub fn on_notification(
        &mut self,
        propagation_source: PeerId,
        source: PeerId,
        is_source_connected: bool,
        data_hash: Hash,
        height: u64,
    ) {
        if self.is_stale(height) {
            return;
        }

        let origin = if is_source_connected {
            Origin::Source(source)
        } else {
            Origin::Relay(propagation_source)
        };

        if !self.count_notification(origin, height) {
            debug!("Ignoring notification for height {height}, limit reached for {origin:?}");
            return;
        }

        self.add_peer_for_hash(source, data_hash, height);
    }

    /// Counts the notification, unless `origin` reached one of its limits.
    fn count_notification(&mut self, origin: Origin, height: u64) -> bool {
        let heights = self.notifications.entry(origin).or_default();

        if heights.len() >= MAX_HEIGHTS_PER_ORIGIN && !heights.contains_key(&height) {
            return false;
        }

        let count = heights.entry(height).or_default();
        if *count >= MAX_NOTIFICATIONS_PER_HEIGHT {
            return false;
        }

        *count += 1;
        true
    }

    fn is_stale(&self, height: u64) -> bool {
        self.subjective_head
            .map(stale_height_threshold)
            .is_none_or(|stale_height| height <= stale_height)
    }

    /// Stop tracking the height
    fn remove_height(&mut self, height: u64) -> Option<PeerPool> {
        self.retain_notifications(|h| h != height);
        self.hash_pools.remove(&height)
    }

    fn retain_notifications(&mut self, keep_height: impl Fn(u64) -> bool) {
        self.notifications.retain(|_, heights| {
            heights.retain(|height, _| keep_height(*height));
            !heights.is_empty()
        });
    }

    /// Add peer from ShrEx/Sub notification
    ///
    /// Called when receiving a ShrEx/Sub notification. The peer is added to the hash-specific pool.
    /// If the pool is already validated, the peer is immediately promoted to discovered peers.
    pub fn add_peer_for_hash(&mut self, peer_id: PeerId, data_hash: Hash, height: u64) {
        if self.is_stale(height) {
            return;
        }

        let pool = match self.hash_pools.get_mut(&height) {
            Some(pool) => pool,
            None => {
                trace!("New pool for height {height}");
                self.queue_get_header_from_store(height);
                self.hash_pools.entry(height).or_default()
            }
        };

        match pool {
            PeerPool::Candidates((voted, candidates)) => {
                match voted.get(&peer_id) {
                    Some(previous_hash) if *previous_hash == data_hash => {
                        // Same hash again (e.g. gossipsub re-delivery), ignore
                        trace!("Ignoring duplicate notification from {peer_id} at height {height}");
                        return;
                    }
                    Some(_) => {
                        // Voted for a different hash — misbehaviour
                        trace!("Blocking peer {peer_id} for conflicting vote at height {height}");
                        self.pending_events
                            .push_back(Event::BlockPeers(vec![peer_id]));
                        return;
                    }
                    None => {}
                }
                voted.insert(peer_id, data_hash);
                candidates
                    .entry(data_hash)
                    .or_insert_with(Vec::new)
                    .push(peer_id);
            }
            PeerPool::Validated(validated_hash) => {
                if *validated_hash == data_hash {
                    let peers = self.validated_pools.entry(data_hash).or_default();
                    if peers.contains(&peer_id) {
                        trace!("Ignoring duplicate notification from {peer_id} at height {height}");
                        return;
                    }
                    peers.push(peer_id);
                    self.pending_events
                        .push_back(Event::AddPeers(vec![peer_id]));
                } else {
                    self.pending_events
                        .push_back(Event::BlockPeers(vec![peer_id]));
                }
            }
        }
    }

    /// Return peer pool for the provided block height.
    ///
    /// Returns a list of peers that can be queried for data at a given block.
    /// If the pool doesn't exist, it might already be pruned, not yet exist, or
    /// tracker hasn't received any notifications about availability, e.g. if the
    /// block was empty.
    ///
    /// In case the pool exists but has no peers, we only received invalid notifications,
    /// i.e. all the peers advertised data root that didn't match the one from the synced
    /// header.
    pub fn get_pool(&self, height: u64) -> Result<Iter<'_, PeerId>, GetPoolError> {
        match self.hash_pools.get(&height) {
            Some(PeerPool::Validated(data_hash)) => Ok(self
                .validated_pools
                .get(data_hash)
                .expect("must exist if hash_pool exists")
                .iter()),
            Some(PeerPool::Candidates(_)) => Err(GetPoolError::CandidatesNotValidated),
            None => {
                if self
                    .subjective_head
                    .is_some_and(|head| height <= stale_height_threshold(head))
                {
                    Err(GetPoolError::HeightTooOld)
                } else {
                    Err(GetPoolError::HeightNotTracked)
                }
            }
        }
    }

    /// Remove peer from all pools
    pub fn remove_peer(&mut self, peer_id: &PeerId) {
        for pool in self.hash_pools.values_mut() {
            match pool {
                PeerPool::Candidates((voted, candidates)) => {
                    voted.remove(peer_id);
                    for peers in candidates.values_mut() {
                        peers.retain(|p| p != peer_id);
                    }
                }
                PeerPool::Validated(_) => (),
            }
        }

        for pool in self.validated_pools.values_mut() {
            pool.retain(|p| p != peer_id);
        }
    }

    fn queue_get_header_from_store(&mut self, height: u64) {
        let store = self.store.clone();

        self.new_headers_tasks.push(
            async move {
                timeout(POOL_VALIDATION_TIMEOUT, store.wait_height(height))
                    .await
                    .map_err(|_: Elapsed| HeaderTaskError::Timeout(height))?
                    .map_err(|source| HeaderTaskError::StoreError { height, source })?;
                store
                    .get_by_height(height)
                    .await
                    .map_err(|source| HeaderTaskError::StoreError { height, source })
            }
            .boxed(),
        );
    }

    pub(super) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Option<Event>> {
        loop {
            if let Some(ev) = self.pending_events.pop_front() {
                // remove blocked peers from all pools
                if let Event::BlockPeers(peers) = &ev {
                    for peer in peers {
                        self.remove_peer(peer);
                    }
                }
                return Poll::Ready(Some(ev));
            }

            let Some(header) = ready!(self.new_headers_tasks.poll_next_unpin(cx)) else {
                return Poll::Pending;
            };

            let header = match header {
                Ok(h) => h,
                Err(HeaderTaskError::Timeout(height)) => {
                    // blacklist all the peers who announced availability for headers
                    // we haven't received
                    // TODO: we might have just lost internet, but for now, this equals
                    // the behaviour of the go shrex peer manager. Also we should likely
                    // receive notifications and headers around the same time, so the race
                    // should be tiny
                    if let Some(PeerPool::Candidates((peers, _))) = self.remove_height(height) {
                        let bad_peers = peers.into_keys().collect();
                        self.pending_events.push_back(Event::BlockPeers(bad_peers));
                    }
                    continue;
                }
                Err(HeaderTaskError::StoreError { height, source }) => {
                    debug!("Store error waiting for header at {height}: {source}");
                    self.remove_height(height);
                    continue;
                }
            };

            let height = header.height();
            let data_hash = header
                .header
                .data_hash
                .expect("headers from store must pass validate");

            self.try_update_subjective_head(height);
            self.validate_pool(data_hash, height);

            return Poll::Ready(None);
        }
    }

    /// Validate pool on header receipt
    ///
    /// Validates the pool with a valid header, promoting all peers for the matching hash to
    /// discovered peers.
    fn validate_pool(&mut self, data_hash: Hash, height: u64) {
        if let Some(pool) = self.hash_pools.get_mut(&height) {
            match pool {
                PeerPool::Candidates((_, candidates)) => {
                    let validated_peers = candidates.remove(&data_hash).unwrap_or_default();

                    if !validated_peers.is_empty() {
                        self.pending_events
                            .push_back(Event::AddPeers(validated_peers.clone()));
                    }

                    let bad_peers: Vec<PeerId> = candidates
                        .values()
                        .flat_map(|pool| pool.iter().cloned())
                        .collect();

                    trace!(
                        "Promoted valid pool for {height} with {} peers, {} peers blacklisted",
                        validated_peers.len(),
                        bad_peers.len()
                    );

                    if !bad_peers.is_empty() {
                        self.pending_events.push_back(Event::BlockPeers(bad_peers));
                    }

                    self.validated_pools.insert(data_hash, validated_peers);
                    *pool = PeerPool::Validated(data_hash);
                }
                PeerPool::Validated(_) => {
                    warn!("Multiple validate_pool for the same height, should not happen");
                }
            }
        }
    }

    fn try_update_subjective_head(&mut self, height: u64) {
        let Some(old_subjective_head) = self.subjective_head else {
            self.subjective_head = Some(height);
            return;
        };

        if height <= old_subjective_head {
            return;
        }

        let to_evict_start = stale_height_threshold(old_subjective_head);
        let to_evict_end = stale_height_threshold(height);
        self.subjective_head = Some(height);

        for h in to_evict_start..=to_evict_end {
            match self.hash_pools.remove(&h) {
                Some(PeerPool::Validated(hash)) => {
                    self.validated_pools.remove(&hash);
                }
                Some(PeerPool::Candidates(..)) | None => (),
            }
        }
        self.retain_notifications(|h| h > to_evict_end);
    }
}

fn stale_height_threshold(subjective_head: u64) -> u64 {
    subjective_head.saturating_sub(ROOT_HASH_WINDOW)
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;
    use crate::store::InMemoryStore;
    use crate::test_utils::gen_filled_store;
    use celestia_types::test_utils::ExtendedHeaderGenerator;
    use futures::future::poll_fn;
    use lumina_utils::test_utils::async_test;

    fn vec_to_set<T: std::hash::Hash + Eq>(v: Vec<T>) -> HashSet<T> {
        v.into_iter().collect()
    }

    #[async_test]
    async fn notification_first() {
        let (mut tracker, store, mut g) = setup_tracker(10).await;
        let header = g.next();
        let height = header.height();
        let peer0 = PeerId::random();
        let hash0 = header.header.data_hash.unwrap();

        tracker.add_peer_for_hash(peer0, hash0, height);

        store.insert(header).await.unwrap();
        assert_peers_added(&mut tracker, [&peer0]).await;

        let height_peers: Vec<_> = tracker.get_pool(height).unwrap().collect();
        assert_eq!(height_peers, vec![&peer0]);
    }

    #[async_test]
    async fn unknown_hash() {
        let (mut tracker, store, mut g) = setup_tracker(10).await;
        let header = g.next();
        let height = header.height();
        let peer0 = PeerId::random();
        let other_hash = Hash::Sha256([1u8; 32]);

        tracker.add_peer_for_hash(peer0, other_hash, height);

        store.insert(header).await.unwrap();
        assert_peers_blocked(&mut tracker, [&peer0]).await;

        assert!(matches!(
            tracker.get_pool(height + 1),
            Err(GetPoolError::HeightNotTracked)
        ));
        assert!(tracker.get_pool(height).unwrap().count() == 0);
    }

    #[async_test]
    async fn pool_not_yet_validated() {
        let (mut tracker, store, mut g) = setup_tracker(10).await;
        let header = g.next();
        let height = header.height();
        let hash = header.header.data_hash.unwrap();
        let peer0 = PeerId::random();

        tracker.add_peer_for_hash(peer0, hash, height);

        assert!(matches!(
            tracker.get_pool(height),
            Err(GetPoolError::CandidatesNotValidated)
        ));

        store.insert(header).await.unwrap();
        poll_fn(|ctx| tracker.poll(ctx)).await;

        let peers: Vec<_> = tracker.get_pool(height).unwrap().collect();
        assert_eq!(peers, vec![&peer0]);
    }

    #[async_test]
    async fn hash_selection() {
        let (mut tracker, store, mut g) = setup_tracker(10).await;
        let header = g.next();
        let height = header.height();

        let peer0 = PeerId::random();
        let peer1_0 = PeerId::random();
        let peer1_1 = PeerId::random();
        let hash0 = Hash::Sha256([1u8; 32]);
        let valid_hash = header.header.data_hash.unwrap();

        tracker.add_peer_for_hash(peer0, hash0, height);
        tracker.add_peer_for_hash(peer1_0, valid_hash, height);
        tracker.add_peer_for_hash(peer1_1, valid_hash, height);

        store.insert(header).await.unwrap();

        assert_peers_added(&mut tracker, [&peer1_0, &peer1_1]).await;
        assert_peers_blocked(&mut tracker, [&peer0]).await;

        let height_peers: HashSet<_> = tracker.get_pool(height).unwrap().collect();
        assert_eq!(height_peers, vec_to_set(vec![&peer1_0, &peer1_1]));
    }

    #[async_test]
    async fn add_to_validated_pool() {
        let (mut tracker, store, mut g) = setup_tracker(10).await;
        let header = g.next();
        let height = header.height();

        let peer0 = PeerId::random();
        let peer1 = PeerId::random();
        let peer2 = PeerId::random();
        let peer3 = PeerId::random();
        let valid_hash = header.header.data_hash.unwrap();
        let invalid_hash = Hash::Sha256([2u8; 32]);

        tracker.add_peer_for_hash(peer0, valid_hash, height);

        store.insert(header).await.unwrap();
        assert_peers_added(&mut tracker, [&peer0]).await;

        let peers: Vec<_> = tracker.get_pool(height).unwrap().collect();
        assert_eq!(peers, vec![&peer0]);

        tracker.add_peer_for_hash(peer1, valid_hash, height);
        assert_peers_added(&mut tracker, [&peer1]).await;

        tracker.add_peer_for_hash(peer2, valid_hash, height);
        assert_peers_added(&mut tracker, [&peer2]).await;

        tracker.add_peer_for_hash(peer3, invalid_hash, height);
        assert_peers_blocked(&mut tracker, [&peer3]).await;

        let discovered_peers: HashSet<_> = tracker.get_pool(height).unwrap().collect();
        assert_eq!(discovered_peers, vec_to_set(vec![&peer0, &peer1, &peer2]));
    }

    #[async_test]
    async fn duplicate_votes() {
        let (mut tracker, store, mut g) = setup_tracker(10).await;
        let header = g.next();
        let height = header.height();

        let valid_hash = header.header.data_hash.unwrap();
        let peer0 = PeerId::random();
        let invalid_hash0 = Hash::Sha256([2u8; 32]);
        let peer1 = PeerId::random();
        let invalid_hash1 = Hash::Sha256([3u8; 32]);

        // the second vote will block the peer
        tracker.add_peer_for_hash(peer0, valid_hash, height);
        tracker.add_peer_for_hash(peer0, invalid_hash0, height);
        assert_peers_blocked(&mut tracker, [&peer0]).await;

        tracker.add_peer_for_hash(peer1, invalid_hash1, height);
        tracker.add_peer_for_hash(peer1, valid_hash, height);
        assert_peers_blocked(&mut tracker, [&peer1]).await;

        store.insert(header).await.unwrap();
        poll_fn(|ctx| tracker.poll(ctx)).await;

        let discovered_peers: Vec<_> = tracker.get_pool(height).unwrap().collect();
        assert!(discovered_peers.is_empty());
    }

    #[async_test]
    async fn ignore_old_heights() {
        let (mut tracker, store, mut g) = setup_tracker(1).await;
        let old_header = g.next();
        let headers = g.next_many(ROOT_HASH_WINDOW);

        let valid_stale_hash = old_header.header.data_hash.unwrap();
        let stale_height = old_header.height();
        let old_peer = PeerId::random();

        store.insert(old_header).await.unwrap();

        let newest_hash = headers.last().unwrap().header.data_hash.unwrap();
        let newest_height = headers.last().unwrap().height();
        store.insert(headers).await.unwrap();

        // trigger subjective head update in peer tracker
        tracker.add_peer_for_hash(PeerId::random(), newest_hash, newest_height);
        poll_fn(|ctx| tracker.poll(ctx)).await;

        // receive notification about stale height
        tracker.add_peer_for_hash(old_peer, valid_stale_hash, stale_height);

        assert!(matches!(
            tracker.get_pool(stale_height),
            Err(GetPoolError::HeightTooOld)
        ));
    }

    #[async_test]
    async fn eviction() {
        let (mut tracker, store, mut g) = setup_tracker(3).await;
        let old_header = g.next();
        let headers = g.next_many(ROOT_HASH_WINDOW);
        let new_head = headers.last().unwrap().clone();

        let stale_hash = old_header.header.data_hash.unwrap();
        let stale_height = old_header.height();
        let old_peer = PeerId::random();

        tracker.add_peer_for_hash(old_peer, stale_hash, stale_height);
        store.insert(old_header).await.unwrap();
        assert_peers_added(&mut tracker, [&old_peer]).await;

        let discovered_peers: Vec<_> = tracker.get_pool(stale_height).unwrap().collect();
        assert_eq!(discovered_peers, vec![&old_peer]);

        store.insert(headers).await.unwrap();
        let peer = PeerId::random();
        // Only signal actually moving the pool tracker forward in terms of new heights
        // is shrex notifications. This shouldn't cause problems irl (if we stop receiving them,
        // only part that's affected is clean up, and we're not getting new data). This means that,
        // during tests we need to trigger cleanup, by explicitly sending a shrex
        // notification for a new height.
        tracker.add_peer_for_hash(peer, new_head.header.data_hash.unwrap(), new_head.height());
        assert_peers_added(&mut tracker, [&peer]).await;

        // we no longer track this pool, shouldn't trigger event
        let slow_notification_peer = PeerId::random();
        tracker.add_peer_for_hash(slow_notification_peer, stale_hash, stale_height);
        assert!(poll_until_pending(&mut tracker).await.is_empty());

        assert!(matches!(
            tracker.get_pool(stale_height),
            Err(GetPoolError::HeightTooOld)
        ));
    }

    #[async_test]
    async fn peer_selection() {
        let (mut tracker, store, mut g) = setup_tracker(10).await;
        let headers = g.next_many(2);

        let peer0 = PeerId::random();
        let peer1 = PeerId::random();
        let peer2 = PeerId::random();
        let hash0 = headers[0].header.data_hash.unwrap();
        let height0 = headers[0].height();
        let hash1 = headers[1].header.data_hash.unwrap();
        let height1 = headers[1].height();
        let invalid_hash = Hash::Sha256([3u8; 32]);

        tracker.add_peer_for_hash(peer0, hash0, height0);
        tracker.add_peer_for_hash(peer1, hash0, height0);
        store.insert(&headers[0]).await.unwrap();
        poll_until_pending(&mut tracker).await;

        tracker.add_peer_for_hash(peer0, hash1, height1);
        tracker.add_peer_for_hash(peer1, invalid_hash, height1);
        tracker.add_peer_for_hash(peer2, hash1, height1);
        store.insert(&headers[1]).await.unwrap();
        poll_until_pending(&mut tracker).await;

        // peer0 and peer2 sent notification for height1, they should go first
        let height_peers: HashSet<_> = tracker.get_pool(height1).unwrap().collect();
        assert_eq!(height_peers, vec_to_set(vec![&peer0, &peer2]));
    }

    #[async_test]
    async fn remove_peer() {
        let (mut tracker, store, mut g) = setup_tracker(10).await;
        let headers = g.next_many(2);
        let peer0 = PeerId::random();
        let peer1 = PeerId::random();
        let hash0 = headers[0].header.data_hash.unwrap();
        let height0 = headers[0].height();
        let hash1 = headers[1].header.data_hash.unwrap();
        let height1 = headers[1].height();

        tracker.add_peer_for_hash(peer0, hash0, height0);
        tracker.add_peer_for_hash(peer1, hash0, height0);

        store.insert(&headers[0]).await.unwrap();
        poll_until_pending(&mut tracker).await;

        let discovered_peers: HashSet<_> = tracker.get_pool(height0).unwrap().collect();
        assert_eq!(discovered_peers, vec_to_set(vec![&peer0, &peer1]));

        tracker.add_peer_for_hash(peer0, hash0, height1);
        tracker.add_peer_for_hash(peer1, hash1, height1);

        tracker.remove_peer(&peer0);

        let discovered_peers: Vec<_> = tracker.get_pool(height0).unwrap().collect();
        assert_eq!(discovered_peers, vec![&peer1]);

        store.insert(&headers[1]).await.unwrap();
        poll_until_pending(&mut tracker).await;

        let height_peers: Vec<_> = tracker.get_pool(height1).unwrap().collect();
        assert_eq!(height_peers, vec![&peer1]);
    }

    #[async_test]
    async fn notifications_per_height_are_limited() {
        let (mut tracker, _store, mut g) = setup_tracker(10).await;
        let header = g.next();
        let height = header.height();
        let hash = header.header.data_hash.unwrap();
        let relay = PeerId::random();

        for _ in 0..MAX_NOTIFICATIONS_PER_HEIGHT + 10 {
            tracker.on_notification(relay, PeerId::random(), false, hash, height);
        }
        assert_eq!(candidates(&tracker, height), MAX_NOTIFICATIONS_PER_HEIGHT);

        // Own notifications of the relay, and the ones from other peers, have separate limits
        tracker.on_notification(relay, relay, true, hash, height);
        tracker.on_notification(PeerId::random(), PeerId::random(), false, hash, height);
        assert_eq!(
            candidates(&tracker, height),
            MAX_NOTIFICATIONS_PER_HEIGHT + 2
        );
    }

    #[async_test]
    async fn connected_sources_do_not_use_limits_of_relay() {
        let (mut tracker, _store, mut g) = setup_tracker(10).await;
        let header = g.next();
        let height = header.height();
        let hash = header.header.data_hash.unwrap();
        let relay = PeerId::random();

        for _ in 0..MAX_NOTIFICATIONS_PER_HEIGHT {
            tracker.on_notification(relay, PeerId::random(), false, hash, height);
        }
        let connected = PeerId::random();
        tracker.on_notification(relay, connected, true, hash, height);
        assert_eq!(
            candidates(&tracker, height),
            MAX_NOTIFICATIONS_PER_HEIGHT + 1
        );

        // They still use the limits of the source
        for height in 100..100 + MAX_HEIGHTS_PER_ORIGIN as u64 + 10 {
            tracker.on_notification(relay, connected, true, hash, height);
        }
        assert_eq!(tracker.hash_pools.len(), MAX_HEIGHTS_PER_ORIGIN);
    }

    #[async_test]
    async fn all_heights_within_validation_timeout_are_tracked() {
        const BLOCK_TIME: Duration = Duration::from_millis(800);

        let (mut tracker, _store, _) = setup_tracker(10).await;
        let hash = Hash::Sha256([1u8; 32]);
        let peer = PeerId::random();
        let heights = POOL_VALIDATION_TIMEOUT.div_duration_f64(BLOCK_TIME) as u64;
        let heights = heights + ROOT_HASH_WINDOW;

        for height in 100..100 + heights {
            tracker.on_notification(peer, peer, true, hash, height);
        }
        assert_eq!(tracker.hash_pools.len() as u64, heights);
    }

    #[async_test]
    async fn heights_per_origin_are_limited() {
        let (mut tracker, _store, _) = setup_tracker(10).await;
        let hash = Hash::Sha256([1u8; 32]);
        let peer = PeerId::random();
        let max = MAX_HEIGHTS_PER_ORIGIN as u64;

        for height in 100..100 + max + 10 {
            tracker.on_notification(peer, peer, true, hash, height);
        }
        assert_eq!(tracker.hash_pools.len(), MAX_HEIGHTS_PER_ORIGIN);

        // Other peers can still announce new heights
        let other = PeerId::random();
        tracker.on_notification(other, other, true, hash, 100 + max);
        assert_eq!(candidates(&tracker, 100 + max), 1);
    }

    #[async_test]
    async fn evicted_heights_free_their_slots() {
        let (mut tracker, store, mut g) = setup_tracker(1).await;
        let peer = PeerId::random();

        // More heights than the limit, but only a few of them are tracked at once
        for header in g.next_many(MAX_HEIGHTS_PER_ORIGIN as u64 + 10) {
            let height = header.height();
            tracker.on_notification(peer, peer, true, header.header.data_hash.unwrap(), height);
            store.insert(header).await.unwrap();
            assert_peers_added(&mut tracker, [&peer]).await;
            assert_eq!(tracker.get_pool(height).unwrap().count(), 1);
        }
    }

    #[async_test]
    async fn validated_pool_has_unique_peers() {
        let (mut tracker, store, mut g) = setup_tracker(10).await;
        let header = g.next();
        let height = header.height();
        let hash = header.header.data_hash.unwrap();
        let peer = PeerId::random();

        tracker.add_peer_for_hash(peer, hash, height);
        store.insert(header).await.unwrap();
        assert_peers_added(&mut tracker, [&peer]).await;

        tracker.add_peer_for_hash(peer, hash, height);
        assert!(poll_until_pending(&mut tracker).await.is_empty());
        assert_eq!(tracker.get_pool(height).unwrap().count(), 1);
    }

    fn candidates(tracker: &PoolTracker<InMemoryStore>, height: u64) -> usize {
        match &tracker.hash_pools[&height] {
            PeerPool::Candidates((voted, _)) => voted.len(),
            PeerPool::Validated(_) => panic!("pool is validated"),
        }
    }

    async fn setup_tracker(
        height: u64,
    ) -> (
        PoolTracker<InMemoryStore>,
        Arc<InMemoryStore>,
        ExtendedHeaderGenerator,
    ) {
        let (store, g) = gen_filled_store(height).await;
        let store = Arc::new(store);
        let mut tracker = PoolTracker::new(store.clone());

        // Since pool tracker starts with empty subjective_head and a pending task
        // to initialise it from the store, we poll until that finishes.
        // During normal operations this would be handled naturally as libp2p polls
        // components, but in tests we want to guarantee that the tracker is ready.
        poll_fn(|ctx| tracker.poll(ctx)).await;

        (tracker, store, g)
    }

    async fn assert_peers_added<'a>(
        tracker: &mut PoolTracker<InMemoryStore>,
        added: impl IntoIterator<Item = &'a PeerId>,
    ) {
        let Event::AddPeers(peers) = next_event(tracker).await else {
            panic!("Invalid event type, expected AddPeers");
        };
        assert_eq!(
            peers.iter().collect::<HashSet<_>>(),
            added.into_iter().collect()
        );
    }

    async fn assert_peers_blocked<'a>(
        tracker: &mut PoolTracker<InMemoryStore>,
        blocked: impl IntoIterator<Item = &'a PeerId>,
    ) {
        let Event::BlockPeers(peers) = next_event(tracker).await else {
            panic!("Invalid event type, expected BlockPeers");
        };
        assert_eq!(
            peers.iter().collect::<HashSet<_>>(),
            blocked.into_iter().collect()
        );
    }

    async fn next_event(tracker: &mut PoolTracker<InMemoryStore>) -> Event {
        loop {
            if let Some(ev) = poll_fn(|ctx| tracker.poll(ctx)).await {
                return ev;
            }
        }
    }

    async fn poll_until_pending(tracker: &mut PoolTracker<InMemoryStore>) -> Vec<Event> {
        let mut events = Vec::new();

        poll_fn(|ctx| {
            match tracker.poll(ctx) {
                Poll::Ready(Some(ev)) => events.push(ev),
                Poll::Pending => return Poll::Ready(()),
                _ => (),
            }

            ctx.waker().wake_by_ref();
            Poll::Pending
        })
        .await;

        events
    }
}
