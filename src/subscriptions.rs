//! Scripthash subscriptions shared by all clients. See doc/public-server-phase1.md.
//!
//! Every distinct subscribed scripthash has exactly one status, shared by all the
//! clients subscribing to it: clients hold strong references ([`Shared`]) and the
//! [`Hub`] holds weak ones, so an entry goes away once its last subscriber does.
//! The hub is generic over the status type so its bookkeeping can be tested
//! without bitcoind.
//!
//! # Lock order
//!
//! `index` -> `mempool` -> status entry -> hub. The hub lock is innermost: it is
//! never held while locking a status entry, the index or the mempool, and status
//! entries are never locked while holding the hub lock.

use bindex::ScriptHash;

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use crate::{metrics::Gauge, types::StatusHash};

/// A status shared by every client subscribed to the same scripthash.
pub(crate) type Shared<S> = Arc<Mutex<S>>;

/// Lock a shared status. A panic while holding the lock leaves the status
/// consistent enough to be re-synced, so poisoning is ignored.
pub(crate) fn lock<S>(status: &Mutex<S>) -> MutexGuard<'_, S> {
    status
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Below this many entries, dead entries are only pruned on [`Hub::live`].
const MIN_PRUNE_THRESHOLD: usize = 1024;

/// A subscription was refused because a limit was reached. Reported to the
/// client as a JSON-RPC error; the connection is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LimitError {
    /// The client already holds `limit` subscriptions.
    PerClient { limit: usize },
    /// The server already tracks `limit` distinct scripthashes.
    Global { limit: usize },
}

impl fmt::Display for LimitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LimitError::PerClient { limit } => write!(
                f,
                "subscription limit reached: at most {} scripthashes per connection",
                limit
            ),
            LimitError::Global { limit } => write!(
                f,
                "server subscription limit reached ({} scripthashes), try again later",
                limit
            ),
        }
    }
}

impl std::error::Error for LimitError {}

struct Entries<S> {
    map: HashMap<ScriptHash, Weak<Mutex<S>>>,
    /// Inserted since the last [`Hub::live`] snapshot (see [`Snapshot::fresh`]).
    fresh: HashSet<ScriptHash>,
    /// Prune dead entries when `map` grows beyond this (amortized O(1) per insert).
    prune_threshold: usize,
}

impl<S> Entries<S> {
    fn prune(&mut self) {
        self.map.retain(|_, weak| weak.strong_count() > 0);
        let map = &self.map;
        self.fresh.retain(|scripthash| map.contains_key(scripthash));
        self.prune_threshold = MIN_PRUNE_THRESHOLD.max(2 * self.map.len());
    }

    fn get(&self, scripthash: &ScriptHash) -> Option<Shared<S>> {
        self.map.get(scripthash).and_then(Weak::upgrade)
    }
}

/// Live entries of the hub at one point in time.
pub(crate) struct Snapshot<S> {
    pub entries: Vec<(ScriptHash, Shared<S>)>,
    /// Scripthashes inserted since the previous snapshot. Their status may have been
    /// computed before the latest index/mempool change and already been sent to a
    /// client, so they must be re-checked even if re-syncing does not change them.
    pub fresh: HashSet<ScriptHash>,
}

/// One shared status per distinct subscribed scripthash.
pub(crate) struct Hub<S> {
    entries: Mutex<Entries<S>>,
    max_subscriptions: usize,
    gauge: Gauge,
}

impl<S> Hub<S> {
    /// `gauge` reports the number of distinct subscribed scripthashes.
    pub fn new(max_subscriptions: usize, gauge: Gauge) -> Self {
        Self {
            entries: Mutex::new(Entries {
                map: HashMap::new(),
                fresh: HashSet::new(),
                prune_threshold: MIN_PRUNE_THRESHOLD,
            }),
            max_subscriptions,
            gauge,
        }
    }

    fn entries(&self) -> MutexGuard<'_, Entries<S>> {
        lock(&self.entries)
    }

    fn update_gauge(&self, entries: &Entries<S>) {
        self.gauge.set("scripthashes", entries.map.len() as f64);
    }

    /// The live status of `scripthash`, if any client is subscribed to it.
    pub fn get(&self, scripthash: &ScriptHash) -> Option<Shared<S>> {
        self.entries().get(scripthash)
    }

    /// Share `status` for `scripthash`. If another client inserted a live status
    /// first, that one is returned instead (and `status` is dropped), so callers
    /// may compute statuses concurrently without holding the hub lock.
    pub fn insert(&self, scripthash: ScriptHash, status: S) -> Result<Shared<S>, LimitError> {
        let mut entries = self.entries();
        if let Some(existing) = entries.get(&scripthash) {
            return Ok(existing);
        }
        if entries.map.len() >= self.max_subscriptions
            || entries.map.len() >= entries.prune_threshold
        {
            entries.prune();
        }
        if entries.map.len() >= self.max_subscriptions {
            self.update_gauge(&entries);
            return Err(LimitError::Global {
                limit: self.max_subscriptions,
            });
        }
        let shared = Arc::new(Mutex::new(status));
        entries.map.insert(scripthash, Arc::downgrade(&shared));
        entries.fresh.insert(scripthash);
        self.update_gauge(&entries);
        Ok(shared)
    }

    /// Drop a client's reference, removing the hub entry if it was the last one.
    pub fn release(&self, scripthash: ScriptHash, status: Shared<S>) {
        drop(status);
        let mut entries = self.entries();
        // Another client may have re-inserted the scripthash meanwhile: only remove dead entries.
        if entries
            .map
            .get(&scripthash)
            .is_some_and(|weak| weak.strong_count() == 0)
        {
            entries.map.remove(&scripthash);
            entries.fresh.remove(&scripthash);
            self.update_gauge(&entries);
        }
    }

    /// Prune dead entries and return the live ones, plus those inserted since the last call.
    pub fn live(&self) -> Snapshot<S> {
        let mut entries = self.entries();
        entries.prune();
        self.update_gauge(&entries);
        let fresh = std::mem::take(&mut entries.fresh);
        let entries = entries
            .map
            .iter()
            .filter_map(|(scripthash, weak)| Some((*scripthash, weak.upgrade()?)))
            .collect();
        Snapshot { entries, fresh }
    }

    /// Number of entries (including dead ones not yet pruned).
    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries().map.len()
    }
}

/// A scripthash status, as far as subscription bookkeeping is concerned.
pub(crate) trait Status {
    fn statushash(&self) -> Option<StatusHash>;
}

/// One client's subscription to a shared status.
struct Subscription<S> {
    status: Shared<S>,
    /// Status hash last sent to this client (in a response or a notification).
    sent: Option<StatusHash>,
}

/// The scripthashes a single client is subscribed to, and what it was last sent.
pub(crate) struct Subscriptions<S> {
    map: HashMap<ScriptHash, Subscription<S>>,
}

impl<S> Default for Subscriptions<S> {
    fn default() -> Self {
        Self {
            map: HashMap::new(),
        }
    }
}

impl<S: Status> Subscriptions<S> {
    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn contains(&self, scripthash: &ScriptHash) -> bool {
        self.map.contains_key(scripthash)
    }

    pub fn get(&self, scripthash: &ScriptHash) -> Option<&Shared<S>> {
        self.map.get(scripthash).map(|s| &s.status)
    }

    /// Subscribe (or re-subscribe) to `status`, returning the status hash to send
    /// in the response; it is recorded as sent.
    pub fn subscribe(&mut self, scripthash: ScriptHash, status: Shared<S>) -> Option<StatusHash> {
        let sent = lock(&status).statushash();
        self.map.insert(scripthash, Subscription { status, sent });
        sent
    }

    /// Re-subscribe to an existing subscription, returning its current status hash
    /// (recorded as sent). `None` if not subscribed.
    pub fn resubscribe(&mut self, scripthash: &ScriptHash) -> Option<Option<StatusHash>> {
        let subscription = self.map.get_mut(scripthash)?;
        subscription.sent = lock(&subscription.status).statushash();
        Some(subscription.sent)
    }

    pub fn remove(&mut self, scripthash: &ScriptHash) -> Option<Shared<S>> {
        self.map.remove(scripthash).map(|s| s.status)
    }

    /// Status hashes that differ from what this client was last sent, which are
    /// then recorded as sent (so each change is reported once).
    ///
    /// With `changed`, only those scripthashes are checked (iterating over the
    /// smaller of the two sets); with `None` (missed updates), all subscriptions are.
    pub fn pending(
        &mut self,
        changed: Option<&HashSet<ScriptHash>>,
    ) -> Vec<(ScriptHash, Option<StatusHash>)> {
        fn check<S: Status>(
            scripthash: ScriptHash,
            subscription: &mut Subscription<S>,
        ) -> Option<(ScriptHash, Option<StatusHash>)> {
            let current = lock(&subscription.status).statushash();
            if current == subscription.sent {
                return None;
            }
            subscription.sent = current;
            Some((scripthash, current))
        }

        match changed {
            None => self
                .map
                .iter_mut()
                .filter_map(|(scripthash, s)| check(*scripthash, s))
                .collect(),
            Some(changed) if changed.len() < self.map.len() => changed
                .iter()
                .filter_map(|scripthash| check(*scripthash, self.map.get_mut(scripthash)?))
                .collect(),
            Some(changed) => self
                .map
                .iter_mut()
                .filter(|(scripthash, _)| changed.contains(*scripthash))
                .filter_map(|(scripthash, s)| check(*scripthash, s))
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bitcoin::{hashes::Hash, ScriptBuf};
    use std::sync::Barrier;

    fn hub(max: usize) -> Hub<u32> {
        Hub::new(max, test_gauge())
    }

    fn test_gauge() -> Gauge {
        // Each `Metrics` has its own registry, so tests do not conflict over metric names.
        crate::metrics::Metrics::new("127.0.0.1:0".parse().unwrap())
            .unwrap()
            .gauge("test", "test", "type")
    }

    fn sh(i: u8) -> ScriptHash {
        ScriptHash::new(&ScriptBuf::from_bytes(vec![i]))
    }

    #[test]
    fn test_sharing() {
        let hub = hub(10);
        let a = hub.insert(sh(1), 1).unwrap();
        let b = hub.insert(sh(1), 2).unwrap(); // already live: the first status is shared
        assert!(Arc::ptr_eq(&a, &b));
        assert_eq!(*lock(&b), 1);
        assert!(Arc::ptr_eq(&hub.get(&sh(1)).unwrap(), &a));
        assert!(hub.get(&sh(2)).is_none());
        assert_eq!(hub.len(), 1);
    }

    #[test]
    fn test_release_and_pruning() {
        let hub = hub(10);
        let a = hub.insert(sh(1), 1).unwrap();
        let b = hub.insert(sh(1), 1).unwrap();
        hub.release(sh(1), a);
        assert!(hub.get(&sh(1)).is_some()); // still held by `b`
        hub.release(sh(1), b);
        assert!(hub.get(&sh(1)).is_none());
        assert_eq!(hub.len(), 0);

        // Dropped without release (e.g. disconnected client): pruned by `live()`.
        let c = hub.insert(sh(2), 2).unwrap();
        let d = hub.insert(sh(3), 3).unwrap();
        drop(c);
        assert_eq!(hub.len(), 2);
        let snapshot = hub.live();
        assert_eq!(snapshot.entries.len(), 1);
        assert_eq!(snapshot.entries[0].0, sh(3));
        assert_eq!(hub.len(), 1);
        drop(d);
    }

    #[test]
    fn test_fresh() {
        let hub = hub(10);
        let a = hub.insert(sh(1), 1).unwrap();
        let snapshot = hub.live();
        assert_eq!(snapshot.fresh, HashSet::from([sh(1)]));
        assert!(hub.live().fresh.is_empty());
        let b = hub.insert(sh(1), 1).unwrap(); // reused, not fresh
        assert!(hub.live().fresh.is_empty());
        let c = hub.insert(sh(2), 2).unwrap();
        assert_eq!(hub.live().fresh, HashSet::from([sh(2)]));
        drop((a, b, c));
    }

    #[test]
    fn test_global_cap() {
        let hub = hub(2);
        let a = hub.insert(sh(1), 1).unwrap();
        let b = hub.insert(sh(2), 2).unwrap();
        assert!(matches!(
            hub.insert(sh(3), 3),
            Err(LimitError::Global { limit: 2 })
        ));
        // Existing entries can still be shared at the cap.
        let a2 = hub.insert(sh(1), 1).unwrap();
        // Dead entries do not count against the cap.
        drop(b);
        let c = hub.insert(sh(3), 3).unwrap();
        assert_eq!(hub.len(), 2);
        drop((a, a2, c));
    }

    #[test]
    fn test_amortized_pruning() {
        let hub = hub(usize::MAX);
        for i in 0..(2 * MIN_PRUNE_THRESHOLD) {
            let s = ScriptHash::new(&ScriptBuf::from_bytes((i as u32).to_le_bytes().to_vec()));
            drop(hub.insert(s, 0).unwrap()); // never released
        }
        assert!(hub.len() <= MIN_PRUNE_THRESHOLD);
    }

    #[test]
    fn test_insert_race() {
        const THREADS: usize = 8;
        let hub = hub(10);
        let barrier = Barrier::new(THREADS);
        let results: Vec<Shared<u32>> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..THREADS)
                .map(|i| {
                    let (hub, barrier) = (&hub, &barrier);
                    scope.spawn(move || {
                        barrier.wait();
                        hub.insert(sh(1), i as u32).unwrap()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert!(results.windows(2).all(|w| Arc::ptr_eq(&w[0], &w[1])));
        assert_eq!(Arc::strong_count(&results[0]), THREADS);
        assert_eq!(hub.len(), 1);
    }

    #[test]
    fn test_limit_messages() {
        let msg = LimitError::PerClient { limit: 5 }.to_string();
        assert!(msg.contains("5") && msg.contains("per connection"));
        let msg = LimitError::Global { limit: 7 }.to_string();
        assert!(msg.contains("7"));
    }
    // Notification bookkeeping, with a fake status.

    struct Fake(Option<StatusHash>);

    impl Status for Fake {
        fn statushash(&self) -> Option<StatusHash> {
            self.0
        }
    }

    fn hash(i: u8) -> Option<StatusHash> {
        Some(StatusHash::from_byte_array([i; 32]))
    }

    fn set(status: &Shared<Fake>, value: Option<StatusHash>) {
        lock(status).0 = value;
    }

    #[test]
    fn test_subscribe_records_sent() {
        let hub = Hub::new(10, test_gauge());
        let mut client = Subscriptions::default();
        let status = hub.insert(sh(1), Fake(hash(1))).unwrap();
        assert_eq!(client.subscribe(sh(1), Arc::clone(&status)), hash(1));
        assert!(client.pending(None).is_empty()); // already sent in the response
        set(&status, hash(2));
        assert_eq!(client.resubscribe(&sh(1)), Some(hash(2)));
        assert!(client.pending(None).is_empty()); // resubscribe response counts as sent
        assert_eq!(client.resubscribe(&sh(2)), None);
    }

    #[test]
    fn test_notification_dedup() {
        let hub = Hub::new(10, test_gauge());
        let (mut a, mut b) = (Subscriptions::default(), Subscriptions::default());
        let status = hub.insert(sh(1), Fake(None)).unwrap();
        a.subscribe(sh(1), hub.insert(sh(1), Fake(None)).unwrap());
        b.subscribe(sh(1), hub.insert(sh(1), Fake(None)).unwrap());
        let changed = HashSet::from([sh(1)]);

        set(&status, hash(1));
        assert_eq!(a.pending(Some(&changed)), vec![(sh(1), hash(1))]);
        assert!(a.pending(Some(&changed)).is_empty()); // same update delivered twice
        assert!(a.pending(None).is_empty()); // lagged: still nothing new
                                             // `b` shares the status but tracks what it was sent separately.
        assert_eq!(b.pending(None), vec![(sh(1), hash(1))]);

        // Changed and changed back before notifying: nothing to send.
        set(&status, hash(2));
        set(&status, hash(1));
        assert!(a.pending(None).is_empty());

        // Back to "no history" is notified as `None`.
        set(&status, None);
        assert_eq!(a.pending(Some(&changed)), vec![(sh(1), None)]);
    }

    #[test]
    fn test_pending_filters_by_changed() {
        let hub = Hub::new(10, test_gauge());
        let mut client = Subscriptions::default();
        let statuses: Vec<_> = (0..4)
            .map(|i| {
                let status = hub.insert(sh(i), Fake(None)).unwrap();
                client.subscribe(sh(i), Arc::clone(&status));
                status
            })
            .collect();
        for status in &statuses {
            set(status, hash(9));
        }
        // Small `changed` set (iterates `changed`), including an unsubscribed scripthash.
        let small = HashSet::from([sh(0), sh(100)]);
        assert_eq!(client.pending(Some(&small)), vec![(sh(0), hash(9))]);
        // Large `changed` set (iterates the subscriptions).
        let large: HashSet<_> = [1, 100, 101, 102, 103].into_iter().map(sh).collect();
        assert_eq!(client.pending(Some(&large)), vec![(sh(1), hash(9))]);
        // Lagged: everything not yet sent.
        let mut rest = client.pending(None);
        rest.sort_by_key(|(scripthash, _)| *scripthash);
        let mut expected = vec![(sh(2), hash(9)), (sh(3), hash(9))];
        expected.sort_by_key(|(scripthash, _)| *scripthash);
        assert_eq!(rest, expected);
        assert!(client.pending(None).is_empty());
    }

    #[test]
    fn test_unsubscribe_releases() {
        let hub = Hub::new(10, test_gauge());
        let mut client = Subscriptions::default();
        client.subscribe(sh(1), hub.insert(sh(1), Fake(None)).unwrap());
        assert_eq!(client.len(), 1);
        let status = client.remove(&sh(1)).unwrap();
        hub.release(sh(1), status);
        assert!(hub.get(&sh(1)).is_none());
        assert!(client.remove(&sh(1)).is_none());
        assert!(client.pending(None).is_empty());
    }
}
