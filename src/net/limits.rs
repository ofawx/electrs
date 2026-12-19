//! Connection caps and per-IP worker-time budgets.

use std::{
    collections::HashMap,
    net::IpAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

/// Address used to group connections of one client: an IPv4 address or an IPv6 /64 prefix
/// (an end site usually gets a whole /64, so per-address limits would be trivial to evade).
/// IPv4-mapped IPv6 addresses (dual-stack sockets) are treated as IPv4.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum IpKey {
    V4([u8; 4]),
    V6Prefix(u64),
}

impl IpKey {
    pub(crate) fn new(ip: IpAddr) -> Self {
        match ip {
            IpAddr::V4(v4) => IpKey::V4(v4.octets()),
            IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
                Some(v4) => IpKey::V4(v4.octets()),
                None => IpKey::V6Prefix((u128::from(v6) >> 64) as u64),
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reject {
    MaxClients,
    MaxClientsPerIp,
}

impl Reject {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Reject::MaxClients => "max_clients",
            Reject::MaxClientsPerIp => "max_clients_per_ip",
        }
    }
}

#[derive(Default)]
struct ConnCounts {
    total: usize,
    per_ip: HashMap<IpKey, usize>,
}

/// Global and per-IP connection caps (0 = unlimited).
pub(crate) struct ConnLimiter {
    max_total: usize,
    max_per_ip: usize,
    counts: Mutex<ConnCounts>,
}

/// Holds one connection slot; released on drop.
pub(crate) struct ConnGuard {
    limiter: Arc<ConnLimiter>,
    key: IpKey,
}

impl ConnLimiter {
    pub(crate) fn new(max_total: usize, max_per_ip: usize) -> Arc<Self> {
        Arc::new(Self {
            max_total,
            max_per_ip,
            counts: Mutex::default(),
        })
    }

    pub(crate) fn try_acquire(self: &Arc<Self>, key: IpKey) -> Result<ConnGuard, Reject> {
        let mut counts = self.counts.lock().unwrap();
        if self.max_total > 0 && counts.total >= self.max_total {
            return Err(Reject::MaxClients);
        }
        let per_ip = counts.per_ip.entry(key).or_insert(0);
        if self.max_per_ip > 0 && *per_ip >= self.max_per_ip {
            return Err(Reject::MaxClientsPerIp);
        }
        *per_ip += 1;
        counts.total += 1;
        Ok(ConnGuard {
            limiter: Arc::clone(self),
            key,
        })
    }

    #[cfg(test)]
    pub(crate) fn total(&self) -> usize {
        self.counts.lock().unwrap().total
    }
}

impl Drop for ConnGuard {
    fn drop(&mut self) {
        let mut counts = self.limiter.counts.lock().unwrap();
        counts.total -= 1;
        if let Some(n) = counts.per_ip.get_mut(&self.key) {
            *n -= 1;
            if *n == 0 {
                counts.per_ip.remove(&self.key);
            }
        }
    }
}

/// Token bucket measured in worker-seconds.
#[derive(Debug, Clone, Copy)]
struct Bucket {
    tokens: f64,
    last: Instant,
}

impl Bucket {
    fn refill(&mut self, now: Instant, rate: f64, burst: f64) {
        let dt = now.saturating_duration_since(self.last).as_secs_f64();
        self.tokens = (self.tokens + dt * rate).min(burst);
        self.last = self.last.max(now);
    }
}

/// Per-IP budgets of worker execution time. Over-budget clients are delayed, never
/// disconnected. Buckets outlive connections (until refilled) so that reconnecting does
/// not reset the budget.
pub(crate) struct CostLimiter {
    rate: f64,
    burst: f64,
    buckets: Mutex<HashMap<IpKey, Bucket>>,
}

impl CostLimiter {
    pub(crate) fn new(rate: f64, burst: f64) -> Self {
        Self {
            rate,
            burst: burst.max(0.0),
            buckets: Mutex::default(),
        }
    }

    fn enabled(&self) -> bool {
        self.rate > 0.0
    }

    /// How long `key` must wait (from `now`) before running its next request.
    pub(crate) fn delay(&self, key: IpKey, now: Instant) -> Duration {
        if !self.enabled() {
            return Duration::ZERO;
        }
        let mut buckets = self.buckets.lock().unwrap();
        let Some(bucket) = buckets.get_mut(&key) else {
            return Duration::ZERO; // full budget
        };
        bucket.refill(now, self.rate, self.burst);
        if bucket.tokens >= 0.0 {
            Duration::ZERO
        } else {
            Duration::from_secs_f64(-bucket.tokens / self.rate)
        }
    }

    /// Charge `cost` of worker time to `key`.
    pub(crate) fn charge(&self, key: IpKey, cost: Duration, now: Instant) {
        if !self.enabled() {
            return;
        }
        let (rate, burst) = (self.rate, self.burst);
        let mut buckets = self.buckets.lock().unwrap();
        let bucket = buckets.entry(key).or_insert(Bucket {
            tokens: burst,
            last: now,
        });
        bucket.refill(now, rate, burst);
        bucket.tokens -= cost.as_secs_f64();
    }

    /// Forget buckets that have refilled completely (equivalent to a fresh bucket).
    pub(crate) fn prune(&self, now: Instant) {
        let (rate, burst) = (self.rate, self.burst);
        self.buckets.lock().unwrap().retain(|_, bucket| {
            bucket.refill(now, rate, burst);
            bucket.tokens < burst
        });
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.buckets.lock().unwrap().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};

    #[test]
    fn ip_key() {
        let v4: IpAddr = Ipv4Addr::new(1, 2, 3, 4).into();
        let mapped: IpAddr = Ipv4Addr::new(1, 2, 3, 4).to_ipv6_mapped().into();
        assert_eq!(IpKey::new(v4), IpKey::new(mapped));
        assert_eq!(IpKey::new(v4), IpKey::V4([1, 2, 3, 4]));

        let a: IpAddr = "2001:db8:1:2::1".parse::<Ipv6Addr>().unwrap().into();
        let b: IpAddr = "2001:db8:1:2:ffff::7".parse::<Ipv6Addr>().unwrap().into();
        let c: IpAddr = "2001:db8:1:3::1".parse::<Ipv6Addr>().unwrap().into();
        assert_eq!(IpKey::new(a), IpKey::new(b));
        assert_ne!(IpKey::new(a), IpKey::new(c));
        assert_eq!(IpKey::new(a), IpKey::V6Prefix(0x2001_0db8_0001_0002));
    }

    #[test]
    fn conn_limits() {
        let a = IpKey::V4([1, 1, 1, 1]);
        let b = IpKey::V4([2, 2, 2, 2]);
        let limiter = ConnLimiter::new(3, 2);
        let a1 = limiter.try_acquire(a).unwrap();
        let _a2 = limiter.try_acquire(a).unwrap();
        assert_eq!(limiter.try_acquire(a).err(), Some(Reject::MaxClientsPerIp));
        let _b1 = limiter.try_acquire(b).unwrap();
        assert_eq!(limiter.try_acquire(b).err(), Some(Reject::MaxClients));
        drop(a1);
        assert_eq!(limiter.total(), 2);
        let _b2 = limiter.try_acquire(b).unwrap();
        assert_eq!(limiter.try_acquire(b).err(), Some(Reject::MaxClients));

        let unlimited = ConnLimiter::new(0, 0);
        let guards: Vec<_> = (0..100)
            .map(|_| unlimited.try_acquire(a).unwrap())
            .collect();
        assert_eq!(unlimited.total(), 100);
        drop(guards);
        assert_eq!(unlimited.total(), 0);
        assert!(unlimited.counts.lock().unwrap().per_ip.is_empty());
    }

    #[test]
    fn token_bucket() {
        let key = IpKey::V4([1, 2, 3, 4]);
        let other = IpKey::V4([5, 6, 7, 8]);
        let t0 = Instant::now();
        let at = |secs: f64| t0 + Duration::from_secs_f64(secs);
        // 0.5 worker-seconds per second, burst of 2 worker-seconds
        let limiter = CostLimiter::new(0.5, 2.0);
        assert_eq!(limiter.delay(key, t0), Duration::ZERO);

        limiter.charge(key, Duration::from_secs_f64(1.5), t0); // 0.5 left
        assert_eq!(limiter.delay(key, t0), Duration::ZERO);
        limiter.charge(key, Duration::from_secs_f64(1.5), t0); // -1.0
        let d = limiter.delay(key, t0).as_secs_f64();
        assert!((d - 2.0).abs() < 1e-6, "{}", d); // 1.0 / 0.5
        let d = limiter.delay(key, at(1.0)).as_secs_f64(); // refilled 0.5 => -0.5
        assert!((d - 1.0).abs() < 1e-6, "{}", d);
        assert_eq!(limiter.delay(key, at(2.0)), Duration::ZERO);
        assert_eq!(limiter.delay(other, at(2.0)), Duration::ZERO); // independent

        // refill is capped at burst
        limiter.charge(key, Duration::ZERO, at(1000.0));
        limiter.charge(key, Duration::from_secs_f64(2.5), at(1000.0)); // 2.0 - 2.5 = -0.5
        let d = limiter.delay(key, at(1000.0)).as_secs_f64();
        assert!((d - 1.0).abs() < 1e-6, "{}", d);

        // a stale clock reading does not refill or panic
        assert!(limiter.delay(key, t0) > Duration::ZERO);

        // pruning keeps buckets that are not full yet
        limiter.prune(at(1001.0));
        assert_eq!(limiter.len(), 1);
        limiter.prune(at(1010.0));
        assert_eq!(limiter.len(), 0);

        // disabled
        let off = CostLimiter::new(0.0, 0.0);
        off.charge(key, Duration::from_secs(100), t0);
        assert_eq!(off.delay(key, t0), Duration::ZERO);
        assert_eq!(off.len(), 0);
    }
}
