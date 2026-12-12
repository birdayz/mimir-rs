//! Queue-slot reservations.
//!
//! Ported from github.com/grafana/mimir/pkg/queue/reservation.go

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicIsize, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use parking_lot::Mutex;
use prometheus::core::{Collector, Desc};
use prometheus::{CounterVec, Histogram};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct ReservationKey {
    pub owner: String,
    pub id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReservationOutcome {
    Completed,
    Aborted,
    TimedOut,
    OwnerDisconnected,
}

impl ReservationOutcome {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Aborted => "aborted",
            Self::TimedOut => "timed_out",
            Self::OwnerDisconnected => "frontend_disconnected",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClosedReservation {
    pub id: String,
    pub tenant_id: String,
    pub root_query_id: String,
    pub inserted: usize,
    pub released: usize,
    pub outcome: ReservationOutcome,
}

#[derive(Debug)]
pub struct Reservation {
    pub key: ReservationKey,
    pub tenant_id: String,
    pub root_query_id: String,
    pub slots: usize,
    pub opened: SystemTime,
    pub inflight: AtomicI64,
    pub last_activity_after_open: AtomicI64,
    inserted: AtomicUsize,
    queued: AtomicUsize,
    closed: AtomicBool,
    heap_index: AtomicIsize,
    next_check: Mutex<SystemTime>,
}

impl Reservation {
    pub fn new(
        key: ReservationKey,
        tenant_id: String,
        root_query_id: String,
        slots: usize,
        now: SystemTime,
    ) -> Self {
        Self {
            key,
            tenant_id,
            root_query_id,
            slots,
            opened: now,
            inflight: AtomicI64::new(0),
            last_activity_after_open: AtomicI64::new(0),
            inserted: AtomicUsize::new(0),
            queued: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
            heap_index: AtomicIsize::new(-1),
            next_check: Mutex::new(now),
        }
    }

    pub fn item_finished(&self, now: SystemTime) {
        self.store_last_activity(now);
        self.inflight.fetch_sub(1, Ordering::AcqRel);
    }

    pub fn store_last_activity(&self, now: SystemTime) {
        let nanos = now
            .duration_since(self.opened)
            .map(|duration| duration.as_nanos().min(i64::MAX as u128) as i64)
            .unwrap_or(i64::MIN);
        let mut old = self.last_activity_after_open.load(Ordering::Acquire);
        loop {
            if nanos <= old {
                return;
            }
            match self.last_activity_after_open.compare_exchange_weak(
                old,
                nanos,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(actual) => old = actual,
            }
        }
    }

    pub fn inserted(&self) -> usize {
        self.inserted.load(Ordering::Acquire)
    }

    pub fn add_inserted(&self) {
        self.inserted.fetch_add(1, Ordering::AcqRel);
    }

    pub fn queued(&self) -> usize {
        self.queued.load(Ordering::Acquire)
    }

    pub fn add_queued(&self) {
        self.queued.fetch_add(1, Ordering::AcqRel);
    }

    pub fn sub_queued(&self) {
        self.queued.fetch_sub(1, Ordering::AcqRel);
    }

    pub fn closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub fn set_closed(&self, closed: bool) {
        self.closed.store(closed, Ordering::Release);
    }

    pub fn heap_index(&self) -> isize {
        self.heap_index.load(Ordering::Acquire)
    }

    pub fn set_heap_index(&self, index: isize) {
        self.heap_index.store(index, Ordering::Release);
    }

    pub fn next_check(&self) -> SystemTime {
        *self.next_check.lock()
    }

    pub fn set_next_check(&self, next_check: SystemTime) {
        *self.next_check.lock() = next_check;
    }
}

#[derive(Debug, Clone)]
pub struct ReservationMetrics {
    pub slots: Histogram,
    pub rejected: CounterVec,
    pub idle_slots: IdleSlotsGauge,
}

impl ReservationMetrics {
    pub fn unregistered() -> Self {
        // Go uses promauto.With(nil).NewHistogram(prometheus.HistogramOpts{}), which
        // produces a valid metric even with an empty name and help.
        let slots = Histogram::with_opts(prometheus::HistogramOpts::new(
            "mimir_queue_reservation_slots",
            "Number of queue slots that each accepted reservation holds.",
        ))
        .unwrap_or_else(|_| unreachable!("static histogram options are valid"));
        let rejected = CounterVec::new(prometheus::Opts::new("mimir_unused", "unused"), &["user"])
            .unwrap_or_else(|_| unreachable!("static counter options are valid"));
        Self {
            slots,
            rejected,
            idle_slots: IdleSlotsGauge::new(
                "mimir_queue_reservation_idle_slots",
                "Reserved slots that no queued item uses, per user.",
            ),
        }
    }
}

#[derive(Debug, Clone)]
pub struct IdleSlotsGauge {
    desc: Desc,
    tenants: Arc<Mutex<HashMap<String, usize>>>,
}

impl IdleSlotsGauge {
    pub fn new(name: impl Into<String>, help: impl Into<String>) -> Self {
        let name = name.into();
        let help = help.into();
        let desc = Desc::new(name, help, vec!["user".to_string()], HashMap::new())
            .unwrap_or_else(|_| unreachable!("valid metric descriptor"));
        Self {
            desc,
            tenants: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn set(&self, tenant_id: &str, slots: usize) {
        let mut tenants = self.tenants.lock();
        if slots == 0 {
            tenants.remove(tenant_id);
        } else {
            tenants.insert(tenant_id.to_string(), slots);
        }
    }

    pub fn snapshot(&self) -> Vec<(String, usize)> {
        self.tenants
            .lock()
            .iter()
            .map(|(tenant, slots)| (tenant.clone(), *slots))
            .collect()
    }
}

impl Collector for IdleSlotsGauge {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        use prometheus::proto::{Gauge, LabelPair, Metric, MetricFamily};
        let mut family = MetricFamily::new();
        family.set_name(self.desc.fq_name.clone());
        family.set_help(self.desc.help.clone());
        family.set_field_type(prometheus::proto::MetricType::GAUGE);
        for (tenant_id, slots) in self.snapshot() {
            let mut label = LabelPair::new();
            label.set_name("user".to_string());
            label.set_value(tenant_id);
            let mut gauge = Gauge::new();
            gauge.set_value(slots as f64);
            let mut metric = Metric::new();
            metric.set_label(vec![label].into());
            metric.set_gauge(gauge);
            family.mut_metric().push(metric);
        }
        vec![family]
    }
}

#[derive(Debug, Default)]
pub struct ReservationHeap {
    entries: Vec<Arc<Reservation>>,
}

impl ReservationHeap {
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn push(&mut self, reservation: Arc<Reservation>) {
        let index = self.entries.len();
        reservation.set_heap_index(index as isize);
        self.entries.push(reservation);
        self.sift_up(index);
    }

    pub fn pop(&mut self) -> Option<Arc<Reservation>> {
        if self.entries.is_empty() {
            return None;
        }
        let last = self.entries.len() - 1;
        self.entries.swap(0, last);
        let result = self.entries.pop();
        if let Some(reservation) = &result {
            reservation.set_heap_index(-1);
        }
        if !self.entries.is_empty() {
            self.sift_down(0);
        }
        result
    }

    pub fn remove(&mut self, index: isize) -> Option<Arc<Reservation>> {
        if index < 0 || index as usize >= self.entries.len() {
            return None;
        }
        let index = index as usize;
        let last = self.entries.len() - 1;
        self.entries.swap(index, last);
        if index < last {
            self.entries[index].set_heap_index(index as isize);
        }
        let removed = self.entries.pop();
        if let Some(reservation) = &removed {
            reservation.set_heap_index(-1);
        }
        if index < self.entries.len() {
            self.sift_down(index);
            self.sift_up(index);
        }
        removed
    }

    pub fn fix_root(&mut self) {
        if !self.entries.is_empty() {
            self.sift_down(0);
        }
    }

    pub fn peek(&self) -> Option<Arc<Reservation>> {
        self.entries.first().cloned()
    }

    fn less(&self, left: usize, right: usize) -> bool {
        self.entries[left].next_check() < self.entries[right].next_check()
    }

    fn swap_entries(&mut self, left: usize, right: usize) {
        self.entries.swap(left, right);
        self.entries[left].set_heap_index(left as isize);
        self.entries[right].set_heap_index(right as isize);
    }

    fn sift_up(&mut self, mut index: usize) {
        while index > 0 {
            let parent = (index - 1) / 2;
            if !self.less(index, parent) {
                break;
            }
            self.swap_entries(index, parent);
            index = parent;
        }
    }

    fn sift_down(&mut self, mut index: usize) {
        loop {
            let left = index * 2 + 1;
            if left >= self.entries.len() {
                break;
            }
            let right = left + 1;
            let mut smallest = left;
            if right < self.entries.len() && self.less(right, left) {
                smallest = right;
            }
            if !self.less(smallest, index) {
                break;
            }
            self.swap_entries(index, smallest);
            index = smallest;
        }
    }
}

pub type Reservations = HashMap<ReservationKey, Arc<Reservation>>;
pub type ReservationsByOwner = HashMap<String, HashMap<ReservationKey, Arc<Reservation>>>;

pub fn duration_to_nanos(duration: Duration) -> i64 {
    duration.as_nanos().min(i64::MAX as u128) as i64
}
