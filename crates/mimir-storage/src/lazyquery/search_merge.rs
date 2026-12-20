//! Ported from github.com/prometheus/prometheus/storage/generic.go (MergeSearchResultSets).

use std::cmp::Ordering;
use std::sync::Mutex;

use mimir_common::errors::JoinedError;

use super::lazyquery::{
    new_empty_search_result_set, Annotations, SearchHints, SearchOrdering, SearchResult,
    SearchResultSet, StorageError,
};

/// storage.MergeSearchResultSets: a balanced pairwise merge of pre-sorted sets that respects the
/// hints ordering and stops after hints.limit results.
pub fn merge_search_result_sets(
    sets: Vec<Box<dyn SearchResultSet>>,
    hints: Option<&SearchHints>,
) -> Box<dyn SearchResultSet> {
    let order = hints.map(|h| h.order_by).unwrap_or_default();
    let limit = hints.map(|h| h.limit).unwrap_or(0);
    pairwise_merge_search_sets(sets, order, limit)
}

fn pairwise_merge_search_sets(
    mut sets: Vec<Box<dyn SearchResultSet>>,
    order: SearchOrdering,
    limit: usize,
) -> Box<dyn SearchResultSet> {
    match sets.len() {
        0 => new_empty_search_result_set(),
        1 => {
            let set = sets.pop().unwrap_or_else(new_empty_search_result_set);
            if limit > 0 {
                Box::new(LimitSearchResultSet {
                    rs: set,
                    limit,
                    emitted: Mutex::new(0),
                })
            } else {
                set
            }
        }
        _ => {
            let right = sets.split_off(sets.len() / 2);
            let left = pairwise_merge_search_sets(sets, order, limit);
            let right = pairwise_merge_search_sets(right, order, limit);
            Box::new(MergingSearchResultSet::new(left, right, order, limit))
        }
    }
}

struct LimitSearchResultSet {
    rs: Box<dyn SearchResultSet>,
    limit: usize,
    emitted: Mutex<usize>,
}

impl SearchResultSet for LimitSearchResultSet {
    fn next(&self) -> bool {
        let mut emitted = self.emitted.lock().unwrap_or_else(|e| e.into_inner());
        if self.limit > 0 && *emitted >= self.limit {
            return false;
        }
        if self.rs.next() {
            *emitted += 1;
            return true;
        }
        false
    }

    fn at(&self) -> SearchResult {
        self.rs.at()
    }

    fn warnings(&self) -> Annotations {
        self.rs.warnings()
    }

    fn err(&self) -> Option<StorageError> {
        self.rs.err()
    }

    fn close(&self) -> Result<(), StorageError> {
        self.rs.close()
    }
}

#[derive(Default)]
struct MergeState {
    emitted: usize,
    curr: SearchResult,
    a_val: SearchResult,
    b_val: SearchResult,
    a_ok: bool,
    b_ok: bool,
    a_init: bool,
    b_init: bool,
    done: bool,
}

struct MergingSearchResultSet {
    a: Box<dyn SearchResultSet>,
    b: Box<dyn SearchResultSet>,
    order: SearchOrdering,
    value_order: bool,
    limit: usize,
    state: Mutex<MergeState>,
}

impl MergingSearchResultSet {
    fn new(
        a: Box<dyn SearchResultSet>,
        b: Box<dyn SearchResultSet>,
        order: SearchOrdering,
        limit: usize,
    ) -> Self {
        Self {
            a,
            b,
            order,
            value_order: matches!(order, SearchOrdering::ValueAsc | SearchOrdering::ValueDesc),
            limit,
            state: Mutex::new(MergeState::default()),
        }
    }
}

/// compareSearchResults.
fn compare_search_results(order: SearchOrdering, a: &SearchResult, b: &SearchResult) -> Ordering {
    match order {
        SearchOrdering::ValueAsc => a.value.cmp(&b.value),
        SearchOrdering::ValueDesc => b.value.cmp(&a.value),
        SearchOrdering::ScoreDesc => {
            go_compare_f64(b.score, a.score).then_with(|| a.value.cmp(&b.value))
        }
    }
}

/// cmp.Compare for floats: NaN sorts before every other value and equals NaN.
fn go_compare_f64(x: f64, y: f64) -> Ordering {
    match (x.is_nan(), y.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
        _ => x.partial_cmp(&y).unwrap_or(Ordering::Equal),
    }
}

fn advance(set: &dyn SearchResultSet, ok: &mut bool, val: &mut SearchResult) {
    *ok = set.next();
    if *ok {
        *val = set.at();
    }
}

/// errors.Join.
fn join_errors(errs: [Option<StorageError>; 2]) -> Option<StorageError> {
    let mut errs: Vec<StorageError> = errs.into_iter().flatten().collect();
    match errs.len() {
        0 => None,
        1 => errs.pop(),
        _ => Some(StorageError::new(JoinedError(
            errs.into_iter().map(StorageError::into_arc).collect(),
        ))),
    }
}

impl SearchResultSet for MergingSearchResultSet {
    fn next(&self) -> bool {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let s = &mut *guard;
        if s.done {
            return false;
        }
        if self.limit > 0 && s.emitted >= self.limit {
            s.done = true;
            return false;
        }
        if !s.a_init {
            advance(self.a.as_ref(), &mut s.a_ok, &mut s.a_val);
            s.a_init = true;
        }
        if !s.b_init {
            advance(self.b.as_ref(), &mut s.b_ok, &mut s.b_val);
            s.b_init = true;
        }
        match (s.a_ok, s.b_ok) {
            (false, false) => {
                s.done = true;
                return false;
            }
            (false, true) => {
                s.curr = s.b_val.clone();
                advance(self.b.as_ref(), &mut s.b_ok, &mut s.b_val);
            }
            (true, false) => {
                s.curr = s.a_val.clone();
                advance(self.a.as_ref(), &mut s.a_ok, &mut s.a_val);
            }
            (true, true) => match compare_search_results(self.order, &s.a_val, &s.b_val) {
                Ordering::Less => {
                    s.curr = s.a_val.clone();
                    advance(self.a.as_ref(), &mut s.a_ok, &mut s.a_val);
                }
                Ordering::Greater => {
                    s.curr = s.b_val.clone();
                    advance(self.b.as_ref(), &mut s.b_ok, &mut s.b_val);
                }
                Ordering::Equal => {
                    s.curr = if self.value_order && s.b_val.score > s.a_val.score {
                        s.b_val.clone()
                    } else {
                        s.a_val.clone()
                    };
                    advance(self.a.as_ref(), &mut s.a_ok, &mut s.a_val);
                    advance(self.b.as_ref(), &mut s.b_ok, &mut s.b_val);
                }
            },
        }
        s.emitted += 1;
        true
    }

    fn at(&self) -> SearchResult {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .curr
            .clone()
    }

    fn warnings(&self) -> Annotations {
        let mut ws = Annotations::new();
        ws.merge(&self.a.warnings());
        ws.merge(&self.b.warnings());
        ws
    }

    fn err(&self) -> Option<StorageError> {
        join_errors([self.a.err(), self.b.err()])
    }

    fn close(&self) -> Result<(), StorageError> {
        join_errors([self.a.close().err(), self.b.close().err()]).map_or(Ok(()), Err)
    }
}
