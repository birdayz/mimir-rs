//! Ported from the tenant-labelled `storage.NewMergeSeriesSet` in
//! github.com/grafana/mimir/pkg/querier/tenantfederation/merge_queryable.go.

use std::sync::Arc;

use mimir_storage::series::{Annotations, Labels, Series, SeriesIterator, SeriesSet};
use mimir_tsdb::labels::Label;

struct TenantSeries {
    inner: Arc<dyn Series>,
    labels: Labels,
}

impl Series for TenantSeries {
    fn labels(&self) -> Labels {
        self.labels.clone()
    }

    fn iterator(&self) -> Box<dyn SeriesIterator> {
        self.inner.iterator()
    }
}

/// One tenant's series set, read one series ahead and tagged with the tenant label.
pub(super) struct TenantSeriesStream {
    set: Box<dyn SeriesSet>,
    tenant: String,
    id_label_name: String,
    head: Option<Arc<dyn Series>>,
    err: Option<mimir_storage::series::StorageError>,
}

impl TenantSeriesStream {
    pub(super) fn new(set: Box<dyn SeriesSet>, tenant: String, id_label_name: &str) -> Self {
        let mut stream = Self {
            set,
            tenant,
            id_label_name: id_label_name.to_string(),
            head: None,
            err: None,
        };
        stream.advance();
        stream
    }

    pub(super) fn err(&self) -> Option<mimir_storage::series::StorageError> {
        self.err.clone().map(Into::into)
    }

    fn advance(&mut self) {
        self.head = None;
        if self.err.is_some() {
            return;
        }
        while self.set.next() {
            if let Some(series) = self.set.at() {
                let labels = super::super::set_labels_retain_existing(
                    &series.labels(),
                    &[Label::new(&self.id_label_name, &self.tenant)],
                );
                self.head = Some(Arc::new(TenantSeries {
                    inner: series,
                    labels,
                }));
                return;
            }
        }
        self.err = self.set.err().map(|err| {
            format!(
                "error querying {} {}: {}",
                super::super::labels::rewrite_label_name(&self.id_label_name),
                self.tenant,
                err
            )
            .into()
        });
    }
}

/// Merges the tenants' sorted series sets without draining them: at most one series per tenant
/// is held at a time, so memory tracked by the upstream stays charged until a series is consumed.
pub(super) struct LazyMergeSeriesSet {
    streams: Vec<TenantSeriesStream>,
    current: Option<Arc<dyn Series>>,
}

impl LazyMergeSeriesSet {
    pub(super) fn new(streams: Vec<TenantSeriesStream>) -> Self {
        Self {
            streams,
            current: None,
        }
    }
}

impl SeriesSet for LazyMergeSeriesSet {
    fn next(&mut self) -> bool {
        if self.streams.iter().any(|stream| stream.err.is_some()) {
            self.current = None;
            return false;
        }
        let mut next: Option<(usize, Labels)> = None;
        for (index, stream) in self.streams.iter().enumerate() {
            let Some(head) = &stream.head else {
                continue;
            };
            let labels = head.labels();
            if next.as_ref().is_none_or(|(_, best)| labels < *best) {
                next = Some((index, labels));
            }
        }
        let Some((index, _)) = next else {
            self.current = None;
            return false;
        };
        self.current = self.streams[index].head.take();
        self.streams[index].advance();
        true
    }

    fn at(&mut self) -> Option<Arc<dyn Series>> {
        self.current.clone()
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        self.streams.iter().find_map(TenantSeriesStream::err)
    }

    fn warnings(&self) -> Annotations {
        let mut warnings = Annotations::new();
        for stream in &self.streams {
            warnings.merge(&stream.set.warnings());
        }
        warnings
    }
}
