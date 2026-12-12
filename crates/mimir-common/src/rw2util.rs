//! Ported from github.com/grafana/mimir/pkg/util/rw2util/rw2util.go.

use std::collections::HashMap;

use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb;
use mimir_proto::cortexpb::metadata_rw2::MetricType as Rw2MetricType;
use mimir_proto::cortexpb::{
    BucketSpan, ExemplarRw2, Histogram, MetadataRw2, TimeSeriesRw2, WriteRequestRw2,
};

pub fn new_write_request() -> WriteRequestRw2 {
    WriteRequestRw2::default()
}

#[derive(Debug, Clone)]
pub struct SymbolTableBuilder {
    count: u32,
    symbols: HashMap<String, u32>,
    offset: u32,
    common: HashMap<String, u32>,
}

impl SymbolTableBuilder {
    pub fn new(symbols: Vec<String>) -> Self {
        Self::with_common(symbols, 0, &[])
    }

    pub fn with_common(mut symbols: Vec<String>, offset: u32, common_symbols: &[String]) -> Self {
        if !symbols.first().is_some_and(|s| s.is_empty()) {
            symbols.insert(0, String::new());
        }
        let symbols_map = symbols
            .iter()
            .enumerate()
            .map(|(i, sym)| (sym.clone(), i as u32 + offset))
            .collect();
        let common = common_symbols
            .iter()
            .enumerate()
            .map(|(i, sym)| (sym.clone(), i as u32))
            .collect();
        Self {
            count: symbols.len() as u32,
            symbols: symbols_map,
            offset,
            common,
        }
    }

    pub fn get_symbol(&mut self, sym: &str) -> u32 {
        if let Some(i) = self.common.get(sym) {
            return *i;
        }
        if let Some(i) = self.symbols.get(sym) {
            return *i;
        }
        let index = self.offset + self.count;
        self.symbols.insert(sym.to_string(), index);
        self.count += 1;
        index
    }

    pub fn get_symbols(&self) -> Vec<String> {
        let mut res = vec![String::new(); self.symbols.len()];
        for (sym, i) in &self.symbols {
            res[(*i - self.offset) as usize] = sym.clone();
        }
        res
    }
}

pub fn add_float_series(
    req: &mut Option<WriteRequestRw2>,
    labels: &[LabelAdapter],
    samples: Vec<cortexpb::Sample>,
    metric_type: Rw2MetricType,
    help: &str,
    unit: &str,
    exemplars: &[cortexpb::Exemplar],
) {
    let mut req_inner = req.take().unwrap_or_default();
    let mut builder = SymbolTableBuilder::new(std::mem::take(&mut req_inner.symbols));
    let mut labels_refs = Vec::with_capacity(2 * labels.len());
    for label in labels {
        labels_refs.push(builder.get_symbol(&label.name));
        labels_refs.push(builder.get_symbol(&label.value));
    }
    let mut exemplars_refs = Vec::with_capacity(exemplars.len());
    for exemplar in exemplars {
        let mut refs = Vec::with_capacity(2 * exemplar.labels.len());
        for label in &exemplar.labels {
            refs.push(builder.get_symbol(&String::from_utf8_lossy(&label.name)));
            refs.push(builder.get_symbol(&String::from_utf8_lossy(&label.value)));
        }
        exemplars_refs.push(ExemplarRw2 {
            labels_refs: refs,
            value: exemplar.value,
            timestamp: exemplar.timestamp_ms,
        });
    }
    req_inner.timeseries.push(TimeSeriesRw2 {
        labels_refs,
        samples,
        metadata: Some(MetadataRw2 {
            r#type: metric_type as i32,
            help_ref: builder.get_symbol(help),
            unit_ref: builder.get_symbol(unit),
        }),
        exemplars: exemplars_refs,
        ..Default::default()
    });
    req_inner.symbols = builder.get_symbols();
    *req = Some(req_inner);
}

pub fn add_histogram_series(
    req: &mut Option<WriteRequestRw2>,
    labels: &[LabelAdapter],
    histograms: Vec<Histogram>,
    help: &str,
    unit: &str,
    exemplars: &[cortexpb::Exemplar],
) {
    let mut req_inner = req.take().unwrap_or_default();
    let mut builder = SymbolTableBuilder::new(std::mem::take(&mut req_inner.symbols));
    let mut labels_refs = Vec::with_capacity(2 * labels.len());
    for label in labels {
        labels_refs.push(builder.get_symbol(&label.name));
        labels_refs.push(builder.get_symbol(&label.value));
    }
    let mut exemplars_refs = Vec::with_capacity(exemplars.len());
    for exemplar in exemplars {
        let mut refs = Vec::with_capacity(2 * exemplar.labels.len());
        for label in &exemplar.labels {
            refs.push(builder.get_symbol(&String::from_utf8_lossy(&label.name)));
            refs.push(builder.get_symbol(&String::from_utf8_lossy(&label.value)));
        }
        exemplars_refs.push(ExemplarRw2 {
            labels_refs: refs,
            value: exemplar.value,
            timestamp: exemplar.timestamp_ms,
        });
    }
    let metric_type = if histograms
        .first()
        .is_some_and(|h| h.reset_hint == cortexpb::histogram::ResetHint::Gauge as i32)
    {
        Rw2MetricType::Gaugehistogram
    } else {
        Rw2MetricType::Histogram
    };
    req_inner.timeseries.push(TimeSeriesRw2 {
        labels_refs,
        histograms,
        metadata: Some(MetadataRw2 {
            r#type: metric_type as i32,
            help_ref: builder.get_symbol(help),
            unit_ref: builder.get_symbol(unit),
        }),
        exemplars: exemplars_refs,
        ..Default::default()
    });
    req_inner.symbols = builder.get_symbols();
    *req = Some(req_inner);
}

#[derive(Debug, Clone)]
pub struct Rw1TimeSeries {
    pub labels: Vec<LabelAdapter>,
    pub samples: Vec<cortexpb::Sample>,
    pub exemplars: Vec<cortexpb::Exemplar>,
    pub histograms: Vec<Histogram>,
}

#[derive(Debug, Clone)]
pub struct Rw1Metadata {
    pub metric_family_name: String,
    pub metric_type: cortexpb::metric_metadata::MetricType,
    pub help: String,
    pub unit: String,
}

/// Converts a Remote Write 1 request into a Remote Write 2 request.
pub fn from_write_request(
    timeseries: &[Rw1TimeSeries],
    metadata: &[Rw1Metadata],
) -> Option<WriteRequestRw2> {
    let mut metadata_by_metric_name: HashMap<String, Rw1Metadata> = metadata
        .iter()
        .map(|m| (m.metric_family_name.clone(), m.clone()))
        .collect();
    let mut rw2: Option<WriteRequestRw2> = None;
    for ts in timeseries {
        let metric_name = ts
            .labels
            .iter()
            .find(|l| l.name == "__name__")
            .map(|l| l.value.clone())
            .unwrap_or_default();
        let (metric_type, help, unit) = match metadata_by_metric_name.remove(&metric_name) {
            Some(meta) => (metadata_from_rw1(meta.metric_type), meta.help, meta.unit),
            None => (Rw2MetricType::Unspecified, String::new(), String::new()),
        };
        if !ts.samples.is_empty() {
            add_float_series(
                &mut rw2,
                &ts.labels,
                ts.samples.clone(),
                metric_type,
                &help,
                &unit,
                &ts.exemplars,
            );
        }
        if !ts.histograms.is_empty() {
            let histograms = ts
                .histograms
                .iter()
                .map(histogram_from_rw1)
                .collect::<Vec<_>>();
            add_histogram_series(
                &mut rw2,
                &ts.labels,
                histograms,
                &help,
                &unit,
                &ts.exemplars,
            );
        }
    }
    for (_, meta) in metadata_by_metric_name {
        let metric_type = metadata_from_rw1(meta.metric_type);
        let labels = vec![LabelAdapter::new("__name__", meta.metric_family_name)];
        add_float_series(
            &mut rw2,
            &labels,
            Vec::new(),
            metric_type,
            &meta.help,
            &meta.unit,
            &[],
        );
    }
    rw2
}

fn histogram_from_rw1(h: &Histogram) -> Histogram {
    let mut out = h.clone();
    out.negative_spans = h
        .negative_spans
        .iter()
        .map(|s| BucketSpan {
            offset: s.offset,
            length: s.length,
        })
        .collect();
    out.positive_spans = h
        .positive_spans
        .iter()
        .map(|s| BucketSpan {
            offset: s.offset,
            length: s.length,
        })
        .collect();
    out
}

fn metadata_from_rw1(metadata_type: cortexpb::metric_metadata::MetricType) -> Rw2MetricType {
    match metadata_type {
        cortexpb::metric_metadata::MetricType::Counter => Rw2MetricType::Counter,
        cortexpb::metric_metadata::MetricType::Gauge => Rw2MetricType::Gauge,
        cortexpb::metric_metadata::MetricType::Histogram => Rw2MetricType::Histogram,
        cortexpb::metric_metadata::MetricType::Summary => Rw2MetricType::Summary,
        cortexpb::metric_metadata::MetricType::Gaugehistogram => Rw2MetricType::Gaugehistogram,
        cortexpb::metric_metadata::MetricType::Info => Rw2MetricType::Info,
        cortexpb::metric_metadata::MetricType::Stateset => Rw2MetricType::Stateset,
        cortexpb::metric_metadata::MetricType::Unknown => Rw2MetricType::Unspecified,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mimir_proto::prost::Message;
    use mimir_proto::timeseries::PreallocWriteRequest;

    // Upstream: pkg/util/rw2util/rw2util_test.go::TestMetadataOnly
    #[test]
    fn test_metadata_only() {
        let rw2 = from_write_request(
            &[Rw1TimeSeries {
                labels: vec![LabelAdapter::new("__name__", "hasSamples")],
                samples: vec![cortexpb::Sample {
                    value: 42.0,
                    timestamp_ms: 123,
                }],
                exemplars: Vec::new(),
                histograms: Vec::new(),
            }],
            &[Rw1Metadata {
                metric_family_name: "noSamples".to_string(),
                metric_type: cortexpb::metric_metadata::MetricType::Counter,
                help: "Example help".to_string(),
                unit: "eg".to_string(),
            }],
        )
        .expect("rw2 request");

        let data = rw2.encode_to_vec();
        let mut got = PreallocWriteRequest {
            unmarshal_from_rw2: true,
            ..Default::default()
        };
        got.unmarshal(&data).expect("unmarshal rw2");

        let series = &got.write_request.timeseries;
        assert_eq!(2, series.len());
        assert_eq!("hasSamples", series[0].labels[0].value);
        assert_eq!(42.0, series[0].samples[0].value);
        assert_eq!(123, series[0].samples[0].timestamp_ms);
        assert!(series[0].exemplars.is_empty());
        assert_eq!("noSamples", series[1].labels[0].value);
        assert!(series[1].samples.is_empty());
        assert!(series[1].exemplars.is_empty());
        assert_eq!(
            vec![cortexpb::MetricMetadata {
                metric_family_name: "noSamples".to_string(),
                r#type: cortexpb::metric_metadata::MetricType::Counter as i32,
                help: "Example help".to_string(),
                unit: "eg".to_string(),
            }],
            got.write_request.metadata
        );
    }
}
