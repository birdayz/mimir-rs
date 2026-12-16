//! Port of Grafana Mimir's Alertmanager (pkg/alertmanager/**) and the embedded
//! Prometheus Alertmanager engine.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager and
//! github.com/prometheus/alertmanager.

pub mod alertmanager;
pub mod alertmanager_client;
pub mod alertmanager_config;
pub mod alertmanager_http;
pub mod alertmanager_metrics;
pub mod alertmanager_ring;
pub mod alertmanager_template;
pub mod alertmanagerpb;
pub mod alertspb;
pub mod alertstore;
pub mod api;
pub mod clusterpb;
pub mod config;
pub mod dispatch;
pub mod distributor;
pub mod firewall;
pub mod inhibit;
pub mod merger;
pub mod multitenant;
pub mod nflog;
pub mod notify;
pub mod provider;
pub mod proxy;
pub mod rate_limited_notifier;
pub mod silence;
pub mod smtp_mime;
pub mod state_persister;
pub mod state_replication;
pub mod template;
pub mod tenant_metrics;
pub mod timeinterval;
pub mod util;

pub use alertmanager::{Alertmanager, Config as AlertmanagerConfig};
pub use alertspb::{AlertConfigDesc, FullStateDesc, TemplateDesc};
pub use multitenant::{MultitenantAlertmanager, MultitenantAlertmanagerConfig};
