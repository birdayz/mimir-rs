//! Ring operation shared by the usage-tracker server and client.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/trackerop/trackerop.go

use mimir_proto::ringpb::InstanceState;
use mimir_ring::ring::replication_strategy::Operation;

/// The ring operation used to locate instances for series tracking.
///
/// dskit: ring.NewOp([]ring.InstanceState{ring.ACTIVE}, nil).
pub const TRACK_SERIES_OP: Operation = Operation::new(&[InstanceState::Active], &[]);

pub const TRACK_SERIES_OP_NAME: &str = "track-series";
