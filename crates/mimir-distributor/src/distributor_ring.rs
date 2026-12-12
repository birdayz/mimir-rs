//! Zone sorters used when querying ingesters and ingest-storage partitions.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/distributor.go.

use std::collections::HashMap;

use mimir_proto::ringpb::{InstanceDesc, InstanceState};
use rand::seq::SliceRandom;

pub type ZoneSorter = Box<dyn Fn(Vec<String>) -> Vec<String> + Send + Sync>;

fn sorted_zones(mut zones: Vec<String>) -> Vec<String> {
    zones.sort();
    zones
}

fn shuffled(mut zones: Vec<String>) -> Vec<String> {
    zones.shuffle(&mut rand::thread_rng());
    zones
}

pub fn query_ingesters_ring_zone_sorter(instances: &[InstanceDesc]) -> ZoneSorter {
    let mut inactive_by_zone: HashMap<String, usize> = HashMap::new();
    for instance in instances {
        if InstanceState::try_from(instance.state).ok() != Some(InstanceState::Active) {
            *inactive_by_zone.entry(instance.zone.clone()).or_default() += 1;
        }
    }
    Box::new(move |zones| {
        let mut zones = sorted_zones(zones);
        zones.sort_by_key(|zone| inactive_by_zone.get(zone).copied().unwrap_or(0));
        zones
    })
}

pub fn query_ingester_partitions_ring_zone_sorter(preferred_zones: &[String]) -> ZoneSorter {
    let preferred_zones = preferred_zones.to_vec();
    Box::new(move |zones| {
        let mut zones = shuffled(zones);
        let mut preferred = Vec::new();
        let mut rest = Vec::new();
        for zone in zones.drain(..) {
            if preferred_zones.contains(&zone) {
                preferred.push(zone);
            } else {
                rest.push(zone);
            }
        }
        preferred.extend(rest);
        preferred
    })
}

pub fn unique_zones(instances: &[InstanceDesc]) -> Vec<String> {
    let mut zones: Vec<String> = Vec::new();
    for instance in instances {
        if !zones.contains(&instance.zone) {
            zones.push(instance.zone.clone());
        }
    }
    shuffled(zones)
}
