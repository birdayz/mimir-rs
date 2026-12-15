//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/partition_ring.go.

use std::io::{BufRead, Write};
use std::sync::Arc;
use std::time::SystemTime;

use anyhow::{anyhow, Result};
use mimir_proto::ringpb::{OwnerState, PartitionRingDesc, PartitionState};
use mimir_ring::kv::inmemory::InMemoryKv;
use mimir_ring::kv::{cas_typed, get_typed, KvClient};
use mimir_ring::partition_ring::model::{partition_ring_desc_codec, PartitionRingDescExt};

use crate::env_var::EnvVarNames;

pub type PartitionRingKv = Arc<dyn KvClient + Send + Sync>;

#[derive(Debug, Clone)]
pub struct AddPartitionCommand {
    pub ring_key: String,
    pub partition_ids: String,
    pub partition_state: String,
    pub derived_tokens: bool,
    pub stdin: String,
}

impl Default for AddPartitionCommand {
    fn default() -> Self {
        Self {
            ring_key: "ingester-partitions".to_string(),
            partition_ids: String::new(),
            partition_state: String::new(),
            derived_tokens: false,
            stdin: "yes
"
            .to_string(),
        }
    }
}

impl AddPartitionCommand {
    pub async fn run(&self, kv: &PartitionRingKv) -> Result<()> {
        let partition_ids = parse_partition_ids(&self.partition_ids).map_err(anyhow::Error::msg)?;
        let state = parse_partition_state(&self.partition_state)?;
        self.confirm()?;
        add_partitions(
            kv,
            &self.ring_key,
            &partition_ids,
            state,
            self.derived_tokens,
        )
        .await
    }

    fn confirm(&self) -> Result<()> {
        ask_for_confirmation(&self.stdin)
    }
}

#[derive(Debug, Clone)]
pub struct RemovePartitionCommand {
    pub ring_key: String,
    pub partition_ids: String,
    pub stdin: String,
}

impl Default for RemovePartitionCommand {
    fn default() -> Self {
        Self {
            ring_key: "ingester-partitions".to_string(),
            partition_ids: String::new(),
            stdin: "yes
"
            .to_string(),
        }
    }
}

impl RemovePartitionCommand {
    pub async fn run(&self, kv: &PartitionRingKv) -> Result<()> {
        let partition_ids = parse_partition_ids(&self.partition_ids).map_err(anyhow::Error::msg)?;
        self.confirm()?;
        remove_partitions(kv, &self.ring_key, &partition_ids).await
    }

    fn confirm(&self) -> Result<()> {
        ask_for_confirmation(&self.stdin)
    }
}

#[derive(Debug, Clone)]
pub struct AddOwnerCommand {
    pub ring_key: String,
    pub owner_ids: String,
    pub partition_id: String,
    pub stdin: String,
}

impl Default for AddOwnerCommand {
    fn default() -> Self {
        Self {
            ring_key: "ingester-partitions".to_string(),
            owner_ids: String::new(),
            partition_id: String::new(),
            stdin: "yes
"
            .to_string(),
        }
    }
}

impl AddOwnerCommand {
    pub async fn run(&self, kv: &PartitionRingKv) -> Result<()> {
        let owner_ids = parse_owner_ids(&self.owner_ids).map_err(anyhow::Error::msg)?;
        let partition_ids = parse_partition_ids(&self.partition_id).map_err(anyhow::Error::msg)?;
        if partition_ids.len() != 1 {
            return Err(anyhow!(
                "exactly one partition ID is required, got {}",
                partition_ids.len()
            ));
        }
        self.confirm()?;
        add_owners(
            kv,
            &self.ring_key,
            &owner_ids,
            OwnerState::OwnerActive,
            partition_ids[0],
        )
        .await
    }

    fn confirm(&self) -> Result<()> {
        ask_for_confirmation(&self.stdin)
    }
}

#[derive(Debug, Clone)]
pub struct RemoveOwnerCommand {
    pub ring_key: String,
    pub owner_ids: String,
    pub stdin: String,
}

impl Default for RemoveOwnerCommand {
    fn default() -> Self {
        Self {
            ring_key: "ingester-partitions".to_string(),
            owner_ids: String::new(),
            stdin: "yes
"
            .to_string(),
        }
    }
}

impl RemoveOwnerCommand {
    pub async fn run(&self, kv: &PartitionRingKv) -> Result<()> {
        let owner_ids = parse_owner_ids(&self.owner_ids).map_err(anyhow::Error::msg)?;
        self.confirm()?;
        remove_owners(kv, &self.ring_key, &owner_ids).await
    }

    fn confirm(&self) -> Result<()> {
        ask_for_confirmation(&self.stdin)
    }
}

#[derive(Debug, Clone)]
pub struct RemoveAllOwnersAndPartitionsCommand {
    pub ring_key: String,
    pub stdin: String,
}

impl Default for RemoveAllOwnersAndPartitionsCommand {
    fn default() -> Self {
        Self {
            ring_key: "ingester-partitions".to_string(),
            stdin: "yes
"
            .to_string(),
        }
    }
}

impl RemoveAllOwnersAndPartitionsCommand {
    pub async fn run(&self, kv: &PartitionRingKv) -> Result<()> {
        self.confirm()?;
        remove_all_owners_and_partitions(kv, &self.ring_key).await?;
        Ok(())
    }

    fn confirm(&self) -> Result<()> {
        ask_for_confirmation(&self.stdin)
    }
}

pub fn new_in_memory_kv() -> PartitionRingKv {
    Arc::new(InMemoryKv::new(partition_ring_desc_codec()))
}

pub async fn read_ring(kv: &PartitionRingKv, key: &str) -> Result<PartitionRingDesc> {
    Ok(get_typed::<PartitionRingDesc>(kv.as_ref(), key)
        .await?
        .unwrap_or_default())
}

pub async fn update_ring_for_test<F>(
    kv: &PartitionRingKv,
    ring_key: &str,
    mut update: F,
) -> Result<()>
where
    F: FnMut(&mut PartitionRingDesc) + Send + 'static,
{
    cas_typed::<PartitionRingDesc, _>(kv.as_ref(), ring_key, move |current| {
        let mut ring = current.cloned().unwrap_or_default();
        update(&mut ring);
        Ok(Some((ring, false)))
    })
    .await?;
    Ok(())
}

pub fn parse_partition_state(input: &str) -> Result<PartitionState> {
    match input.to_ascii_lowercase().as_str() {
        "pending" => Ok(PartitionState::PartitionPending),
        "active" => Ok(PartitionState::PartitionActive),
        "inactive" => Ok(PartitionState::PartitionInactive),
        _ => Err(anyhow!(
            "invalid partition state {input:?}: must be one of pending, active, inactive"
        )),
    }
}

pub fn parse_partition_ids(input: &str) -> Result<Vec<i32>, String> {
    let mut seen = std::collections::HashSet::new();
    let mut ids = Vec::new();
    for part in input.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let parsed = part
            .parse::<i64>()
            .map_err(|err| format!("invalid partition ID {part:?}: {err}"))?;
        if parsed < 0 {
            return Err(format!("partition ID must be >= 0, got {parsed}"));
        }
        if parsed > i32::MAX as i64 {
            return Err(format!(
                "invalid partition ID {part:?}: value out of range for i32"
            ));
        }
        let id = parsed as i32;
        if !seen.insert(id) {
            return Err(format!("duplicate partition ID {id}"));
        }
        ids.push(id);
    }
    if ids.is_empty() {
        return Err("at least one partition ID is required".to_string());
    }
    Ok(ids)
}

pub fn parse_owner_ids(input: &str) -> Result<Vec<String>, String> {
    let mut seen = std::collections::HashSet::new();
    let mut ids = Vec::new();
    for part in input.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        if !seen.insert(part.to_string()) {
            return Err(format!("duplicate owner ID {part:?}"));
        }
        ids.push(part.to_string());
    }
    if ids.is_empty() {
        return Err("at least one owner ID is required".to_string());
    }
    Ok(ids)
}

pub async fn add_partitions(
    kv: &PartitionRingKv,
    ring_key: &str,
    partition_ids: &[i32],
    state: PartitionState,
    derived_tokens: bool,
) -> Result<()> {
    let partition_ids = partition_ids.to_vec();
    cas_typed::<PartitionRingDesc, _>(kv.as_ref(), ring_key, move |current| {
        let mut ring = current.cloned().unwrap_or_default();
        for &id in &partition_ids {
            if ring.has_partition(id) {
                return Err(mimir_ring::kv::CasCallbackError::fatal(
                    mimir_ring::kv::KvError::Other(format!(
                        "partition {id} already exists in the ring"
                    )),
                ));
            }
        }
        let now = SystemTime::now();
        for &id in &partition_ids {
            if derived_tokens {
                ring.add_partition_with_derived_tokens(id, state, now);
            } else {
                ring.add_partition(id, state, now);
            }
        }
        Ok(Some((ring, false)))
    })
    .await?;
    Ok(())
}

pub async fn remove_partitions(
    kv: &PartitionRingKv,
    ring_key: &str,
    partition_ids: &[i32],
) -> Result<()> {
    let partition_ids = partition_ids.to_vec();
    cas_typed::<PartitionRingDesc, _>(kv.as_ref(), ring_key, move |current| {
        let mut ring = current.cloned().unwrap_or_default();
        for &id in &partition_ids {
            if !ring.has_partition(id) {
                return Err(fatal(format!("partition {id} does not exist in the ring")));
            }
            let count = ring.partition_owners_count(id);
            if count > 0 {
                return Err(fatal(format!(
                    "partition {id} has {count} owner(s), cannot remove"
                )));
            }
        }
        for &id in &partition_ids {
            ring.remove_partition(id);
        }
        Ok(Some((ring, false)))
    })
    .await?;
    Ok(())
}

pub async fn add_owners(
    kv: &PartitionRingKv,
    ring_key: &str,
    owner_ids: &[String],
    state: OwnerState,
    partition_id: i32,
) -> Result<()> {
    let owner_ids = owner_ids.to_vec();
    cas_typed::<PartitionRingDesc, _>(kv.as_ref(), ring_key, move |current| {
        let mut ring = current.cloned().unwrap_or_default();
        if !ring.has_partition(partition_id) {
            return Err(fatal(format!(
                "partition {partition_id} does not exist in the ring"
            )));
        }
        for owner in &owner_ids {
            if ring.has_owner(owner) {
                return Err(fatal(format!("owner {owner:?} already exists in the ring")));
            }
        }
        let now = SystemTime::now();
        for owner in &owner_ids {
            ring.add_or_update_owner(owner, state, partition_id, now);
        }
        Ok(Some((ring, false)))
    })
    .await?;
    Ok(())
}

pub async fn remove_owners(
    kv: &PartitionRingKv,
    ring_key: &str,
    owner_ids: &[String],
) -> Result<()> {
    let owner_ids = owner_ids.to_vec();
    cas_typed::<PartitionRingDesc, _>(kv.as_ref(), ring_key, move |current| {
        let mut ring = current.cloned().unwrap_or_default();
        for owner in &owner_ids {
            if !ring.has_owner(owner) {
                return Err(fatal(format!("owner {owner:?} does not exist in the ring")));
            }
        }
        for owner in &owner_ids {
            ring.remove_owner(owner);
        }
        Ok(Some((ring, false)))
    })
    .await?;
    Ok(())
}

pub async fn remove_all_owners_and_partitions(
    kv: &PartitionRingKv,
    ring_key: &str,
) -> Result<bool> {
    let removed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let removed_cb = Arc::clone(&removed);
    cas_typed::<PartitionRingDesc, _>(kv.as_ref(), ring_key, move |current| {
        let mut ring = current.cloned().unwrap_or_default();
        let mut changed = false;
        let partition_ids: Vec<i32> = ring
            .partitions
            .iter()
            .filter_map(|(id, partition)| {
                (partition.state != PartitionState::PartitionDeleted as i32).then_some(*id)
            })
            .collect();
        let owner_ids: Vec<String> = ring
            .owners
            .iter()
            .filter_map(|(id, owner)| {
                (owner.state != OwnerState::OwnerDeleted as i32).then_some(id.clone())
            })
            .collect();
        for id in partition_ids {
            ring.remove_partition(id);
            changed = true;
        }
        for id in owner_ids {
            ring.remove_owner(&id);
            changed = true;
        }
        if !changed {
            return Ok(None);
        }
        removed_cb.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(Some((ring, false)))
    })
    .await?;
    Ok(removed.load(std::sync::atomic::Ordering::SeqCst))
}

fn fatal(message: String) -> mimir_ring::kv::CasCallbackError {
    mimir_ring::kv::CasCallbackError::fatal(mimir_ring::kv::KvError::Other(message))
}

fn ask_for_confirmation(input: &str) -> Result<()> {
    let mut line = String::new();
    std::io::BufReader::new(input.as_bytes()).read_line(&mut line)?;
    if line.trim() != "yes" {
        return Err(anyhow!("operation cancelled by user"));
    }
    Ok(())
}

fn ask_for_confirmation_stdin(message: &str) -> Result<()> {
    eprintln!("{message}");
    eprint!("Type 'yes' to confirm: ");
    let _ = std::io::stderr().flush();
    let mut line = String::new();
    let bytes = std::io::BufReader::new(std::io::stdin())
        .read_line(&mut line)
        .map_err(|err| anyhow!("failed to read user input: {err}"))?;
    if bytes == 0 {
        return Err(anyhow!("failed to read user input: EOF"));
    }
    eprintln!();
    if line.trim() != "yes" {
        return Err(anyhow!("operation cancelled by user"));
    }
    Ok(())
}

fn format_partition_ids(ids: &[i32]) -> String {
    let inner = ids.iter().map(|id| id.to_string()).collect::<Vec<_>>().join(" ");
    format!("[{inner}]")
}

fn format_owner_ids(ids: &[String]) -> String {
    format!("[{}]", ids.join(" "))
}

pub fn run(ctx: &crate::kingpin::Context, _env: &EnvVarNames) -> Result<()> {
    let command = ctx.command.get(1).map(String::as_str).unwrap_or("");
    let ring_key = if ctx.flag("partition-ring.key").is_empty() {
        "ingester-partitions".to_string()
    } else {
        ctx.flag("partition-ring.key").to_string()
    };
    let join_members = ctx.flags("memberlist.join").to_vec();
    let cluster_label = ctx.flag("memberlist.cluster-label").to_string();
    let bind_port = ctx.int("memberlist.bind-port");
    match command {
        "add-partition" => {
            let partition_ids =
                parse_partition_ids(ctx.flag("partition.id")).map_err(anyhow::Error::msg)?;
            let state = parse_partition_state(ctx.flag("partition.state"))?;
            let message = format!(
                "WARNING: This is a dangerous operation NOT intended for production systems.\nAdding partitions directly to the ring bypasses normal ingester lifecycle.\nAbout to add partition(s) {} with state '{}' to the ring.",
                format_partition_ids(&partition_ids),
                partition_state_name(state)
            );
            ask_for_confirmation_stdin(&message)?;
            let derived_tokens = ctx.bool("partition.derived-tokens");
            let key = ring_key.clone();
            let ids = partition_ids.clone();
            with_memberlist(join_members, cluster_label, bind_port, move |kv| {
                Box::pin(async move { add_partitions(&kv, &key, &ids, state, derived_tokens).await })
            })?;
            eprintln!(
                "Successfully added partition(s) {} with state '{}' to the ring.",
                format_partition_ids(&partition_ids),
                partition_state_name(state)
            );
            Ok(())
        }
        "remove-partition" => {
            let partition_ids =
                parse_partition_ids(ctx.flag("partition.id")).map_err(anyhow::Error::msg)?;
            let message = format!(
                "WARNING: This is a dangerous operation NOT intended for production systems.\nRemoving partitions directly from the ring bypasses normal ingester lifecycle.\nAbout to remove partition(s) {} from the ring.",
                format_partition_ids(&partition_ids)
            );
            ask_for_confirmation_stdin(&message)?;
            let key = ring_key.clone();
            let ids = partition_ids.clone();
            with_memberlist(join_members, cluster_label, bind_port, move |kv| {
                Box::pin(async move { remove_partitions(&kv, &key, &ids).await })
            })?;
            eprintln!("Successfully removed partition(s) {} from the ring.",
                format_partition_ids(&partition_ids));
            Ok(())
        }
        "add-owner" => {
            let owner_ids = parse_owner_ids(ctx.flag("owner.id")).map_err(anyhow::Error::msg)?;
            let partition_ids =
                parse_partition_ids(ctx.flag("partition.id")).map_err(anyhow::Error::msg)?;
            if partition_ids.len() != 1 {
                return Err(anyhow!(
                    "exactly one partition ID is required, got {}",
                    partition_ids.len()
                ));
            }
            let partition_id = partition_ids[0];
            let message = format!(
                "WARNING: This is a dangerous operation NOT intended for production systems.\nAdding owners directly to the ring bypasses normal ingester lifecycle.\nAbout to add owner(s) {} to partition {partition_id}.",
                format_owner_ids(&owner_ids)
            );
            ask_for_confirmation_stdin(&message)?;
            let key = ring_key.clone();
            let ids = owner_ids.clone();
            with_memberlist(join_members, cluster_label, bind_port, move |kv| {
                Box::pin(async move {
                    add_owners(&kv, &key, &ids, OwnerState::OwnerActive, partition_id).await
                })
            })?;
            eprintln!("Successfully added owner(s) {} to partition {partition_id}.",
                format_owner_ids(&owner_ids));
            Ok(())
        }
        "remove-owner" => {
            let owner_ids = parse_owner_ids(ctx.flag("owner.id")).map_err(anyhow::Error::msg)?;
            let message = format!(
                "WARNING: This is a dangerous operation NOT intended for production systems.\nRemoving owners directly from the ring bypasses normal ingester lifecycle.\nAbout to remove owner(s) {} from the ring.",
                format_owner_ids(&owner_ids)
            );
            ask_for_confirmation_stdin(&message)?;
            let key = ring_key.clone();
            let ids = owner_ids.clone();
            with_memberlist(join_members, cluster_label, bind_port, move |kv| {
                Box::pin(async move { remove_owners(&kv, &key, &ids).await })
            })?;
            eprintln!("Successfully removed owner(s) {} from the ring.",
                format_owner_ids(&owner_ids));
            Ok(())
        }
        "remove-all-owners-and-partitions" => {
            let message = format!(
                "WARNING: This is a dangerous operation NOT intended for production systems.\nRemoving owners and partitions directly from the ring bypasses normal ingester lifecycle.\nAbout to remove ALL partitions and owners from ring {ring_key:?}."
            );
            ask_for_confirmation_stdin(&message)?;
            let key = ring_key.clone();
            with_memberlist(join_members, cluster_label, bind_port, move |kv| {
                let key = key.clone();
                Box::pin(async move { remove_all_with_reporting(&kv, &key).await })
            })?;
            Ok(())
        }
        "" => Err(anyhow!("partition-ring requires a subcommand")),
        other => Err(anyhow!("unknown partition-ring command: {other}")),
    }
}

fn with_memberlist<T, F>(
    join_members: Vec<String>,
    cluster_label: String,
    bind_port: i64,
    operation: F,
) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce(PartitionRingKv) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<T>> + Send>>
        + Send
        + 'static,
{
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let mut cfg = mimir_config::server::MemberlistConfig {
            bind_port,
            cluster_label,
            join_members: mimir_config::StringSliceCSVMulti(join_members),
            abort_if_cluster_join_fails: true,
            abort_if_cluster_fast_join_fails: true,
            ..Default::default()
        };
        cfg.randomize_node_name = false;
        eprintln!("Joining memberlist cluster...");
        let kv = mimir_ring::kv::memberlist::MemberlistKv::start(
            cfg,
            vec![
                mimir_ring::ring::ring_desc_codec(),
                mimir_ring::partition_ring::partition_ring_desc_codec(),
            ],
            "",
            None,
        )
        .await
        .map_err(|err| anyhow!("failed to initialize memberlist KV: {err}"))?;
        let client = mimir_ring::kv::memberlist::MemberlistKvClient::new(
            Arc::clone(&kv),
            mimir_ring::partition_ring::partition_ring_desc_codec(),
        )
        .map_err(|err| anyhow!("failed to initialize memberlist KV: {err}"))?;
        eprintln!("Successfully joined memberlist cluster.");
        let client: PartitionRingKv = Arc::new(client);
        let result = operation(client).await;
        kv.shutdown().await;
        result
    })
}

fn remove_all_with_reporting(
    kv: &PartitionRingKv,
    ring_key: &str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send>> {
    let kv = Arc::clone(kv);
    let ring_key = ring_key.to_string();
    Box::pin(async move {
        let removed_partitions = Arc::new(std::sync::Mutex::new(Vec::new()));
        let removed_owners = Arc::new(std::sync::Mutex::new(Vec::new()));
        let partitions_cb = Arc::clone(&removed_partitions);
        let owners_cb = Arc::clone(&removed_owners);
        cas_typed::<PartitionRingDesc, _>(kv.as_ref(), &ring_key, move |current| {
            let mut ring = current.cloned().unwrap_or_default();
            let partitions: Vec<i32> = ring
                .partitions
                .iter()
                .filter_map(|(id, partition)| {
                    (partition.state != PartitionState::PartitionDeleted as i32).then_some(*id)
                })
                .collect();
            let owners: Vec<String> = ring
                .owners
                .iter()
                .filter_map(|(id, owner)| {
                    (owner.state != OwnerState::OwnerDeleted as i32).then_some(id.clone())
                })
                .collect();
            for id in &partitions {
                ring.remove_partition(*id);
            }
            for id in &owners {
                ring.remove_owner(id);
            }
            *partitions_cb.lock().unwrap_or_else(|e| e.into_inner()) = partitions.clone();
            *owners_cb.lock().unwrap_or_else(|e| e.into_inner()) = owners.clone();
            if partitions.is_empty() && owners.is_empty() {
                Ok(None)
            } else {
                Ok(Some((ring, false)))
            }
        })
        .await?;
        let mut partitions = Arc::try_unwrap(removed_partitions)
            .map(|mutex| mutex.into_inner().unwrap_or_default())
            .unwrap_or_default();
        let mut owners = Arc::try_unwrap(removed_owners)
            .map(|mutex| mutex.into_inner().unwrap_or_default())
            .unwrap_or_default();
        partitions.sort_unstable();
        owners.sort();
        if partitions.is_empty() && owners.is_empty() {
            eprintln!("Ring {ring_key:?} is already empty, nothing to remove.");
        } else {
            eprintln!(
                "Successfully removed partition(s) {} and owner(s) {} from ring {ring_key:?}.",
                format_partition_ids(&partitions),
                format_owner_ids(&owners)
            );
        }
        Ok(())
    })
}

fn partition_state_name(state: PartitionState) -> &'static str {
    match state {
        PartitionState::PartitionPending => "Pending",
        PartitionState::PartitionActive => "Active",
        PartitionState::PartitionInactive => "Inactive",
        _ => "Unknown",
    }
}

#[cfg(test)]
mod partition_state_name_tests {
    use super::*;

    #[test]
    fn partition_state_clean_name_is_title_case() {
        assert_eq!(partition_state_name(PartitionState::PartitionPending), "Pending");
        assert_eq!(partition_state_name(PartitionState::PartitionActive), "Active");
        assert_eq!(partition_state_name(PartitionState::PartitionInactive), "Inactive");
        assert_eq!(partition_state_name(PartitionState::PartitionUnknown), "Unknown");
    }
}
