//! Token lifetime watcher (renewal loop) for Vault tokens.
//!
//! Ported from github.com/hashicorp/vault/api/lifetime_watcher.go, used by
//! pkg/vault/vault.go's KeepRenewingTokenLease / manageTokenLifecycle.

use std::fmt;
use std::time::Duration;

use tokio::sync::{mpsc, watch};

use super::client::{Client, Secret};

pub const DEFAULT_LIFETIME_WATCHER_RENEW_BUFFER: usize = 5;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RenewBehavior {
    IgnoreErrors,
    RenewDisabled,
    ErrorOnErrors,
}

#[derive(Clone, Debug)]
pub struct LifetimeWatcherInput {
    pub secret: Option<Secret>,
    pub renew_buffer: usize,
    pub increment: i64,
    pub renew_behavior: RenewBehavior,
}

impl Default for LifetimeWatcherInput {
    fn default() -> Self {
        Self {
            secret: None,
            renew_buffer: 0,
            increment: 0,
            renew_behavior: RenewBehavior::IgnoreErrors,
        }
    }
}

#[derive(Clone, Debug)]
pub struct RenewOutput {
    pub renewed_at: std::time::SystemTime,
    pub secret: Option<Secret>,
}

#[derive(Clone, Debug)]
pub enum WatcherEvent {
    Renewed(Box<RenewOutput>),
    Done(Option<String>),
}

pub struct LifetimeWatcher {
    stop_tx: watch::Sender<bool>,
    event_rx: mpsc::Receiver<WatcherEvent>,
}

impl fmt::Debug for LifetimeWatcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LifetimeWatcher")
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum LifetimeWatcherError {
    MissingInput,
    MissingSecret,
    NotRenewable,
    NoSecretData,
    Vault(String),
}

impl fmt::Display for LifetimeWatcherError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingInput => f.write_str("missing input"),
            Self::MissingSecret => f.write_str("missing secret"),
            Self::NotRenewable => f.write_str("secret is not renewable"),
            Self::NoSecretData => f.write_str("returned empty secret data"),
            Self::Vault(err) => f.write_str(err),
        }
    }
}

impl std::error::Error for LifetimeWatcherError {}

impl LifetimeWatcher {
    /// Client.NewLifetimeWatcher.
    pub fn new(client: Client, input: LifetimeWatcherInput) -> Result<Self, LifetimeWatcherError> {
        if input.secret.is_none() {
            return Err(LifetimeWatcherError::MissingSecret);
        }
        let secret = input.secret.unwrap_or_default();
        let renew_buffer = if input.renew_buffer == 0 {
            DEFAULT_LIFETIME_WATCHER_RENEW_BUFFER
        } else {
            input.renew_buffer
        };
        let (stop_tx, stop_rx) = watch::channel(false);
        let (event_tx, event_rx) = mpsc::channel(renew_buffer);
        let increment = input.increment;
        let behavior = input.renew_behavior;
        tokio::spawn(async move {
            let result = run_watcher(client, secret, increment, behavior, stop_rx, &event_tx).await;
            let _ = event_tx.send(WatcherEvent::Done(result.err())).await;
        });
        Ok(Self { stop_tx, event_rx })
    }

    pub fn stop(&self) {
        let _ = self.stop_tx.send(true);
    }

    pub async fn next_event(&mut self) -> Option<WatcherEvent> {
        self.event_rx.recv().await
    }

    pub fn try_next_event(&mut self) -> Option<WatcherEvent> {
        self.event_rx.try_recv().ok()
    }
}

async fn run_watcher(
    client: Client,
    secret: Secret,
    increment: i64,
    behavior: RenewBehavior,
    mut stop_rx: watch::Receiver<bool>,
    event_tx: &mpsc::Sender<WatcherEvent>,
) -> Result<(), String> {
    let (token_mode, mut non_renewable, mut init_lease_duration, cred_string) =
        if let Some(auth) = &secret.auth {
            (
                true,
                !auth.renewable,
                auth.lease_duration,
                auth.client_token.clone(),
            )
        } else {
            (
                false,
                !secret.renewable,
                secret.lease_duration,
                secret.lease_id.clone(),
            )
        };

    if cred_string.is_empty() || (non_renewable && behavior == RenewBehavior::ErrorOnErrors) {
        return Err(LifetimeWatcherError::NotRenewable.to_string());
    }

    let mut initial_time = tokio::time::Instant::now();
    let mut prior_duration = Duration::from_secs(init_lease_duration.max(0) as u64);
    let mut grace = calculate_grace(prior_duration, increment);
    let mut error_backoff: Option<ErrorBackoff> = None;

    loop {
        if *stop_rx.borrow() {
            return Ok(());
        }

        let fallback_lease_duration = initial_time
            .checked_add(Duration::from_secs(init_lease_duration.max(0) as u64))
            .map(|deadline| deadline.saturating_duration_since(tokio::time::Instant::now()))
            .unwrap_or(Duration::ZERO);

        let mut renewal: Option<Secret> = None;
        let mut err: Option<String> = None;
        let mut remaining_lease_duration = fallback_lease_duration;
        if !non_renewable && behavior != RenewBehavior::RenewDisabled {
            match renew(&client, token_mode, &cred_string, increment).await {
                Ok(secret) => renewal = Some(secret),
                Err(e) => {
                    if e.contains("permission denied") {
                        non_renewable = true;
                        continue;
                    }
                    err = Some(e);
                }
            }

            if err.is_some()
                || renewal.is_none()
                || (token_mode && renewal.as_ref().is_some_and(|s| s.auth.is_none()))
            {
                if behavior == RenewBehavior::ErrorOnErrors {
                    if let Some(err) = err {
                        return Err(err);
                    }
                    return Err(LifetimeWatcherError::NoSecretData.to_string());
                }

                remaining_lease_duration = initial_time
                    .checked_add(Duration::from_secs(init_lease_duration.max(0) as u64))
                    .map(|deadline| deadline.saturating_duration_since(tokio::time::Instant::now()))
                    .unwrap_or(Duration::ZERO);
                if error_backoff.is_none() {
                    error_backoff = Some(ErrorBackoff::new(
                        remaining_lease_duration,
                        Duration::from_secs(10),
                    ));
                }
            } else {
                error_backoff = None;
                let renewed = renewal.unwrap_or_default();
                let _ = event_tx.try_send(WatcherEvent::Renewed(Box::new(RenewOutput {
                    renewed_at: std::time::SystemTime::now(),
                    secret: Some(renewed.clone()),
                })));

                if behavior == RenewBehavior::ErrorOnErrors {
                    let renewable = if token_mode {
                        renewed.auth.as_ref().is_some_and(|auth| auth.renewable)
                    } else {
                        renewed.renewable
                    };
                    if !renewable {
                        return Err(LifetimeWatcherError::NotRenewable.to_string());
                    }
                }

                initial_time = tokio::time::Instant::now();
                init_lease_duration = if token_mode {
                    renewed
                        .auth
                        .as_ref()
                        .map(|auth| auth.lease_duration)
                        .unwrap_or_default()
                } else {
                    renewed.lease_duration
                };
                remaining_lease_duration = Duration::from_secs(init_lease_duration.max(0) as u64);
                grace = calculate_grace(remaining_lease_duration, increment);
            }
        }

        let sleep_duration = if let Some(backoff) = &mut error_backoff {
            match backoff.next_backoff() {
                Some(duration) => duration,
                None => {
                    return match err {
                        Some(err) => Err(err),
                        None => Ok(()),
                    };
                }
            }
        } else {
            calculate_sleep_duration(
                remaining_lease_duration,
                prior_duration,
                &mut grace,
                increment,
            )
        };

        prior_duration = remaining_lease_duration;
        if remaining_lease_duration <= grace
            || remaining_lease_duration.saturating_sub(sleep_duration) <= grace
        {
            return Ok(());
        }

        tokio::select! {
            changed = stop_rx.changed() => {
                if changed.is_err() || *stop_rx.borrow() {
                    return Ok(());
                }
            }
            _ = tokio::time::sleep(sleep_duration) => {}
        }
    }
}

async fn renew(
    client: &Client,
    token_mode: bool,
    cred_string: &str,
    increment: i64,
) -> Result<Secret, String> {
    let secret = if token_mode {
        client
            .logical_write_with_token(
                "auth/token/renew-self",
                &serde_json::json!({ "increment": increment }),
                cred_string,
            )
            .await
            .map_err(|err| err.to_string())?
    } else {
        client
            .logical_write(
                "sys/leases/renew",
                &serde_json::json!({ "increment": increment, "lease_id": cred_string }),
            )
            .await
            .map_err(|err| err.to_string())?
    };
    secret.ok_or_else(|| LifetimeWatcherError::NoSecretData.to_string())
}

fn calculate_sleep_duration(
    remaining_lease_duration: Duration,
    prior_duration: Duration,
    grace: &mut Duration,
    increment: i64,
) -> Duration {
    if remaining_lease_duration > prior_duration {
        *grace = calculate_grace(remaining_lease_duration, increment);
    }
    Duration::from_secs_f64(
        remaining_lease_duration.as_secs_f64() * 2.0 / 3.0 + grace.as_secs_f64() / 3.0,
    )
}

fn calculate_grace(lease_duration: Duration, increment: i64) -> Duration {
    let mut min_duration = lease_duration;
    let increment = Duration::from_secs(increment.max(0) as u64);
    if min_duration > increment && !increment.is_zero() {
        min_duration = increment;
    }
    if min_duration.is_zero() {
        return Duration::ZERO;
    }
    let jitter_max = min_duration.as_secs_f64() * 0.1;
    if jitter_max <= 0.0 {
        return Duration::ZERO;
    }
    let jitter = rand::random::<f64>() * jitter_max;
    Duration::from_secs_f64(jitter_max + jitter)
}

struct ErrorBackoff {
    start: tokio::time::Instant,
    max_elapsed: Duration,
    max_interval: Duration,
    current: Duration,
}

impl ErrorBackoff {
    fn new(max_elapsed: Duration, initial_interval: Duration) -> Self {
        Self {
            start: tokio::time::Instant::now(),
            max_elapsed,
            max_interval: Duration::from_secs(300),
            current: initial_interval,
        }
    }

    fn next_backoff(&mut self) -> Option<Duration> {
        if self.start.elapsed() >= self.max_elapsed {
            return None;
        }
        let duration = self.current;
        self.current = (self.current * 2).min(self.max_interval);
        Some(duration.min(self.max_interval))
    }
}
