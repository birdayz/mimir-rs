//! Go 1.27 `syscall/rlimit.go` startup parity for `RLIMIT_NOFILE`.
//!
//! Ported from Go stdlib `syscall/rlimit.go`, `rlimit_darwin.go` and
//! `rlimit_stub.go` (Go 1.27.3). Go raises the soft limit to `max - 1`
//! when `max > 0` and `cur < max - 1`, then ignores `setrlimit` failures.
//!
//! Child processes: Go saves the inherited pair and restores it while
//! forking. Restoring it here would require raw process-spawn machinery
//! that this crate deliberately excludes under its zero-UB policy. F7 is
//! therefore a deliberate boundary: child and credential-helper processes
//! inherit the raised soft limit instead.

/// Inherited `(soft, hard)` `RLIMIT_NOFILE`, captured before the first
/// successful `raise_nofile_rlimit` call.
pub type RlimitPair = (u64, u64);

#[cfg(not(unix))]
pub fn raise_nofile_rlimit() {}

#[cfg(not(unix))]
pub fn orig_nofile_rlimit() -> Option<RlimitPair> {
    None
}

#[cfg(unix)]
pub use unix::{orig_nofile_rlimit, raise_nofile_rlimit};

#[cfg(unix)]
mod unix {
    use super::RlimitPair;
    use nix::sys::resource::{getrlimit, rlim_t, setrlimit, Resource, RLIM_INFINITY};
    use std::sync::OnceLock;

    static ORIG_NOFILE_RLIMIT: OnceLock<(rlim_t, rlim_t)> = OnceLock::new();

    /// macOS fallback for `kern.maxfilesperproc`. nix 0.26 has no safe
    /// `sysctl` wrapper, and there is no safe sysctl crate in Cargo.lock, so
    /// cap at the value Go would read on current macOS releases and never
    /// lower an already higher inherited soft limit.
    #[cfg(target_os = "macos")]
    const MACOS_MAXFILESPERPROC: rlim_t = 1_048_576;
    #[cfg(target_os = "macos")]
    const MACOS_EINVAL_FALLBACK: rlim_t = 10_240;

    /// The original `(soft, hard)` pair, if the initial read succeeded.
    /// Native `rlim_t` values are converted at this public `u64` boundary.
    pub fn orig_nofile_rlimit() -> Option<RlimitPair> {
        ORIG_NOFILE_RLIMIT
            .get()
            .map(|&(current, maximum)| (native_to_u64(current), native_to_u64(maximum)))
    }

    // On Linux rlim_t is u64 already; the explicit conversion is required
    // for signed / 32-bit Unix ABIs.
    #[allow(clippy::useless_conversion)]
    fn native_to_u64(value: rlim_t) -> u64 {
        u64::try_from(value).unwrap_or(u64::MAX)
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum SetRlimitError {
        Invalid,
        Other,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum TargetPlatform {
        #[cfg(not(target_os = "macos"))]
        Unix,
        #[cfg(target_os = "macos")]
        MacOs,
    }

    /// Compute the soft `RLIMIT_NOFILE` Go 1.27 would install, in the
    /// platform's native `rlim_t`.
    ///
    /// `None` means Go leaves the limit untouched. On Linux an unlimited
    /// hard limit is left alone instead of installing `RLIM_INFINITY - 1`;
    /// this is the one intentional divergence and keeps an already
    /// unlimited process unlimited without manufacturing a huge soft value.
    fn nofile_target_current(
        current: rlim_t,
        maximum: rlim_t,
        platform: TargetPlatform,
    ) -> Option<rlim_t> {
        if maximum == 0 {
            return None;
        }
        #[cfg(not(target_os = "macos"))]
        {
            let _ = current;
            let _ = platform;
            if maximum == RLIM_INFINITY {
                return None;
            }
            if current >= maximum - 1 {
                return None;
            }
            Some(maximum - 1)
        }
        #[cfg(target_os = "macos")]
        {
            let _ = platform;
            let mut target = if maximum == RLIM_INFINITY {
                // Go clamps `Cur = Max - 1` to `kern.maxfilesperproc`.
                MACOS_MAXFILESPERPROC
            } else {
                maximum - 1
            };
            if target > MACOS_MAXFILESPERPROC {
                target = MACOS_MAXFILESPERPROC;
            }
            // Never lower an already larger inherited soft limit.
            if current >= target {
                return None;
            }
            Some(target)
        }
    }

    fn raise_nofile_rlimit_with(
        get_fn: impl FnOnce() -> Option<(rlim_t, rlim_t)>,
        mut set_fn: impl FnMut(rlim_t, rlim_t) -> Result<(), SetRlimitError>,
    ) {
        let Some((current, maximum)) = get_fn() else {
            return;
        };
        // First successful read wins: later calls must not overwrite the
        // inherited pair with values this function already changed.
        let _ = ORIG_NOFILE_RLIMIT.set((current, maximum));
        let Some(target) = nofile_target_current(current, maximum, target_platform()) else {
            return;
        };
        let set_result = set_fn(target, maximum);
        #[cfg(target_os = "macos")]
        if set_result == Err(SetRlimitError::Invalid) {
            // Older XNU rejects a soft limit above kern.maxfilesperproc.
            // Retry at its historical 10240 cap, but never below the
            // inherited soft limit.
            let retry = MACOS_EINVAL_FALLBACK.max(current);
            let _ = set_fn(retry, maximum);
        }
        #[cfg(not(target_os = "macos"))]
        let _ = set_result;
    }

    /// Go `syscall.init`: raise the soft `RLIMIT_NOFILE` to `max - 1`
    /// when it differs, then ignore `setrlimit` failures. A failed
    /// `getrlimit` (e.g. denied `prlimit64`) leaves the limit untouched.
    pub fn raise_nofile_rlimit() {
        raise_nofile_rlimit_with(
            || getrlimit(Resource::RLIMIT_NOFILE).ok(),
            |current, maximum| {
                setrlimit(Resource::RLIMIT_NOFILE, current, maximum).map_err(|err| {
                    if err == nix::errno::Errno::EINVAL {
                        SetRlimitError::Invalid
                    } else {
                        SetRlimitError::Other
                    }
                })
            },
        );
    }

    #[cfg(target_os = "macos")]
    fn target_platform() -> TargetPlatform {
        TargetPlatform::MacOs
    }

    #[cfg(not(target_os = "macos"))]
    fn target_platform() -> TargetPlatform {
        TargetPlatform::Unix
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[cfg(not(target_os = "macos"))]
        #[test]
        fn linux_target_is_hard_limit_minus_one() {
            assert_eq!(
                nofile_target_current(1024, 65_536, TargetPlatform::Unix),
                Some(65_535)
            );
            assert_eq!(
                nofile_target_current(1024, 524_288, TargetPlatform::Unix),
                Some(524_287)
            );
            // An unlimited hard limit is left alone.
            assert_eq!(
                nofile_target_current(1024, RLIM_INFINITY, TargetPlatform::Unix),
                None
            );
        }

        #[test]
        fn limits_at_or_above_max_minus_one_are_left_alone() {
            let platform = target_platform();
            assert_eq!(nofile_target_current(65_535, 65_536, platform), None);
            assert_eq!(nofile_target_current(1024, 1024, platform), None);
            // `Max > 0` and no underflow when Max == 1.
            assert_eq!(nofile_target_current(0, 0, platform), None);
            assert_eq!(nofile_target_current(0, 1, platform), None);
        }

        #[cfg(target_os = "macos")]
        #[test]
        fn macos_clamps_without_lowering_inherited_soft_limit() {
            assert_eq!(
                nofile_target_current(256, RLIM_INFINITY, TargetPlatform::MacOs),
                Some(MACOS_MAXFILESPERPROC)
            );
            assert_eq!(
                nofile_target_current(1024, 2_097_152, TargetPlatform::MacOs),
                Some(MACOS_MAXFILESPERPROC)
            );
            assert_eq!(
                nofile_target_current(1024, 65_536, TargetPlatform::MacOs),
                Some(65_535)
            );
            // A larger inherited soft limit must never be lowered to the cap.
            assert_eq!(
                nofile_target_current(2_097_152, 2_097_152, TargetPlatform::MacOs),
                None
            );
            assert_eq!(
                nofile_target_current(2_000_000, RLIM_INFINITY, TargetPlatform::MacOs),
                None
            );
            assert_eq!(
                nofile_target_current(RLIM_INFINITY, RLIM_INFINITY, TargetPlatform::MacOs),
                None
            );
        }

        #[test]
        fn injected_raise_writes_max_minus_one_exactly_once() {
            let mut calls = Vec::new();
            raise_nofile_rlimit_with(
                || Some((1024, 65_536)),
                |current, maximum| {
                    calls.push((current, maximum));
                    Ok(())
                },
            );
            assert_eq!(calls, vec![(65_535, 65_536)]);
        }

        #[test]
        fn injected_failed_read_never_writes_and_does_not_panic() {
            let mut writes = 0;
            raise_nofile_rlimit_with(
                || None::<(rlim_t, rlim_t)>,
                |_, _| {
                    writes += 1;
                    Ok(())
                },
            );
            assert_eq!(writes, 0);
        }

        #[test]
        fn injected_rejected_write_returns_normally() {
            let mut writes = 0;
            raise_nofile_rlimit_with(
                || Some((1024, 65_536)),
                |_, _| {
                    writes += 1;
                    Err(SetRlimitError::Other)
                },
            );
            assert_eq!(writes, 1);
        }

        #[cfg(target_os = "macos")]
        #[test]
        fn macos_einval_falls_back_to_historical_cap_without_lowering_current() {
            let mut calls = Vec::new();
            raise_nofile_rlimit_with(
                || Some((256, RLIM_INFINITY)),
                |current, maximum| {
                    calls.push((current, maximum));
                    if calls.len() == 1 {
                        Err(SetRlimitError::Invalid)
                    } else {
                        Ok(())
                    }
                },
            );
            assert_eq!(
                calls,
                vec![
                    (MACOS_MAXFILESPERPROC, RLIM_INFINITY),
                    (MACOS_EINVAL_FALLBACK, RLIM_INFINITY),
                ]
            );

            let mut calls = Vec::new();
            raise_nofile_rlimit_with(
                || Some((20_000, RLIM_INFINITY)),
                |current, maximum| {
                    calls.push((current, maximum));
                    if calls.len() == 1 {
                        Err(SetRlimitError::Invalid)
                    } else {
                        Ok(())
                    }
                },
            );
            assert_eq!(calls[1].0, 20_000);
        }
    }
}
