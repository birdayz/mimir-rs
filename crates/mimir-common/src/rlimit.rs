//! Go 1.27 `syscall/rlimit.go` startup parity for `RLIMIT_NOFILE`.
//!
//! Ported from Go stdlib `syscall/rlimit.go`, `rlimit_darwin.go` and
//! `rlimit_stub.go` (Go 1.27.3). Go raises the soft limit to `max - 1`
//! when `max > 0` and `cur < max - 1`, then ignores `setrlimit` failures.
//!
//! Child processes: Go saves the inherited pair and restores it while
//! forking. This crate has a zero-`unsafe` policy, which rules out
//! `std::os::unix::process::CommandExt::pre_exec`; `mimir-common` only
//! spawns `ip route` (`sockaddr.rs`), which does not use `select(2)`, so
//! letting it inherit the raised soft limit is harmless.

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
    use nix::sys::resource::{getrlimit, setrlimit, Resource, RLIM_INFINITY};
    use std::sync::OnceLock;

    static ORIG_NOFILE_RLIMIT: OnceLock<RlimitPair> = OnceLock::new();

    /// macOS fallback for `kern.maxfilesperproc`. nix 0.26 has no safe
    /// `sysctl` wrapper, and spawning `sysctl` at startup is not an option,
    /// so we use the value Go would read on current macOS releases. Go reads
    /// the live kernel value; this is a documented approximation.
    #[cfg(target_os = "macos")]
    const MACOS_MAXFILESPERPROC: u64 = 1_048_576;

    /// The original `(soft, hard)` pair, if the initial read succeeded.
    pub fn orig_nofile_rlimit() -> Option<RlimitPair> {
        ORIG_NOFILE_RLIMIT.get().copied()
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum TargetPlatform {
        #[cfg(not(target_os = "macos"))]
        Unix,
        #[cfg(target_os = "macos")]
        MacOs,
    }

    /// Compute the soft `RLIMIT_NOFILE` Go 1.27 would install.
    ///
    /// `None` means Go leaves the limit untouched. On Linux an unlimited
    /// hard limit is left alone instead of installing `RLIM_INFINITY - 1`;
    /// this is the one intentional divergence and keeps an already
    /// unlimited process unlimited without manufacturing a huge soft value.
    fn nofile_target_current(
        current: u64,
        maximum: u64,
        platform: TargetPlatform,
    ) -> Option<u64> {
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
            if maximum == RLIM_INFINITY {
                // Go clamps `Cur = Max - 1` to `kern.maxfilesperproc`.
                return (current < RLIM_INFINITY - 1).then_some(MACOS_MAXFILESPERPROC);
            }
            if current >= maximum - 1 {
                return None;
            }
            let mut target = maximum - 1;
            if target > MACOS_MAXFILESPERPROC {
                target = MACOS_MAXFILESPERPROC;
            }
            Some(target)
        }
    }

    /// Go `syscall.init`: raise the soft `RLIMIT_NOFILE` to `max - 1`
    /// when it differs, then ignore `setrlimit` failures. A failed
    /// `getrlimit` (e.g. denied `prlimit64`) leaves the limit untouched.
    pub fn raise_nofile_rlimit() {
        let Ok((current, maximum)) = getrlimit(Resource::RLIMIT_NOFILE) else {
            return;
        };
        // First successful read wins: later calls must not overwrite the
        // inherited pair with values this function already changed.
        let _ = ORIG_NOFILE_RLIMIT.set((current, maximum));
        let Some(target) = nofile_target_current(current, maximum, target_platform()) else {
            return;
        };
        let _ = setrlimit(Resource::RLIMIT_NOFILE, target, maximum);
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
            #[cfg(target_os = "macos")]
            assert_eq!(
                nofile_target_current(2_097_152, 2_097_152, TargetPlatform::MacOs),
                None
            );
            // `Max > 0` and no underflow when Max == 1.
            assert_eq!(nofile_target_current(0, 0, platform), None);
            assert_eq!(nofile_target_current(0, 1, platform), None);
        }

        #[cfg(target_os = "macos")]
        #[test]
        fn macos_clamps_to_maxfilesperproc_fallback() {
            assert_eq!(
                nofile_target_current(1024, RLIM_INFINITY, TargetPlatform::MacOs),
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
            assert_eq!(
                nofile_target_current(RLIM_INFINITY, RLIM_INFINITY, TargetPlatform::MacOs),
                None
            );
        }

        #[test]
        fn raises_or_preserves_nofile_soft_limit_without_panicking() {
            let before = getrlimit(Resource::RLIMIT_NOFILE).expect("getrlimit must be fallible");
            raise_nofile_rlimit();
            let after = getrlimit(Resource::RLIMIT_NOFILE).expect("getrlimit must succeed");
            assert!(orig_nofile_rlimit().is_some());
            assert_eq!(after.1, before.1, "the hard limit must never change");
            match nofile_target_current(before.0, before.1, target_platform()) {
                Some(target) => {
                    // setrlimit may still be denied; either outcome is safe.
                    assert!(after.0 == target || after.0 == before.0);
                }
                None => assert_eq!(after.0, before.0),
            }
        }
    }
}
