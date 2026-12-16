//! Go 1.19+ `syscall/rlimit.go` startup parity for `RLIMIT_NOFILE`.
//!
//! Ported from Go stdlib syscall/rlimit.go, rlimit_darwin.go and rlimit_stub.go.

#[cfg(not(unix))]
pub fn raise_nofile_rlimit() {}

#[cfg(unix)]
pub use unix::raise_nofile_rlimit;

#[cfg(unix)]
mod unix {
    use rustix::process::{getrlimit, setrlimit, Resource, Rlimit};

    /// macOS `kern.maxfilesperproc` value Go clamps to when the hard limit is
    /// infinite, and the fallback used when the clamped limit is rejected.
    const MACOS_MAXFILESPERPROC: u64 = 1_048_576;
    #[cfg(target_os = "macos")]
    const MACOS_FALLBACK: u64 = 10_240;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum TargetPlatform {
        Unix,
        MacOs,
    }

    /// Compute the soft `RLIMIT_NOFILE` Go would install.
    ///
    /// Go sets `Cur = Max`, then on macOS `adjustFileLimit` clamps `Cur` to
    /// `kern.maxfilesperproc` when it is infinite or larger. `None` means
    /// `Cur == Max`, where Go leaves the limit untouched.
    fn nofile_target_current(
        current: Option<u64>,
        maximum: Option<u64>,
        platform: TargetPlatform,
    ) -> Option<Option<u64>> {
        if current == maximum {
            return None;
        }
        let mut target = maximum;
        if platform == TargetPlatform::MacOs
            && target.is_none_or(|value| value > MACOS_MAXFILESPERPROC)
        {
            target = Some(MACOS_MAXFILESPERPROC);
        }
        Some(target)
    }

    /// Go `syscall.init` raises the soft `RLIMIT_NOFILE` to the hard limit
    /// when they differ, then ignores setrlimit failures.
    pub fn raise_nofile_rlimit() {
        let lim = getrlimit(Resource::Nofile);
        let Some(current) = nofile_target_current(lim.current, lim.maximum, target_platform()) else {
            return;
        };
        let target = Rlimit {
            current,
            maximum: lim.maximum,
        };
        let Err(err) = setrlimit(Resource::Nofile, target) else {
            return;
        };
        #[cfg(target_os = "macos")]
        if err == rustix::io::Errno::INVAL {
            // Older macOS rejects the sysctl-derived limit with EINVAL.
            let retry = Rlimit {
                current: Some(MACOS_FALLBACK),
                maximum: target.maximum,
            };
            let _ = setrlimit(Resource::Nofile, retry);
        }
        #[cfg(not(target_os = "macos"))]
        let _ = err;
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

        #[test]
        fn linux_target_is_hard_limit() {
            // Linux: adjustFileLimit is a no-op, so Cur becomes Max.
            assert_eq!(
                nofile_target_current(Some(1024), Some(65_536), TargetPlatform::Unix),
                Some(Some(65_536))
            );
            assert_eq!(
                nofile_target_current(Some(1024), None, TargetPlatform::Unix),
                Some(None)
            );
        }

        #[test]
        fn equal_limits_are_left_alone() {
            assert_eq!(
                nofile_target_current(Some(1024), Some(1024), TargetPlatform::Unix),
                None
            );
            assert_eq!(
                nofile_target_current(
                    Some(MACOS_MAXFILESPERPROC),
                    Some(MACOS_MAXFILESPERPROC),
                    TargetPlatform::MacOs
                ),
                None
            );
            // Cur == Max is left alone even if Max exceeds the macOS cap.
            assert_eq!(
                nofile_target_current(
                    Some(2_097_152),
                    Some(2_097_152),
                    TargetPlatform::MacOs
                ),
                None
            );
        }

        #[test]
        fn macos_clamps_unlimited_and_oversized_hard_limits() {
            assert_eq!(
                nofile_target_current(Some(1024), None, TargetPlatform::MacOs),
                Some(Some(MACOS_MAXFILESPERPROC))
            );
            assert_eq!(
                nofile_target_current(
                    Some(1024),
                    Some(2_097_152),
                    TargetPlatform::MacOs
                ),
                Some(Some(MACOS_MAXFILESPERPROC))
            );
            assert_eq!(
                nofile_target_current(Some(1024), Some(65_536), TargetPlatform::MacOs),
                Some(Some(65_536))
            );
        }

        #[test]
        fn raises_or_preserves_nofile_soft_limit() {
            let before = getrlimit(Resource::Nofile);
            raise_nofile_rlimit();
            let after = getrlimit(Resource::Nofile);
            if before.current != before.maximum {
                if let (Some(old), Some(new)) = (before.current, after.current) {
                    assert!(new >= old);
                }
            }
            if before.maximum.is_some() {
                assert_eq!(after.maximum, before.maximum);
            }
        }
    }
}
