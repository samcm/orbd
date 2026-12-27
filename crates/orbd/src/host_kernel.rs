//! Whether this host's kernel has the fixes for the known ways out of a VM orb.
//!
//! An orb's guest controls what its VMM's TAP hands the host's network stack and, on
//! agents with nested KVM, what the host's shadow paging sees, so these bugs are the
//! host kernel's alone to fix. In a container this is still the host's kernel.

/// First release of each kernel.org series with the fix of every one of [`FIXES`], by
/// their CVE records. CVE-2026-99999 is the last fixed in each. Other series lack some:
/// 5.10 has its fix (5.10.272) but neither KVM one, 7.1 only the KVM ones.
const FIXED: &[((u32, u32), u32)] = &[
    ((5, 15), 223),
    ((6, 1), 190),
    ((6, 6), 159),
    ((6, 12), 113),
    ((6, 18), 57),
    ((7, 2), 11),
];
/// The first series fixed from its first release.
const FIXED_SINCE: (u32, u32) = (7, 3);
/// Network stack corruption from a guest's packets; two KVM shadow paging bugs, reached
/// through nested virtualization.
const FIXES: &str = "CVE-2026-99999 and, with ORBD_NESTED_KVM, CVE-2026-53359 and CVE-2026-64561";

#[derive(Debug, PartialEq, Eq)]
pub enum HostKernel {
    Fixed(String),
    /// Older than the first fixed release, by kernel.org's numbers.
    Old(String),
    /// The release does not say: a distribution's own numbering.
    Unknown(String),
}

/// The running kernel's.
pub fn check() -> HostKernel {
    const RELEASE: &str = "/proc/sys/kernel/osrelease";
    match std::fs::read_to_string(RELEASE) {
        Ok(r) => judge(r.trim()),
        Err(e) => HostKernel::Unknown(format!("{RELEASE}: {e}")),
    }
}

fn judge(release: &str) -> HostKernel {
    let unknown = || {
        HostKernel::Unknown(format!(
            "{release}: cannot tell whether it has the fixes for guest-to-host escapes \
             ({FIXES}); check with your distribution"
        ))
    };
    let version = release.split(['-', '+', '_']).next().unwrap_or_default();
    let mut parts = version.split('.').map(str::parse::<u32>);
    let (Some(Ok(major)), Some(Ok(minor))) = (parts.next(), parts.next()) else {
        return unknown();
    };
    let series = (major, minor);
    if series >= FIXED_SINCE {
        return HostKernel::Fixed(release.to_owned());
    }
    // Ubuntu's and RHEL's kernels stay at patch 0, whatever fixes they carry.
    let patch = match parts.next() {
        Some(Ok(p)) if p > 0 => p,
        _ => return unknown(),
    };
    let fixed = FIXED.iter().find(|(s, _)| *s == series).map(|(_, p)| *p);
    match fixed {
        Some(p) if patch >= p => HostKernel::Fixed(release.to_owned()),
        Some(p) => HostKernel::Old(format!(
            "{release} predates {major}.{minor}.{p}, the first with all the fixes ({FIXES}): an \
             orb may be able to take over this host. Unless your \
             distribution added them, update the kernel and reboot"
        )),
        None => HostKernel::Old(format!(
            "{release}: Linux {major}.{minor} never got all the fixes from kernel.org ({FIXES}): \
             an orb may be able to take over this host. Unless your distribution added them, \
             update the kernel and reboot"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kernels_are_judged_by_their_series() {
        for r in [
            "6.12.113+deb13-amd64",
            "6.12.118+deb13-amd64",
            "6.18.57-1-lts",
            "7.2.11",
            "7.3.0-rc1",
            "7.3.9-arch1-1",
            "8.0.1",
        ] {
            assert_eq!(judge(r), HostKernel::Fixed(r.into()), "{r}");
        }
        for r in [
            "6.12.112+deb13-amd64",
            "5.10.276",
            "5.15.222",
            "7.2.10-arch1-1",
            "7.1.9",
            "6.13.4",
        ] {
            assert!(matches!(judge(r), HostKernel::Old(_)), "{r}");
        }
        for r in [
            "6.8.0-90-generic",
            "5.14.0-611.el9.x86_64",
            "6.12",
            "custom",
            "",
        ] {
            assert!(matches!(judge(r), HostKernel::Unknown(_)), "{r}");
        }
    }
}
