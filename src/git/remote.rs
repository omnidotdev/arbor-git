//! Vetting for remotes arbor-git is asked to fetch from (`CloneRepository`).
//!
//! arbor-git sits on the private network, so a clone it runs could otherwise
//! be pointed at an internal service, the cloud metadata endpoint or the node
//! itself. A remote is accepted only when it is http(s) and every address its
//! host resolves to is publicly routable. The vetted address is then pinned for
//! git (`http.curloptResolve`), so git cannot resolve the name again to an
//! internal address, and redirects and proxies are turned off, so the fetch
//! cannot be bounced to a host that was never vetted.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use thiserror::Error;
use url::{Host, Url};

/// Why a remote was refused. Messages are safe to return to the caller: they
/// never echo the URL, which may carry credentials
#[derive(Debug, Error, PartialEq, Eq)]
pub enum RemoteError {
    #[error("only http(s) remotes can be cloned")]
    Scheme,
    #[error("the remote URL is not valid")]
    Invalid,
    #[error("the remote host does not resolve")]
    Unresolvable,
    #[error("the remote host is not publicly reachable")]
    NotPublic,
}

/// A remote that passed vetting
#[derive(Debug, PartialEq, Eq)]
pub struct VettedRemote {
    /// The normalized URL to hand git (never the caller's raw string, so git
    /// and this check always agree on the host)
    pub url: String,
    /// Extra `git -c` settings that pin the vetted address and forbid
    /// redirects and proxies
    pub git_config: Vec<String>,
}

/// `git -c` settings every vetted fetch runs with: never follow a redirect (its
/// target was never vetted) and never go through a proxy (which would resolve
/// the host itself, past the pin)
pub const FETCH_HARDENING: &[&str] = &["http.followRedirects=false", "http.proxy="];

/// Host names that only ever mean something inside the cluster or the node
const INTERNAL_SUFFIXES: &[&str] = &[
    ".localhost",
    ".local",
    ".internal",
    ".svc",
    ".cluster.local",
];

/// Vet a clone remote, resolving its host. See the module docs
pub async fn vet_clone_url(raw: &str) -> Result<VettedRemote, RemoteError> {
    if raw.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(RemoteError::Invalid);
    }
    let url = Url::parse(raw).map_err(|_| RemoteError::Invalid)?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(RemoteError::Scheme);
    }
    let port = url.port_or_known_default().ok_or(RemoteError::Invalid)?;

    let (host, addrs): (String, Vec<IpAddr>) = match url.host() {
        Some(Host::Ipv4(ip)) => (ip.to_string(), vec![IpAddr::V4(ip)]),
        Some(Host::Ipv6(ip)) => (format!("[{ip}]"), vec![IpAddr::V6(ip)]),
        Some(Host::Domain(domain)) => {
            let name = domain.trim_end_matches('.').to_ascii_lowercase();
            if name == "localhost"
                || !name.contains('.')
                || INTERNAL_SUFFIXES.iter().any(|s| name.ends_with(s))
            {
                return Err(RemoteError::NotPublic);
            }
            let addrs: Vec<IpAddr> = tokio::net::lookup_host((name.as_str(), port))
                .await
                .map_err(|_| RemoteError::Unresolvable)?
                .map(|addr| addr.ip())
                .collect();
            (name, addrs)
        }
        None => return Err(RemoteError::Invalid),
    };

    let Some(first) = addrs.first() else {
        return Err(RemoteError::Unresolvable);
    };
    // Every address must be public: git or curl may try any of them
    if !addrs.iter().all(is_public_ip) {
        return Err(RemoteError::NotPublic);
    }

    let pinned = match first {
        IpAddr::V4(ip) => ip.to_string(),
        IpAddr::V6(ip) => format!("[{ip}]"),
    };
    let mut git_config = vec![format!("http.curloptResolve={host}:{port}:{pinned}")];
    git_config.extend(FETCH_HARDENING.iter().map(|s| (*s).to_string()));

    Ok(VettedRemote {
        url: url.to_string(),
        git_config,
    })
}

/// Whether an address is publicly routable.
///
/// Refuses loopback, private, link-local (including the cloud metadata
/// endpoint), shared/CGNAT, multicast, reserved, documentation and
/// benchmarking space, and any IPv6 form that embeds or tunnels to such an IPv4
/// address
pub fn is_public_ip(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_public_ipv4(*v4),
        IpAddr::V6(v6) => is_public_ipv6(*v6),
    }
}

const fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !(ip.is_unspecified()
        || ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_multicast()
        || ip.is_documentation()
        // 0.0.0.0/8 "this network"
        || a == 0
        // 100.64.0.0/10 shared address space (CGNAT, often cluster networks)
        || (a == 100 && (b & 0xc0) == 64)
        // 192.0.0.0/24 IETF protocol assignments
        || (a == 192 && b == 0 && c == 0)
        // 198.18.0.0/15 benchmarking
        || (a == 198 && (b & 0xfe) == 18)
        // 240.0.0.0/4 reserved
        || a >= 240)
}

fn is_public_ipv6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_public_ipv4(v4);
    }
    let segments = ip.segments();
    // 64:ff9b::/96 NAT64 reaches the embedded IPv4 address
    if segments[..6] == [0x64, 0xff9b, 0, 0, 0, 0] {
        let octets = ip.octets();
        return is_public_ipv4(Ipv4Addr::new(
            octets[12], octets[13], octets[14], octets[15],
        ));
    }
    // Only global unicast (2000::/3) is public; that also excludes loopback,
    // unspecified, IPv4-compatible, unique local, link-local and multicast
    if segments[0] & 0xe000 != 0x2000 {
        return false;
    }
    // Inside 2000::/3: Teredo, ORCHID, documentation and 6to4 (which tunnel to
    // or stand for addresses this check cannot see)
    !(segments[..2] == [0x2001, 0]
        || (segments[0] == 0x2001 && (segments[1] & 0xfff0) == 0x0010)
        || segments[..2] == [0x2001, 0x0db8]
        || segments[0] == 0x2002)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_publicly_routable_addresses_pass() {
        for public in ["93.184.216.34", "1.1.1.1", "2606:4700:4700::1111"] {
            assert!(is_public_ip(&public.parse().unwrap()), "{public}");
        }
        for internal in [
            "127.0.0.1",
            "10.0.0.5",
            "172.16.0.1",
            "192.168.1.1",
            "169.254.169.254",
            "100.64.0.1",
            "0.0.0.0",
            "0.1.2.3",
            "255.255.255.255",
            "224.0.0.1",
            "240.0.0.1",
            "198.18.0.1",
            "192.0.0.8",
            "192.0.2.1",
            "::",
            "::1",
            "::ffff:10.0.0.1",
            "::ffff:127.0.0.1",
            "::10.0.0.1",
            "64:ff9b::a00:1",
            "fc00::1",
            "fd12:3456::1",
            "fe80::1",
            "fec0::1",
            "ff02::1",
            "2001:db8::1",
            "2001::1",
            "2002:a00:1::1",
        ] {
            assert!(!is_public_ip(&internal.parse().unwrap()), "{internal}");
        }
        // NAT64 of a public address is public
        assert!(is_public_ip(&"64:ff9b::5db8:d822".parse().unwrap()));
    }

    #[tokio::test]
    async fn internal_remotes_are_refused() {
        for url in [
            "http://127.0.0.1/r.git",
            "http://[::1]/r.git",
            "http://169.254.169.254/latest/meta-data",
            "http://10.0.0.5:8080/r.git",
            // Decimal and hex IPv4 forms normalize to loopback before the check
            "http://2130706433/r.git",
            "http://0x7f.1/r.git",
            "http://[::ffff:10.0.0.1]/r.git",
            "http://user:pass@127.0.0.1/r.git",
            "http://localhost/r.git",
            "http://LOCALHOST./r.git",
            "http://arbor-api/r.git",
            "http://arbor-api.fractal-arbor.svc/r.git",
            "http://arbor-api.fractal-arbor.svc.cluster.local/r.git",
            "http://metadata.google.internal/r.git",
            "http://printer.local/r.git",
        ] {
            assert_eq!(
                vet_clone_url(url).await,
                Err(RemoteError::NotPublic),
                "{url}"
            );
        }
    }

    #[tokio::test]
    async fn non_http_or_malformed_remotes_are_refused() {
        for (url, err) in [
            ("file:///etc", RemoteError::Scheme),
            ("ssh://host/r.git", RemoteError::Scheme),
            ("ext::sh -c touch% /tmp/x", RemoteError::Invalid),
            ("git@host:r.git", RemoteError::Invalid),
            ("/var/lib/arbor-git/o/r.git", RemoteError::Invalid),
            ("https://host.example/r.git\nx", RemoteError::Invalid),
            ("https://", RemoteError::Invalid),
        ] {
            assert_eq!(vet_clone_url(url).await, Err(err), "{url}");
        }
    }

    #[tokio::test]
    async fn a_public_remote_is_pinned_with_redirects_and_proxies_off() {
        let vetted = vet_clone_url("https://93.184.216.34/o/r.git")
            .await
            .unwrap();
        assert_eq!(vetted.url, "https://93.184.216.34/o/r.git");
        assert_eq!(
            vetted.git_config,
            vec![
                "http.curloptResolve=93.184.216.34:443:93.184.216.34".to_string(),
                "http.followRedirects=false".to_string(),
                "http.proxy=".to_string(),
            ]
        );

        let v6 = vet_clone_url("http://[2606:4700:4700::1111]:8080/r.git")
            .await
            .unwrap();
        assert_eq!(
            v6.git_config[0],
            "http.curloptResolve=[2606:4700:4700::1111]:8080:[2606:4700:4700::1111]"
        );
    }
}
