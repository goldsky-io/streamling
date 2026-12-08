//! Refuses HTTP destinations that are, or resolve to, private or internal
//! addresses, for clients that send to user-supplied URLs (webhook sinks, HTTP
//! handler transforms, and plugin UDFs).
//!
//! Hostnames are vetted by a DNS resolver installed on the client, so the
//! addresses that are checked are the same ones that get dialed (no window for
//! DNS rebinding). The connector skips the resolver for IP-literal hosts, so
//! those are vetted directly: on the configured URL up front and on every
//! redirect target.

use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::redirect::{Attempt, Policy};
use reqwest::{ClientBuilder, Url};
use std::error::Error;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use streamling_config::ExternalHttpHandlerConfig;

/// Same limit as reqwest's default redirect policy.
const MAX_REDIRECTS: usize = 10;

/// Destination vetting for an HTTP client, with exact host names exempt from it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct EgressGuard {
    allowed_hosts: Vec<String>,
}

impl EgressGuard {
    /// Guard exempting `allowed_hosts` (exact match, case-insensitive, trailing
    /// dot ignored).
    pub fn new<I, S>(allowed_hosts: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        Self {
            allowed_hosts: allowed_hosts
                .into_iter()
                .map(|host| normalize_host(host.as_ref()))
                .collect(),
        }
    }

    /// The guard configured for external HTTP handlers, if enabled.
    pub fn from_config(config: &ExternalHttpHandlerConfig) -> Option<Self> {
        config
            .block_private_destinations
            .then(|| Self::new(&config.allowed_private_hosts))
    }

    fn is_allowed(&self, host: &str) -> bool {
        let host = normalize_host(host);
        self.allowed_hosts.contains(&host)
    }

    /// Refuses `url` if its host is a private or internal IP literal.
    /// Hostnames are left to the resolver installed by [`Self::install`];
    /// unparseable URLs are left to the client, which never dials them.
    pub fn check_url(&self, url: &str) -> Result<(), PrivateDestinationError> {
        match Url::parse(url) {
            Ok(url) => self.check_parsed_url(&url),
            Err(_) => Ok(()),
        }
    }

    fn check_parsed_url(&self, url: &Url) -> Result<(), PrivateDestinationError> {
        let Some(host) = url.host_str() else {
            return Ok(());
        };
        let Ok(ip) = host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<IpAddr>()
        else {
            return Ok(());
        };
        if is_private_destination(ip) && !self.is_allowed(host) {
            return Err(PrivateDestinationError::new(host));
        }
        Ok(())
    }

    /// Installs the vetting resolver and redirect policy on `builder`, and
    /// disables proxies, which would otherwise resolve the destination instead.
    ///
    /// The connector skips the resolver for IP-literal hosts, so this alone
    /// does not refuse a private IP literal in the URL a request starts from:
    /// call [`Self::check_url`] on every initial URL as well. Redirect targets
    /// are covered by the installed policy.
    ///
    /// ```no_run
    /// # async fn send(url: &str) -> Result<(), Box<dyn std::error::Error>> {
    /// use streamling_plugin::egress_guard::{EgressGuard, find_refusal};
    ///
    /// let guard = EgressGuard::new(Vec::<String>::new());
    /// let client = guard.install(reqwest::Client::builder()).build()?;
    ///
    /// guard.check_url(url)?;
    /// if let Err(err) = client.get(url).send().await {
    ///     if let Some(refusal) = find_refusal(&err) {
    ///         return Err(refusal.clone().into());
    ///     }
    ///     return Err(err.into());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn install(&self, builder: ClientBuilder) -> ClientBuilder {
        let guard = Arc::new(self.clone());
        let redirect_guard = Arc::clone(&guard);
        builder
            .dns_resolver(Arc::new(GuardedResolver { guard }))
            .redirect(Policy::custom(move |attempt: Attempt| {
                // `previous` includes the original URL, as in reqwest's limit.
                if attempt.previous().len() > MAX_REDIRECTS {
                    return attempt.error("too many redirects");
                }
                match redirect_guard.check_parsed_url(attempt.url()) {
                    Ok(()) => attempt.follow(),
                    Err(refusal) => attempt.error(refusal),
                }
            }))
            .no_proxy()
    }
}

/// A destination refused by an [`EgressGuard`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrivateDestinationError {
    host: String,
}

impl PrivateDestinationError {
    fn new(host: &str) -> Self {
        Self {
            host: host.to_string(),
        }
    }
}

impl fmt::Display for PrivateDestinationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "refusing to send to {}: resolves to a private or internal address",
            self.host
        )
    }
}

impl Error for PrivateDestinationError {}

/// Finds an [`EgressGuard`] refusal in `err`'s source chain.
pub fn find_refusal<'a>(err: &'a (dyn Error + 'static)) -> Option<&'a PrivateDestinationError> {
    let mut current = Some(err);
    while let Some(err) = current {
        if let Some(refusal) = err.downcast_ref::<PrivateDestinationError>() {
            return Some(refusal);
        }
        current = err.source();
    }
    None
}

struct GuardedResolver {
    guard: Arc<EgressGuard>,
}

impl Resolve for GuardedResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let guard = Arc::clone(&self.guard);
        Box::pin(async move {
            let host = name.as_str();
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, 0)).await?.collect();
            // Fail closed: one private answer refuses the whole name.
            if !guard.is_allowed(host) && addrs.iter().any(|addr| is_private_destination(addr.ip()))
            {
                return Err(PrivateDestinationError::new(host).into());
            }
            Ok(Box::new(addrs.into_iter()) as Addrs)
        })
    }
}

fn normalize_host(host: &str) -> String {
    host.trim_start_matches('[')
        .trim_end_matches(']')
        .trim_end_matches('.')
        .to_ascii_lowercase()
}

/// Whether `ip` is a loopback, private, link-local, shared, reserved,
/// multicast, or otherwise non-public address.
pub fn is_private_destination(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => is_private_v4(ip),
        IpAddr::V6(ip) => is_private_v6(ip),
    }
}

fn is_private_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    a == 0 // 0.0.0.0/8
        || a == 10 // 10.0.0.0/8
        || (a == 100 && (64..=127).contains(&b)) // 100.64.0.0/10
        || a == 127 // 127.0.0.0/8
        || (a == 169 && b == 254) // 169.254.0.0/16
        || (a == 172 && (16..=31).contains(&b)) // 172.16.0.0/12
        || (a == 192 && b == 0 && c == 0) // 192.0.0.0/24
        || (a == 192 && b == 168) // 192.168.0.0/16
        || (a == 198 && (b == 18 || b == 19)) // 198.18.0.0/15
        || a >= 224 // 224.0.0.0/4 multicast, 240.0.0.0/4 reserved, broadcast
}

fn is_private_v6(ip: Ipv6Addr) -> bool {
    if ip.is_unspecified() || ip.is_loopback() {
        return true;
    }
    // IPv4-mapped (::ffff:a.b.c.d) and IPv4-compatible (::a.b.c.d).
    if let Some(v4) = ip.to_ipv4() {
        return is_private_v4(v4);
    }
    let segments = ip.segments();
    // 64:ff9b::/96 NAT64 reaches the embedded IPv4 address.
    if segments[..6] == [0x64, 0xff9b, 0, 0, 0, 0] {
        let [_, _, _, _, _, _, hi, lo] = segments;
        return is_private_v4(Ipv4Addr::from((u32::from(hi) << 16) | u32::from(lo)));
    }
    (segments[0] & 0xfe00) == 0xfc00 // fc00::/7 unique local
        || (segments[0] & 0xffc0) == 0xfe80 // fe80::/10 link-local
        || (segments[0] & 0xff00) == 0xff00 // ff00::/8 multicast
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_private_and_public_addresses() {
        let cases = [
            ("0.0.0.0", true),
            ("0.255.255.255", true),
            ("10.0.0.1", true),
            ("100.63.255.255", false),
            ("100.64.0.0", true),
            ("100.127.255.255", true),
            ("100.128.0.0", false),
            ("127.0.0.1", true),
            ("169.254.169.254", true),
            ("172.15.255.255", false),
            ("172.16.0.0", true),
            ("172.31.255.255", true),
            ("172.32.0.0", false),
            ("192.0.0.1", true),
            ("192.0.1.1", false),
            ("192.168.1.1", true),
            ("198.17.255.255", false),
            ("198.18.0.0", true),
            ("198.19.255.255", true),
            ("198.20.0.0", false),
            ("224.0.0.1", true),
            ("240.0.0.1", true),
            ("255.255.255.255", true),
            ("8.8.8.8", false),
            ("1.1.1.1", false),
            ("::", true),
            ("::1", true),
            ("fc00::1", true),
            ("fd12:3456::1", true),
            ("fe80::1", true),
            ("febf::1", true),
            ("ff02::1", true),
            ("::ffff:10.0.0.1", true),
            ("::ffff:127.0.0.1", true),
            ("::ffff:8.8.8.8", false),
            ("::10.0.0.1", true),
            ("64:ff9b::a00:1", true),
            ("64:ff9b::808:808", false),
            ("2606:4700::1", false),
            ("2001:4860:4860::8888", false),
        ];
        for (ip, expected) in cases {
            let parsed: IpAddr = ip.parse().unwrap();
            assert_eq!(is_private_destination(parsed), expected, "{ip}");
        }
    }

    #[test]
    fn check_url_refuses_private_ip_literals() {
        let guard = EgressGuard::new(Vec::<String>::new());
        for url in [
            "http://10.100.0.1/",
            "http://127.0.0.1:8080/hook",
            "https://[::1]/",
            "http://[::ffff:169.254.169.254]/",
            // Non-canonical IPv4 forms are normalized by the URL parser.
            "http://2130706433/",
            "http://0x7f.1/",
        ] {
            let err = guard.check_url(url).expect_err(url);
            assert!(
                err.to_string().contains("private or internal"),
                "{url}: {err}"
            );
        }
    }

    #[test]
    fn check_url_leaves_hostnames_and_public_ips_to_the_resolver() {
        let guard = EgressGuard::new(Vec::<String>::new());
        for url in [
            "http://8.8.8.8/",
            "https://[2606:4700::1]/",
            "http://localhost/",
            "https://example.com/hook",
            "not a url",
        ] {
            assert!(guard.check_url(url).is_ok(), "{url}");
        }
    }

    #[test]
    fn allowlist_is_exact_case_insensitive_and_ignores_trailing_dot() {
        let guard = EgressGuard::new(["Internal.Example.", "10.0.0.5", "::1"]);
        assert!(guard.is_allowed("internal.example"));
        assert!(guard.is_allowed("INTERNAL.EXAMPLE."));
        assert!(!guard.is_allowed("sub.internal.example"));
        assert!(!guard.is_allowed("internal.example.com"));
        assert!(guard.check_url("http://10.0.0.5/").is_ok());
        assert!(guard.check_url("http://[::1]:8080/").is_ok());
        assert!(guard.check_url("http://10.0.0.6/").is_err());
    }

    #[test]
    fn from_config_is_disabled_by_default() {
        let mut config = ExternalHttpHandlerConfig {
            trigger_max_count: 1,
            operator_timeout_sec: 1,
            buffer_size: 1,
            block_private_destinations: false,
            allowed_private_hosts: vec!["a.example".to_string()],
        };
        assert_eq!(EgressGuard::from_config(&config), None);
        config.block_private_destinations = true;
        assert_eq!(
            EgressGuard::from_config(&config),
            Some(EgressGuard::new(["a.example"]))
        );
    }

    #[tokio::test]
    async fn resolver_refuses_names_with_private_answers() {
        let resolver = GuardedResolver {
            guard: Arc::new(EgressGuard::new(Vec::<String>::new())),
        };
        let err = match resolver.resolve("localhost".parse().unwrap()).await {
            Ok(_) => panic!("localhost must be refused"),
            Err(err) => err,
        };
        assert_eq!(
            find_refusal(err.as_ref()),
            Some(&PrivateDestinationError::new("localhost"))
        );

        let resolver = GuardedResolver {
            guard: Arc::new(EgressGuard::new(["LOCALHOST"])),
        };
        let addrs: Vec<SocketAddr> = resolver
            .resolve("localhost".parse().unwrap())
            .await
            .expect("allowlisted host must resolve")
            .collect();
        assert!(!addrs.is_empty());
    }
}
