//! SSRF guard for the outbound fetches the proxy and `sync` make against
//! upstream-supplied URLs.
//!
//! The trust boundary: the operator-configured upstream host
//! (`--proxy-upstream` / sync `--src-base`) is trusted and may legitimately be a
//! private/internal address. Everything derived from *listing content* — a
//! file's `url`, its `.metadata` companion, the `provenance` URL, and any
//! redirect `Location` — is attacker-influenceable and must resolve to a public
//! address unless the operator explicitly allow-lists it.
//!
//! Two layers close the gap, because neither alone is sufficient:
//!   * A [`SsrfGuardResolver`] wired into the reqwest client filters DNS results,
//!     so a *hostname* target can never connect to a forbidden address (and a
//!     DNS-rebind across redirect hops is caught at each connect).
//!   * A pre-flight [`Guard::check_target`] validates *IP-literal* hosts before
//!     the request is issued. hyper-util skips DNS resolution for literal hosts,
//!     so the resolver never sees `http://169.254.169.254/…`; the pre-flight is
//!     the only thing that catches it. It also re-validates every redirect
//!     `Location` in the manual redirect loop below.
//!
//! ## Under a forward proxy
//!
//! `sync` and the proxy honor the standard `HTTPS_PROXY`/`HTTP_PROXY`/`ALL_PROXY`/
//! `NO_PROXY` env vars (corporate egress), and the advisory feed always has.
//! Enabling a proxy is an explicit operator act, and it shifts *where* one of the
//! two layers enforces:
//!
//!   * The [`SsrfGuardResolver`] resolves the **proxy** host, not the target — an
//!     `https` target goes to the proxy via `CONNECT` and the proxy resolves the
//!     name. So for a *name* target the resolver is bypassed: **name-based SSRF
//!     enforcement moves to the proxy's own egress ACL**, which is the deliberate
//!     egress control point once a proxy is in the path. The proxy's own name
//!     is exempt from the address filter: a corporate proxy usually lives on a
//!     private range, and the operator named it.
//!   * The pre-flight [`Guard::check_target`] is **unaffected** — it runs on the
//!     original URL and every redirect `Location` regardless of proxying. So an
//!     **IP-literal internal target stays blocked on every hop**, including the
//!     NAT64 well-known-prefix forms folded to their embedded IPv4 in
//!     [`is_forbidden_ip`] (e.g. `[64:ff9b::169.254.169.254]`) and IMDS reached by
//!     listing a literal address. The literal pre-flight is the backstop the proxy
//!     cannot weaken.

use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context as _, Result};
use ipnet::IpNet;
use reqwest::{Client, Response, Url};
use url::Host;

/// A deterministic guard refusal: the target is forbidden and no retry will ever
/// change that. Typed (not a bare `anyhow!`) so the download retry loops can
/// downcast and fail fast instead of burning the 2s+4s backoff on a dead target.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct Blocked(String);

/// Private, loopback, link-local, or otherwise non-routable — never a valid
/// target for an upstream fetch derived from listing content.
pub(crate) fn is_forbidden_ip(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_private()
                || v4.is_loopback()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || v4.is_multicast()
                || v4.octets()[0] == 0
                // Reserved for future use (Class E, 240.0.0.0/4) — never a real host.
                || v4.octets()[0] >= 240
                // Carrier-grade NAT (100.64.0.0/10).
                || (v4.octets()[0] == 100 && (v4.octets()[1] & 0xc0) == 64)
        }
        IpAddr::V6(v6) => {
            // Fold any embedded IPv4 back to v4 and re-run the v4 rules: both the
            // `::ffff:a.b.c.d` mapped form and the deprecated `::a.b.c.d`
            // compatible form are reachable on a dual-stack host, so
            // `::169.254.169.254` must be judged as its v4. `to_ipv4()` covers
            // both (it also folds `::1`/`::`, already forbidden as v4).
            if let Some(v4) = v6.to_ipv4() {
                return is_forbidden_ip(&IpAddr::V4(v4));
            }
            // NAT64 well-known prefix (64:ff9b::/96, RFC 6052): a NAT64 gateway
            // translates these straight to the embedded IPv4 — including a
            // private one — so judge them as that v4. Increasingly reachable on
            // IPv6-only cloud subnets running DNS64/NAT64. `to_ipv4()` misses it
            // (the prefix is neither all-zero nor `::ffff`), so decode explicitly.
            if let Some(v4) = nat64_embedded_v4(v6) {
                return is_forbidden_ip(&IpAddr::V4(v4));
            }
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                // Unique-local fc00::/7.
                || (v6.segments()[0] & 0xfe00) == 0xfc00
                // Link-local fe80::/10.
                || (v6.segments()[0] & 0xffc0) == 0xfe80
            // 6to4 (2002::/16) and Teredo (2001::/32) also embed IPv4, but route
            // via a relay rather than straight to the embedded address, so a
            // private embed isn't reachable through them; accepted as low-risk.
            // (NAT64, which does translate directly, is decoded above.)
        }
    }
}

/// The IPv4 address embedded in a NAT64 well-known-prefix address
/// (`64:ff9b::/96`, RFC 6052), or `None` when `v6` is not in that prefix. The low
/// 32 bits are a real IPv4 target a NAT64 gateway forwards to, so
/// `64:ff9b::10.0.0.1` must be judged as `10.0.0.1`, not waved through as a
/// public-looking v6 literal.
fn nat64_embedded_v4(v6: &Ipv6Addr) -> Option<Ipv4Addr> {
    let s = v6.segments();
    // Prefix is 64:ff9b: in the first two segments and zeroes through bit 96.
    if s[0] == 0x0064 && s[1] == 0xff9b && (s[2] | s[3] | s[4] | s[5]) == 0 {
        Some(Ipv4Addr::new(
            (s[6] >> 8) as u8,
            (s[6] & 0xff) as u8,
            (s[7] >> 8) as u8,
            (s[7] & 0xff) as u8,
        ))
    } else {
        None
    }
}

/// The allow-list an outbound fetch is validated against. Shared (via `Arc`) by
/// the [`SsrfGuardResolver`] on the client and the pre-flight [`Guard::check_target`],
/// so the name path and the literal path enforce identical rules.
#[derive(Debug, Default)]
pub(crate) struct Guard {
    /// The operator-configured upstream host, exempt by name — an internal or
    /// self-hosted mirror on a private range must still work.
    upstream_host: Option<String>,
    /// Additional operator-allow-listed hosts (exact host-string match), for a
    /// fully-internal deployment whose files live on a different private host.
    allow_hosts: HashSet<String>,
    /// Operator-allow-listed CIDRs: a target IP inside one is permitted even if
    /// it is otherwise forbidden.
    allow_cidrs: Vec<IpNet>,
    /// The forward-proxy hosts named in the proxy env vars. A corporate proxy
    /// usually resolves to a private address; the operator named it, so its
    /// *name* resolves unfiltered. Exempt at DNS only, never in
    /// [`Guard::check_target`]: targets are judged as before.
    proxy_hosts: HashSet<String>,
}

impl Guard {
    /// Build a guard from the upstream URL (its host becomes exempt) plus the
    /// operator's allow-host / allow-cidr opt-ins. Both allow-lists default
    /// empty (fail-closed); an unparseable CIDR is a hard configuration error.
    pub(crate) fn new(
        upstream: &str,
        allow_hosts: &[String],
        allow_cidrs: &[String],
    ) -> Result<Self> {
        let upstream_host = Url::parse(upstream)
            .ok()
            .and_then(|u| u.host_str().map(str::to_string));
        let allow_cidrs = allow_cidrs
            .iter()
            .map(|raw| {
                raw.parse::<IpNet>()
                    .with_context(|| format!("--proxy-allow-cidr '{raw}' is not a valid CIDR"))
            })
            .collect::<Result<Vec<_>>>()?;
        let proxy_env = ["HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY"]
            .iter()
            .flat_map(|k| [std::env::var(k), std::env::var(k.to_lowercase())])
            .filter_map(Result::ok);
        Ok(Self {
            upstream_host,
            allow_hosts: allow_hosts.iter().map(|h| h.to_ascii_lowercase()).collect(),
            allow_cidrs,
            proxy_hosts: proxy_env.filter_map(|v| proxy_host(&v)).collect(),
        })
    }

    /// Is this host exempt by name (the upstream, or an operator allow-host)?
    fn host_exempt(&self, host: &str) -> bool {
        self.upstream_host.as_deref() == Some(host) || self.allow_hosts.contains(host)
    }

    /// Is this resolved address permitted — routable, or inside an allow-cidr?
    fn ip_allowed(&self, ip: &IpAddr) -> bool {
        !is_forbidden_ip(ip) || self.allow_cidrs.iter().any(|net| net.contains(ip))
    }

    /// Pre-flight check before issuing a request (or following a redirect) to
    /// `url`. IP-literal hosts are validated here — the reqwest resolver never
    /// sees them. Name hosts pass through untouched: they are validated at
    /// connect time by [`SsrfGuardResolver`], which also closes DNS-rebind.
    pub(crate) fn check_target(&self, url: &Url) -> Result<()> {
        // Only http/https can reach an internal service through reqwest; reject
        // every other scheme up front rather than lean on the client refusing to
        // speak it. Runs on every hop, so a redirect to `file://`/`gopher://` —
        // which carries no host the address rules could catch — is refused here.
        if !matches!(url.scheme(), "http" | "https") {
            return Err(Blocked(format!(
                "refusing to fetch '{url}': only http/https targets are allowed"
            ))
            .into());
        }
        let Some(host) = url.host() else {
            return Err(Blocked(format!("refusing to fetch '{url}': URL has no host")).into());
        };
        let ip = match host {
            // A registrable name; the DNS resolver enforces the address rules
            // (and DNS-rebind) at connect time, so the pre-flight passes it. The
            // upstream host is re-exempted here on every redirect hop, which
            // trusts operator-controlled upstream DNS — accepted in the trust
            // model (the upstream is operator-configured, hence trusted).
            Host::Domain(_) => return Ok(()),
            // An IP literal (the URL parser already folded decimal/octal/hex
            // IPv4 forms into this). Never the exempt upstream *name*, but may be
            // allow-listed by host string or fall inside an allow-cidr.
            Host::Ipv4(v4) => IpAddr::V4(v4),
            Host::Ipv6(v6) => IpAddr::V6(v6),
        };
        // An exempt IPv6 literal may be written bracketed (`[::1]`) or bare
        // depending on where it came from; accept either against the allow-list.
        let exempt = self.host_exempt(&ip.to_string()) || self.host_exempt(&format!("[{ip}]"));
        if exempt || self.ip_allowed(&ip) {
            return Ok(());
        }
        Err(Blocked(format!(
            "refusing to fetch '{url}': {ip} is a private/loopback/link-local address"
        ))
        .into())
    }
}

/// The host of a proxy env value, which may omit the scheme (`proxy:3128`), as
/// reqwest accepts it.
fn proxy_host(raw: &str) -> Option<String> {
    let raw = raw.trim();
    let url = Url::parse(raw)
        .ok()
        .filter(Url::has_host)
        .or_else(|| Url::parse(&format!("http://{raw}")).ok())?;
    url.host_str().map(str::to_ascii_lowercase)
}

/// DNS resolver that refuses to hand back a forbidden address for a non-exempt
/// host. Filtering at resolve time (rather than validating a name up front)
/// closes the DNS-rebind gap: reqwest connects to exactly the addresses returned
/// here, on the initial request and on every redirect hop.
pub(crate) struct SsrfGuardResolver {
    guard: Arc<Guard>,
}

impl SsrfGuardResolver {
    pub(crate) fn new(guard: Arc<Guard>) -> Self {
        Self { guard }
    }
}

impl reqwest::dns::Resolve for SsrfGuardResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let guard = self.guard.clone();
        let host = name.as_str().to_string();
        Box::pin(async move {
            let exempt =
                guard.host_exempt(&host) || guard.proxy_hosts.contains(&host.to_ascii_lowercase());
            let addrs = tokio::net::lookup_host((host.as_str(), 0)).await?;
            let filtered: Vec<std::net::SocketAddr> = addrs
                .filter(|addr| exempt || guard.ip_allowed(&addr.ip()))
                .collect();
            if filtered.is_empty() {
                return Err(format!(
                    "refusing to connect to '{host}': resolves only to private/loopback addresses"
                )
                .into());
            }
            Ok(Box::new(filtered.into_iter())
                as Box<dyn Iterator<Item = std::net::SocketAddr> + Send>)
        })
    }
}

/// Redirect cap for the manual loop. Matches reqwest's own default of 10 — deep
/// enough for legitimate CDN chains, shallow enough to bound a redirect bomb.
const MAX_REDIRECTS: u32 = 10;

/// GET `url`, following up to [`MAX_REDIRECTS`] redirects, validating the host of
/// every hop (initial request and each `Location`) against `guard`. The client
/// this is called on MUST be built with [`SsrfGuardResolver`] and
/// `redirect(Policy::none())` — this function owns redirect-following so it can
/// re-validate each target; auto-follow would let a hop reach a forbidden
/// literal the resolver never sees.
///
/// `budget` is a TOTAL, not a per-hop allowance: each hop gets what is left of
/// it, and the last hop's remainder is also what reqwest allows for reading the
/// response body. A per-hop timeout would multiply by [`MAX_REDIRECTS`] + 1, so
/// an artifact fetch's size-derived deadline would bound a hop instead of the
/// download — eleven times the intended ceiling on a redirect-happy CDN.
pub(crate) async fn guarded_get(
    client: &Client,
    guard: &Guard,
    url: Url,
    budget: Option<Duration>,
) -> Result<Response> {
    guarded_get_with(client, guard, url, budget, |req, _hop| req).await
}

/// Like [`guarded_get`], but the caller decorates each per-hop request builder —
/// e.g. to attach a conditional `If-None-Match`, or basic-auth scoped to one
/// host. The decorator is handed the hop's URL alongside the builder and runs on
/// every hop, so it can key on where the request is actually going: a credential
/// attached only when the hop host matches the source never leaks onto an
/// off-host redirect (a CDN, an attacker `Location`). The header/decoration
/// survives redirects, and the SSRF re-validation is identical.
pub(crate) async fn guarded_get_with<F>(
    client: &Client,
    guard: &Guard,
    url: Url,
    budget: Option<Duration>,
    decorate: F,
) -> Result<Response>
where
    F: Fn(reqwest::RequestBuilder, &Url) -> reqwest::RequestBuilder,
{
    let deadline = budget.map(|b| std::time::Instant::now() + b);
    let mut current = url;
    for _ in 0..=MAX_REDIRECTS {
        // Re-validate every hop, including the upstream-host re-exemption (see
        // check_target): a redirect Location is as untrusted as the listing URL.
        guard.check_target(&current)?;
        let mut req = decorate(client.get(current.clone()), &current);
        if let Some(deadline) = deadline {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() {
                bail!("timed out following redirects fetching '{current}'");
            }
            req = req.timeout(left);
        }
        let resp = req.send().await?;
        let status = resp.status();
        // Follow only true redirect statuses; 304 Not Modified belongs to
        // conditional callers (`If-None-Match`) and must never be followed.
        let is_redirect = matches!(
            status,
            reqwest::StatusCode::MOVED_PERMANENTLY
                | reqwest::StatusCode::FOUND
                | reqwest::StatusCode::SEE_OTHER
                | reqwest::StatusCode::TEMPORARY_REDIRECT
                | reqwest::StatusCode::PERMANENT_REDIRECT
        );
        if !is_redirect {
            return Ok(resp);
        }
        let Some(location) = resp.headers().get(reqwest::header::LOCATION) else {
            bail!("upstream returned {status} redirect without a Location header fetching '{current}'");
        };
        let location = location
            .to_str()
            .map_err(|_| anyhow!("redirect Location is not valid text fetching '{current}'"))?;
        current = current
            .join(location)
            .with_context(|| format!("resolving redirect Location '{location}'"))?;
    }
    // A redirect chain this deep is a misbehaving/hostile upstream, not a blip:
    // deterministic, so mark it non-retryable.
    Err(Blocked(format!(
        "too many redirects (> {MAX_REDIRECTS}) fetching upstream URL"
    ))
    .into())
}

/// Reject 4xx/5xx *and* unexpected non-2xx statuses (such as 300/304 on a
/// non-conditional fetch), since `reqwest::Response::error_for_status()` lets
/// 3xx responses pass through as `Ok`.
pub(crate) fn require_success(resp: reqwest::Response) -> Result<reqwest::Response> {
    let resp = resp.error_for_status()?;
    if !resp.status().is_success() {
        bail!(
            "unexpected HTTP status {} fetching '{}'",
            resp.status(),
            resp.url()
        );
    }
    Ok(resp)
}

/// Read a response body into memory under `cap` bytes, so a hostile or
/// misconfigured upstream can't OOM the process (a timeout bounds time, not
/// size). A declared length over the cap is refused before a byte moves;
/// an undeclared or lying one is caught as it streams. `what` names the body in
/// errors.
pub(crate) async fn read_capped(resp: reqwest::Response, cap: u64, what: &str) -> Result<Vec<u8>> {
    use futures::StreamExt;
    let declared = resp.content_length();
    if declared.is_some_and(|len| len > cap) {
        bail!("{what} exceeds {cap} bytes (Content-Length)");
    }
    // Sized up front when the length is known: growing by doubling to a ~35 MB
    // feed allocated ~2x that, which the allocator then kept.
    let mut bytes = Vec::with_capacity(declared.unwrap_or(0) as usize);
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.with_context(|| format!("reading {what}"))?;
        if bytes.len() as u64 + chunk.len() as u64 > cap {
            bail!("{what} exceeds {cap} bytes");
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_forbidden_ip_blocks_private_and_allows_public() {
        for ip in [
            IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
            IpAddr::V4(Ipv4Addr::new(169, 254, 169, 254)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5)),
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1)),
            IpAddr::V4(Ipv4Addr::new(172, 16, 0, 1)),
            IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            IpAddr::V4(Ipv4Addr::new(100, 64, 0, 1)),
            // Multicast and Class-E (reserved) v4 are never real hosts.
            IpAddr::V4(Ipv4Addr::new(224, 0, 0, 1)),
            IpAddr::V4(Ipv4Addr::new(240, 0, 0, 1)),
            IpAddr::V6(Ipv6Addr::LOCALHOST),
            IpAddr::V6(Ipv6Addr::new(0xfc00, 0, 0, 0, 0, 0, 0, 1)),
            IpAddr::V6(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1)),
            // IPv4-mapped IPv6 form of the metadata endpoint.
            "::ffff:169.254.169.254".parse().unwrap(),
            // IPv4-compatible (deprecated) IPv6 form — reachable on dual-stack.
            "::169.254.169.254".parse().unwrap(),
            "::127.0.0.1".parse().unwrap(),
            // NAT64 well-known prefix embedding the metadata endpoint and a
            // private v4 — a NAT64 gateway would forward straight to them.
            "64:ff9b::169.254.169.254".parse().unwrap(),
            "64:ff9b::10.0.0.1".parse().unwrap(),
        ] {
            assert!(is_forbidden_ip(&ip), "{ip} should be blocked");
        }
        for ip in [
            IpAddr::V4(Ipv4Addr::new(151, 101, 0, 223)), // files.pythonhosted.org
            IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8)),
            IpAddr::V6(Ipv6Addr::new(0x2606, 0x4700, 0, 0, 0, 0, 0, 1)),
            // NAT64 embedding a *public* v4 stays allowed — we fold to the embed,
            // not blanket-block the prefix.
            "64:ff9b::8.8.8.8".parse().unwrap(),
        ] {
            assert!(!is_forbidden_ip(&ip), "{ip} should be allowed");
        }
    }

    fn url(s: &str) -> Url {
        Url::parse(s).unwrap()
    }

    #[test]
    fn check_target_refuses_forbidden_ip_literals() {
        let guard = Guard::new("https://pypi.org", &[], &[]).unwrap();
        for target in [
            "http://127.0.0.1/x",
            "http://169.254.169.254/latest/meta-data/",
            "http://10.0.0.1/x",
            "http://[::1]/x",
            "http://[::ffff:169.254.169.254]/x",
            // IPv4-compatible IPv6 form of a loopback — must fold to v4.
            "http://[::127.0.0.1]/x",
            // NAT64 well-known prefix embedding a private v4 — must fold to v4.
            "http://[64:ff9b::10.0.0.1]/x",
            // Decimal-encoded 127.0.0.1 — the URL parser folds it to a literal.
            "http://2130706433/x",
        ] {
            let err = guard
                .check_target(&url(target))
                .expect_err(&format!("{target} must be refused"));
            assert!(err.to_string().contains("refusing to fetch"));
            // Deterministic refusals are typed so the retry loops fail fast.
            assert!(
                err.downcast_ref::<Blocked>().is_some(),
                "{target} refusal must be a Blocked error"
            );
        }
    }

    #[test]
    fn check_target_allows_public_and_names() {
        let guard = Guard::new("https://pypi.org", &[], &[]).unwrap();
        // Public literal.
        guard.check_target(&url("http://8.8.8.8/x")).unwrap();
        // A name is deferred to the resolver, so the pre-flight passes it —
        // even a name that will resolve privately (rebind is caught at connect).
        guard
            .check_target(&url("http://internal.example/x"))
            .unwrap();
        guard
            .check_target(&url("https://files.pythonhosted.org/p/x.whl"))
            .unwrap();
    }

    #[test]
    fn check_target_refuses_non_http_schemes() {
        let guard = Guard::new("https://pypi.org", &[], &[]).unwrap();
        for target in [
            "file:///etc/passwd",
            "gopher://8.8.8.8/x",
            "ftp://8.8.8.8/x",
        ] {
            let err = guard
                .check_target(&url(target))
                .expect_err(&format!("{target} must be refused"));
            assert!(err.to_string().contains("http/https"));
            assert!(
                err.downcast_ref::<Blocked>().is_some(),
                "{target} refusal must be a Blocked error"
            );
        }
    }

    #[test]
    fn check_target_exempts_upstream_host() {
        // A private upstream host (self-hosted mirror) is exempt by name.
        let guard = Guard::new("http://mirror.internal", &[], &[]).unwrap();
        guard
            .check_target(&url("http://mirror.internal/simple/x/"))
            .unwrap();
        // A literal upstream is exempt by its host string too.
        let guard = Guard::new("http://10.1.2.3:8080", &[], &[]).unwrap();
        guard.check_target(&url("http://10.1.2.3:8080/x")).unwrap();
        // An IPv6-literal upstream is exempt despite bracket-form differences
        // between the URL host string and the bare address.
        let guard = Guard::new("http://[::1]:8080", &[], &[]).unwrap();
        guard.check_target(&url("http://[::1]:8080/x")).unwrap();
    }

    #[test]
    fn check_target_honors_allow_host_and_cidr() {
        let guard = Guard::new(
            "https://pypi.org",
            &["files.internal".to_string()],
            &["10.42.0.0/16".to_string()],
        )
        .unwrap();
        // Allow-listed private host by name.
        guard.check_target(&url("http://files.internal/x")).unwrap();
        // Allow-listed private literal inside the CIDR.
        guard.check_target(&url("http://10.42.7.7/x")).unwrap();
        // A private literal outside the CIDR is still refused.
        guard
            .check_target(&url("http://10.43.0.1/x"))
            .expect_err("outside the allow-cidr must be refused");
    }

    #[test]
    fn bad_cidr_is_a_hard_error() {
        let err = Guard::new("https://pypi.org", &[], &["not-a-cidr".to_string()]).unwrap_err();
        assert!(err.to_string().contains("valid CIDR"));
    }

    #[test]
    fn proxy_host_reads_env_values_with_or_without_a_scheme() {
        for (raw, host) in [
            (
                "http://corp-proxy.internal:3128",
                Some("corp-proxy.internal"),
            ),
            ("corp-proxy.internal:3128", Some("corp-proxy.internal")),
            ("http://user:pw@10.0.0.5:8080/", Some("10.0.0.5")),
            (" socks5h://Proxy.Example ", Some("proxy.example")),
            ("", None),
        ] {
            assert_eq!(proxy_host(raw).as_deref(), host, "{raw:?}");
        }
    }
}
