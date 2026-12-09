//! DNS server for the overlay: answers `minga.local` service-discovery
//! queries from a [`Records`] source and proxies everything else upstream.
//!
//! Each overlay network's bridge gateway IP runs a `DnsServer` on UDP/TCP
//! port 53. Containers point their resolver at the gateway IP (Docker
//! embedded-DNS style). Queries for names under `minga.local` are answered
//! from the local store; all other queries are proxied to the host's
//! upstream resolver (read from `/etc/resolv.conf` by the caller).
//!
//! Semantics mirror Docker's embedded DNS:
//! - `minga.local` names **never** get NXDOMAIN — unknown names return
//!   NOERROR with an empty answer section, so containers don't fall through
//!   to retrying search domains.
//! - Non-A queries for `minga.local` names return NOERROR empty.
//! - Everything else is proxied verbatim (raw datagram) to the upstream
//!   resolver over UDP, preserving the query ID.
//! - With no upstream configured, non-overlay queries get REFUSED.
//! - Queries from a source in [`LocalOnlySources`] (a task under a required
//!   egress policy) are answered the same way for local names, but a
//!   non-local name gets REFUSED and reaches no upstream: recursion would be
//!   a channel around the egress proxy, which resolves names on the host.
//!
//! The wire format (header, question, A records) is hand-rolled; no DNS
//! crates are used.

use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::dns::{is_minga_name, LocalOnlySources, Records};

/// TTL (seconds) for synthesized A records.
const ANSWER_TTL_SECS: u32 = 60;

const QTYPE_A: u16 = 1;
const QCLASS_IN: u16 = 1;
const RCODE_NOERROR: u16 = 0;
const RCODE_REFUSED: u16 = 5;

/// How long to wait for an upstream resolver before giving up.
const UPSTREAM_TIMEOUT: Duration = Duration::from_secs(3);

/// Receive buffer size; covers EDNS-sized datagrams.
const MAX_DATAGRAM: usize = 4096;

/// An idle TCP connection is dropped after this long without completing its
/// length-prefixed query or response (mirrors the bounded-listener timeouts
/// in `minga-telemetry::serve`).
const TCP_IO_TIMEOUT: Duration = Duration::from_secs(5);

/// TCP connections served at once; further ones are dropped on accept.
const MAX_TCP_CONNECTIONS: usize = 128;

/// UDP queries proxied upstream at once; further ones are dropped on receipt.
///
/// Every proxied query gets its own task, so the cap is what keeps a burst
/// of external lookups from spawning unbounded work.
const MAX_UPSTREAM_QUERIES: usize = 256;

/// Pause after a UDP receive error before reading again.
const RECV_ERROR_BACKOFF: Duration = Duration::from_millis(50);

/// A DNS server answering overlay queries on one or more bind addresses.
///
/// Dropping the server does not stop the listener tasks; call
/// [`DnsServer::shutdown`] for a clean stop.
pub struct DnsServer {
    tasks: Vec<JoinHandle<()>>,
    addrs: Vec<SocketAddr>,
}

/// Binds one UDP+TCP listener pair on `bind` and spawns both loops.
///
/// The loops are spawned only after both sockets are bound, so a failed
/// bind never leaves a listener behind; if the TCP bind fails, the UDP
/// socket is dropped along with it and its port is released.
async fn bind_listener<R: Records>(
    bind: SocketAddr,
    store: &Arc<RwLock<R>>,
    upstream: Option<SocketAddr>,
    local_only: &LocalOnlySources,
) -> io::Result<(SocketAddr, JoinHandle<()>, JoinHandle<()>)> {
    let udp = UdpSocket::bind(bind).await?;
    let tcp = TcpListener::bind(bind).await?;
    let addr = udp.local_addr()?;

    let store_udp = Arc::clone(store);
    let local_only_udp = Arc::clone(local_only);
    let udp_task = tokio::spawn(async move {
        udp_loop(Arc::new(udp), store_udp, upstream, local_only_udp).await;
    });

    let store_tcp = Arc::clone(store);
    let local_only_tcp = Arc::clone(local_only);
    let tcp_task = tokio::spawn(async move {
        tcp_loop(tcp, store_tcp, upstream, local_only_tcp).await;
    });

    Ok((addr, udp_task, tcp_task))
}

impl DnsServer {
    /// Binds UDP+TCP listeners on each `bind` address (one per bridge
    /// gateway IP). `store` is shared and read per-query; `upstream`
    /// (e.g. `127.0.0.53:53` from `/etc/resolv.conf`) receives
    /// non-`minga.local` queries via UDP proxying, except from sources in
    /// `local_only`, which get REFUSED for them.
    ///
    /// Each address is bound on its own: one that fails (e.g. its bridge
    /// does not exist yet) is skipped with a warning and the rest keep
    /// serving, so one bad network never takes DNS down for the others.
    /// Only when *no* address can be bound does this return `Err` — after
    /// aborting every spawned listener, so a later start does not fail
    /// with EADDRINUSE on listeners left behind. Retry a skipped address
    /// with [`DnsServer::listen_on`] once it can be bound.
    pub async fn start<R: Records>(
        binds: Vec<SocketAddr>,
        store: Arc<RwLock<R>>,
        upstream: Option<SocketAddr>,
        local_only: LocalOnlySources,
    ) -> io::Result<Self> {
        let mut server = Self {
            tasks: Vec::new(),
            addrs: Vec::new(),
        };
        server.listen_on(binds, store, upstream, local_only).await?;
        Ok(server)
    }

    /// Binds listeners on the addresses in `binds` that are not bound yet,
    /// keeping the ones that work and skipping (with a warning) any that
    /// fail. Already-bound addresses are left untouched. Returns `Err`
    /// only when `binds` is non-empty and not a single one of them could
    /// be bound *and* the server has no listeners at all.
    pub async fn listen_on<R: Records>(
        &mut self,
        binds: Vec<SocketAddr>,
        store: Arc<RwLock<R>>,
        upstream: Option<SocketAddr>,
        local_only: LocalOnlySources,
    ) -> io::Result<()> {
        let mut first_err = None;
        let mut attempted = false;
        for bind in binds {
            if self.addrs.contains(&bind) {
                continue;
            }
            attempted = true;
            match bind_listener(bind, &store, upstream, &local_only).await {
                Ok((addr, udp_task, tcp_task)) => {
                    self.addrs.push(addr);
                    self.tasks.push(udp_task);
                    self.tasks.push(tcp_task);
                }
                Err(e) => {
                    warn!(%bind, error = %e, "DNS: cannot bind listener on this address yet; will retry on a later pass");
                    first_err.get_or_insert(e);
                }
            }
        }
        if attempted && self.addrs.is_empty() {
            // Nothing is served at all: abort whatever was spawned
            // (a failed bind spawns nothing, but stay safe) so a later
            // start cannot fail with EADDRINUSE on listeners left behind.
            for task in &self.tasks {
                task.abort();
            }
            for task in std::mem::take(&mut self.tasks) {
                let _ = task.await;
            }
            return Err(first_err.unwrap_or_else(|| {
                io::Error::new(
                    io::ErrorKind::AddrNotAvailable,
                    "no DNS bind address available",
                )
            }));
        }
        Ok(())
    }

    /// The addresses the UDP listeners are bound to — one per bind given to
    /// [`DnsServer::start`]/[`DnsServer::listen_on`] that succeeded, so a
    /// subset when some binds failed. TCP listeners use the same address
    /// for non-ephemeral ports.
    pub fn local_addrs(&self) -> Vec<SocketAddr> {
        self.addrs.clone()
    }

    /// Stops all listener tasks and aborts their open TCP connections.
    pub async fn shutdown(self) {
        for task in &self.tasks {
            task.abort();
        }
        for task in self.tasks {
            let _ = task.await;
        }
    }
}

// ---------------------------------------------------------------------------
// Listener loops
// ---------------------------------------------------------------------------

async fn udp_loop<R: Records>(
    socket: Arc<UdpSocket>,
    store: Arc<RwLock<R>>,
    upstream: Option<SocketAddr>,
    local_only: LocalOnlySources,
) {
    // Local answers are sent inline; only a query proxied upstream gets its
    // own task, so one waiting on the upstream never delays the next query.
    let slots = Arc::new(tokio::sync::Semaphore::new(MAX_UPSTREAM_QUERIES));
    // The set owns the proxy tasks: dropping it, when the listener task is
    // aborted, aborts every in-flight query with it.
    let mut queries = tokio::task::JoinSet::new();
    let mut buf = vec![0u8; MAX_DATAGRAM];
    loop {
        // Reap the queries that finished; never wait for one here, or a
        // slow query would hold up the next one again.
        while let Some(completed) = queries.try_join_next() {
            if let Err(e) = completed {
                warn!(error = %e, "DNS UDP query task failed");
            }
        }
        let (n, peer) = match socket.recv_from(&mut buf).await {
            Ok(received) => received,
            Err(e) => {
                warn!(error = %e, "DNS UDP recv error; still serving");
                // A persistent error must not spin the loop on a core.
                tokio::time::sleep(RECV_ERROR_BACKOFF).await;
                continue;
            }
        };
        let datagram = &buf[..n];
        let resp = match route_query(datagram, &store, upstream, peer.ip(), &local_only) {
            Route::Answer(resp) => resp,
            Route::Drop => continue,
            Route::Upstream(upstream) => {
                // Over the cap: drop the query instead of spawning unbounded
                // work. Local names are answered whatever the upstream load.
                let Ok(permit) = slots.clone().try_acquire_owned() else {
                    debug!("DNS upstream queries over cap; dropping");
                    continue;
                };
                // The datagram is copied out: the buffer is reused by the next read.
                let datagram = datagram.to_vec();
                let socket = Arc::clone(&socket);
                queries.spawn(async move {
                    let _permit = permit;
                    if let Some(resp) = proxy_udp(&datagram, upstream).await {
                        if let Err(e) = socket.send_to(&resp, peer).await {
                            debug!(error = %e, %peer, "failed to send DNS response");
                        }
                    }
                });
                continue;
            }
        };
        if let Err(e) = socket.send_to(&resp, peer).await {
            debug!(error = %e, %peer, "failed to send DNS response");
        }
    }
}

async fn tcp_loop<R: Records>(
    listener: TcpListener,
    store: Arc<RwLock<R>>,
    upstream: Option<SocketAddr>,
    local_only: LocalOnlySources,
) {
    // Cap on the connections served at once: a permit is held for the life
    // of each connection and released when it ends.
    let slots = Arc::new(tokio::sync::Semaphore::new(MAX_TCP_CONNECTIONS));
    // The set owns the connection tasks: dropping it, when the listener
    // task is aborted, aborts every open connection with it.
    let mut connections = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            biased;
            completed = connections.join_next(), if !connections.is_empty() => {
                if let Some(Err(e)) = completed {
                    warn!(error = %e, "DNS TCP task failed");
                }
            }
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(accepted) => accepted,
                    Err(e) => {
                        warn!(error = %e, "DNS TCP accept error; stopping listener");
                        return;
                    }
                };
                // Over the cap: refuse by closing the fresh connection
                // instead of letting it idle in the kernel backlog.
                let permit = match slots.clone().try_acquire_owned() {
                    Ok(permit) => permit,
                    Err(_) => {
                        debug!("DNS TCP connection over cap; dropping");
                        drop(stream);
                        continue;
                    }
                };
                let store = Arc::clone(&store);
                let local_only = Arc::clone(&local_only);
                connections.spawn(async move {
                    let _permit = permit;
                    if let Err(e) =
                        handle_tcp_conn(stream, store, upstream, peer.ip(), local_only).await
                    {
                        debug!(error = %e, "DNS TCP connection failed");
                    }
                });
            }
        }
    }
}

/// Handles a single TCP connection: one length-prefixed query (RFC 1035
/// §4.2.2), one response, then close. Every read and write is bounded by
/// [`TCP_IO_TIMEOUT`], and a length prefix above [`MAX_DATAGRAM`] is
/// rejected before its buffer is allocated.
async fn handle_tcp_conn<R: Records>(
    mut stream: TcpStream,
    store: Arc<RwLock<R>>,
    upstream: Option<SocketAddr>,
    source: IpAddr,
    local_only: LocalOnlySources,
) -> io::Result<()> {
    let mut len_buf = [0u8; 2];
    read_with_timeout(&mut stream, &mut len_buf).await?;
    let len = u16::from_be_bytes(len_buf) as usize;
    // Match the resolver's UDP/EDNS receive budget before allocating a body.
    if len > MAX_DATAGRAM {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "DNS TCP query exceeds maximum length",
        ));
    }
    let mut buf = vec![0u8; len];
    read_with_timeout(&mut stream, &mut buf).await?;
    if let Some(resp) = handle_query(&buf, &store, upstream, source, &local_only).await {
        write_with_timeout(&mut stream, &(resp.len() as u16).to_be_bytes()).await?;
        write_with_timeout(&mut stream, &resp).await?;
    }
    Ok(())
}

/// Reads exactly `buf.len()` bytes, closing an idle connection after
/// [`TCP_IO_TIMEOUT`].
async fn read_with_timeout(stream: &mut TcpStream, buf: &mut [u8]) -> io::Result<()> {
    tokio::time::timeout(TCP_IO_TIMEOUT, stream.read_exact(buf))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "idle DNS TCP connection"))?
        .map(|_| ())
}

/// Writes all of `buf`, with the same [`TCP_IO_TIMEOUT`] bound as reads.
async fn write_with_timeout(stream: &mut TcpStream, buf: &[u8]) -> io::Result<()> {
    tokio::time::timeout(TCP_IO_TIMEOUT, stream.write_all(buf))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "idle DNS TCP connection"))?
}

// ---------------------------------------------------------------------------
// Query handling
// ---------------------------------------------------------------------------

/// What to do with one query datagram.
enum Route {
    /// Send this response.
    Answer(Vec<u8>),
    /// Malformed: drop it silently.
    Drop,
    /// Proxy the raw datagram to this upstream resolver.
    Upstream(SocketAddr),
}

/// Produces a response datagram for `datagram`, or `None` if the query is
/// malformed (dropped silently) or an upstream proxy attempt failed.
async fn handle_query<R: Records>(
    datagram: &[u8],
    store: &Arc<RwLock<R>>,
    upstream: Option<SocketAddr>,
    source: IpAddr,
    local_only: &LocalOnlySources,
) -> Option<Vec<u8>> {
    match route_query(datagram, store, upstream, source, local_only) {
        Route::Answer(resp) => Some(resp),
        Route::Drop => None,
        Route::Upstream(upstream) => proxy_udp(datagram, upstream).await,
    }
}

/// Answers `datagram` from the store without waiting on anything, or says
/// it goes upstream.
fn route_query<R: Records>(
    datagram: &[u8],
    store: &Arc<RwLock<R>>,
    upstream: Option<SocketAddr>,
    source: IpAddr,
    local_only: &LocalOnlySources,
) -> Route {
    let q = match Question::parse(datagram) {
        Ok(q) => q,
        Err(()) => {
            debug!("dropping malformed DNS datagram");
            return Route::Drop;
        }
    };
    // Local names are answered locally for every query type — never
    // proxied upstream. A service or task name must resolve even as a
    // bare name (musl-based images do not expand search domains), exactly
    // like Docker's embedded DNS on an overlay network. Non-A queries get
    // NOERROR with an empty answer: a companion AAAA lookup returning
    // NXDOMAIN would make musl discard the good A answer.
    let found = store.read().ok().and_then(|s| s.lookup(source, &q.name));
    if is_minga_name(&q.name) || found.is_some() {
        let ips = match found {
            Some(ips) if q.qtype == QTYPE_A && q.qclass == QCLASS_IN => ips,
            _ => Vec::new(),
        };
        debug!(name = %q.name, found = ips.len(), "dns: overlay query");
        // NOERROR even when empty: never NXDOMAIN for overlay names, so
        // containers don't retry search domains (Docker DNS semantics).
        return Route::Answer(build_response(datagram, &q, &ips, RCODE_NOERROR));
    }
    // A source that is not a plain IPv4 address cannot be a listed task, and
    // a poisoned set must fail closed: REFUSED, never an upstream query.
    let confined = match source {
        IpAddr::V4(ip) => local_only
            .read()
            .map(|set| set.contains(&ip))
            .unwrap_or(true),
        IpAddr::V6(_) => false,
    };
    if confined {
        debug!(name = %q.name, %source, "dns: non-local query refused under a required egress policy");
        return Route::Answer(build_response(datagram, &q, &[], RCODE_REFUSED));
    }
    match upstream {
        Some(upstream) => Route::Upstream(upstream),
        None => Route::Answer(build_response(datagram, &q, &[], RCODE_REFUSED)),
    }
}

/// Forwards the raw query datagram to `upstream` and relays the response
/// verbatim (the upstream preserves the query ID).
async fn proxy_udp(datagram: &[u8], upstream: SocketAddr) -> Option<Vec<u8>> {
    let bind: SocketAddr = if upstream.is_ipv4() {
        "0.0.0.0:0".parse().unwrap()
    } else {
        "[::]:0".parse().unwrap()
    };
    let socket = UdpSocket::bind(bind).await.ok()?;
    if let Err(e) = socket.send_to(datagram, upstream).await {
        debug!(error = %e, %upstream, "upstream DNS send failed");
        return None;
    }
    let mut buf = vec![0u8; MAX_DATAGRAM];
    match tokio::time::timeout(UPSTREAM_TIMEOUT, socket.recv(&mut buf)).await {
        Ok(Ok(n)) => Some(buf[..n].to_vec()),
        Ok(Err(e)) => {
            debug!(error = %e, %upstream, "upstream DNS recv failed");
            None
        }
        Err(_) => {
            debug!(%upstream, "upstream DNS query timed out");
            None
        }
    }
}

// ---------------------------------------------------------------------------
// Wire format
// ---------------------------------------------------------------------------

/// A parsed DNS query: header fields plus the single question.
struct Question {
    id: u16,
    flags: u16,
    /// Lowercased, dot-separated query name.
    name: String,
    qtype: u16,
    qclass: u16,
    /// Offset just past the question section in the original datagram.
    end: usize,
}

impl Question {
    fn parse(buf: &[u8]) -> Result<Self, ()> {
        if buf.len() < 12 {
            return Err(());
        }
        let id = u16::from_be_bytes([buf[0], buf[1]]);
        let flags = u16::from_be_bytes([buf[2], buf[3]]);
        if flags & 0x8000 != 0 {
            return Err(()); // response, not a query
        }
        let qdcount = u16::from_be_bytes([buf[4], buf[5]]);
        if qdcount != 1 {
            return Err(());
        }
        let mut pos = 12usize;
        let mut labels = Vec::new();
        loop {
            let len = *buf.get(pos).ok_or(())?;
            if len == 0 {
                pos += 1;
                break;
            }
            if len & 0xC0 != 0 {
                return Err(()); // compression pointers not valid in a question
            }
            let end = pos + 1 + len as usize;
            if end > buf.len() {
                return Err(());
            }
            let label = std::str::from_utf8(&buf[pos + 1..end]).map_err(|_| ())?;
            labels.push(label.to_lowercase());
            pos = end;
        }
        if pos + 4 > buf.len() {
            return Err(());
        }
        let qtype = u16::from_be_bytes([buf[pos], buf[pos + 1]]);
        let qclass = u16::from_be_bytes([buf[pos + 2], buf[pos + 3]]);
        Ok(Self {
            id,
            flags,
            name: labels.join("."),
            qtype,
            qclass,
            end: pos + 4,
        })
    }
}

/// Builds a response datagram: same ID and question as the query, QR set,
/// RD/opcode copied from the query, and one A record per IP (name encoded
/// as a compression pointer to the question).
fn build_response(query: &[u8], q: &Question, ips: &[Ipv4Addr], rcode: u16) -> Vec<u8> {
    let mut out = Vec::with_capacity(q.end + ips.len() * 16);
    out.extend_from_slice(&q.id.to_be_bytes());
    // QR | opcode (copied) | RD (copied) | rcode
    let flags: u16 = 0x8000 | (q.flags & 0x7800) | (q.flags & 0x0100) | rcode;
    out.extend_from_slice(&flags.to_be_bytes());
    out.extend_from_slice(&1u16.to_be_bytes()); // QDCOUNT
    out.extend_from_slice(&(ips.len() as u16).to_be_bytes()); // ANCOUNT
    out.extend_from_slice(&0u16.to_be_bytes()); // NSCOUNT
    out.extend_from_slice(&0u16.to_be_bytes()); // ARCOUNT
    out.extend_from_slice(&query[12..q.end]); // question, echoed verbatim
    for ip in ips {
        out.extend_from_slice(&0xC00Cu16.to_be_bytes()); // NAME: pointer to question
        out.extend_from_slice(&QTYPE_A.to_be_bytes());
        out.extend_from_slice(&QCLASS_IN.to_be_bytes());
        out.extend_from_slice(&ANSWER_TTL_SECS.to_be_bytes());
        out.extend_from_slice(&4u16.to_be_bytes()); // RDLENGTH
        out.extend_from_slice(&ip.octets());
    }
    out
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dns::{DnsStore, ScopedDnsStore};

    /// Builds a standard query datagram for `name` (one question, RD set).
    fn encode_query(id: u16, name: &str, qtype: u16) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&id.to_be_bytes());
        out.extend_from_slice(&0x0100u16.to_be_bytes()); // RD
        out.extend_from_slice(&1u16.to_be_bytes()); // QDCOUNT
        out.extend_from_slice(&0u16.to_be_bytes());
        out.extend_from_slice(&0u16.to_be_bytes());
        out.extend_from_slice(&0u16.to_be_bytes());
        for label in name.split('.') {
            out.push(label.len() as u8);
            out.extend_from_slice(label.as_bytes());
        }
        out.push(0);
        out.extend_from_slice(&qtype.to_be_bytes());
        out.extend_from_slice(&QCLASS_IN.to_be_bytes());
        out
    }

    struct ParsedResponse {
        id: u16,
        rcode: u16,
        ips: Vec<Ipv4Addr>,
    }

    /// Parses a response produced by `build_response` (single question,
    /// A records with compression-pointer names).
    fn parse_response(buf: &[u8]) -> ParsedResponse {
        assert!(buf.len() >= 12);
        let id = u16::from_be_bytes([buf[0], buf[1]]);
        let flags = u16::from_be_bytes([buf[2], buf[3]]);
        assert!(flags & 0x8000 != 0, "QR bit must be set");
        let ancount = u16::from_be_bytes([buf[6], buf[7]]);
        let mut pos = 12usize;
        while buf[pos] != 0 {
            pos += 1 + buf[pos] as usize;
        }
        pos += 5; // root label + QTYPE + QCLASS
        let mut ips = Vec::new();
        for _ in 0..ancount {
            assert_eq!(buf[pos] & 0xC0, 0xC0, "answer name must be a pointer");
            let rdlen = u16::from_be_bytes([buf[pos + 10], buf[pos + 11]]) as usize;
            assert_eq!(rdlen, 4);
            ips.push(Ipv4Addr::new(
                buf[pos + 12],
                buf[pos + 13],
                buf[pos + 14],
                buf[pos + 15],
            ));
            pos += 12 + rdlen;
        }
        ParsedResponse {
            id,
            rcode: flags & 0x000F,
            ips,
        }
    }

    /// Sends a query datagram to `addr` over UDP and returns the response.
    async fn query_udp(addr: SocketAddr, query: &[u8]) -> Vec<u8> {
        let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        sock.send_to(query, addr).await.unwrap();
        let mut buf = vec![0u8; MAX_DATAGRAM];
        let (n, _) = tokio::time::timeout(Duration::from_secs(5), sock.recv_from(&mut buf))
            .await
            .expect("timed out waiting for DNS response")
            .unwrap();
        buf.truncate(n);
        buf
    }

    #[test]
    fn encode_decode_round_trip() {
        let query = encode_query(0x1234, "Web.Plant-7.minga.local", QTYPE_A);
        let q = Question::parse(&query).unwrap();
        assert_eq!(q.id, 0x1234);
        assert_eq!(q.name, "web.plant-7.minga.local"); // lowercased
        assert_eq!(q.qtype, QTYPE_A);
        assert_eq!(q.qclass, QCLASS_IN);
        assert_eq!(q.end, query.len());

        let ips = vec![Ipv4Addr::new(10, 100, 0, 5), Ipv4Addr::new(10, 100, 0, 6)];
        let resp = build_response(&query, &q, &ips, RCODE_NOERROR);
        let parsed = parse_response(&resp);
        assert_eq!(parsed.id, 0x1234);
        assert_eq!(parsed.rcode, RCODE_NOERROR);
        assert_eq!(parsed.ips, ips);

        // Truncated / malformed datagrams are rejected.
        assert!(Question::parse(&query[..10]).is_err());
        assert!(Question::parse(&query[..query.len() - 2]).is_err());
    }

    #[tokio::test]
    async fn a_query_known_name_returns_ips() {
        let mut store = DnsStore::new();
        let ips = vec![Ipv4Addr::new(10, 100, 1, 10), Ipv4Addr::new(10, 100, 1, 11)];
        store.set("web.plant-7.minga.local", ips.clone());
        let server = DnsServer::start(
            vec!["127.0.0.1:0".parse().unwrap()],
            Arc::new(RwLock::new(store)),
            None,
            LocalOnlySources::default(),
        )
        .await
        .unwrap();
        let addr = server.local_addrs()[0];

        let resp = query_udp(
            addr,
            &encode_query(0x42, "web.plant-7.minga.local", QTYPE_A),
        )
        .await;
        let parsed = parse_response(&resp);
        assert_eq!(parsed.id, 0x42);
        assert_eq!(parsed.rcode, RCODE_NOERROR);
        assert_eq!(parsed.ips, ips);

        server.shutdown().await;
    }

    /// The server answers from the querying source's networks: the same name
    /// gives `127.0.0.1` the `front` address and an unattached source nothing.
    #[tokio::test]
    async fn answers_are_scoped_to_the_querying_clients_networks() {
        let client = Ipv4Addr::LOCALHOST;
        let mut store = ScopedDnsStore::new();
        store
            .network_mut("front")
            .add("app", Ipv4Addr::new(10, 1, 0, 3));
        store
            .network_mut("back")
            .add("app", Ipv4Addr::new(10, 2, 0, 3));
        store.attach(client, "front");
        let store = Arc::new(RwLock::new(store));
        let server = DnsServer::start(
            vec!["127.0.0.1:0".parse().unwrap()],
            Arc::clone(&store),
            None,
            LocalOnlySources::default(),
        )
        .await
        .unwrap();
        let addr = server.local_addrs()[0];
        let ask = |name: &'static str| async move {
            parse_response(&query_udp(addr, &encode_query(1, name, QTYPE_A)).await)
        };

        assert_eq!(ask("app").await.ips, vec![Ipv4Addr::new(10, 1, 0, 3)]);

        // Attached to both networks, the client sees both.
        store.write().unwrap().attach(client, "back");
        assert_eq!(
            ask("app").await.ips,
            vec![Ipv4Addr::new(10, 1, 0, 3), Ipv4Addr::new(10, 2, 0, 3)]
        );

        // A source with no network gets an empty minga.local answer.
        *store.write().unwrap() = ScopedDnsStore::new();
        let none = ask("app.shop.minga.local").await;
        assert_eq!(none.rcode, RCODE_NOERROR);
        assert!(none.ips.is_empty());

        server.shutdown().await;
    }

    #[tokio::test]
    async fn unknown_minga_name_returns_noerror_empty() {
        let server = DnsServer::start(
            vec!["127.0.0.1:0".parse().unwrap()],
            Arc::new(RwLock::new(DnsStore::new())),
            None,
            LocalOnlySources::default(),
        )
        .await
        .unwrap();
        let addr = server.local_addrs()[0];

        let resp = query_udp(
            addr,
            &encode_query(0x43, "nope.plant-7.minga.local", QTYPE_A),
        )
        .await;
        let parsed = parse_response(&resp);
        assert_eq!(parsed.id, 0x43);
        assert_eq!(parsed.rcode, RCODE_NOERROR);
        assert!(parsed.ips.is_empty());

        server.shutdown().await;
    }

    #[tokio::test]
    async fn non_a_minga_query_returns_noerror_empty() {
        let mut store = DnsStore::new();
        store.set(
            "web.plant-7.minga.local",
            vec![Ipv4Addr::new(10, 100, 1, 10)],
        );
        let server = DnsServer::start(
            vec!["127.0.0.1:0".parse().unwrap()],
            Arc::new(RwLock::new(store)),
            None,
            LocalOnlySources::default(),
        )
        .await
        .unwrap();
        let addr = server.local_addrs()[0];

        const QTYPE_AAAA: u16 = 28;
        let resp = query_udp(
            addr,
            &encode_query(0x44, "web.plant-7.minga.local", QTYPE_AAAA),
        )
        .await;
        let parsed = parse_response(&resp);
        assert_eq!(parsed.rcode, RCODE_NOERROR);
        assert!(parsed.ips.is_empty());

        server.shutdown().await;
    }

    #[tokio::test]
    async fn non_minga_without_upstream_refused() {
        let server = DnsServer::start(
            vec!["127.0.0.1:0".parse().unwrap()],
            Arc::new(RwLock::new(DnsStore::new())),
            None,
            LocalOnlySources::default(),
        )
        .await
        .unwrap();
        let addr = server.local_addrs()[0];

        let resp = query_udp(addr, &encode_query(0x45, "example.com", QTYPE_A)).await;
        let parsed = parse_response(&resp);
        assert_eq!(parsed.id, 0x45);
        assert_eq!(parsed.rcode, RCODE_REFUSED);
        assert!(parsed.ips.is_empty());

        server.shutdown().await;
    }

    #[tokio::test]
    async fn upstream_proxy_relays_response() {
        // Fake upstream: echoes the query back with QR set and one canned
        // A record appended.
        let upstream_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream_sock.local_addr().unwrap();
        tokio::spawn(async move {
            let mut buf = vec![0u8; MAX_DATAGRAM];
            let (n, peer) = upstream_sock.recv_from(&mut buf).await.unwrap();
            let mut resp = buf[..n].to_vec();
            resp[2] |= 0x80; // QR
            resp[6..8].copy_from_slice(&1u16.to_be_bytes()); // ANCOUNT = 1
            resp.extend_from_slice(&0xC00Cu16.to_be_bytes());
            resp.extend_from_slice(&QTYPE_A.to_be_bytes());
            resp.extend_from_slice(&QCLASS_IN.to_be_bytes());
            resp.extend_from_slice(&300u32.to_be_bytes());
            resp.extend_from_slice(&4u16.to_be_bytes());
            resp.extend_from_slice(&[93, 184, 216, 34]);
            upstream_sock.send_to(&resp, peer).await.unwrap();
        });

        let server = DnsServer::start(
            vec!["127.0.0.1:0".parse().unwrap()],
            Arc::new(RwLock::new(DnsStore::new())),
            Some(upstream_addr),
            LocalOnlySources::default(),
        )
        .await
        .unwrap();
        let addr = server.local_addrs()[0];

        let resp = query_udp(addr, &encode_query(0x77, "example.com", QTYPE_A)).await;
        let parsed = parse_response(&resp);
        assert_eq!(parsed.id, 0x77, "query ID must be preserved");
        assert_eq!(parsed.rcode, RCODE_NOERROR);
        assert_eq!(parsed.ips, vec![Ipv4Addr::new(93, 184, 216, 34)]);

        server.shutdown().await;
    }

    /// A source set holding loopback, which is where the tests' queries come from.
    fn confined_loopback() -> LocalOnlySources {
        let set = LocalOnlySources::default();
        set.write().unwrap().insert(Ipv4Addr::LOCALHOST);
        set
    }

    /// Sends one length-prefixed query to `addr` over TCP and returns the reply.
    async fn query_tcp(addr: SocketAddr, query: &[u8]) -> Vec<u8> {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(&(query.len() as u16).to_be_bytes())
            .await
            .unwrap();
        stream.write_all(query).await.unwrap();
        let mut len = [0u8; 2];
        tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut len))
            .await
            .expect("timed out waiting for DNS response")
            .unwrap();
        let mut reply = vec![0u8; u16::from_be_bytes(len) as usize];
        stream.read_exact(&mut reply).await.unwrap();
        reply
    }

    #[tokio::test]
    async fn a_confined_source_gets_local_names_but_no_upstream() {
        // An upstream that must never be asked.
        let upstream = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut store = DnsStore::new();
        let ips = vec![Ipv4Addr::new(10, 100, 1, 10)];
        store.set("web.plant-7.minga.local", ips.clone());
        let store = Arc::new(RwLock::new(store));
        let upstream_addr = upstream.local_addr().unwrap();
        let server = DnsServer::start(
            vec!["127.0.0.1:0".parse().unwrap()],
            Arc::clone(&store),
            Some(upstream_addr),
            confined_loopback(),
        )
        .await
        .unwrap();
        let addr = server.local_addrs()[0];
        // The server's TCP listener has its own ephemeral port in tests.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tcp_addr = listener.local_addr().unwrap();
        let tcp = tokio::spawn(tcp_loop(
            listener,
            store,
            Some(upstream_addr),
            confined_loopback(),
        ));

        let local = parse_response(
            &query_udp(addr, &encode_query(1, "web.plant-7.minga.local", QTYPE_A)).await,
        );
        assert_eq!((local.rcode, local.ips), (RCODE_NOERROR, ips));

        // A name that would carry data out, over UDP and over TCP.
        let tunnel = encode_query(2, "c2VjcmV0.exfil.example.com", QTYPE_A);
        for reply in [
            query_udp(addr, &tunnel).await,
            query_tcp(tcp_addr, &tunnel).await,
        ] {
            let parsed = parse_response(&reply);
            assert_eq!(parsed.id, 2);
            assert_eq!(parsed.rcode, RCODE_REFUSED);
            assert!(parsed.ips.is_empty());
        }
        let mut buf = vec![0u8; MAX_DATAGRAM];
        assert!(
            tokio::time::timeout(Duration::from_millis(300), upstream.recv_from(&mut buf))
                .await
                .is_err(),
            "the upstream resolver was queried"
        );

        tcp.abort();
        server.shutdown().await;
    }

    #[tokio::test]
    async fn a_source_leaving_the_set_is_proxied_again() {
        let upstream = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        tokio::spawn(async move {
            let mut buf = vec![0u8; MAX_DATAGRAM];
            let (n, peer) = upstream.recv_from(&mut buf).await.unwrap();
            let mut resp = buf[..n].to_vec();
            resp[2] |= 0x80;
            upstream.send_to(&resp, peer).await.unwrap();
        });
        let confined = confined_loopback();
        let server = DnsServer::start(
            vec!["127.0.0.1:0".parse().unwrap()],
            Arc::new(RwLock::new(DnsStore::new())),
            Some(upstream_addr),
            Arc::clone(&confined),
        )
        .await
        .unwrap();
        let addr = server.local_addrs()[0];
        let query = encode_query(3, "example.com", QTYPE_A);

        assert_eq!(
            parse_response(&query_udp(addr, &query).await).rcode,
            RCODE_REFUSED
        );
        confined.write().unwrap().clear();
        assert_eq!(
            parse_response(&query_udp(addr, &query).await).rcode,
            RCODE_NOERROR
        );

        server.shutdown().await;
    }

    async fn tcp_test_server() -> (DnsServer, SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let server = DnsServer::start(
            vec![addr],
            Arc::new(RwLock::new(DnsStore::new())),
            None,
            LocalOnlySources::default(),
        )
        .await
        .unwrap();
        (server, addr)
    }

    async fn assert_tcp_closed(stream: &mut TcpStream, wait: Duration) {
        let mut byte = [0];
        match tokio::time::timeout(wait, stream.read(&mut byte)).await {
            Ok(Ok(0)) | Ok(Err(_)) => {}
            other => panic!("expected connection closure, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn tcp_idle_connection_is_closed() {
        let (server, addr) = tcp_test_server().await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        assert_tcp_closed(&mut stream, Duration::from_secs(6)).await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn tcp_connections_over_cap_are_closed() {
        let (server, addr) = tcp_test_server().await;
        let mut held = Vec::new();
        for _ in 0..128 {
            held.push(TcpStream::connect(addr).await.unwrap());
        }
        let mut excess = TcpStream::connect(addr).await.unwrap();
        assert_tcp_closed(&mut excess, Duration::from_secs(1)).await;
        for stream in &held {
            let err = stream.try_read(&mut [0]).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
        }
        // A different bridge has its own connection budget.
        let (other, other_addr) = tcp_test_server().await;
        let query = encode_query(7, "web.plant-7.minga.local", QTYPE_A);
        assert_eq!(parse_response(&query_tcp(other_addr, &query).await).id, 7);
        other.shutdown().await;

        // Completing a held query must make capacity available again.
        let mut completing = held.pop().unwrap();
        completing
            .write_all(&(query.len() as u16).to_be_bytes())
            .await
            .unwrap();
        completing.write_all(&query).await.unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(
            Duration::from_secs(1),
            completing.read_to_end(&mut response),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(parse_response(&response[2..]).id, 7);
        assert_eq!(parse_response(&query_tcp(addr, &query).await).id, 7);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn tcp_shutdown_closes_open_connections() {
        let (server, addr) = tcp_test_server().await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(&[0]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        server.shutdown().await;
        assert_tcp_closed(&mut stream, Duration::from_secs(1)).await;
    }

    #[tokio::test]
    async fn tcp_oversized_prefix_is_rejected_without_a_body() {
        let (server, addr) = tcp_test_server().await;
        for length in [4097u16, u16::MAX] {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            stream.write_all(&length.to_be_bytes()).await.unwrap();
            assert_tcp_closed(&mut stream, Duration::from_secs(1)).await;
        }
        server.shutdown().await;
    }

    #[tokio::test]
    async fn tcp_maximum_length_query_is_answered() {
        let (server, addr) = tcp_test_server().await;
        let mut query = encode_query(8, "web.plant-7.minga.local", QTYPE_A);
        query.resize(4096, 0);
        let reply = parse_response(&query_tcp(addr, &query).await);
        assert_eq!((reply.id, reply.rcode), (8, RCODE_NOERROR));
        server.shutdown().await;
    }

    #[tokio::test]
    async fn tcp_partial_prefix_and_body_time_out() {
        let (server, addr) = tcp_test_server().await;
        let mut prefix = TcpStream::connect(addr).await.unwrap();
        prefix.write_all(&[0]).await.unwrap();
        let mut body = TcpStream::connect(addr).await.unwrap();
        body.write_all(&[0, 32, 0]).await.unwrap();
        tokio::join!(
            assert_tcp_closed(&mut prefix, Duration::from_secs(6)),
            assert_tcp_closed(&mut body, Duration::from_secs(6)),
        );
        server.shutdown().await;
    }

    /// Upstream queries waiting on a silent upstream are capped, and they
    /// never hold up a local name.
    ///
    /// The upstream below receives but never answers, so every proxied query
    /// waits out `UPSTREAM_TIMEOUT` (3 s). More than the cap are sent; only
    /// the cap reach the upstream, and a local name still answers at once.
    #[tokio::test]
    async fn a_local_name_answers_while_capped_upstream_queries_wait() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let silent_upstream = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = silent_upstream.local_addr().unwrap();
        let reached = Arc::new(AtomicUsize::new(0));
        let reached_upstream = Arc::clone(&reached);
        tokio::spawn(async move {
            let mut buf = vec![0u8; MAX_DATAGRAM];
            while silent_upstream.recv_from(&mut buf).await.is_ok() {
                reached_upstream.fetch_add(1, Ordering::SeqCst);
            }
        });

        let mut store = DnsStore::new();
        store.set(
            "web.plant-7.minga.local",
            vec![Ipv4Addr::new(10, 100, 1, 10)],
        );
        let server = DnsServer::start(
            vec!["127.0.0.1:0".parse().unwrap()],
            Arc::new(RwLock::new(store)),
            Some(upstream_addr),
            LocalOnlySources::default(),
        )
        .await
        .unwrap();
        let addr = server.local_addrs()[0];

        // More external lookups than the cap, none of them ever answered.
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        for id in 0..(MAX_UPSTREAM_QUERIES + 40) as u16 {
            client
                .send_to(&encode_query(id, "slow.example.com", QTYPE_A), addr)
                .await
                .unwrap();
        }
        // Wait for the proxied queries to reach the upstream, then a little
        // longer for any over the cap that would wrongly follow.
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while reached.load(Ordering::SeqCst) < MAX_UPSTREAM_QUERIES
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(reached.load(Ordering::SeqCst), MAX_UPSTREAM_QUERIES);

        // Every upstream slot is taken; the local name must not wait.
        let started = std::time::Instant::now();
        let fast = tokio::time::timeout(
            Duration::from_secs(1),
            query_udp(
                addr,
                &encode_query(0xbeef, "web.plant-7.minga.local", QTYPE_A),
            ),
        )
        .await
        .expect("the local query waited behind the upstream ones");
        let elapsed = started.elapsed();
        let parsed = parse_response(&fast);
        assert_eq!(parsed.id, 0xbeef);
        assert_eq!(parsed.rcode, RCODE_NOERROR);
        assert_eq!(parsed.ips, vec![Ipv4Addr::new(10, 100, 1, 10)]);
        assert!(
            elapsed < Duration::from_millis(50),
            "the local query took {elapsed:?}"
        );

        server.shutdown().await;
    }

    /// A receive error does not stop the UDP listener.
    ///
    /// The listener socket is connected to a port that refuses it and sends to
    /// it, so the ICMP port-unreachable comes back as a pending error that the
    /// next `recv_from` returns. A query sent after that must still be read: it
    /// goes upstream, so the upstream seeing it proves the loop kept serving.
    #[tokio::test]
    async fn a_udp_receive_error_keeps_the_listener_serving() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let upstream = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let reached = Arc::new(AtomicUsize::new(0));
        let reached_upstream = Arc::clone(&reached);
        tokio::spawn(async move {
            let mut buf = vec![0u8; MAX_DATAGRAM];
            while upstream.recv_from(&mut buf).await.is_ok() {
                reached_upstream.fetch_add(1, Ordering::SeqCst);
            }
        });

        // Connected to itself, this socket refuses everyone else's datagrams
        // like a closed port, while no parallel test can take the port.
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let client_addr = client.local_addr().unwrap();
        client.connect(client_addr).await.unwrap();

        let listener = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let listener_addr = listener.local_addr().unwrap();
        listener.connect(client_addr).await.unwrap();
        listener.send(b"x").await.unwrap();
        // Let the port-unreachable arrive before the loop's first read.
        tokio::time::sleep(Duration::from_millis(100)).await;

        let store = Arc::new(RwLock::new(DnsStore::new()));
        let task = tokio::spawn(udp_loop(
            Arc::new(listener),
            store,
            Some(upstream_addr),
            LocalOnlySources::default(),
        ));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !task.is_finished(),
            "the listener stopped on a receive error"
        );

        // The connected listener only reads from `client`'s port, so the query
        // is sent from there.
        client.connect(listener_addr).await.unwrap();
        client
            .send(&encode_query(7, "after-error.example.com", QTYPE_A))
            .await
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while reached.load(Ordering::SeqCst) == 0 && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            reached.load(Ordering::SeqCst),
            1,
            "the query after the receive error was never read"
        );
        task.abort();
    }

    /// A free loopback address whose TCP and UDP ports are both free
    /// (`DnsServer` binds both on the same port).
    async fn free_addr() -> SocketAddr {
        let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);
        addr
    }

    /// An address that cannot be bound on any host: TEST-NET-1 (RFC 5737)
    /// is not assigned to a local interface, so binding it fails.
    fn unbindable_addr() -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)), 53)
    }

    fn sorted(mut addrs: Vec<SocketAddr>) -> Vec<SocketAddr> {
        addrs.sort();
        addrs
    }

    /// Issue #244: a bind that fails for one network (its bridge gateway
    /// does not exist yet) must leave DNS answering on every other
    /// network, and the failed address must bind on a later retry.
    #[tokio::test]
    async fn a_failed_bind_leaves_other_networks_serving_and_is_retried_later() {
        let mut store = DnsStore::new();
        store.set(
            "web.plant-7.minga.local",
            vec![Ipv4Addr::new(10, 100, 1, 10)],
        );
        let store = Arc::new(RwLock::new(store));

        let good = free_addr().await;
        // Occupied by this test, standing in for a gateway whose bridge
        // does not exist yet: the server cannot bind it.
        let occupied = free_addr().await;
        let held_udp = UdpSocket::bind(occupied).await.unwrap();
        let held_tcp = TcpListener::bind(occupied).await.unwrap();

        let mut server = DnsServer::start(
            vec![good, occupied],
            Arc::clone(&store),
            None,
            LocalOnlySources::default(),
        )
        .await
        .expect("one bindable address is enough to start");
        assert_eq!(server.local_addrs(), vec![good]);

        // DNS still answers on the network that bound.
        let resp = query_udp(good, &encode_query(1, "web.plant-7.minga.local", QTYPE_A)).await;
        assert_eq!(
            parse_response(&resp).ips,
            vec![Ipv4Addr::new(10, 100, 1, 10)]
        );

        // The failed network's listener starts on a later pass, once its
        // address can be bound, without disturbing the working listener.
        drop(held_udp);
        drop(held_tcp);
        server
            .listen_on(
                vec![occupied],
                Arc::clone(&store),
                None,
                LocalOnlySources::default(),
            )
            .await
            .unwrap();
        assert_eq!(sorted(server.local_addrs()), sorted(vec![good, occupied]));
        let resp = query_udp(
            occupied,
            &encode_query(2, "web.plant-7.minga.local", QTYPE_A),
        )
        .await;
        assert_eq!(
            parse_response(&resp).ips,
            vec![Ipv4Addr::new(10, 100, 1, 10)]
        );

        server.shutdown().await;
    }

    /// Issue #244: when no address can be bound at all, `start` fails — and
    /// the failed start leaves no listener behind, so a later start on the
    /// same address does not fail with EADDRINUSE.
    #[tokio::test]
    async fn a_start_where_every_bind_fails_errors_and_leaks_no_listener() {
        let occupied = free_addr().await;
        let held_udp = UdpSocket::bind(occupied).await.unwrap();
        let held_tcp = TcpListener::bind(occupied).await.unwrap();

        let store = Arc::new(RwLock::new(DnsStore::new()));
        let err = DnsServer::start(
            vec![occupied, unbindable_addr()],
            Arc::clone(&store),
            None,
            LocalOnlySources::default(),
        )
        .await
        .err()
        .expect("no address can be bound");
        assert_eq!(err.kind(), io::ErrorKind::AddrInUse);

        // Once the address frees up, a later start binds it.
        drop(held_udp);
        drop(held_tcp);
        let server = DnsServer::start(vec![occupied], store, None, LocalOnlySources::default())
            .await
            .expect("no EADDRINUSE after a failed start");
        assert_eq!(server.local_addrs(), vec![occupied]);
        server.shutdown().await;
    }

    /// Issue #244: when the UDP bind succeeds but the TCP bind fails, the
    /// UDP port is released, so a later retry can bind both protocols.
    #[tokio::test]
    async fn a_tcp_bind_failure_releases_the_udp_port_for_a_later_retry() {
        let store = Arc::new(RwLock::new(DnsStore::new()));
        let good = free_addr().await;
        let half = free_addr().await;
        // Only TCP is taken on `half`; its UDP port stays free.
        let held_tcp = TcpListener::bind(half).await.unwrap();

        let mut server = DnsServer::start(
            vec![good, half],
            Arc::clone(&store),
            None,
            LocalOnlySources::default(),
        )
        .await
        .unwrap();
        assert_eq!(server.local_addrs(), vec![good]);

        drop(held_tcp);
        server
            .listen_on(
                vec![half],
                Arc::clone(&store),
                None,
                LocalOnlySources::default(),
            )
            .await
            .expect("the retry binds once TCP is free");
        assert_eq!(sorted(server.local_addrs()), sorted(vec![good, half]));

        server.shutdown().await;
    }
}
