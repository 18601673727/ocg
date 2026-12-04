use std::cell::RefCell;
use std::collections::VecDeque;
use std::ffi::OsString;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use base64::{Engine, engine::general_purpose::STANDARD};
use ntex::client::{Client, ClientBuilder, ClientConfig};
use ntex::connect::{Connect, ConnectError, Connector as TcpConnector};
use ntex::http::header::HeaderValue;
use ntex::io::{Io, IoBoxed};
use ntex::service::apply_fn;
use ntex::time::{Millis, Seconds};
use ntex::url::Url as Uri;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoopbackProxy(std::net::SocketAddr);

impl LoopbackProxy {
    pub fn new(address: std::net::SocketAddr) -> Option<Self> {
        (address.ip().is_loopback() && address.port() != 0).then_some(Self(address))
    }

    pub fn address(self) -> std::net::SocketAddr {
        self.0
    }
}

#[derive(Debug, thiserror::Error)]
#[error("provider request could not be built: {message}")]
pub(crate) struct HttpError {
    pub(crate) message: String,
}

static PROXY: OnceLock<Result<Option<Proxy>, String>> = OnceLock::new();

const TUNNEL_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) fn valid_authorization_credential(credential: &str) -> bool {
    // The Bearer prefix is already a valid field value. ntex also permits HTAB
    // and opaque bytes above ASCII in the credential.
    credential
        .bytes()
        .all(|byte| matches!(byte, b'\t' | 32..=126 | 128..=255))
}

pub(crate) fn authorization(credential: &str) -> Result<HeaderValue, HttpError> {
    let invalid = || HttpError {
        message: "the resolved credential is not a valid HTTP header value".to_owned(),
    };
    if !valid_authorization_credential(credential) {
        return Err(invalid());
    }
    let mut value = HeaderValue::try_from(format!("Bearer {credential}")).map_err(|_| invalid())?;
    value.set_sensitive(true);
    Ok(value)
}

#[derive(PartialEq, Eq)]
struct ApprovedDestination {
    host: String,
    port: u16,
    proxy: SocketAddr,
}

#[derive(Default)]
struct ProviderClients {
    http: Option<Client>,
    https: Option<Client>,
    approved: VecDeque<(ApprovedDestination, Client)>,
}

struct WorkerClients {
    cache: Rc<RefCell<ProviderClients>>,
    _lifetime: ntex::rt::JoinHandle<()>,
}

struct ClientCacheLifetime(Rc<RefCell<ProviderClients>>);

impl Drop for ClientCacheLifetime {
    fn drop(&mut self) {
        drop(self.0.take());
    }
}

fn worker_clients() -> Rc<RefCell<ProviderClients>> {
    if let Some(clients) = ntex::rt::get_item::<Rc<WorkerClients>>() {
        return clients.cache.clone();
    }
    let cache = Rc::<RefCell<ProviderClients>>::default();
    // ntex pools need a live reactor to close idle connections. Runtime task
    // cancellation drops this guard before the arbiter releases its values.
    let guard = ClientCacheLifetime(cache.clone());
    let lifetime = ntex::rt::spawn(async move {
        let _guard = guard;
        std::future::pending::<()>().await;
    });
    ntex::rt::set_item(Rc::new(WorkerClients {
        cache: cache.clone(),
        _lifetime: lifetime,
    }));
    cache
}

pub(crate) async fn standard_client(uri: &Uri) -> Result<Client, HttpError> {
    let plain = uri.scheme_str() == Some("http");
    let clients = worker_clients();
    let mut clients = clients.borrow_mut();
    let cache = if plain {
        &mut clients.http
    } else {
        &mut clients.https
    };
    if let Some(client) = cache {
        return Ok(client.clone());
    }
    let builder = if plain {
        Client::builder()
    } else {
        connector()?
    };
    let client = provider_client(builder, "provider")?;
    *cache = Some(client.clone());
    Ok(client)
}

pub(crate) async fn approved_client(
    host: &str,
    port: u16,
    proxy: SocketAddr,
) -> Result<Client, HttpError> {
    const LIMIT: usize = 16;
    let key = ApprovedDestination {
        host: bare_host(host),
        port,
        proxy,
    };
    let clients = worker_clients();
    let mut clients = clients.borrow_mut();
    let cache = &mut clients.approved;
    if let Some((_, client)) = cache.iter().find(|(destination, _)| destination == &key) {
        return Ok(client.clone());
    }
    let client = provider_client(approved_connector(host, port, proxy)?, "provider-approved")?;
    if cache.len() == LIMIT {
        cache.pop_front();
    }
    cache.push_back((key, client.clone()));
    Ok(client)
}

fn provider_client(builder: ClientBuilder, name: &'static str) -> Result<Client, HttpError> {
    let config = ClientConfig::new()
        .set_header("User-Agent", concat!("ocg/", env!("CARGO_PKG_VERSION")))
        .map_err(|_| HttpError {
            message: "invalid user agent".to_owned(),
        })?
        .set_h1_connection_limit(0)
        .set_h2_connection_limit(0)
        .disable_timeout()
        .set_response_payload_timeout(Millis::ZERO);
    Ok(builder.build(
        ntex::SharedCfg::new(name)
            .add(config)
            .add(ntex_h2::ServiceConfig::new().set_ping_timeout(Seconds::ZERO)),
    ))
}

pub(crate) async fn release_client() -> Result<Client, HttpError> {
    let config = ClientConfig::new()
        .set_header("User-Agent", concat!("ocg/", env!("CARGO_PKG_VERSION")))
        .map_err(|_| HttpError {
            message: "invalid user agent".to_owned(),
        })?
        .set_response_timeout(Millis(30_000))
        .set_response_payload_timeout(Millis(30_000));
    Ok(connector()?.build(ntex::SharedCfg::new("release").add(config)))
}

pub(crate) async fn web_client(
    timeout: Duration,
    non_public: Arc<AtomicBool>,
) -> Result<Client, HttpError> {
    let config = ClientConfig::new()
        .set_header("User-Agent", concat!("ocg/", env!("CARGO_PKG_VERSION")))
        .map_err(|_| HttpError {
            message: "invalid user agent".to_owned(),
        })?
        .set_response_timeout(Millis(timeout.as_millis().min(u128::from(u32::MAX)) as u32))
        .set_response_payload_timeout(Millis::ZERO);
    Ok(web_connector(non_public)?.build(
        ntex::SharedCfg::new("web")
            .add(config)
            .add(ntex_h2::ServiceConfig::new().set_ping_timeout(Seconds::ZERO)),
    ))
}

struct Proxy {
    uri: Uri,
    authorization: Option<HeaderValue>,
    exclusions: Vec<Exclusion>,
}

struct Exclusion {
    host: String,
    port: Option<u16>,
}

impl Proxy {
    fn parse(url: &str, exclusions: &str) -> Result<Self, String> {
        let invalid =
            || "provider proxy must be an http:// URL with a host and valid port".to_owned();
        let (scheme, rest) = url.split_once("://").ok_or_else(invalid)?;
        if scheme != "http" {
            return Err("provider proxy refused: only http:// proxies are supported (including HTTPS via CONNECT)".to_owned());
        }
        let rest = rest.strip_suffix('/').unwrap_or(rest);
        let (credentials, authority) = rest
            .rsplit_once('@')
            .map_or((None, rest), |(credentials, host)| {
                (Some(credentials), host)
            });
        let uri: Uri = format!("http://{authority}")
            .parse()
            .map_err(|_| invalid())?;
        if uri.host().is_none_or(str::is_empty)
            || uri
                .authority()
                .is_none_or(|value| value.as_str() != authority)
            || uri.port().is_some_and(|port| port.as_u16() == 0)
        {
            return Err(invalid());
        }
        let authorization = credentials
            .map(|credentials| {
                let decoded = decode_credentials(credentials).ok_or_else(invalid)?;
                let decoded = if decoded.contains(':') {
                    decoded
                } else {
                    format!("{decoded}:")
                };
                let mut header =
                    HeaderValue::try_from(format!("Basic {}", STANDARD.encode(decoded)))
                        .map_err(|_| invalid())?;
                header.set_sensitive(true);
                Ok::<_, String>(header)
            })
            .transpose()?;
        Ok(Self {
            uri,
            authorization,
            exclusions: exclusions.split(',').filter_map(parse_exclusion).collect(),
        })
    }

    fn bypasses(&self, host: &str, port: u16) -> bool {
        let host = bare_host(host);
        self.exclusions.iter().any(|exclusion| {
            exclusion.port.is_none_or(|only| only == port)
                && (exclusion.host == "*"
                    || host == exclusion.host
                    || host
                        .strip_suffix(&exclusion.host)
                        .is_some_and(|prefix| prefix.ends_with('.')))
        })
    }
}

fn parse_exclusion(value: &str) -> Option<Exclusion> {
    let value = value
        .trim()
        .trim_start_matches('.')
        .trim_end_matches('.')
        .to_ascii_lowercase();
    if value.is_empty() {
        return None;
    }
    let (host, port) = if let Some(rest) = value.strip_prefix('[') {
        let (host, rest) = rest.split_once(']')?;
        let port = match rest {
            "" => None,
            rest => Some(rest.strip_prefix(':')?.parse().ok()?),
        };
        (host, port)
    } else if value.matches(':').count() == 1 {
        let (host, port) = value.split_once(':')?;
        (host, Some(port.parse().ok()?))
    } else {
        (value.as_str(), None)
    };
    (!host.is_empty()).then(|| Exclusion {
        host: host.to_owned(),
        port,
    })
}

pub(crate) fn bare_host(host: &str) -> String {
    let host = host.trim();
    let host = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host);
    host.trim_end_matches('.').to_ascii_lowercase()
}

fn tunnel_tls() -> Arc<rustls::ClientConfig> {
    static TLS: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    TLS.get_or_init(|| {
        let roots =
            rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let mut tls = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Arc::new(tls)
    })
    .clone()
}

fn decode_credentials(value: &str) -> Option<String> {
    let mut bytes = value.bytes();
    let mut decoded = Vec::new();
    while let Some(byte) = bytes.next() {
        decoded.push(if byte == b'%' {
            let high = char::from(bytes.next()?).to_digit(16)?;
            let low = char::from(bytes.next()?).to_digit(16)?;
            (high * 16 + low) as u8
        } else {
            byte
        });
    }
    String::from_utf8(decoded).ok()
}

fn load() -> Result<Option<Proxy>, String> {
    load_from(|name| std::env::var_os(name), system_proxy)
}

fn load_from(
    lookup: impl Fn(&str) -> Option<OsString>,
    system: impl FnOnce() -> Result<Option<String>, String>,
) -> Result<Option<Proxy>, String> {
    let proxy = ["HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"]
        .into_iter()
        .find_map(|name| lookup(name).filter(|value| !value.is_empty()))
        .map(|value| {
            value
                .into_string()
                .map_err(|_| "provider proxy is not valid UTF-8".to_owned())
        })
        .transpose()?;
    let proxy = match proxy {
        Some(proxy) => Some(proxy),
        None => system()?,
    };
    let exclusions = ["NO_PROXY", "no_proxy"]
        .into_iter()
        .filter_map(|name| lookup(name).filter(|value| !value.is_empty()))
        .find_map(|value| value.into_string().ok())
        .unwrap_or_default();
    proxy
        .map(|proxy| Proxy::parse(&proxy, &exclusions))
        .transpose()
}

#[cfg(target_os = "macos")]
fn system_proxy() -> Result<Option<String>, String> {
    let output = std::process::Command::new("/usr/sbin/scutil")
        .arg("--proxy")
        .output()
        .map_err(|_| "could not read the macOS HTTPS proxy".to_owned())?;
    if !output.status.success() {
        return Err("could not read the macOS HTTPS proxy".to_owned());
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let field = |name: &str| {
        text.lines()
            .filter_map(|line| line.trim().split_once(" : "))
            .find_map(|(key, value)| (key == name).then_some(value))
    };
    if field("HTTPSEnable") != Some("1") {
        return Ok(None);
    }
    match (field("HTTPSProxy"), field("HTTPSPort")) {
        (Some(host), Some(port)) => Ok(Some(format!("http://{host}:{port}"))),
        _ => Err("macOS HTTPS proxy is enabled but has no host or port".to_owned()),
    }
}

#[cfg(not(target_os = "macos"))]
fn system_proxy() -> Result<Option<String>, String> {
    Ok(None)
}

pub(crate) fn initialize() -> Result<(), String> {
    match PROXY.get_or_init(load) {
        Ok(_) => Ok(()),
        Err(error) => {
            eprintln!("{error}");
            Err(error.clone())
        }
    }
}

pub(crate) fn log_configuration() {
    if let Some(Ok(Some(proxy))) = PROXY.get() {
        log::info!(
            "provider HTTPS proxy: {}:{}",
            proxy.uri.host().unwrap_or_default(),
            proxy.uri.port_u16().unwrap_or(80)
        );
    }
}

async fn wrap_tls(
    io: Io,
    host: &str,
    tls: Arc<rustls::ClientConfig>,
) -> Result<IoBoxed, ConnectError> {
    let name = rustls::pki_types::ServerName::try_from(host.trim_matches(['[', ']']).to_owned())
        .map_err(|_| ConnectError::InvalidInput)?;
    ntex::connect::rustls::TlsClientFilter::create(io, tls, name)
        .await
        .map(IoBoxed::from)
        .map_err(ConnectError::from)
}

async fn open_proxy_io(
    proxy: &Proxy,
    request: Connect<Uri>,
    default_port: u16,
    call: impl AsyncFnOnce(Connect<Uri>) -> Result<Io, ConnectError>,
) -> Result<(Io, String), ConnectError> {
    let target = request.get_ref().clone();
    let host = target.host().ok_or(ConnectError::InvalidInput)?.to_owned();
    let port = target.port_u16().unwrap_or(default_port);
    let tunnel = !proxy.bypasses(&host, port);
    let io = call(if tunnel {
        Connect::new(proxy.uri.clone())
    } else {
        request
    })
    .await?;
    if tunnel {
        connect_tunnel_with_timeout(
            &io,
            &host,
            port,
            proxy.authorization.as_ref(),
            TUNNEL_TIMEOUT,
        )
        .await?;
    }
    Ok((io, host))
}

fn connector() -> Result<ClientBuilder, HttpError> {
    let proxy = PROXY
        .get_or_init(load)
        .as_ref()
        .map_err(|message| HttpError {
            message: message.clone(),
        })?;
    let Some(proxy) = proxy else {
        return Ok(Client::builder()
            .secure_connector(ntex::connect::rustls::TlsConnector::from(tunnel_tls())));
    };
    let tls = tunnel_tls();
    Ok(Client::builder()
        .connector(apply_fn(
            TcpConnector::<Uri>::new(),
            async move |request: Connect<Uri>, service| {
                open_proxy_io(proxy, request, 80, |req| async {
                    service.call(req).await.map_err(|error| error.into_error())
                })
                .await
                .map(|(io, _)| io)
                .map_err(ntex::Error::from_err)
            },
        ))
        .secure_connector(apply_fn(
            TcpConnector::<Uri>::new(),
            async move |request: Connect<Uri>, service| {
                let result: Result<IoBoxed, ConnectError> = async {
                    let (io, host) = open_proxy_io(proxy, request, 443, |req| async {
                        service.call(req).await.map_err(|error| error.into_error())
                    })
                    .await?;
                    wrap_tls(io, &host, tls.clone()).await
                }
                .await;
                result.map_err(ntex::Error::from_err)
            },
        )))
}

fn approved_connector(
    host: &str,
    port: u16,
    proxy: SocketAddr,
) -> Result<ClientBuilder, HttpError> {
    let tls = tunnel_tls();
    let approved = Arc::new((bare_host(host), port));
    let addr = proxy;
    let proxy: Uri = format!("http://{addr}").parse().map_err(|_| HttpError {
        message: "the trusted proxy address is not usable".to_owned(),
    })?;
    Ok(Client::builder()
        .connector(apply_fn(
            TcpConnector::<Uri>::new(),
            async move |_request: Connect<Uri>, _service| {
                Err::<Io, _>(ntex::Error::from_err(ConnectError::InvalidInput))
            },
        ))
        .secure_connector(apply_fn(
            TcpConnector::<Uri>::new(),
            async move |request: Connect<Uri>, service| {
                let result: Result<IoBoxed, ConnectError> = async {
                    let target = request.get_ref().clone();
                    let host = target.host().ok_or(ConnectError::InvalidInput)?;
                    let port = target.port_u16().unwrap_or(443);
                    if bare_host(host) != approved.0 || port != approved.1 {
                        return Err(ConnectError::InvalidInput);
                    }
                    let io = service
                        .call(Connect::new(proxy.clone()).set_addrs(vec![addr]))
                        .await
                        .map_err(|error| error.into_error())?;
                    connect_tunnel_with_timeout(&io, host, port, None, TUNNEL_TIMEOUT).await?;
                    wrap_tls(io, host, tls.clone()).await
                }
                .await;
                result.map_err(ntex::Error::from_err)
            },
        )))
}

async fn open_web_io(
    proxy: Option<&Proxy>,
    request: Connect<Uri>,
    default_port: u16,
    non_public: &Arc<AtomicBool>,
    call: impl AsyncFnOnce(Connect<Uri>) -> Result<Io, ConnectError>,
) -> Result<(Io, String), ConnectError> {
    let target = request.get_ref().clone();
    let host = target.host().ok_or(ConnectError::InvalidInput)?.to_owned();
    let port = target.port_u16().unwrap_or(default_port);
    let tunnel = proxy.is_some_and(|proxy| !proxy.bypasses(&host, port));
    let io = if let (true, Some(proxy)) = (tunnel, proxy) {
        check_proxied_web_target(&host, port, non_public).await?;
        let io = call(Connect::new(proxy.uri.clone())).await?;
        connect_tunnel_with_timeout(
            &io,
            &host,
            port,
            proxy.authorization.as_ref(),
            TUNNEL_TIMEOUT,
        )
        .await?;
        io
    } else {
        let addrs = resolve_direct_web_target(&host, port, non_public).await?;
        call(request.set_addrs(addrs)).await?
    };
    Ok((io, host))
}

fn web_connector(non_public: Arc<AtomicBool>) -> Result<ClientBuilder, HttpError> {
    let proxy = PROXY
        .get_or_init(load)
        .as_ref()
        .map_err(|message| HttpError {
            message: message.clone(),
        })?;
    let tls = tunnel_tls();
    let http_non_public = non_public.clone();
    Ok(Client::builder()
        .connector(apply_fn(
            TcpConnector::<Uri>::new(),
            async move |request: Connect<Uri>, service| {
                open_web_io(proxy.as_ref(), request, 80, &http_non_public, |req| async {
                    service.call(req).await.map_err(|error| error.into_error())
                })
                .await
                .map(|(io, _)| io)
                .map_err(ntex::Error::from_err)
            },
        ))
        .secure_connector(apply_fn(
            TcpConnector::<Uri>::new(),
            async move |request: Connect<Uri>, service| {
                let result: Result<IoBoxed, ConnectError> = async {
                    let (io, host) =
                        open_web_io(proxy.as_ref(), request, 443, &non_public, |req| async {
                            service.call(req).await.map_err(|error| error.into_error())
                        })
                        .await?;
                    wrap_tls(io, &host, tls.clone()).await
                }
                .await;
                result.map_err(ntex::Error::from_err)
            },
        )))
}

async fn resolve_direct_web_target(
    host: &str,
    port: u16,
    non_public: &Arc<AtomicBool>,
) -> Result<Vec<SocketAddr>, ConnectError> {
    if is_non_public_host_literal(host) {
        non_public.store(true, Ordering::SeqCst);
        return Err(ConnectError::Unresolved);
    }
    let lookup_host = host.trim_matches(['[', ']']).to_owned();
    let resolved = ntex::rt::spawn_blocking(move || (lookup_host.as_str(), port).to_socket_addrs())
        .await
        .map_err(|_| ConnectError::Unresolved)?
        .map_err(|_| ConnectError::Unresolved)?;
    let addrs: Vec<SocketAddr> = resolved.collect();
    if addrs.is_empty() {
        return Err(ConnectError::Unresolved);
    }
    if addrs.iter().any(|addr| !is_public_ip(addr.ip())) {
        non_public.store(true, Ordering::SeqCst);
        return Err(ConnectError::Unresolved);
    }
    Ok(addrs)
}

async fn check_proxied_web_target(
    host: &str,
    port: u16,
    non_public: &Arc<AtomicBool>,
) -> Result<(), ConnectError> {
    if is_non_public_host_literal(host) {
        non_public.store(true, Ordering::SeqCst);
        return Err(ConnectError::Unresolved);
    }
    let lookup_host = host.trim_matches(['[', ']']).to_owned();
    if let Ok(Ok(addrs)) =
        ntex::rt::spawn_blocking(move || (lookup_host.as_str(), port).to_socket_addrs()).await
        && addrs.into_iter().any(|addr| !is_public_ip(addr.ip()))
    {
        non_public.store(true, Ordering::SeqCst);
        return Err(ConnectError::Unresolved);
    }
    Ok(())
}

pub(crate) fn host_may_be_external(host: &str) -> bool {
    !is_non_public_host_literal(host)
}

fn is_non_public_host_literal(host: &str) -> bool {
    let bare = bare_host(host);
    if bare == "localhost" || bare.ends_with(".localhost") {
        return true;
    }
    let unzoned = bare.split_once('%').map_or(bare.as_str(), |(ip, _)| ip);
    if let Ok(ipv6) = unzoned.parse::<Ipv6Addr>() {
        return !is_public_ipv6(ipv6)
            || embedded_ipv4(ipv6.segments()).is_some_and(is_fake_ip_ipv4);
    }
    if host.trim().starts_with('[') {
        return true;
    }
    if let Some(ipv4) = parse_inet_aton(&bare) {
        return !is_public_ipv4(ipv4) || is_fake_ip_ipv4(ipv4);
    }
    !bare.contains('.')
        || [
            ".internal",
            ".local",
            ".lan",
            ".home.arpa",
            ".corp",
            ".intranet",
        ]
        .iter()
        .any(|suffix| bare.ends_with(suffix))
}

fn parse_inet_aton_part(part: &str) -> Option<u32> {
    if part.is_empty() || part.starts_with('+') || part.starts_with('-') {
        return None;
    }
    if let Some(hex) = part.strip_prefix("0x").or_else(|| part.strip_prefix("0X")) {
        u32::from_str_radix(hex, 16).ok()
    } else if part.len() > 1 && part.starts_with('0') {
        u32::from_str_radix(part, 8).ok()
    } else {
        part.parse::<u32>().ok()
    }
}

fn parse_inet_aton(host: &str) -> Option<Ipv4Addr> {
    let parts: Vec<&str> = host.split('.').collect();
    if parts.is_empty() || parts.len() > 4 {
        return None;
    }
    let mut values = Vec::with_capacity(parts.len());
    for part in parts {
        values.push(parse_inet_aton_part(part)?);
    }
    let address = match values.as_slice() {
        [a] => *a,
        [a, b] if *a <= 0xff && *b <= 0x00ff_ffff => (*a << 24) | *b,
        [a, b, c] if *a <= 0xff && *b <= 0xff && *c <= 0xffff => (*a << 24) | (*b << 16) | *c,
        [a, b, c, d] if *a <= 0xff && *b <= 0xff && *c <= 0xff && *d <= 0xff => {
            (*a << 24) | (*b << 16) | (*c << 8) | *d
        }
        _ => return None,
    };
    Some(Ipv4Addr::from(address))
}

fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_public_ipv4(v4),
        IpAddr::V6(v6) => is_public_ipv6(v6),
    }
}

fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    let [a, b, c, d] = ip.octets();
    !(a == 0
        || a == 10
        || (a == 100 && (b & 0xc0) == 64)
        || a == 127
        || (a == 169 && b == 254)
        || (a == 172 && (b & 0xf0) == 16)
        || (a == 192 && b == 0 && (c == 0 || c == 2))
        || (a == 192 && b == 168)
        || (a == 198 && b == 51 && c == 100)
        || (a == 203 && b == 0 && c == 113)
        || (a & 0xf0) == 224
        || (a & 0xf0) == 240
        || (a == 255 && b == 255 && c == 255 && d == 255))
}

fn embedded_ipv4(s: [u16; 8]) -> Option<Ipv4Addr> {
    let from_tail = || Ipv4Addr::new((s[6] >> 8) as u8, s[6] as u8, (s[7] >> 8) as u8, s[7] as u8);
    if s[0..6] == [0, 0, 0, 0, 0, 0xffff]
        || s[0..6] == [0x0064, 0xff9b, 0, 0, 0, 0]
        || s[0..6] == [0, 0, 0, 0, 0xffff, 0]
        || s[0..6] == [0; 6]
    {
        Some(from_tail())
    } else if s[0] == 0x2002 {
        Some(Ipv4Addr::new(
            (s[1] >> 8) as u8,
            s[1] as u8,
            (s[2] >> 8) as u8,
            s[2] as u8,
        ))
    } else {
        None
    }
}

fn is_fake_ip_ipv4(ip: Ipv4Addr) -> bool {
    let [a, b, _, _] = ip.octets();
    a == 198 && (b & 0xfe) == 18
}

fn is_public_ipv6(ip: Ipv6Addr) -> bool {
    let s = ip.segments();
    if s[0] == 0x0064 && s[1] == 0xff9b && s[2] == 1 {
        return false;
    }
    let embedded_v4 = embedded_ipv4(s);
    if let Some(v4) = embedded_v4 {
        return is_public_ipv4(v4);
    }
    !(s == [0, 0, 0, 0, 0, 0, 0, 0]
        || s == [0, 0, 0, 0, 0, 0, 0, 1]
        || (s[0] & 0xfe00) == 0xfc00
        || (s[0] & 0xffc0) == 0xfe80
        || (s[0] & 0xffc0) == 0xfec0
        || (s[0] & 0xff00) == 0xff00
        || s[0..4] == [0x0100, 0, 0, 0]
        || (s[0] == 0x2001 && s[1] == 0x0db8)
        || (s[0] == 0x2001 && (s[1] & 0xfe00) == 0))
}

async fn connect_tunnel_with_timeout(
    io: &Io,
    host: &str,
    port: u16,
    authorization: Option<&HeaderValue>,
    timeout: Duration,
) -> io::Result<()> {
    match ntex::time::timeout(timeout, connect_tunnel(io, host, port, authorization)).await {
        Ok(result) => result,
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "provider proxy CONNECT timed out",
        )),
    }
}

async fn connect_tunnel(
    io: &Io,
    host: &str,
    port: u16,
    authorization: Option<&HeaderValue>,
) -> io::Result<()> {
    let authority = format!("{host}:{port}");
    io.with_write_src(|buffer| {
        buffer.extend_from_slice(
            format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n").as_bytes(),
        );
        if let Some(authorization) = authorization {
            buffer.extend_from_slice(b"Proxy-Authorization: ");
            buffer.extend_from_slice(authorization.as_bytes());
            buffer.extend_from_slice(b"\r\n");
        }
        buffer.extend_from_slice(b"\r\n");
    })?;
    io.flush(true).await?;
    let mut head = Vec::new();
    while head.len() < 16 * 1024 {
        let mut byte = [0];
        io.read_exact(&mut byte).await?;
        head.push(byte[0]);
        if head.ends_with(b"\r\n\r\n") {
            let status = std::str::from_utf8(&head).ok().and_then(|head| {
                let mut words = head.lines().next()?.split_whitespace();
                matches!(words.next()?, "HTTP/1.1" | "HTTP/1.0").then_some(())?;
                words.next()?.parse::<u16>().ok()
            });
            return if status.is_some_and(|status| (200..300).contains(&status)) {
                Ok(())
            } else {
                Err(io::Error::other("provider proxy refused CONNECT"))
            };
        }
    }
    Err(io::Error::other(
        "provider proxy CONNECT response exceeded its limit",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};

    #[ntex::test]
    async fn proxy_connect_preserves_bytes_after_response_headers() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                let mut byte = [0];
                stream.read_exact(&mut byte).unwrap();
                request.push(byte[0]);
            }
            stream
                .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\nnext")
                .unwrap();
            request
        });
        let stream = ntex::rt::spawn_blocking(move || TcpStream::connect(address))
            .await
            .unwrap()
            .unwrap();
        let io =
            ntex::rt::from_tcp_stream(stream, ntex::SharedCfg::new("test-proxy").into()).unwrap();
        let authorization = HeaderValue::from_static("Basic dXNlcjpwYXNz");
        connect_tunnel(&io, "example.com", 443, Some(&authorization))
            .await
            .unwrap();
        let mut next = [0; 4];
        io.read_exact(&mut next).await.unwrap();
        assert_eq!(&next, b"next");
        let request = ntex::rt::spawn_blocking(move || server.join())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(request, b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\nProxy-Authorization: Basic dXNlcjpwYXNz\r\n\r\n");
    }

    #[ntex::test]
    async fn web_client_rejects_loopback_before_connecting() {
        let non_public = Arc::new(AtomicBool::new(false));
        let client = web_client(Duration::from_secs(2), non_public.clone())
            .await
            .unwrap();
        assert!(client.get("http://127.0.0.1:1/").send().await.is_err());
        assert!(non_public.load(Ordering::SeqCst));
    }

    #[ntex::test]
    async fn approved_client_rejects_plain_http() {
        let client = approved_client("example.com", 443, "127.0.0.1:1".parse().unwrap())
            .await
            .unwrap();
        assert!(client.get("http://example.com/").send().await.is_err());
    }

    #[test]
    fn proxy_and_host_validation_remain_strict() {
        assert!(Proxy::parse("http://user:pass@127.0.0.1:8080", "localhost").is_ok());
        assert!(Proxy::parse("https://127.0.0.1:8080", "").is_err());
        assert!(Proxy::parse("http://127.0.0.1:8080/path", "").is_err());
        assert!(is_non_public_host_literal("127.0.0.1"));
        assert!(is_non_public_host_literal("[::1]"));
    }
}
