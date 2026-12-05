use crate::{
    error::{Error, UPnPError},
    find_in_xml,
    scpd::SCPD,
    utils::{self, HttpResponseExt},
    Result,
};

use bytes::Bytes;
#[cfg(feature = "subscribe")]
use futures_core::stream::Stream;
#[cfg(feature = "subscribe")]
use genawaiter::sync::{Co, Gen};
use http_body_util::Empty;
use hyper_util::{client::legacy::Client, rt::TokioExecutor};
use std::time::Duration;
#[cfg(feature = "subscribe")]
use tokio::{net::TcpListener, time::Instant};

use http::{uri::PathAndQuery, Request, Uri};
use roxmltree::{Document, Node};
use ssdp_client::URN;

use std::collections::HashMap;
use utils::HyperBodyExt;

/// A UPnP Service is the description of endpoints on a device for performing actions and reading
/// the service definition.
/// For a list of actions and state variables the service provides, take a look at [`scpd`](struct.Service.html#method.scpd).
#[derive(Debug, Clone)]
pub struct Service {
    service_type: URN,
    service_id: String,
    scpd_endpoint: PathAndQuery,
    control_endpoint: PathAndQuery,
    event_sub_endpoint: PathAndQuery,
}

impl Service {
    pub(crate) fn from_xml(node: Node<'_, '_>) -> Result<Self> {
        #[allow(non_snake_case)]
        let (service_type, service_id, scpd_endpoint, control_endpoint, event_sub_endpoint) =
            find_in_xml! { node => serviceType, serviceId, SCPDURL, controlURL, eventSubURL };

        Ok(Self {
            service_type: utils::parse_node_text(service_type)?,
            service_id: utils::parse_node_text(service_id)?,
            scpd_endpoint: utils::parse_node_text(scpd_endpoint)?,
            control_endpoint: utils::parse_node_text(control_endpoint)?,
            event_sub_endpoint: utils::parse_node_text(event_sub_endpoint)?,
        })
    }

    /// Returns the [URN](ssdp_client::URN) of this service.
    pub fn service_type(&self) -> &URN {
        &self.service_type
    }

    /// Returns the `Service Identifier`.
    pub fn service_id(&self) -> &str {
        &self.service_id
    }

    pub(crate) fn control_url(&self, url: &Uri) -> Uri {
        replace_url_path(url, &self.control_endpoint)
    }
    pub(crate) fn scpd_url(&self, url: &Uri) -> Uri {
        replace_url_path(url, &self.scpd_endpoint)
    }
    pub(crate) fn event_sub_url(&self, url: &Uri) -> Uri {
        replace_url_path(url, &self.event_sub_endpoint)
    }

    /// Fetches the [`SCPD`](scpd/struct.SCPD.html) of this service.
    pub async fn scpd(&self, url: &Uri) -> Result<SCPD> {
        SCPD::from_url(&self.scpd_url(url), self.service_type().clone()).await
    }

    /// Execute some UPnP Action on this service, with its arguments as name/value pairs.
    ///
    /// Like [`action`](Service::action), but the values are escaped for XML, so they may
    /// contain `<`, `&` or quotes; e.g. the DIDL-Lite metadata of `SetAVTransportURI`.
    /// Argument names must be plain XML names (letters, digits, `_`, `-`, `.`; not
    /// starting with a digit, `-` or `.`), as all UPnP argument names are.
    ///
    /// # Example usage:
    ///
    /// ```rust,no_run
    /// # async fn av_transport_example(device: rupnp::Device) -> Result<(), rupnp::Error> {
    /// use rupnp::ssdp::URN;
    ///
    /// let urn = URN::service("schemas-upnp-org", "AVTransport", 1);
    /// let service = device.find_service(&urn).expect("service exists");
    ///
    /// let metadata = r#"<DIDL-Lite xmlns="urn:schemas-upnp-org:metadata-1-0/DIDL-Lite/">…</DIDL-Lite>"#;
    /// service
    ///     .action_with_args(
    ///         device.url(),
    ///         "SetAVTransportURI",
    ///         [
    ///             ("InstanceID", "0"),
    ///             ("CurrentURI", "http://192.168.1.10/a.flac?x=1&y=2"),
    ///             ("CurrentURIMetaData", metadata),
    ///         ],
    ///     )
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn action_with_args<'a>(
        &self,
        url: &Uri,
        action: &str,
        args: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<HashMap<String, String>> {
        let payload = args_to_xml(args)?;
        self.action(url, action, &payload).await
    }

    /// Execute some UPnP Action on this service.
    /// The URL is usually obtained by the device this service was found on.
    /// The payload is xml-formatted data; values in it must be escaped by the caller
    /// (see [`action_with_args`](Service::action_with_args), which does that).
    ///
    /// # Example usage:
    ///
    /// ```rust,no_run
    /// # use ssdp_client::URN;
    /// # async fn rendering_control_example() -> Result<(), rupnp::Error> {
    /// # let some_url = unimplemented!();
    /// use rupnp::ssdp::URN;
    /// use rupnp::Device;
    ///
    /// let urn = URN::service("schemas-upnp-org", "RenderingControl", 1);
    ///
    /// let device = Device::from_url( some_url ).await?;
    /// let service = device.find_service(&urn)
    ///     .expect("service exists");
    ///
    /// let args = "<InstanceID>0</InstanceID><Channel>Master</Channel>";
    /// let response = service.action(device.url(), "GetVolume", args).await?;
    ///
    /// let volume = response
    ///     .get("CurrentVolume")
    ///     .expect("exists");
    ///
    /// println!("Volume: {}", volume);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn action(
        &self,
        url: &Uri,
        action: &str,
        payload: &str,
    ) -> Result<HashMap<String, String>> {
        let body = format!(
            r#"
            <s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"
                s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/">
                <s:Body>
                    <u:{action} xmlns:u="{service}">
                        {payload}
                    </u:{action}>
                </s:Body>
            </s:Envelope>"#,
            service = &self.service_type,
            action = action,
            payload = payload
        );

        let soap_action = format!("\"{}#{}\"", &self.service_type, action);

        let request = Request::post(self.control_url(url))
            .header("CONTENT-TYPE", "text/xml; charset=\"utf-8\"")
            .header("SOAPAction", soap_action)
            .body(body)
            .expect("infallible");
        let response = Client::builder(TokioExecutor::new())
            .build_http()
            .request(request)
            .await?;
        let status = response.status();
        let doc = response.into_body().bytes().await?;
        if status != 200 {
            // Devices report a failed action as `500 Internal Server Error` with a SOAP
            // fault that carries the UPnP error code (UDA 1.1, 3.2.2); return that.
            return Err(fault_of(&doc)
                .map(Error::from)
                .unwrap_or(Error::HttpErrorCode(status)));
        }
        let doc = std::str::from_utf8(&doc)?;

        let document = Document::parse(doc)?;
        let response = utils::find_root(&document, "Body", "UPnP Response")?
            .first_element_child()
            .ok_or_else(|| {
                Error::XmlMissingElement("Body".to_string(), format!("{action}Response"))
            })?;

        if response.tag_name().name().eq_ignore_ascii_case("Fault") {
            return Err(UPnPError::from_fault_node(response)?.into());
        }

        let values: HashMap<_, _> = response
            .children()
            .filter(Node::is_element)
            .filter_map(|node| -> Option<(String, String)> {
                node.text()
                    .map(|text| (node.tag_name().name().to_string(), text.to_string()))
            })
            .collect();

        Ok(values)
    }

    #[cfg(feature = "subscribe")]
    async fn make_subscribe_request(
        &self,
        url: &Uri,
        callback: &str,
        timeout_secs: u32,
    ) -> Result<(String, Option<Duration>)> {
        use bytes::Bytes;
        use http_body_util::Empty;

        let req = Request::builder()
            .uri(self.event_sub_url(url))
            .method("SUBSCRIBE")
            .header("CALLBACK", format!("<{callback}>"))
            .header("NT", "upnp:event")
            .header("TIMEOUT", format!("Second-{timeout_secs}"))
            .body(Empty::<Bytes>::new())
            .expect("infallible");

        let response = Client::builder(TokioExecutor::new())
            .build_http()
            .request(req)
            .await?
            .err_if_not_200()?;

        let sid = response
            .headers()
            .get("sid")
            .ok_or_else(|| Error::ParseError("missing http header `SID`"))?
            .to_str()
            .map_err(|_| Error::ParseError("SID header contained non-visible ASCII bytes"))?
            .to_string();
        let granted = granted_timeout(response.headers(), timeout_secs);

        Ok((sid, granted))
    }

    /// Subscribe for state variable changes.
    ///
    /// It returns the SID which can be used to unsubscribe to the service and a stream of
    /// responses.
    ///
    /// Each response is a [HashMap](std::collections::HashMap) of the state variables.
    /// [`subscribe_events`](Service::subscribe_events) also gives each event's `SID` and
    /// `SEQ`, which tell lost events.
    ///
    /// # Example usage:
    /// ```rust,no_run
    /// # use futures::prelude::*;
    /// # async fn subscribe_example() -> Result<(), rupnp::Error> {
    /// # let device: rupnp::Device = unimplemented!();
    /// # let service: rupnp::Service = unimplemented!();
    /// let (_sid, stream) = service.subscribe(device.url(), 300).await?;
    ///
    /// while let Some(state_vars) = stream.try_next().await? {
    ///     for (key, value) in state_vars {
    ///         println!("{} => {}", key, value);
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(feature = "subscribe")]
    pub async fn subscribe(
        &self,
        url: &Uri,
        timeout_secs: u32,
    ) -> Result<(String, impl Stream<Item = Result<HashMap<String, String>>>)> {
        use futures_util::TryStreamExt;

        let (listener, callback) = event_listener(url).await?;
        let (sid, _) = self
            .make_subscribe_request(url, &callback, timeout_secs)
            .await?;
        let events = Gen::new(move |co: Co<Result<_>>| subscribe_stream(listener, None, co));
        Ok((sid, events.map_ok(|event| event.variables)))
    }

    /// Subscribe for state variable changes, with each event's `SID` and `SEQ`.
    ///
    /// Like [`subscribe`](Service::subscribe), but the stream yields [`Event`]s. Their
    /// `seq` tells lost events: the device counts its events from 0, so a gap means
    /// that one or more didn't arrive (and the state may have to be read again with an
    /// action, e.g. `GetTransportInfo`).
    ///
    /// The stream also keeps the subscription alive: while it is polled, it renews the
    /// subscription at half the timeout the device granted (devices may grant less than
    /// `timeout_secs`). If a renewal fails, the stream yields the error and renews no
    /// more; subscribe again then (a `412 Precondition Failed` means the device has
    /// already dropped the subscription). Without polling, nothing is renewed.
    ///
    /// # Example usage:
    /// ```rust,no_run
    /// # use futures::prelude::*;
    /// # async fn subscribe_example() -> Result<(), rupnp::Error> {
    /// # let device: rupnp::Device = unimplemented!();
    /// # let service: rupnp::Service = unimplemented!();
    /// let (_sid, stream) = service.subscribe_events(device.url(), 300).await?;
    ///
    /// while let Some(event) = stream.try_next().await? {
    ///     println!("event {:?} of {}: {:?}", event.seq, event.sid, event.variables);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(feature = "subscribe")]
    pub async fn subscribe_events(
        &self,
        url: &Uri,
        timeout_secs: u32,
    ) -> Result<(String, impl Stream<Item = Result<Event>>)> {
        let (listener, callback) = event_listener(url).await?;
        let (sid, granted) = self
            .make_subscribe_request(url, &callback, timeout_secs)
            .await?;
        let renewal = Renewal {
            service: self.clone(),
            url: url.clone(),
            sid: sid.clone(),
            timeout_secs,
            granted,
        };
        let stream =
            Gen::new(move |co: Co<Result<_>>| subscribe_stream(listener, Some(renewal), co));

        Ok((sid, stream))
    }

    /// Renew a subscription made with the [subscribe](struct.Service.html#method.subscribe) method.
    ///
    /// When the sid is invalid, the control point will respond with a `412 Preconditition failed`.
    pub async fn renew_subscription(&self, url: &Uri, sid: &str, timeout_secs: u32) -> Result<()> {
        self.renew(url, sid, timeout_secs).await.map(|_| ())
    }

    /// Renews a subscription and returns the timeout the device granted (`None`:
    /// infinite).
    async fn renew(&self, url: &Uri, sid: &str, timeout_secs: u32) -> Result<Option<Duration>> {
        let req = Request::builder()
            .uri(self.event_sub_url(url))
            .method("SUBSCRIBE")
            .header("SID", sid)
            .header("TIMEOUT", format!("Second-{timeout_secs}"))
            .body(Empty::<Bytes>::new())
            .expect("infallible");
        let response = Client::builder(TokioExecutor::new())
            .build_http()
            .request(req)
            .await?
            .err_if_not_200()?;

        Ok(granted_timeout(response.headers(), timeout_secs))
    }

    /// Unsubscribe from further event notifications.
    ///
    /// The SID is usually obtained by the [subscribe](struct.Service.html#method.subscribe) method.
    ///
    /// When the sid is invalid, the control point will respond with a `412 Preconditition failed`.
    pub async fn unsubscribe(&self, url: &Uri, sid: &str) -> Result<()> {
        let req = Request::builder()
            .uri(self.event_sub_url(url))
            .method("UNSUBSCRIBE")
            .header("SID", sid)
            .body(Empty::<Bytes>::new())
            .expect("infallible");

        Client::builder(TokioExecutor::new())
            .build_http()
            .request(req)
            .await?
            .err_if_not_200()?;

        Ok(())
    }
}

#[cfg(feature = "subscribe")]
fn propertyset_to_map(input: &str) -> Result<HashMap<String, String>, roxmltree::Error> {
    let doc = Document::parse(input)?;
    let hashmap: HashMap<String, String> = doc
        .root_element() // <e:propertyset />
        .children() // <e:property />
        .filter_map(|child| child.first_element_child()) // actual tag
        .filter_map(|node| {
            node.text()
                .map(|text| (node.tag_name().name().to_string(), text.to_string()))
        })
        .collect();

    Ok(hashmap)
}

/// One event notification (a GENA `NOTIFY` request) of a subscription.
#[cfg(feature = "subscribe")]
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Event {
    /// The subscription the event belongs to (its `SID` header).
    pub sid: String,
    /// The event key (its `SEQ` header): 0 for the first event of a subscription, then
    /// one more per event (after 4294967295, 1 again). `None` if the device sent none
    /// or an invalid one.
    pub seq: Option<u32>,
    /// The evented state variables and their values.
    pub variables: HashMap<String, String>,
}

/// What a subscription stream needs to renew its subscription.
#[cfg(feature = "subscribe")]
struct Renewal {
    service: Service,
    url: Uri,
    sid: String,
    timeout_secs: u32,
    /// The timeout the device granted last; `None`: infinite, never renewed.
    granted: Option<Duration>,
}

/// When to renew a subscription the device granted `granted` for: halfway, but not
/// more often than once a second.
#[cfg(feature = "subscribe")]
fn renewal_time(granted: Duration) -> Instant {
    Instant::now() + (granted / 2).max(Duration::from_secs(1))
}

/// How long a renewal may take before it counts as failed.
#[cfg(feature = "subscribe")]
const RENEWAL_TIMEOUT: Duration = Duration::from_secs(10);

/// Binds the listener for a subscription's events, on the local address the device at
/// `url` can reach, and returns it with its callback URL.
#[cfg(feature = "subscribe")]
async fn event_listener(url: &Uri) -> Result<(TcpListener, String)> {
    // The address the device reaches us at; the first private IPv4 address if the
    // route can't be found.
    let ip = match utils::local_addr_for(url).await {
        Ok(ip) => ip,
        Err(_) => std::net::IpAddr::V4(*utils::get_local_addr()?.ip()),
    };
    let listener = TcpListener::bind((ip, 0)).await?;
    let callback = format!("http://{}", listener.local_addr()?);
    Ok((listener, callback))
}

/// The timeout a device granted in its answer to a `SUBSCRIBE` (`TIMEOUT: Second-1800`
/// or `Second-infinite`); `None`: infinite. A missing or unreadable header counts as
/// the requested timeout.
fn granted_timeout(headers: &http::HeaderMap, requested_secs: u32) -> Option<Duration> {
    let requested = Some(Duration::from_secs(requested_secs.into()));
    let Some(value) = headers.get("timeout").and_then(|v| v.to_str().ok()) else {
        return requested;
    };
    let value = value.trim();
    match value.get(..7) {
        Some(prefix) if prefix.eq_ignore_ascii_case("Second-") => {
            let secs = &value[7..];
            if secs.eq_ignore_ascii_case("infinite") {
                None
            } else {
                secs.parse().ok().map(Duration::from_secs).or(requested)
            }
        }
        _ => requested,
    }
}

/// The largest event body accepted; a `LastChange` with metadata is a few kilobytes.
#[cfg(feature = "subscribe")]
const MAX_EVENT_BODY: usize = 1 << 20;

/// Serves the event notifications (GENA `NOTIFY` requests) a device sends to `listener`,
/// yielding each as an [`Event`].
///
/// Every connection is served as HTTP/1.1 (`Content-Length` or chunked bodies, several
/// requests per connection), and all connections at once, so a device that keeps one
/// open doesn't hold up the others.
#[cfg(feature = "subscribe")]
async fn subscribe_stream(
    listener: TcpListener,
    mut renewal: Option<Renewal>,
    co: Co<Result<Event>>,
) {
    use futures_util::future::{BoxFuture, FutureExt};
    use futures_util::stream::{FuturesUnordered, StreamExt};
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut connections = FuturesUnordered::new();
    // Renewals run beside the connections, so a slow device doesn't hold up events.
    let mut renewing: Option<BoxFuture<'static, Result<Option<Duration>>>> = None;
    let mut renew_at = renewal.as_ref().and_then(|r| r.granted).map(renewal_time);
    loop {
        tokio::select! {
            _ = tokio::time::sleep_until(renew_at.unwrap_or_else(Instant::now)), if renew_at.is_some() && renewing.is_none() => {
                if let Some(r) = &renewal {
                    let (service, url, sid, secs) = (r.service.clone(), r.url.clone(), r.sid.clone(), r.timeout_secs);
                    renewing = Some(async move {
                        match tokio::time::timeout(RENEWAL_TIMEOUT, service.renew(&url, &sid, secs)).await {
                            Ok(result) => result,
                            Err(_) => Err(Error::ParseError("subscription renewal timed out")),
                        }
                    }.boxed());
                }
            }
            result = async { renewing.as_mut().expect("guarded").await }, if renewing.is_some() => {
                renewing = None;
                match result {
                    Ok(granted) => {
                        if let Some(r) = renewal.as_mut() {
                            r.granted = granted;
                        }
                        renew_at = granted.map(renewal_time);
                    }
                    Err(e) => {
                        renewal = None;
                        renew_at = None;
                        co.yield_(Err(e)).await;
                    }
                }
            }
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    let tx = tx.clone();
                    let service = service_fn(move |req| handle_notify(req, tx.clone()));
                    connections.push(
                        http1::Builder::new().serve_connection(TokioIo::new(stream), service),
                    );
                }
                Err(e) => co.yield_(Err(e.into())).await,
            },
            // A connection ended (or failed: the device's problem, nothing to report).
            Some(_) = connections.next(), if !connections.is_empty() => {}
            Some(event) = rx.recv() => co.yield_(event).await,
        }
    }
}

/// Answers one `NOTIFY` request and passes its result on to the stream.
#[cfg(feature = "subscribe")]
async fn handle_notify(
    req: Request<hyper::body::Incoming>,
    tx: tokio::sync::mpsc::UnboundedSender<Result<Event>>,
) -> Result<hyper::Response<Empty<Bytes>>, std::convert::Infallible> {
    let status = match parse_notify(req).await {
        Ok(event) => {
            let _ = tx.send(Ok(event));
            http::StatusCode::OK
        }
        Err((status, error)) => {
            if let Some(error) = error {
                let _ = tx.send(Err(error));
            }
            status
        }
    };
    let response = hyper::Response::builder()
        .status(status)
        .body(Empty::new())
        .expect("infallible");
    Ok(response)
}

/// Checks a `NOTIFY` request as UPnP Device Architecture 1.1, section 4.3.2 says, and
/// reads its event. On failure: the status to answer, and an error for the
/// stream if the device sent an event that couldn't be read.
#[cfg(feature = "subscribe")]
async fn parse_notify(
    req: Request<hyper::body::Incoming>,
) -> Result<Event, (http::StatusCode, Option<Error>)> {
    use http::StatusCode;
    use http_body_util::{BodyExt, Limited};

    if req.method().as_str() != "NOTIFY" {
        return Err((StatusCode::METHOD_NOT_ALLOWED, None));
    }
    let header = |name: &str| {
        req.headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
    };
    let sid = match (header("NT"), header("NTS"), header("SID")) {
        (Some(nt), Some(nts), Some(sid))
            if nt.eq_ignore_ascii_case("upnp:event")
                && nts.eq_ignore_ascii_case("upnp:propchange") =>
        {
            sid.to_string()
        }
        (None, _, _) | (_, None, _) => return Err((StatusCode::BAD_REQUEST, None)),
        _ => return Err((StatusCode::PRECONDITION_FAILED, None)),
    };
    let seq = header("SEQ").and_then(|seq| seq.parse().ok());

    let body = match Limited::new(req.into_body(), MAX_EVENT_BODY)
        .collect()
        .await
    {
        Ok(body) => body.to_bytes(),
        Err(_) => {
            let error = Error::ParseError("event body unreadable or too large");
            return Err((StatusCode::BAD_REQUEST, Some(error)));
        }
    };
    let variables = std::str::from_utf8(&body)
        .map_err(Error::from)
        .and_then(|text| propertyset_to_map(text).map_err(Error::from));
    match variables {
        Ok(variables) => Ok(Event {
            sid,
            seq,
            variables,
        }),
        Err(error) => Err((StatusCode::BAD_REQUEST, Some(error))),
    }
}

/// The UPnP error in the SOAP fault of a failed action's response body, if there is one.
fn fault_of(body: &[u8]) -> Option<UPnPError> {
    let document = Document::parse(std::str::from_utf8(body).ok()?).ok()?;
    let body = utils::find_root(&document, "Body", "UPnP Response").ok()?;
    let fault = body.first_element_child()?;
    if !fault.tag_name().name().eq_ignore_ascii_case("Fault") {
        return None;
    }
    UPnPError::from_fault_node(fault).ok()
}

/// The arguments of an action as XML elements, with escaped values.
fn args_to_xml<'a>(args: impl IntoIterator<Item = (&'a str, &'a str)>) -> Result<String> {
    let mut xml = String::new();
    for (name, value) in args {
        if !is_plain_xml_name(name) {
            return Err(Error::ParseError("invalid action argument name"));
        }
        let value = quick_xml::escape::escape(value);
        xml.push_str(&format!("<{name}>{value}</{name}>"));
    }
    Ok(xml)
}

/// Whether `name` is an XML name of the plain kind UPnP uses for arguments: ASCII
/// letters, digits, `_`, `-` and `.`, not starting with a digit, `-` or `.`.
fn is_plain_xml_name(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

fn replace_url_path(url: &Uri, path: &PathAndQuery) -> Uri {
    let mut parts = url.clone().into_parts();
    parts.path_and_query = Some(path.clone());
    Uri::from_parts(parts).expect("infallible")
}

#[cfg(all(test, feature = "subscribe"))]
mod notify_tests {
    use super::{subscribe_stream, Event};
    use futures_util::StreamExt;
    use genawaiter::sync::Gen;
    use std::net::SocketAddr;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::mpsc::UnboundedReceiver;

    type Events = UnboundedReceiver<crate::Result<Event>>;

    const BODY: &str = r#"<?xml version="1.0"?><e:propertyset xmlns:e="urn:schemas-upnp-org:event-1-0"><e:property><LastChange>x</LastChange></e:property></e:propertyset>"#;

    /// Serves events on a fresh listener; returns its address and what the stream yields.
    async fn serve() -> (SocketAddr, Events) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut events = Box::pin(Gen::new(move |co| subscribe_stream(listener, None, co)));
            while let Some(event) = events.next().await {
                if tx.send(event).is_err() {
                    break;
                }
            }
        });
        (addr, rx)
    }

    fn notify(headers: &str, body: &str) -> String {
        format!(
            "NOTIFY / HTTP/1.1\r\nHOST: x\r\nCONTENT-TYPE: text/xml\r\n{headers}CONTENT-LENGTH: {}\r\n\r\n{body}",
            body.len()
        )
    }

    const GENA: &str = "NT: upnp:event\r\nNTS: upnp:propchange\r\nSID: uuid:1\r\nSEQ: 0\r\n";

    /// Reads one response head from the connection and returns its status code.
    async fn status(conn: &mut TcpStream) -> u16 {
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            let read = tokio::time::timeout(Duration::from_secs(5), conn.read(&mut byte))
                .await
                .expect("response in time")
                .unwrap();
            assert_eq!(read, 1, "connection closed before the response");
            head.push(byte[0]);
        }
        let head = String::from_utf8(head).unwrap();
        head.split(' ').nth(1).unwrap().parse().unwrap()
    }

    async fn next(events: &mut Events) -> crate::Result<Event> {
        tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("event in time")
            .unwrap()
    }

    #[tokio::test]
    async fn xml_on_one_line_without_a_line_break() {
        let (addr, mut events) = serve().await;
        let mut conn = TcpStream::connect(addr).await.unwrap();
        conn.write_all(notify(GENA, BODY).as_bytes()).await.unwrap();
        assert_eq!(status(&mut conn).await, 200);
        assert_eq!(
            next(&mut events).await.unwrap().variables["LastChange"],
            "x"
        );
    }

    #[tokio::test]
    async fn events_carry_their_sid_and_seq() {
        let (addr, mut events) = serve().await;
        let mut conn = TcpStream::connect(addr).await.unwrap();
        for (seq, expected) in [("0", Some(0)), ("41", Some(41)), ("x", None)] {
            let headers = GENA.replace("SEQ: 0", &format!("SEQ: {seq}"));
            conn.write_all(notify(&headers, BODY).as_bytes())
                .await
                .unwrap();
            assert_eq!(status(&mut conn).await, 200);
            let event = next(&mut events).await.unwrap();
            assert_eq!((event.sid.as_str(), event.seq), ("uuid:1", expected));
        }
    }

    #[tokio::test]
    async fn chunked_bodies() {
        let (addr, mut events) = serve().await;
        let mut conn = TcpStream::connect(addr).await.unwrap();
        let (first, second) = BODY.split_at(40);
        let request = format!(
            "NOTIFY / HTTP/1.1\r\nHOST: x\r\n{GENA}TRANSFER-ENCODING: chunked\r\n\r\n{:x}\r\n{first}\r\n{:x}\r\n{second}\r\n0\r\n\r\n",
            first.len(),
            second.len()
        );
        conn.write_all(request.as_bytes()).await.unwrap();
        assert_eq!(status(&mut conn).await, 200);
        assert_eq!(
            next(&mut events).await.unwrap().variables["LastChange"],
            "x"
        );
    }

    #[tokio::test]
    async fn several_events_on_one_connection() {
        let (addr, mut events) = serve().await;
        let mut conn = TcpStream::connect(addr).await.unwrap();
        for value in ["a", "b"] {
            let body = BODY.replace(">x<", &format!(">{value}<"));
            conn.write_all(notify(GENA, &body).as_bytes())
                .await
                .unwrap();
            assert_eq!(status(&mut conn).await, 200);
            assert_eq!(
                next(&mut events).await.unwrap().variables["LastChange"],
                value
            );
        }
    }

    #[tokio::test]
    async fn an_idle_connection_does_not_block_others() {
        let (addr, mut events) = serve().await;
        // Opened first, with half a request, and left so.
        let mut idle = TcpStream::connect(addr).await.unwrap();
        idle.write_all(b"NOTIFY / HTTP/1.1\r\nHOST: x\r\n")
            .await
            .unwrap();
        let mut conn = TcpStream::connect(addr).await.unwrap();
        conn.write_all(notify(GENA, BODY).as_bytes()).await.unwrap();
        assert_eq!(status(&mut conn).await, 200);
        assert_eq!(
            next(&mut events).await.unwrap().variables["LastChange"],
            "x"
        );
    }

    #[tokio::test]
    async fn requests_that_are_no_events_are_refused() {
        let (addr, mut events) = serve().await;
        for (headers, expected) in [
            // No NT: 400; a wrong NTS or no SID: 412 (UDA 1.1, 4.3.2).
            ("NTS: upnp:propchange\r\nSID: uuid:1\r\n", 400),
            ("NT: upnp:event\r\nNTS: upnp:other\r\nSID: uuid:1\r\n", 412),
            ("NT: upnp:event\r\nNTS: upnp:propchange\r\n", 412),
        ] {
            let mut conn = TcpStream::connect(addr).await.unwrap();
            conn.write_all(notify(headers, BODY).as_bytes())
                .await
                .unwrap();
            assert_eq!(status(&mut conn).await, expected, "{:?}", headers);
        }
        assert!(events.try_recv().is_err(), "no event expected");
    }

    #[tokio::test]
    async fn broken_xml_is_an_error_and_the_stream_goes_on() {
        let (addr, mut events) = serve().await;
        let mut conn = TcpStream::connect(addr).await.unwrap();
        conn.write_all(notify(GENA, "<e:propertyset>").as_bytes())
            .await
            .unwrap();
        assert_eq!(status(&mut conn).await, 400);
        assert!(next(&mut events).await.is_err());
        conn.write_all(notify(GENA, BODY).as_bytes()).await.unwrap();
        assert_eq!(status(&mut conn).await, 200);
        assert_eq!(
            next(&mut events).await.unwrap().variables["LastChange"],
            "x"
        );
    }
}

#[cfg(all(test, feature = "subscribe"))]
mod renewal_tests {
    use super::{granted_timeout, Service};
    use bytes::Bytes;
    use futures_util::StreamExt;
    use http::{HeaderMap, Request, Response, StatusCode, Uri};
    use http_body_util::Empty;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::io::AsyncWriteExt;
    use tokio::net::{TcpListener, TcpStream};

    /// A SUBSCRIBE the fake device received: its SID and CALLBACK headers.
    #[derive(Debug, Clone)]
    struct Subscribe {
        sid: Option<String>,
        callback: Option<String>,
    }

    /// A device whose event URL answers SUBSCRIBE with `uuid:sub-1` and a timeout of
    /// `granted_secs`, renewals with `renewal_status`, and that sends an initial event
    /// to the callback of a new subscription.
    async fn fake_device(
        granted_secs: u32,
        renewal_status: StatusCode,
    ) -> (Uri, Arc<Mutex<Vec<Subscribe>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url: Uri = format!("http://{}/desc.xml", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let recorded = seen.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let recorded = recorded.clone();
                let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let recorded = recorded.clone();
                    async move {
                        let header = |name: &str| {
                            req.headers()
                                .get(name)
                                .map(|v| v.to_str().unwrap().to_string())
                        };
                        let subscribe = Subscribe {
                            sid: header("SID"),
                            callback: header("CALLBACK"),
                        };
                        recorded.lock().unwrap().push(subscribe.clone());
                        let status = if subscribe.sid.is_some() {
                            renewal_status
                        } else {
                            StatusCode::OK
                        };
                        if let Some(callback) = subscribe.callback {
                            tokio::spawn(send_initial_event(callback));
                        }
                        let response = Response::builder()
                            .status(status)
                            .header("SID", "uuid:sub-1")
                            .header("TIMEOUT", format!("Second-{granted_secs}"))
                            .body(Empty::<Bytes>::new())
                            .unwrap();
                        Ok::<_, std::convert::Infallible>(response)
                    }
                });
                tokio::spawn(http1::Builder::new().serve_connection(TokioIo::new(stream), service));
            }
        });
        (url, seen)
    }

    /// Sends event 0 to a callback given as `<http://host:port>`.
    async fn send_initial_event(callback: String) {
        // Give the subscriber time to receive its SID first, as a device would.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let addr = callback
            .trim_start_matches("<http://")
            .trim_end_matches('>')
            .trim_end_matches('/');
        let body = r#"<e:propertyset xmlns:e="urn:schemas-upnp-org:event-1-0"><e:property><LastChange>initial</LastChange></e:property></e:propertyset>"#;
        let request = format!(
            "NOTIFY / HTTP/1.1\r\nHOST: {addr}\r\nNT: upnp:event\r\nNTS: upnp:propchange\r\nSID: uuid:sub-1\r\nSEQ: 0\r\nCONTENT-LENGTH: {}\r\n\r\n{body}",
            body.len()
        );
        let mut conn = TcpStream::connect(addr).await.unwrap();
        conn.write_all(request.as_bytes()).await.unwrap();
        // Keep the connection until the answer is read.
        let mut buf = [0u8; 256];
        let _ = tokio::io::AsyncReadExt::read(&mut conn, &mut buf).await;
    }

    fn avtransport() -> Service {
        let xml = "<service><serviceType>urn:schemas-upnp-org:service:AVTransport:1</serviceType><serviceId>urn:upnp-org:serviceId:AVTransport</serviceId><SCPDURL>/scpd.xml</SCPDURL><controlURL>/ctl</controlURL><eventSubURL>/evt</eventSubURL></service>";
        let doc = roxmltree::Document::parse(xml).unwrap();
        Service::from_xml(doc.root_element()).unwrap()
    }

    #[tokio::test]
    async fn the_stream_gets_the_initial_event_and_renews_at_half_the_granted_time() {
        let (url, seen) = fake_device(2, StatusCode::OK).await;
        let (sid, events) = avtransport().subscribe_events(&url, 300).await.unwrap();
        assert_eq!(sid, "uuid:sub-1");
        let mut events = Box::pin(events);

        let first = tokio::time::timeout(Duration::from_secs(5), events.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            (first.seq, first.variables["LastChange"].as_str()),
            (Some(0), "initial")
        );

        // Granted 2 s: renewals after 1 s and 2 s. Keep polling meanwhile.
        let _ = tokio::time::timeout(Duration::from_millis(2500), events.next()).await;
        let seen = seen.lock().unwrap().clone();
        assert!(
            seen[0].callback.is_some() && seen[0].sid.is_none(),
            "{:?}",
            seen
        );
        let renewals: Vec<_> = seen[1..].iter().collect();
        assert_eq!(renewals.len(), 2, "{:?}", seen);
        assert!(renewals
            .iter()
            .all(|r| r.sid.as_deref() == Some("uuid:sub-1") && r.callback.is_none()));
    }

    #[tokio::test]
    async fn a_refused_renewal_is_an_error_in_the_stream() {
        let (url, _) = fake_device(2, StatusCode::PRECONDITION_FAILED).await;
        let (_, events) = avtransport().subscribe_events(&url, 300).await.unwrap();
        let mut events = Box::pin(events);
        let first = tokio::time::timeout(Duration::from_secs(5), events.next())
            .await
            .unwrap()
            .unwrap();
        assert!(first.is_ok());
        let second = tokio::time::timeout(Duration::from_secs(5), events.next())
            .await
            .unwrap()
            .unwrap();
        assert!(second.is_err(), "{:?}", second);
    }

    #[tokio::test]
    async fn subscribe_does_not_renew() {
        let (url, seen) = fake_device(2, StatusCode::OK).await;
        let (_, events) = avtransport().subscribe(&url, 300).await.unwrap();
        let mut events = Box::pin(events);
        let _ = tokio::time::timeout(Duration::from_millis(2500), async {
            while events.next().await.is_some() {}
        })
        .await;
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    #[test]
    fn granted_timeouts() {
        let headers = |value: &str| {
            let mut headers = HeaderMap::new();
            headers.insert("TIMEOUT", value.parse().unwrap());
            headers
        };
        let secs = |s| Some(Duration::from_secs(s));
        assert_eq!(granted_timeout(&headers("Second-1800"), 300), secs(1800));
        assert_eq!(granted_timeout(&headers("second-60"), 300), secs(60));
        assert_eq!(granted_timeout(&headers(" Second-infinite "), 300), None);
        assert_eq!(granted_timeout(&headers("Second-x"), 300), secs(300));
        assert_eq!(granted_timeout(&headers("Minute-5"), 300), secs(300));
        assert_eq!(granted_timeout(&HeaderMap::new(), 300), secs(300));
    }
}

#[cfg(test)]
mod args_tests {
    use super::args_to_xml;

    #[test]
    fn values_are_escaped() {
        let didl = r#"<DIDL-Lite xmlns="urn:x"><item id="1">Tom & Jerry's</item></DIDL-Lite>"#;
        let xml = args_to_xml([("InstanceID", "0"), ("CurrentURIMetaData", didl)]).unwrap();
        assert_eq!(
            xml,
            "<InstanceID>0</InstanceID><CurrentURIMetaData>&lt;DIDL-Lite xmlns=&quot;urn:x&quot;&gt;&lt;item id=&quot;1&quot;&gt;Tom &amp; Jerry&apos;s&lt;/item&gt;&lt;/DIDL-Lite&gt;</CurrentURIMetaData>"
        );
        // What a device's XML parser reads back is the original value.
        let wrapped = format!("<a>{}</a>", xml);
        let doc = roxmltree::Document::parse(&wrapped).unwrap();
        let value = doc
            .root_element()
            .last_element_child()
            .unwrap()
            .text()
            .unwrap();
        assert_eq!(value, didl);
    }

    #[test]
    fn empty_values_and_no_arguments() {
        assert_eq!(args_to_xml([("Speed", "")]).unwrap(), "<Speed></Speed>");
        assert_eq!(args_to_xml([]).unwrap(), "");
    }

    #[test]
    fn names_that_would_break_the_xml_are_refused() {
        for name in ["", "1st", "-a", ".a", "a b", "a>", "a/b", "<x>", "Ä"] {
            assert!(args_to_xml([(name, "v")]).is_err(), "{:?}", name);
        }
        for name in ["InstanceID", "_x", "A_ARG_TYPE.x-1"] {
            assert!(args_to_xml([(name, "v")]).is_ok(), "{:?}", name);
        }
    }
}

#[cfg(all(test, feature = "subscribe"))]
mod fault_tests {
    use super::Service;
    use crate::Error;
    use bytes::Bytes;
    use http::{Response, StatusCode, Uri};
    use http_body_util::Full;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use tokio::net::TcpListener;

    /// A device whose control URL answers every action with `status` and `body`.
    async fn device(status: StatusCode, body: &'static str) -> Uri {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/desc.xml", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let service = service_fn(move |_req| async move {
                    let response = Response::builder()
                        .status(status)
                        .body(Full::new(Bytes::from_static(body.as_bytes())))
                        .unwrap();
                    Ok::<_, std::convert::Infallible>(response)
                });
                tokio::spawn(http1::Builder::new().serve_connection(TokioIo::new(stream), service));
            }
        });
        url
    }

    fn avtransport() -> Service {
        let xml = "<service><serviceType>urn:schemas-upnp-org:service:AVTransport:1</serviceType><serviceId>urn:upnp-org:serviceId:AVTransport</serviceId><SCPDURL>/scpd.xml</SCPDURL><controlURL>/ctl</controlURL><eventSubURL>/evt</eventSubURL></service>";
        let doc = roxmltree::Document::parse(xml).unwrap();
        Service::from_xml(doc.root_element()).unwrap()
    }

    // As libupnp answers a failed action (here: Play while no media is set).
    const FAULT: &str = r#"<?xml version="1.0"?>
<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/"><s:Body><s:Fault><faultcode>s:Client</faultcode><faultstring>UPnPError</faultstring><detail><UPnPError xmlns="urn:schemas-upnp-org:control-1-0"><errorCode>701</errorCode><errorDescription>Transition not available</errorDescription></UPnPError></detail></s:Fault></s:Body></s:Envelope>"#;

    #[tokio::test]
    async fn a_failed_action_gives_its_upnp_error() {
        let url = device(StatusCode::INTERNAL_SERVER_ERROR, FAULT).await;
        match avtransport()
            .action_with_args(&url, "Play", [("InstanceID", "0"), ("Speed", "1")])
            .await
        {
            Err(Error::UPnPError(e)) => assert_eq!(e.err_code(), 701),
            other => panic!("expected UPnP error 701, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn an_error_without_a_fault_stays_an_http_error() {
        let url = device(StatusCode::INTERNAL_SERVER_ERROR, "oops").await;
        match avtransport().action(&url, "Play", "").await {
            Err(Error::HttpErrorCode(status)) => assert_eq!(status, 500),
            other => panic!("expected HTTP 500, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn a_successful_action_gives_its_values() {
        let body = r#"<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Body><u:GetTransportInfoResponse xmlns:u="urn:schemas-upnp-org:service:AVTransport:1"><CurrentTransportState>PLAYING</CurrentTransportState></u:GetTransportInfoResponse></s:Body></s:Envelope>"#;
        let url = device(StatusCode::OK, body).await;
        let values = avtransport()
            .action(&url, "GetTransportInfo", "<InstanceID>0</InstanceID>")
            .await
            .unwrap();
        assert_eq!(values["CurrentTransportState"], "PLAYING");
    }
}
