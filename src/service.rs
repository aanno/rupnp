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
#[cfg(feature = "subscribe")]
use tokio::net::TcpListener;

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

    /// Execute some UPnP Action on this service.
    /// The URL is usually obtained by the device this service was found on.
    /// The payload is xml-formatted data.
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
        let doc = Client::builder(TokioExecutor::new())
            .build_http()
            .request(request)
            .await?
            .err_if_not_200()?
            .into_body()
            .bytes()
            .await?;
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
    ) -> Result<String> {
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

        Ok(sid)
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

        let (sid, events) = self.subscribe_events(url, timeout_secs).await?;
        Ok((sid, events.map_ok(|event| event.variables)))
    }

    /// Subscribe for state variable changes, with each event's `SID` and `SEQ`.
    ///
    /// Like [`subscribe`](Service::subscribe), but the stream yields [`Event`]s. Their
    /// `seq` tells lost events: the device counts its events from 0, so a gap means
    /// that one or more didn't arrive (and the state may have to be read again with an
    /// action, e.g. `GetTransportInfo`).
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
        // The address the device reaches us at; the first private IPv4 address if
        // the route can't be found.
        let ip = match utils::local_addr_for(url).await {
            Ok(ip) => ip,
            Err(_) => std::net::IpAddr::V4(*utils::get_local_addr()?.ip()),
        };
        let listener = TcpListener::bind((ip, 0)).await?;

        let addr = format!("http://{}", listener.local_addr()?);

        let sid = self
            .make_subscribe_request(url, &addr, timeout_secs)
            .await?;

        let stream = Gen::new(move |co: Co<Result<_>>| subscribe_stream(listener, co));

        Ok((sid, stream))
    }

    /// Renew a subscription made with the [subscribe](struct.Service.html#method.subscribe) method.
    ///
    /// When the sid is invalid, the control point will respond with a `412 Preconditition failed`.
    pub async fn renew_subscription(&self, url: &Uri, sid: &str, timeout_secs: u32) -> Result<()> {
        let req = Request::builder()
            .uri(self.event_sub_url(url))
            .method("SUBSCRIBE")
            .header("SID", sid)
            .header("TIMEOUT", format!("Second-{timeout_secs}"))
            .body(Empty::<Bytes>::new())
            .expect("infallible");
        Client::builder(TokioExecutor::new())
            .build_http()
            .request(req)
            .await?
            .err_if_not_200()?;

        Ok(())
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
async fn subscribe_stream(listener: TcpListener, co: Co<Result<Event>>) {
    use futures_util::stream::{FuturesUnordered, StreamExt};
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut connections = FuturesUnordered::new();
    loop {
        tokio::select! {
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
            let mut events = Box::pin(Gen::new(move |co| subscribe_stream(listener, co)));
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
            assert_eq!(status(&mut conn).await, expected, "{headers:?}");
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
