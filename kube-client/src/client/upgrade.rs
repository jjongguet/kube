use http::{self, HeaderValue, Response, StatusCode};
use thiserror::Error;
use tokio_tungstenite::tungstenite as ws;

use crate::{Error, Result, client::Body};

#[derive(Debug)]
pub enum StreamProtocol {
    /// Binary subprotocol v4. See `Client::connect`.
    V4,

    /// Binary subprotocol v5. See `Client::connect`.
    /// v5 supports CLOSE signals.
    /// https://github.com/kubernetes/kubernetes/blob/master/staging/src/k8s.io/apimachinery/pkg/util/remotecommand/constants.go#L52C26-L52C43
    V5,
}

impl StreamProtocol {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::V4 => "v4.channel.k8s.io",
            Self::V5 => "v5.channel.k8s.io",
        }
    }

    fn as_bytes(&self) -> &'static [u8] {
        self.as_str().as_bytes()
    }

    pub fn supports_stream_close(&self) -> bool {
        match self {
            Self::V4 => false,
            Self::V5 => true,
        }
    }

    /// Add HTTP header SEC_WEBSOCKET_PROTOCOL with a list of supported protocol.
    pub fn add_to_headers(headers: &mut http::HeaderMap) -> Result<()> {
        // Protocols we support in our preferred order.
        let supported_protocols = [
            // v5 supports CLOSE signals.
            Self::V5.as_str(),
            // Use the binary subprotocol v4, to get JSON `Status` object in `error` channel (3).
            // There's no official documentation about this protocol, but it's described in
            // [`k8s.io/apiserver/pkg/util/wsstream/conn.go`](https://git.io/JLQED).
            // There's a comment about v4 and `Status` object in
            // [`kublet/cri/streaming/remotecommand/httpstream.go`](https://git.io/JLQEh).
            Self::V4.as_str(),
        ];

        let header_value_string = supported_protocols.join(", ");

        // Note: Multiple headers does not work. Only a single CSV works.
        headers.insert(
            http::header::SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_str(&header_value_string).map_err(|e| Error::HttpError(e.into()))?,
        );

        Ok(())
    }

    /// Return the subprotocol of an HTTP response.
    fn get_from_response<B>(res: &Response<B>) -> Option<Self> {
        let headers = res.headers();

        match headers
            .get(http::header::SEC_WEBSOCKET_PROTOCOL)
            .map(|h| h.as_bytes())
        {
            Some(protocol) => {
                if protocol == Self::V4.as_bytes() {
                    Some(Self::V4)
                } else if protocol == Self::V5.as_bytes() {
                    Some(Self::V5)
                } else {
                    None
                }
            }
            _ => None,
        }
    }
}

/// Possible errors from upgrading to a WebSocket connection
#[cfg(feature = "ws")]
#[cfg_attr(docsrs, doc(cfg(feature = "ws")))]
#[derive(Debug, Error)]
pub enum UpgradeConnectionError {
    /// The server did not respond with [`SWITCHING_PROTOCOLS`] status when upgrading the
    /// connection.
    ///
    /// [`SWITCHING_PROTOCOLS`]: http::status::StatusCode::SWITCHING_PROTOCOLS
    #[error("failed to switch protocol: {0}")]
    ProtocolSwitch(http::status::StatusCode),

    /// `Upgrade` header was not set to `websocket` (case insensitive)
    #[error("upgrade header was not set to websocket")]
    MissingUpgradeWebSocketHeader,

    /// `Connection` header was not set to `Upgrade` (case insensitive)
    #[error("connection header was not set to Upgrade")]
    MissingConnectionUpgradeHeader,

    /// `Sec-WebSocket-Accept` key mismatched.
    #[error("Sec-WebSocket-Accept key mismatched")]
    SecWebSocketAcceptKeyMismatch,

    /// `Sec-WebSocket-Protocol` mismatched.
    #[error("Sec-WebSocket-Protocol mismatched")]
    SecWebSocketProtocolMismatch,

    /// Failed to get pending HTTP upgrade.
    #[error("failed to get pending HTTP upgrade: {0}")]
    GetPendingUpgrade(#[source] hyper::Error),
}

// Verify upgrade response according to RFC6455.
// Based on `tungstenite` and added subprotocol verification.
pub fn verify_response(res: &Response<Body>, key: &str) -> Result<StreamProtocol, UpgradeConnectionError> {
    if res.status() != StatusCode::SWITCHING_PROTOCOLS {
        return Err(UpgradeConnectionError::ProtocolSwitch(res.status()));
    }

    let headers = res.headers();
    if !headers
        .get(http::header::UPGRADE)
        .and_then(|h| h.to_str().ok())
        .map(|h| h.eq_ignore_ascii_case("websocket"))
        .unwrap_or(false)
    {
        return Err(UpgradeConnectionError::MissingUpgradeWebSocketHeader);
    }

    if !headers.get_all(http::header::CONNECTION).iter().any(|h| {
        h.as_bytes()
            .split(|&b| b == b',')
            .any(|token| token.trim_ascii().eq_ignore_ascii_case(b"upgrade"))
    }) {
        return Err(UpgradeConnectionError::MissingConnectionUpgradeHeader);
    }

    let accept_key = ws::handshake::derive_accept_key(key.as_ref());
    if !headers
        .get(http::header::SEC_WEBSOCKET_ACCEPT)
        .map(|h| h == &accept_key)
        .unwrap_or(false)
    {
        return Err(UpgradeConnectionError::SecWebSocketAcceptKeyMismatch);
    }

    // Make sure that the server returned an expected subprotocol.
    let protocol = match StreamProtocol::get_from_response(res) {
        Some(p) => p,
        None => return Err(UpgradeConnectionError::SecWebSocketProtocolMismatch),
    };

    Ok(protocol)
}

#[cfg(test)]
mod tests {
    use std::{convert::Infallible, net::SocketAddr};

    use bytes::Bytes;
    use futures::{SinkExt, StreamExt};
    use http_body_util::Full;
    use hyper::{server::conn::http1, service::service_fn};
    use hyper_util::rt::{TokioIo, TokioTimer};
    use rstest::rstest;
    use tokio::net::TcpListener;
    use tokio_tungstenite::WebSocketStream;

    use super::*;
    use crate::{Client, Config};

    fn build_upgrade_response(key: &str, connection_headers: &[&[u8]]) -> Response<Body> {
        let accept = ws::handshake::derive_accept_key(key.as_bytes());
        let mut builder = Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(http::header::UPGRADE, "websocket")
            .header(http::header::SEC_WEBSOCKET_ACCEPT, accept)
            .header(http::header::SEC_WEBSOCKET_PROTOCOL, StreamProtocol::V5.as_str());
        for value in connection_headers {
            builder = builder.header(
                http::header::CONNECTION,
                HeaderValue::from_bytes(value).expect("valid header value"),
            );
        }
        builder.body(Body::empty()).unwrap()
    }

    #[rstest]
    #[case(&[b"Upgrade".as_slice()])]
    #[case(&[b"upgrade".as_slice()])]
    #[case(&[b"UPGRADE".as_slice()])]
    #[case(&[b"keep-alive, Upgrade".as_slice()])]
    #[case(&[b"Upgrade, keep-alive".as_slice()])]
    #[case(&[b"close, \t upgrade \t , foo".as_slice()])]
    #[case(&[b", , upgrade ,".as_slice()])]
    #[case(&[b"keep-alive".as_slice(), b"Upgrade".as_slice()])]
    #[case(&[b"keep-alive".as_slice(), b"foo, upgrade".as_slice()])]
    #[case(&[b"\xff, Upgrade".as_slice()])]
    #[case(&[b"\xff".as_slice(), b"upgrade".as_slice()])]
    fn verify_response_accepts_rfc6455_connection_headers(#[case] connection_headers: &[&[u8]]) {
        let key = "dGhlIHNhbXBsZSBub25jZQ==";
        let res = build_upgrade_response(key, connection_headers);
        let protocol = verify_response(&res, key).expect("valid upgrade response");
        assert!(protocol.supports_stream_close());
    }

    #[rstest]
    #[case(&[])]
    #[case(&[b"keep-alive".as_slice()])]
    #[case(&[b"close".as_slice()])]
    #[case(&[b"upgraded".as_slice()])]
    #[case(&[b"pre-upgrade".as_slice()])]
    #[case(&[b"keep-alive, upgrade2".as_slice()])]
    #[case(&[b"".as_slice()])]
    #[case(&[b" , , ".as_slice()])]
    #[case(&[b"keep-alive".as_slice(), b"close".as_slice()])]
    fn verify_response_rejects_missing_connection_upgrade_token(#[case] connection_headers: &[&[u8]]) {
        let key = "dGhlIHNhbXBsZSBub25jZQ==";
        let res = build_upgrade_response(key, connection_headers);
        let err = verify_response(&res, key).expect_err("must reject missing upgrade token");
        assert!(matches!(
            err,
            UpgradeConnectionError::MissingConnectionUpgradeHeader
        ));
    }

    #[rstest]
    #[case(&["keep-alive, Upgrade"])]
    #[case(&["keep-alive", "Upgrade"])]
    #[tokio::test]
    async fn live_websocket_upgrade_with_multi_token_or_multi_connection_headers(
        #[case] connection_headers: &'static [&'static str],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let local_addr = listener.local_addr()?;

        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let io = TokioIo::new(tcp);
            http1::Builder::new()
                .timer(TokioTimer::new())
                .serve_connection(
                    io,
                    service_fn(move |req: http::Request<hyper::body::Incoming>| async move {
                        let key = req
                            .headers()
                            .get(http::header::SEC_WEBSOCKET_KEY)
                            .expect("client must send Sec-WebSocket-Key")
                            .as_bytes()
                            .to_vec();
                        let accept = ws::handshake::derive_accept_key(&key);

                        tokio::spawn(async move {
                            let upgraded = hyper::upgrade::on(req).await.expect("server upgrade");
                            let mut ws_stream = WebSocketStream::from_raw_socket(
                                TokioIo::new(upgraded),
                                ws::protocol::Role::Server,
                                None,
                            )
                            .await;
                            if let Some(Ok(ws::Message::Text(msg))) = ws_stream.next().await {
                                ws_stream
                                    .send(ws::Message::Text(format!("echo:{msg}").into()))
                                    .await
                                    .expect("server ws send");
                            }
                            let _ = ws_stream.close(None).await;
                        });

                        let mut builder = Response::builder()
                            .status(StatusCode::SWITCHING_PROTOCOLS)
                            .header(http::header::UPGRADE, "websocket")
                            .header(http::header::SEC_WEBSOCKET_ACCEPT, accept)
                            .header(http::header::SEC_WEBSOCKET_PROTOCOL, StreamProtocol::V5.as_str());
                        for value in connection_headers {
                            builder = builder.header(http::header::CONNECTION, *value);
                        }
                        Ok::<_, Infallible>(builder.body(Full::new(Bytes::new())).unwrap())
                    }),
                )
                .with_upgrades()
                .await
                .unwrap();
        });

        let config = Config::new(format!("http://{local_addr}").parse()?);
        let client = Client::try_from(config)?;
        let conn = client.connect(http::Request::get("/ws").body(vec![])?).await?;
        assert!(conn.supports_stream_close());

        let mut ws_stream = conn.into_stream();
        ws_stream.send(ws::Message::Text("hello".into())).await?;
        let reply = ws_stream.next().await.expect("expected echoed frame")?;
        assert_eq!(reply, ws::Message::Text("echo:hello".into()));
        let _ = ws_stream.close(None).await;

        server.await?;
        Ok(())
    }
}
