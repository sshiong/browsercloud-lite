//! Static same-origin viewer. Browser WebSocket cannot set Authorization directly.
//! Convert the second subprotocol to Bearer before the existing auth middleware.
//! Never echo it or put it in a URL.
use axum::{
    extract::Request,
    http::{header, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{Html, IntoResponse, Redirect, Response},
    routing::get,
    Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};

pub fn mount(api: Router) -> Router {
    api.layer(middleware::from_fn(screen_auth))
        .route("/", get(|| async { Redirect::temporary("/viewer") }))
        .route("/viewer/", get(|| async { Redirect::temporary("/viewer") }))
        .route(
            "/viewer",
            get(|| async {
                (
                    [
                        (header::CACHE_CONTROL, "no-store"),
                        (
                            header::CONTENT_SECURITY_POLICY,
                            "default-src 'none'; img-src blob: data:; connect-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
                        ),
                        (header::X_FRAME_OPTIONS, "DENY"),
                        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
                        (header::REFERRER_POLICY, "no-referrer"),
                    ],
                    Html(include_str!("viewer.html")),
                )
            }),
        )
}

fn is_local_http_host(host: &str) -> bool {
    if let Some(after) = host.strip_prefix("[::1]") {
        return after.is_empty()
            || after
                .strip_prefix(':')
                .is_some_and(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()));
    }
    matches!(
        host.split(':').next(),
        Some(h) if h.eq_ignore_ascii_case("localhost") || h == "127.0.0.1"
    )
}

async fn screen_auth(mut req: Request, next: Next) -> Response {
    let h = req.headers();
    if !req.uri().path().ends_with("/screen")
        || !h.contains_key(header::SEC_WEBSOCKET_PROTOCOL)
        || h.contains_key(header::AUTHORIZATION)
    {
        return next.run(req).await;
    }
    let Some((host, origin)) = h
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .zip(h.get(header::ORIGIN).and_then(|v| v.to_str().ok()))
    else {
        return StatusCode::FORBIDDEN.into_response();
    };
    let https_ok = origin.eq_ignore_ascii_case(&format!("https://{host}"));
    let http_ok =
        origin.eq_ignore_ascii_case(&format!("http://{host}")) && is_local_http_host(host);
    if !https_ok && !http_ok {
        return StatusCode::FORBIDDEN.into_response();
    }
    let Some(mut auth) = h
        .get(header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("lite-v1,"))
        .and_then(|s| URL_SAFE_NO_PAD.decode(s.trim()).ok())
        .and_then(|t| HeaderValue::from_bytes(&[b"Bearer ", t.as_slice()].concat()).ok())
    else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    auth.set_sensitive(true);
    req.headers_mut().remove(header::SEC_WEBSOCKET_PROTOCOL);
    req.headers_mut().insert(header::AUTHORIZATION, auth);
    let mut res = next.run(req).await;
    if res.status() == StatusCode::SWITCHING_PROTOCOLS {
        res.headers_mut().insert(
            header::SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static("lite-v1"),
        );
    }
    res
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use tower::ServiceExt;

    #[tokio::test]
    async fn viewer_entry_redirects_and_sets_hardened_headers() {
        let app = mount(Router::new().route(
            "/api/v1/lite/sessions/ses_1/screen",
            get(|req: Request| async move {
                let auth = req
                    .headers()
                    .get(header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_owned();
                (StatusCode::OK, auth)
            }),
        ));

        let root_resp = app
            .clone()
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(root_resp.status(), StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(
            root_resp.headers().get(header::LOCATION).unwrap(),
            "/viewer"
        );

        let slash_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/viewer/")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(slash_resp.status(), StatusCode::TEMPORARY_REDIRECT);

        let viewer_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/viewer")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(viewer_resp.status(), StatusCode::OK);
        assert_eq!(
            viewer_resp
                .headers()
                .get(header::X_CONTENT_TYPE_OPTIONS)
                .unwrap(),
            "nosniff"
        );
        assert_eq!(
            viewer_resp.headers().get(header::X_FRAME_OPTIONS).unwrap(),
            "DENY"
        );
        let csp = viewer_resp
            .headers()
            .get(header::CONTENT_SECURITY_POLICY)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(csp.contains("img-src blob: data:"));

        let encoded = URL_SAFE_NO_PAD.encode(b"secret-tok");
        for (host, origin, expected) in [
            ("127.0.0.1:8130", "http://127.0.0.1:8130", StatusCode::OK),
            ("[::1]:8130", "http://[::1]:8130", StatusCode::OK),
            ("EXAMPLE.COM", "https://example.com", StatusCode::OK),
            (
                "127.0.0.1:8130",
                "https://evil.invalid",
                StatusCode::FORBIDDEN,
            ),
        ] {
            let r = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/api/v1/lite/sessions/ses_1/screen")
                        .header(header::HOST, host)
                        .header(header::ORIGIN, origin)
                        .header(header::SEC_WEBSOCKET_PROTOCOL, format!("lite-v1,{encoded}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(r.status(), expected, "host={host} origin={origin}");
        }

        let missing_origin = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/lite/sessions/ses_1/screen")
                    .header(header::HOST, "127.0.0.1:8130")
                    .header(header::SEC_WEBSOCKET_PROTOCOL, format!("lite-v1,{encoded}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(missing_origin.status(), StatusCode::FORBIDDEN);

        let bad_proto = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/lite/sessions/ses_1/screen")
                    .header(header::HOST, "127.0.0.1:8130")
                    .header(header::ORIGIN, "http://127.0.0.1:8130")
                    .header(header::SEC_WEBSOCKET_PROTOCOL, "wrong-proto")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad_proto.status(), StatusCode::UNAUTHORIZED);
    }
}
