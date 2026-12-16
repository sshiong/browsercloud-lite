//! Static same-origin viewer. Browser WebSocket cannot set Authorization directly.
//! Convert the second subprotocol to Bearer before the existing auth middleware.
//! Never echo it or put it in a URL.
use axum::{
    extract::Request,
    http::{header, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::get,
    Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};

pub fn mount(api: Router) -> Router {
    api.layer(middleware::from_fn(screen_auth))
        .route("/viewer",get(||async{
            ([(header::CACHE_CONTROL,"no-store"),(header::CONTENT_SECURITY_POLICY,"default-src 'none'; img-src blob:; connect-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"),(header::X_FRAME_OPTIONS,"DENY"),(header::REFERRER_POLICY,"no-referrer")],Html(include_str!("viewer.html")))
        }))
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
    if origin != format!("https://{host}")
        && !(origin == format!("http://{host}")
            && matches!(host.split(':').next(), Some("localhost" | "127.0.0.1")))
    {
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
