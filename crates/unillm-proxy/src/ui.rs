//! Embedded Web UI (`unillm Console`) served directly from `unillm-proxy` at `/ui`.
//!
//! Zero build step and zero external CDN dependencies: `index.html`, `styles.css`, and `app.js`
//! are compiled into the binary via `include_str!`. No secrets are embedded — operators supply
//! their admin token at runtime (stored only in browser `sessionStorage`).

use axum::Router;
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE};
use axum::response::{IntoResponse, Redirect};
use axum::routing::get;

const INDEX_HTML: &str = include_str!("../ui/index.html");
const STYLES_CSS: &str = include_str!("../ui/styles.css");
const APP_JS: &str = include_str!("../ui/app.js");

/// Public router serving the Web UI shell and static assets.
pub fn router<S>() -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    Router::new()
        .route("/", get(redirect_to_ui))
        .route("/ui", get(index_html))
        .route("/ui/", get(index_html))
        .route("/ui/styles.css", get(styles_css))
        .route("/ui/app.js", get(app_js))
}

async fn redirect_to_ui() -> impl IntoResponse {
    Redirect::temporary("/ui")
}

async fn index_html() -> impl IntoResponse {
    (
        [
            (CONTENT_TYPE, "text/html; charset=utf-8"),
            (CACHE_CONTROL, "no-cache"),
        ],
        INDEX_HTML,
    )
}

async fn styles_css() -> impl IntoResponse {
    (
        [
            (CONTENT_TYPE, "text/css; charset=utf-8"),
            (CACHE_CONTROL, "no-cache"),
        ],
        STYLES_CSS,
    )
}

async fn app_js() -> impl IntoResponse {
    (
        [
            (CONTENT_TYPE, "application/javascript; charset=utf-8"),
            (CACHE_CONTROL, "no-cache"),
        ],
        APP_JS,
    )
}
