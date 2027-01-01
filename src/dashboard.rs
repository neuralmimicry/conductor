//! Admin dashboard, the page of the agents at work, and their scripts.
//!
//! The pages render data from outside Conductor (Jira, Confluence, Gail,
//! findings, validation output), so they are served with a strict
//! Content-Security-Policy: scripts only from this origin and no inline
//! script or event-handler attributes.  The scripts are therefore separate
//! files (`/dashboard/render.js`, `/dashboard/app.js`,
//! `/dashboard/agents-render.js`, `/dashboard/agents.js`); all markup for
//! external data is built by the escaping renderers in
//! `assets/dashboard-render.js` and `assets/agents-render.js`.

use axum::{
    http::{HeaderName, HeaderValue, header},
    response::{Html, IntoResponse, Response},
};

/// Policy for the dashboard and its scripts.  `style-src 'unsafe-inline'`
/// remains because the page uses a `<style>` block and computed `style`
/// attributes; it cannot run script.
pub const DASHBOARD_CONTENT_SECURITY_POLICY: &str = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; font-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'";

const DASHBOARD_HTML: &str = include_str!("../assets/dashboard.html");
const DASHBOARD_RENDER_JS: &str = include_str!("../assets/dashboard-render.js");
const DASHBOARD_APP_JS: &str = include_str!("../assets/dashboard.js");
const AGENTS_HTML: &str = include_str!("../assets/agents.html");
const AGENTS_RENDER_JS: &str = include_str!("../assets/agents-render.js");
const AGENTS_APP_JS: &str = include_str!("../assets/agents.js");

fn security_headers() -> [(HeaderName, HeaderValue); 5] {
    [
        (
            header::CONTENT_SECURITY_POLICY,
            HeaderValue::from_static(DASHBOARD_CONTENT_SECURITY_POLICY),
        ),
        (
            header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        ),
        (header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY")),
        (
            header::REFERRER_POLICY,
            HeaderValue::from_static("no-referrer"),
        ),
        (header::CACHE_CONTROL, HeaderValue::from_static("no-cache")),
    ]
}

fn escape_html(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&#39;"),
            other => escaped.push(other),
        }
    }
    escaped
}

fn page(html: &str, title: &str, version: &str) -> Response {
    let page = html
        .replace("__TITLE__", &escape_html(title))
        .replace("__VERSION__", &escape_html(version));
    (security_headers(), Html(page)).into_response()
}

pub fn render_dashboard(title: &str, version: &str) -> Response {
    page(DASHBOARD_HTML, title, version)
}

/// `GET /dashboard/agents`: the agents at work.
pub fn render_agents_page(title: &str, version: &str) -> Response {
    page(AGENTS_HTML, title, version)
}

fn script(body: &'static str) -> Response {
    (
        security_headers(),
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/javascript; charset=utf-8"),
        )],
        body,
    )
        .into_response()
}

/// `GET /dashboard/render.js`: escaping primitives and pure renderers.
pub async fn dashboard_render_script() -> Response {
    script(DASHBOARD_RENDER_JS)
}

/// `GET /dashboard/app.js`: dashboard behaviour.
pub async fn dashboard_app_script() -> Response {
    script(DASHBOARD_APP_JS)
}

/// `GET /dashboard/agents-render.js`: state, geometry and markup of the
/// agents page.
pub async fn agents_render_script() -> Response {
    script(AGENTS_RENDER_JS)
}

/// `GET /dashboard/agents.js`: stream and picture of the agents page.
pub async fn agents_app_script() -> Response {
    script(AGENTS_APP_JS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dashboard_title_is_escaped() {
        let response = render_dashboard("<script>alert(1)</script>", "1.0");
        let csp = response
            .headers()
            .get(header::CONTENT_SECURITY_POLICY)
            .expect("csp");
        assert!(csp.to_str().unwrap().contains("script-src 'self'"));
        assert_eq!(
            escape_html("<a href=\"x\">'"),
            "&lt;a href=&quot;x&quot;&gt;&#39;"
        );
    }

    /// CONDUCTOR-G04 static guards: no inline script for the CSP to allow,
    /// and the token is never written to persistent localStorage.
    #[test]
    fn pages_have_no_inline_script_and_no_persistent_token() {
        for (html, scripts) in [
            (DASHBOARD_HTML, [DASHBOARD_RENDER_JS, DASHBOARD_APP_JS]),
            (AGENTS_HTML, [AGENTS_RENDER_JS, AGENTS_APP_JS]),
        ] {
            let html = html.to_ascii_lowercase();
            for (index, _) in html.match_indices("<script") {
                let tag_end = html[index..].find('>').expect("script tag end") + index;
                assert!(
                    html[index..tag_end].contains(" src="),
                    "inline <script> blocks are blocked by the CSP"
                );
                let close = html[tag_end..].find("</script>").expect("script close") + tag_end;
                assert!(
                    html[tag_end + 1..close].trim().is_empty(),
                    "script body must be empty"
                );
            }
            for attribute in [
                " onclick=",
                " onerror=",
                " onload=",
                " onchange=",
                " onsubmit=",
                "javascript:",
            ] {
                assert!(!html.contains(attribute), "inline handler {attribute}");
            }
            for script in scripts {
                assert!(!script.contains("localStorage.setItem(TOKEN_STORAGE_KEY"));
                assert!(!script.contains("localStorage.setItem('conductor_admin_token'"));
                assert!(!script.contains("eval("));
            }
            assert!(scripts[1].contains("sessionStorage.setItem(TOKEN_STORAGE_KEY"));
        }
    }

    /// The agents page is complete in itself: nothing from another address,
    /// and the token never in an address.
    #[test]
    fn the_agents_page_uses_its_own_origin_only() {
        for text in [AGENTS_HTML, AGENTS_RENDER_JS, AGENTS_APP_JS] {
            for outside in ["http://", "https://", "@import", "url(", "token="] {
                assert!(!text.contains(outside), "{outside}");
            }
        }
        assert!(DASHBOARD_HTML.contains("href=\"/dashboard/agents\""));
    }

    /// AMES (FPAA circuits) is linked beside the other estate surfaces, at
    /// its own gated public host.
    #[test]
    fn dashboard_links_the_ames_gui() {
        let page = render_dashboard("Conductor", "1.0");
        assert_eq!(page.status(), axum::http::StatusCode::OK);
        let nav_start = DASHBOARD_HTML
            .find("<div class=\"site-nav-actions\">")
            .expect("nav actions");
        let nav = &DASHBOARD_HTML[nav_start..];
        let nav = &nav[..nav.find("</div>").expect("nav end")];
        assert!(nav.contains("<a class=\"site-nav-link\" href=\"https://ames.neuralmimicry.ai/\""));
        assert!(nav.contains(">AMES</a>"));
    }

    /// The renderers that showed external data unescaped must be built from
    /// the escaping `html` template (see scripts/dashboard-render.test.mjs
    /// for the behavioural test).
    #[test]
    fn external_data_renderers_use_the_escaping_template() {
        for renderer in [
            "workItemRowsHtml(items, state.selectedWorkItemId)",
            "servicesHtml(services)",
            "cyclesHtml(cycles)",
            "traceabilityHtml(traceability)",
            "summaryCardsHtml(summary)",
            "externalReferenceHtml(summary)",
            "estateGraphHtml(graph)",
        ] {
            assert!(DASHBOARD_APP_JS.contains(renderer), "{renderer}");
        }
        for function in [
            "function workItemRowsHtml",
            "function servicesHtml",
            "function cyclesHtml",
            "function traceabilityHtml",
        ] {
            let start = DASHBOARD_RENDER_JS.find(function).expect(function);
            let body = &DASHBOARD_RENDER_JS[start..];
            let body = &body[..body.find("\n  }\n").expect("function end")];
            assert!(body.contains("html`"), "{function} uses html``");
            assert!(
                !body.contains(".join('')"),
                "{function} must not join raw strings into markup"
            );
        }
    }
}
