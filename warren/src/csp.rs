//! Content-Security-Policy for the server-rendered admin UI.
//!
//! The admin pages render data that agents control (usage envelopes,
//! terminal output, Forgejo items). Escaping at every sink is the primary
//! defense; this policy is the backstop that turns a missed sink into a
//! rendering glitch instead of script execution in the admin's session.
//!
//! Inline `<script>` blocks are allowed only when they carry the
//! per-response nonce, so markup injected at runtime (`<img onerror=…>`,
//! `<a href="javascript:…">`) cannot run. Styles are deliberately left
//! unrestricted: templates use inline `style=` attributes and xterm.js
//! injects `<style>` elements, and CSS injection is not the threat here.
//!
//! Applied to the UI router only. `/docs` serves a Swagger UI bundle
//! fetched at image build time whose CSP needs are not pinned here, and
//! the JSON API does not render HTML.

use axum::{
    extract::Request,
    http::{header, HeaderValue},
    middleware::Next,
    response::Response,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use rand::RngCore;

/// Per-response CSP nonce, placed in request extensions by
/// [`middleware`] for handlers that render inline scripts.
#[derive(Clone, Debug)]
pub struct CspNonce(pub String);

fn new_nonce() -> String {
    let mut buf = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut buf);
    STANDARD.encode(buf)
}

pub fn policy(nonce: &str) -> String {
    format!(
        "script-src 'self' 'nonce-{nonce}'; \
         object-src 'none'; \
         base-uri 'none'; \
         frame-ancestors 'none'; \
         form-action 'self'"
    )
}

/// Generate a fresh nonce for every request, expose it to the handler,
/// and attach the matching policy to the response. The nonce must never
/// be reused or cached: an attacker who learns it can inject scripts.
pub async fn middleware(mut req: Request, next: Next) -> Response {
    let nonce = new_nonce();
    req.extensions_mut().insert(CspNonce(nonce.clone()));
    let mut resp = next.run(req).await;
    if let Ok(v) = HeaderValue::from_str(&policy(&nonce)) {
        resp.headers_mut()
            .insert(header::CONTENT_SECURITY_POLICY, v);
    }
    resp
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nonces_are_unique_and_header_safe() {
        let a = new_nonce();
        let b = new_nonce();
        assert_ne!(a, b);
        assert!(HeaderValue::from_str(&policy(&a)).is_ok());
    }

    #[test]
    fn policy_blocks_inline_script_without_nonce() {
        let p = policy("abc");
        assert!(p.contains("script-src 'self' 'nonce-abc'"));
        assert!(!p.contains("unsafe-inline"));
        assert!(!p.contains("unsafe-eval"));
    }
}
