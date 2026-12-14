//! Caller authentication for the Conductor API.
//!
//! A request is authenticated by one of these, checked in this order:
//!
//! 1. `security.allow_dashboard_without_token` admits unauthenticated
//!    reads (`conductor:observe` routes only).  It is off in production.
//! 2. When no credential source is configured (no admin token and no
//!    Customers session URL) every authenticated route fails closed with 503,
//!    unless `security.insecure_allow_unauthenticated` is set for local
//!    development.
//! 3. The admin token (`security.admin_token`), compared in constant time.
//!    It holds `conductor:control`.
//! 4. An intake token (`security.intake_tokens`) is refused here with 401:
//!    only `POST /api/v1/work-items` accepts it, under its own rules.
//! 5. Any other bearer is checked against Customers (`/api/session`,
//!    `security.customers_session_url`): the identity's
//!    `service_access.<customers_service_key>.access_level` must be
//!    `observe`, `use` or `control`, and at least the route's level.
//!
//! The admin token and intake tokens are matched before Customers is asked,
//! so they never leave Conductor.

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use axum::http::{HeaderMap, StatusCode, header};
use reqwest::Client;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::RwLock;

use crate::{config::SecurityConfig, error::ApiError};

/// The Customers `service_access` levels, lowest first.  A level implies
/// every level below it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AccessLevel {
    Observe,
    Use,
    Control,
}

impl AccessLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Observe => "observe",
            Self::Use => "use",
            Self::Control => "control",
        }
    }

    /// Parses a Customers `access_level`.  `none`, an empty value and
    /// anything unknown grant nothing.
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "observe" => Some(Self::Observe),
            "use" => Some(Self::Use),
            "control" => Some(Self::Control),
            _ => None,
        }
    }
}

/// A Customers identity and the Conductor level Customers resolved for it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CustomersPrincipal {
    pub user: String,
    pub identity_type: String,
    /// `None` when the identity is signed in but holds no Conductor access.
    pub level: Option<AccessLevel>,
}

impl CustomersPrincipal {
    /// The `source` Conductor records on work items this caller files.
    pub fn source(&self) -> String {
        format!("customers:{}", self.user)
    }
}

/// Who made an authorised request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Caller {
    /// `security.allow_dashboard_without_token` admitted an unauthenticated
    /// read.
    OpenRead,
    /// `security.insecure_allow_unauthenticated` with no credential source
    /// configured: local development only.
    InsecureDev,
    /// The configured admin token.
    Admin,
    /// A Customers identity with at least the route's level.
    Customers(CustomersPrincipal),
}

impl Caller {
    /// True for callers that hold the whole API: the admin token, a
    /// Customers identity with `conductor:control`, or the insecure
    /// development mode.  Anyone else filing a work item is held to the
    /// held-item rules (see `intake::HeldFiler`).
    pub fn has_control(&self) -> bool {
        match self {
            Self::Admin | Self::InsecureDev => true,
            Self::Customers(principal) => principal.level == Some(AccessLevel::Control),
            Self::OpenRead => false,
        }
    }
}

/// The bearer token from the `Authorization` header.
pub fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

/// Compares SHA-256 digests, so neither the content nor the length of the
/// expected value shows in the comparison time.
pub fn constant_time_eq(expected: &str, supplied: &str) -> bool {
    let expected = Sha256::digest(expected.as_bytes());
    let supplied = Sha256::digest(supplied.as_bytes());
    expected
        .iter()
        .zip(supplied.iter())
        .fold(0u8, |difference, (left, right)| difference | (left ^ right))
        == 0
}

/// Maps a Customers `/api/session` answer to a principal.  Returns `None`
/// when the session is not authenticated or names no user.
pub fn principal_from_session(payload: &Value, service_key: &str) -> Option<CustomersPrincipal> {
    if payload.get("authenticated").and_then(Value::as_bool) != Some(true) {
        return None;
    }
    let user = payload
        .get("user")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())?
        .to_string();
    let identity_type = payload
        .get("identity_type")
        .and_then(Value::as_str)
        .map(|value| value.trim().to_ascii_lowercase())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "user".to_string());
    let level = payload
        .get("service_access")
        .and_then(|access| access.get(service_key))
        .and_then(|entry| entry.get("access_level"))
        .and_then(Value::as_str)
        .and_then(AccessLevel::parse);
    Some(CustomersPrincipal {
        user,
        identity_type,
        level,
    })
}

/// Why Customers could not vouch for a token.
#[derive(Debug, PartialEq, Eq)]
pub enum SessionError {
    /// Customers was unreachable or answered with an error: fail closed.
    Unavailable,
}

#[derive(Clone)]
struct CacheEntry {
    principal: Option<CustomersPrincipal>,
    expires_at: Instant,
}

/// Validates bearer tokens against Customers `/api/session`, with a short
/// cache keyed by the token's SHA-256 digest (raw tokens are not kept).
pub struct CustomersSessionValidator {
    session_url: String,
    service_key: String,
    positive_ttl: Duration,
    negative_ttl: Duration,
    request_timeout: Duration,
    cache: RwLock<HashMap<[u8; 32], CacheEntry>>,
}

impl CustomersSessionValidator {
    const MAX_CACHE_ENTRIES: usize = 1024;

    pub fn from_config(security: &SecurityConfig) -> Option<Self> {
        let session_url = security
            .customers_session_url
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())?
            .to_string();
        let positive_ttl = Duration::from_secs(security.customers_cache_ttl_seconds);
        Some(Self {
            session_url,
            service_key: security.customers_service_key.trim().to_string(),
            positive_ttl,
            negative_ttl: positive_ttl.min(Duration::from_secs(2)),
            request_timeout: Duration::from_secs(security.customers_timeout_seconds.max(1)),
            cache: RwLock::new(HashMap::new()),
        })
    }

    pub fn service_key(&self) -> &str {
        &self.service_key
    }

    /// The principal Customers resolves for `token`; `Ok(None)` when
    /// Customers does not recognise it.
    pub async fn resolve(
        &self,
        http: &Client,
        token: &str,
    ) -> Result<Option<CustomersPrincipal>, SessionError> {
        let key: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let now = Instant::now();
        if let Some(entry) = self.cache.read().await.get(&key)
            && entry.expires_at > now
        {
            return Ok(entry.principal.clone());
        }

        let response = http
            .get(&self.session_url)
            .header(header::ACCEPT, "application/json")
            .bearer_auth(token)
            .timeout(self.request_timeout)
            .send()
            .await
            .map_err(|_| SessionError::Unavailable)?;
        let status = response.status();
        let principal = if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            None
        } else if status.is_success() {
            let payload = response
                .json::<Value>()
                .await
                .map_err(|_| SessionError::Unavailable)?;
            principal_from_session(&payload, &self.service_key)
        } else {
            return Err(SessionError::Unavailable);
        };

        let ttl = if principal.is_some() {
            self.positive_ttl
        } else {
            self.negative_ttl
        };
        if !ttl.is_zero() {
            let mut cache = self.cache.write().await;
            cache.retain(|_, entry| entry.expires_at > now);
            if cache.len() >= Self::MAX_CACHE_ENTRIES {
                cache.clear();
            }
            cache.insert(
                key,
                CacheEntry {
                    principal: principal.clone(),
                    expires_at: now + ttl,
                },
            );
        }
        Ok(principal)
    }
}

/// 403 naming the scope the route needs (`insufficient_scope`).
pub fn insufficient_scope(service_key: &str, required: AccessLevel) -> ApiError {
    ApiError::forbidden(format!(
        "insufficient_scope: this route needs {service_key}:{}",
        required.as_str()
    ))
}

/// 503 for a Conductor that has no credential source configured.
pub fn not_configured() -> ApiError {
    ApiError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "Conductor API authentication is not configured: set security.admin_token or \
         security.customers_session_url (security.insecure_allow_unauthenticated is for \
         local development only)",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn levels_are_ordered_and_parse_case_insensitively() {
        assert!(AccessLevel::Observe < AccessLevel::Use);
        assert!(AccessLevel::Use < AccessLevel::Control);
        assert_eq!(AccessLevel::parse(" Control "), Some(AccessLevel::Control));
        assert_eq!(AccessLevel::parse("use"), Some(AccessLevel::Use));
        assert_eq!(AccessLevel::parse("observe"), Some(AccessLevel::Observe));
        for none in ["none", "", "admin", "write"] {
            assert_eq!(AccessLevel::parse(none), None, "{none}");
        }
    }

    #[test]
    fn session_payload_maps_the_conductor_claim_only() {
        let payload = json!({
            "authenticated": true,
            "user": "svc-conductor-agent",
            "identity_type": "service_account",
            "service_access": {
                "conductor": {"access_level": "use"},
                "refiner": {"access_level": "control"}
            }
        });
        let principal = principal_from_session(&payload, "conductor").expect("principal");
        assert_eq!(principal.user, "svc-conductor-agent");
        assert_eq!(principal.identity_type, "service_account");
        assert_eq!(principal.level, Some(AccessLevel::Use));
        assert_eq!(principal.source(), "customers:svc-conductor-agent");

        // Another service's control grant gives nothing here.
        let other = principal_from_session(&payload, "gail").expect("principal");
        assert_eq!(other.level, None);
    }

    #[test]
    fn unauthenticated_or_anonymous_sessions_are_not_principals() {
        for payload in [
            json!({"authenticated": false, "user": null}),
            json!({"authenticated": true, "user": "  "}),
            json!({"authenticated": "true", "user": "alice"}),
            json!({"user": "alice"}),
        ] {
            assert_eq!(
                principal_from_session(&payload, "conductor"),
                None,
                "{payload}"
            );
        }
        let none = principal_from_session(
            &json!({"authenticated": true, "user": "alice",
                    "service_access": {"conductor": {"access_level": "none"}}}),
            "conductor",
        )
        .expect("principal");
        assert_eq!(none.level, None);
        assert_eq!(none.identity_type, "user");
    }

    #[test]
    fn control_is_held_by_admin_dev_and_control_principals_only() {
        let principal = |level| {
            Caller::Customers(CustomersPrincipal {
                user: "alice".to_string(),
                identity_type: "user".to_string(),
                level,
            })
        };
        assert!(Caller::Admin.has_control());
        assert!(Caller::InsecureDev.has_control());
        assert!(principal(Some(AccessLevel::Control)).has_control());
        assert!(!principal(Some(AccessLevel::Use)).has_control());
        assert!(!principal(Some(AccessLevel::Observe)).has_control());
        assert!(!Caller::OpenRead.has_control());
    }

    #[test]
    fn constant_time_comparison_matches_exact_values_only() {
        assert!(constant_time_eq("secret", "secret"));
        for other in ["", "secre", "secret ", "Secret", "secretx"] {
            assert!(!constant_time_eq("secret", other), "{other}");
        }
    }
}
