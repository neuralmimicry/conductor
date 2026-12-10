//! Least-privilege work-item intake.
//!
//! An intake token (`security.intake_tokens`) lets a service such as the
//! AMES discovery loop file work items for a human without holding the
//! admin token.  The token is accepted only by `POST /api/v1/work-items`,
//! and only for an item that cannot run without a human:
//!
//! - its `dedupe_key` starts with the token's `dedupe_key_prefix`;
//! - `execution_approved` and `admin_override` are false;
//! - its status is one of [`INTAKE_STATUSES`] (absent means `on_hold`);
//! - `verification_required` is not false and `validated_stages` is empty;
//! - its tags include every `required_tags` entry.
//!
//! Conductor records the item with the source `intake:<client_id>`.  A repeat
//! with the same `dedupe_key` returns the stored item unchanged, and a
//! `dedupe_key` that belongs to any other source is refused with 409.

use axum::http::{HeaderMap, header};
use sha2::{Digest, Sha256};

use crate::{
    config::IntakeToken,
    error::ApiError,
    models::{NewWorkItem, WorkItem, WorkStatus},
};

/// Statuses an intake client may file an item in.  Both wait for approval:
/// the executor claims only approved `scheduled` items, so neither can run
/// until a human (or, where policy allows, the approval loop) approves it.
/// `scheduled` is refused because it is the queue to run, and the terminal
/// and `in_operation` states describe work that has already started.
pub const INTAKE_STATUSES: [WorkStatus; 2] = [WorkStatus::OnHold, WorkStatus::Planned];

/// The bearer token from the `Authorization` header, read the same way as
/// the admin check reads it.
pub fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

/// The intake client whose token was supplied, if any.  Every configured
/// token is compared in constant time.
pub fn match_intake_token<'a>(
    tokens: &'a [IntakeToken],
    supplied: Option<&str>,
) -> Option<&'a IntakeToken> {
    let supplied = supplied?;
    let mut matched = None;
    for entry in tokens {
        if !entry.token.is_empty() && constant_time_eq(&entry.token, supplied) && matched.is_none()
        {
            matched = Some(entry);
        }
    }
    matched
}

/// Compare SHA-256 digests so neither the content nor the length of the
/// expected token shows in the comparison time.
fn constant_time_eq(expected: &str, supplied: &str) -> bool {
    let expected = Sha256::digest(expected.as_bytes());
    let supplied = Sha256::digest(supplied.as_bytes());
    expected
        .iter()
        .zip(supplied.iter())
        .fold(0u8, |difference, (left, right)| difference | (left ^ right))
        == 0
}

/// Check a request against the intake rules and apply the server-side
/// values: the source becomes `intake:<client_id>`, an absent status becomes
/// `on_hold` and an absent `verification_required` becomes true.  Returns
/// the trimmed `dedupe_key`.
pub fn admit_intake_work_item(
    client: &IntakeToken,
    request: &mut NewWorkItem,
) -> Result<String, ApiError> {
    let forbidden = |reason: String| {
        ApiError::forbidden(format!(
            "intake client '{}' may not file this work item: {reason}",
            client.client_id
        ))
    };

    let dedupe_key = request
        .dedupe_key
        .as_deref()
        .map(str::trim)
        .unwrap_or_default()
        .to_string();
    if dedupe_key.len() <= client.dedupe_key_prefix.len()
        || !dedupe_key.starts_with(&client.dedupe_key_prefix)
    {
        return Err(forbidden(format!(
            "dedupe_key must start with '{}' and name an item after it",
            client.dedupe_key_prefix
        )));
    }
    if request.execution_approved {
        return Err(forbidden("execution_approved must be false".to_string()));
    }
    if request.admin_override {
        return Err(forbidden("admin_override must be false".to_string()));
    }
    let status = *request.status.get_or_insert(WorkStatus::OnHold);
    if !INTAKE_STATUSES.contains(&status) {
        return Err(forbidden(format!(
            "status must be on_hold or planned, not {}",
            status.as_str()
        )));
    }
    if request.verification_required == Some(false) {
        return Err(forbidden(
            "verification_required must not be false".to_string(),
        ));
    }
    request.verification_required = Some(true);
    if !request.validated_stages.is_empty() {
        return Err(forbidden("validated_stages must be empty".to_string()));
    }
    let missing: Vec<&str> = client
        .required_tags
        .iter()
        .filter(|required| {
            !request
                .tags
                .iter()
                .any(|tag| tag.trim().eq_ignore_ascii_case(required))
        })
        .map(String::as_str)
        .collect();
    if !missing.is_empty() {
        return Err(forbidden(format!(
            "tags must include {}",
            missing.join(", ")
        )));
    }

    request.dedupe_key = Some(dedupe_key.clone());
    request.source = Some(client.source());
    Ok(dedupe_key)
}

/// The response to an intake request whose `dedupe_key` is already stored:
/// the client's own item is returned unchanged (a retry is not an error and
/// never modifies an item a human may since have approved), and an item from
/// any other source is refused without modification.
pub fn existing_intake_item(
    client: &IntakeToken,
    existing: WorkItem,
) -> Result<WorkItem, ApiError> {
    if existing.source == client.source() {
        Ok(existing)
    } else {
        Err(ApiError::conflict(format!(
            "a work item with dedupe_key '{}' already exists and was not filed by intake client '{}'",
            existing.dedupe_key.as_deref().unwrap_or_default(),
            client.client_id
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client(token: &str) -> IntakeToken {
        IntakeToken {
            client_id: "ames-discovery".to_string(),
            token: token.to_string(),
            dedupe_key_prefix: "ames-hil:".to_string(),
            required_tags: vec!["human-only".to_string()],
        }
    }

    #[test]
    fn matches_only_the_exact_configured_token() {
        let tokens = vec![client("intake-one"), {
            let mut other = client("intake-two");
            other.client_id = "other".to_string();
            other
        }];
        assert_eq!(
            match_intake_token(&tokens, Some("intake-two")).map(|entry| entry.client_id.as_str()),
            Some("other")
        );
        for supplied in [
            None,
            Some(""),
            Some("intake"),
            Some("intake-one "),
            Some("intake-onex"),
            Some("INTAKE-ONE"),
        ] {
            assert!(
                match_intake_token(&tokens, supplied).is_none(),
                "{supplied:?}"
            );
        }
        let disabled = vec![client("")];
        assert!(match_intake_token(&disabled, Some("")).is_none());
    }

    #[test]
    fn the_prefix_alone_is_not_a_dedupe_key() {
        let mut request: NewWorkItem = serde_json::from_value(serde_json::json!({
            "title": "t", "summary": "s", "dedupe_key": "ames-hil:", "tags": ["human-only"],
        }))
        .expect("request");
        assert!(admit_intake_work_item(&client("x"), &mut request).is_err());
    }

    #[test]
    fn required_tags_match_case_insensitively_like_policy_keywords() {
        let mut request: NewWorkItem = serde_json::from_value(serde_json::json!({
            "title": "t", "summary": "s", "dedupe_key": " ames-hil:1 ", "tags": [" Human-Only "],
        }))
        .expect("request");
        let key = admit_intake_work_item(&client("x"), &mut request).expect("admitted");
        assert_eq!(key, "ames-hil:1");
        assert_eq!(request.status, Some(WorkStatus::OnHold));
        assert_eq!(request.verification_required, Some(true));
        assert_eq!(request.source.as_deref(), Some("intake:ames-discovery"));
    }
}
