pub const HEADER_SESSION_ID: &str = "Mcp-Session-Id";
pub const HEADER_LAST_EVENT_ID: &str = "Last-Event-Id";
pub const HEADER_MCP_PROTOCOL_VERSION: &str = "MCP-Protocol-Version";
pub const EVENT_STREAM_MIME_TYPE: &str = "text/event-stream";
pub const JSON_MIME_TYPE: &str = "application/json";

// SEP-2243 standard headers, gated on protocol version >= 2026-07-28.
pub const HEADER_MCP_METHOD: &str = "Mcp-Method";
pub const HEADER_MCP_NAME: &str = "Mcp-Name";
pub const HEADER_MCP_PARAM_PREFIX: &str = "Mcp-Param-";

/// Sentinel wrapping a Base64-encoded SEP-2243 header value (`=?base64?<b64>?=`).
pub const BASE64_HEADER_PREFIX: &str = "=?base64?";
pub const BASE64_HEADER_SUFFIX: &str = "?=";

/// Every `WWW-Authenticate` field, in order, joined with `", "`.
///
/// `HeaderMap::get` returns only the first field, so a `Basic` challenge
/// added by a proxy would hide the server's `Bearer` challenge. A field that
/// is not visible ASCII fails the whole header instead of being skipped.
/// Same signature and behaviour as the helper in upstream PR #1418.
#[cfg(feature = "client-side-sse")]
pub(crate) fn www_authenticate_header(
    headers: &http::HeaderMap,
) -> Result<Option<String>, http::header::ToStrError> {
    let mut values = headers.get_all(http::header::WWW_AUTHENTICATE).iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    let mut combined = first.to_str()?.to_owned();
    for value in values {
        combined.push_str(", ");
        combined.push_str(value.to_str()?);
    }
    Ok(Some(combined))
}

#[cfg(all(test, feature = "client-side-sse"))]
mod www_authenticate_header_tests {
    use super::*;

    #[test]
    fn joins_repeated_fields_in_order() {
        let mut headers = http::HeaderMap::new();
        assert_eq!(www_authenticate_header(&headers).unwrap(), None);
        headers.append(
            http::header::WWW_AUTHENTICATE,
            http::HeaderValue::from_static(r#"Basic realm="proxy""#),
        );
        headers.append(
            http::header::WWW_AUTHENTICATE,
            http::HeaderValue::from_static(r#"Bearer resource_metadata="/prm", scope="read""#),
        );
        assert_eq!(
            www_authenticate_header(&headers).unwrap().as_deref(),
            Some(r#"Basic realm="proxy", Bearer resource_metadata="/prm", scope="read""#)
        );
    }

    #[test]
    fn malformed_later_field_is_not_silently_ignored() {
        let mut headers = http::HeaderMap::new();
        headers.append(
            http::header::WWW_AUTHENTICATE,
            http::HeaderValue::from_static("Bearer error=\"insufficient_scope\", scope=\"read\""),
        );
        headers.append(
            http::header::WWW_AUTHENTICATE,
            http::HeaderValue::from_bytes(&[0xff]).unwrap(),
        );
        assert!(www_authenticate_header(&headers).is_err());
    }
}
