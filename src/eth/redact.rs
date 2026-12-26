//! Cuts URLs down to scheme, host and port before `eth` puts them into errors, logs or `Debug`.

use super::alloy::transports::http::reqwest::{self, Url};
use super::alloy::transports::{RpcError, TransportError, TransportErrorKind};

// Keys can sit in the userinfo, path, query or fragment
pub(super) fn origin(url: &str) -> String {
    Url::parse(url)
        .ok()
        .map(|url| url.origin())
        .filter(|origin| origin.is_tuple())
        .map_or_else(
            || "<invalid url>".into(),
            |origin| origin.ascii_serialization(),
        )
}

/// The same error variant, so that matching and downcasting keep working.
pub(super) fn redact(err: TransportError) -> TransportError {
    match err {
        RpcError::Transport(TransportErrorKind::Custom(cause)) => {
            let cause = match cause.downcast::<reqwest::Error>() {
                Ok(err) => Box::new(cut(*err)),
                Err(other) => other,
            };
            RpcError::Transport(TransportErrorKind::Custom(cause))
        }
        other => other,
    }
}

fn cut(mut err: reqwest::Error) -> reqwest::Error {
    match err.url_mut() {
        Some(url) if url.origin().is_tuple() => {
            url.set_path("");
            url.set_query(None);
            url.set_fragment(None);
            // Both fail only for URLs without a host, which have no tuple origin
            let _ = url.set_username("");
            let _ = url.set_password(None);
            err
        }
        _ => err.without_url(),
    }
}

/// For errors that carry URLs only as text.
#[cfg(feature = "hypersync")]
pub(super) fn redact_text(text: &str) -> String {
    // A serialized URL contains neither whitespace nor quotes, but may contain parentheses
    text.split_inclusive(|c: char| c.is_whitespace() || c == '"')
        .map(redact_word)
        .collect()
}

#[cfg(feature = "hypersync")]
fn redact_word(word: &str) -> String {
    let Some(separator) = word.find("://") else {
        return word.to_owned();
    };
    let start = word[..separator]
        .rfind(|c: char| !(c.is_ascii_alphanumeric() || "+-.".contains(c)))
        .map_or(0, |i| i + 1);
    let url = word[start..].trim_end_matches(|c: char| c.is_whitespace() || "\"),".contains(c));
    let (prefix, suffix) = (&word[..start], &word[start + url.len()..]);
    format!("{prefix}{}{suffix}", origin(url))
}
