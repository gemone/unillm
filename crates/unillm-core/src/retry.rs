//! Retry policy (`DESIGN.md` §15.2).
//!
//! Retries transport faults and retriable upstream statuses (5xx, 429); never retries client
//! errors (4xx except 429), auth, validation, or not-found. Uses exponential backoff without
//! jitter (no `rand` dependency); the proxy/SDK may layer jitter on top.

use std::time::Duration;

use crate::error::CoreError;

/// Error classification for multi-key failover and retry decisions (Bifrost-inspired).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorClass {
    /// Key-specific failure (rate limit, quota exceeded, invalid/unauthorized key).
    /// Rotate to another key immediately without sleeping.
    KeyError,
    /// Upstream infrastructure or network fault (5xx, IO, stream disconnect).
    /// Retry the same key with backoff before falling back.
    Transient,
    /// Caller/request error (400, 404, serde, other 4xx).
    /// Fail fast; neither key rotation nor fallback will help.
    ClientError,
}

/// Classify a [`CoreError`] to decide between key rotation, retry, and fast-fail.
pub fn classify_error(err: &CoreError) -> ErrorClass {
    match err {
        CoreError::RateLimited { .. } | CoreError::Unauthorized { .. } => ErrorClass::KeyError,
        CoreError::ProviderError {
            status: 402 | 429, ..
        } => ErrorClass::KeyError,
        CoreError::Io { .. } | CoreError::Stream { .. } => ErrorClass::Transient,
        CoreError::ProviderError { status, .. } if *status >= 500 => ErrorClass::Transient,
        _ => ErrorClass::ClientError,
    }
}

/// How aggressively to retry a request (`DESIGN.md` §15.2).
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    pub max_retries: u32,
    pub base_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 2,
            base_delay: Duration::from_millis(500),
        }
    }
}

impl RetryPolicy {
    /// No retries — fail on the first error.
    pub const fn none() -> Self {
        Self {
            max_retries: 0,
            base_delay: Duration::ZERO,
        }
    }

    /// Whether `err` is worth retrying (`DESIGN.md` §15.2).
    pub fn should_retry(&self, err: &CoreError) -> bool {
        match err {
            CoreError::Io { .. } | CoreError::Stream { .. } => true,
            CoreError::ProviderError { status, .. } => *status >= 500 || *status == 429,
            _ => false,
        }
    }

    /// Backoff before the `attempt`-th retry (0-indexed): `base_delay * 2^attempt`.
    pub fn delay(&self, attempt: u32) -> Duration {
        self.base_delay * 2u32.saturating_pow(attempt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::CoreError;

    #[test]
    fn retries_io_stream_5xx_429() {
        let p = RetryPolicy::default();
        assert!(p.should_retry(&CoreError::Io {
            message: "x".into()
        }));
        assert!(p.should_retry(&CoreError::Stream {
            message: "x".into()
        }));
        assert!(p.should_retry(&CoreError::ProviderError {
            status: 500,
            message: "x".into(),
            raw: None
        }));
        assert!(p.should_retry(&CoreError::ProviderError {
            status: 429,
            message: "x".into(),
            raw: None
        }));
    }

    #[test]
    fn does_not_retry_client_errors() {
        let p = RetryPolicy::default();
        assert!(!p.should_retry(&CoreError::InvalidRequest {
            message: "x".into()
        }));
        assert!(!p.should_retry(&CoreError::Unauthorized {
            message: "x".into()
        }));
        assert!(!p.should_retry(&CoreError::NotFound {
            message: "x".into()
        }));
        assert!(!p.should_retry(&CoreError::ProviderError {
            status: 400,
            message: "x".into(),
            raw: None
        }));
    }

    #[test]
    fn backoff_grows() {
        let p = RetryPolicy::default();
        assert_eq!(p.delay(0), Duration::from_millis(500));
        assert_eq!(p.delay(1), Duration::from_millis(1000));
        assert_eq!(p.delay(2), Duration::from_millis(2000));
    }

    #[test]
    fn classify_error_variants() {
        assert_eq!(
            classify_error(&CoreError::RateLimited {
                message: "rl".into()
            }),
            ErrorClass::KeyError
        );
        assert_eq!(
            classify_error(&CoreError::Unauthorized {
                message: "bad key".into()
            }),
            ErrorClass::KeyError
        );
        assert_eq!(
            classify_error(&CoreError::ProviderError {
                status: 402,
                message: "quota".into(),
                raw: None,
            }),
            ErrorClass::KeyError
        );
        assert_eq!(
            classify_error(&CoreError::ProviderError {
                status: 429,
                message: "too many".into(),
                raw: None,
            }),
            ErrorClass::KeyError
        );
        assert_eq!(
            classify_error(&CoreError::Io {
                message: "reset".into()
            }),
            ErrorClass::Transient
        );
        assert_eq!(
            classify_error(&CoreError::Stream {
                message: "eof".into()
            }),
            ErrorClass::Transient
        );
        assert_eq!(
            classify_error(&CoreError::ProviderError {
                status: 503,
                message: "down".into(),
                raw: None,
            }),
            ErrorClass::Transient
        );
        assert_eq!(
            classify_error(&CoreError::InvalidRequest {
                message: "bad".into()
            }),
            ErrorClass::ClientError
        );
        assert_eq!(
            classify_error(&CoreError::NotFound {
                message: "nope".into()
            }),
            ErrorClass::ClientError
        );
        assert_eq!(
            classify_error(&CoreError::ProviderError {
                status: 400,
                message: "bad".into(),
                raw: None,
            }),
            ErrorClass::ClientError
        );
    }
}
