//! TOTP enrollment and revocable HTTP sessions stay inside the control adapter.

mod store;
pub use store::secure_directory;

use std::{
    collections::HashMap,
    fs::File,
    io::{self, ErrorKind},
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    extract::{Extension, State},
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use data_encoding::{BASE32_NOPAD, BASE64URL_NOPAD};
use ring::{
    digest, hmac,
    rand::{SecureRandom, SystemRandom},
};
use serde::Deserialize;
use serde_json::{json, Value};
use subtle::ConstantTimeEq;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{Access, ControlState};
use store::{AuthStore, Binding, Enrollment, Pairing, StoredAuth};

const PAIR_SECONDS: u64 = 300;
const SESSION_SECONDS: u64 = 4 * 60 * 60;
const STEP_SECONDS: u64 = 30;
const ATTEMPT_SECONDS: u64 = 60;
const MAX_ATTEMPTS: u8 = 8;
const MAX_SESSIONS: usize = 32;

/// Local CLI and runtime share the same on-disk rules.
pub struct LocalAuth(AuthStore);

impl LocalAuth {
    pub fn open(config: &Path) -> io::Result<Self> {
        Ok(Self(AuthStore::open(config)?))
    }

    pub fn lock_instance(&self) -> io::Result<File> {
        self.0.instance_lock()
    }

    /// Called before publishing runtime.toml on the first initialization.
    pub fn initialize(&self) -> io::Result<()> {
        let _running = self.lock_instance()?;
        let _state = self.0.state_lock()?;
        if !self.0.uses_totp()? {
            self.0.enable_totp()?;
        }
        Ok(())
    }

    pub fn migrate(&self) -> io::Result<()> {
        self.initialize()
    }

    pub fn reset(&self) -> io::Result<()> {
        let _running = self.lock_instance()?;
        let _state = self.0.state_lock()?;
        if !self.0.uses_totp()? {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "migrate this legacy instance first",
            ));
        }
        self.0.save(&StoredAuth::default())
    }

    pub fn issue_pairing_code(&self) -> io::Result<String> {
        let _state = self.0.state_lock()?;
        if !self.0.uses_totp()? {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "migrate this legacy instance first",
            ));
        }
        let mut state = self.0.load()?;
        if state.binding.is_some() {
            return Err(io::Error::new(
                ErrorKind::AlreadyExists,
                "authenticator already bound; reset it locally first",
            ));
        }
        let code = random_token()?;
        state.pairing = Some(Pairing {
            digest: token_digest(&code),
            expires: unix_seconds()?.saturating_add(PAIR_SECONDS),
        });
        state.enrollment = None;
        self.0.save(&state)?;
        Ok(code)
    }

    pub(super) fn verifier(&self) -> io::Result<Option<AuthService>> {
        let _state = self.0.state_lock()?;
        if !self.0.uses_totp()? {
            return Ok(None);
        }
        let state = self.0.load()?;
        Ok(Some(AuthService {
            store: self.0.clone(),
            account: self.0.account(),
            bound: Arc::new(AtomicBool::new(state.binding.is_some())),
            attempts: Mutex::new(None),
            sessions: Mutex::new(HashMap::new()),
        }))
    }
}

#[derive(Clone)]
pub(super) struct SessionLease {
    expires: Instant,
    revoked: CancellationToken,
}

impl SessionLease {
    fn valid(&self, now: Instant) -> bool {
        now < self.expires && !self.revoked.is_cancelled()
    }

    pub(super) async fn closed(&self) {
        tokio::select! {
            () = self.revoked.cancelled() => {},
            () = tokio::time::sleep_until(self.expires) => {},
        }
    }
}

pub(super) struct AuthService {
    store: AuthStore,
    account: String,
    bound: Arc<AtomicBool>,
    attempts: Mutex<Option<(Instant, u8)>>,
    sessions: Mutex<HashMap<[u8; 32], SessionLease>>,
}

impl AuthService {
    pub(super) fn bound(&self) -> bool {
        self.bound.load(Ordering::Acquire)
    }

    pub(super) fn authorize(&self, token: &str) -> Option<SessionLease> {
        if token.len() != 43 {
            return None;
        }
        let sessions = self.sessions.lock().ok()?;
        let session = sessions.get(&token_digest(token))?;
        session.valid(Instant::now()).then(|| session.clone())
    }

    fn rate_limit(&self) -> Result<(), AuthFailure> {
        let mut attempts = self.attempts.lock().map_err(|_| AuthFailure::Unavailable)?;
        let now = Instant::now();
        let (start, count) = attempts.get_or_insert((now, 0));
        if now.duration_since(*start) >= Duration::from_secs(ATTEMPT_SECONDS) {
            (*start, *count) = (now, 0);
        }
        if *count >= MAX_ATTEMPTS {
            return Err(AuthFailure::RateLimited);
        }
        *count += 1;
        Ok(())
    }

    async fn update<T: Send + 'static>(
        &self,
        change: impl FnOnce(&mut StoredAuth, u64) -> Result<T, AuthFailure> + Send + 'static,
    ) -> Result<T, AuthFailure> {
        self.rate_limit()?;
        let store = self.store.clone();
        let bound = Arc::clone(&self.bound);
        tokio::task::spawn_blocking(move || {
            let _lock = store.state_lock()?;
            let mut state = store.load()?;
            let value = change(&mut state, unix_seconds()?)?;
            store.save(&state)?;
            bound.store(state.binding.is_some(), Ordering::Release);
            Ok(value)
        })
        .await
        .map_err(|_| AuthFailure::Unavailable)?
    }

    fn session(&self) -> Result<Json<Value>, AuthFailure> {
        let token = random_token()?;
        let now = Instant::now();
        let mut sessions = self.sessions.lock().map_err(|_| AuthFailure::Unavailable)?;
        sessions.retain(|_, session| session.valid(now));
        if sessions.len() >= MAX_SESSIONS {
            if let Some(key) = sessions
                .iter()
                .min_by_key(|(_, s)| s.expires)
                .map(|(key, _)| *key)
            {
                if let Some(oldest) = sessions.remove(&key) {
                    oldest.revoked.cancel();
                }
            }
        }
        sessions.insert(
            token_digest(&token),
            SessionLease {
                expires: now + Duration::from_secs(SESSION_SECONDS),
                revoked: CancellationToken::new(),
            },
        );
        Ok(Json(json!({"token":token,"expires_in":SESSION_SECONDS})))
    }
}

pub(super) enum AuthFailure {
    Invalid,
    Conflict,
    RateLimited,
    Unavailable,
    Unsupported,
}

impl From<io::Error> for AuthFailure {
    fn from(_: io::Error) -> Self {
        Self::Unavailable
    }
}

impl IntoResponse for AuthFailure {
    fn into_response(self) -> Response {
        let (status, reason) = match self {
            Self::Invalid => (StatusCode::UNAUTHORIZED, "invalid_or_expired_credential"),
            Self::Conflict => (StatusCode::CONFLICT, "binding_state_conflict"),
            Self::RateLimited => (StatusCode::TOO_MANY_REQUESTS, "verification_rate_limited"),
            Self::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "control_auth_unavailable"),
            Self::Unsupported => (StatusCode::NOT_FOUND, "totp_unavailable"),
        };
        let mut response = (status, Json(json!({"error":reason}))).into_response();
        if status == StatusCode::TOO_MANY_REQUESTS {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("60"));
        }
        response
    }
}

fn verifier(state: &ControlState) -> Result<&AuthService, AuthFailure> {
    state.settings.verifier().ok_or(AuthFailure::Unsupported)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PairBegin {
    pairing_code: String,
}

pub(super) async fn begin(
    State(state): State<Arc<ControlState>>,
    Json(input): Json<PairBegin>,
) -> Result<Json<Value>, AuthFailure> {
    let auth = verifier(&state)?;
    let account = auth.account.clone();
    auth.update(move |state, now| {
        if state.binding.is_some() {
            return Err(AuthFailure::Conflict);
        }
        let proof = token_digest(&input.pairing_code);
        if !state
            .pairing
            .as_ref()
            .is_some_and(|pair| now < pair.expires && bool::from(pair.digest.ct_eq(&proof)))
        {
            return Err(AuthFailure::Invalid);
        }
        let secret = random_bytes::<20>()?;
        let enrollment_id = random_token()?;
        let uri = format!(
            "otpauth://totp/PCS:Control-{account}?secret={}&issuer=PCS&algorithm=SHA1&digits=6&period=30",
            BASE32_NOPAD.encode(&secret)
        );
        let encoded = qrcode::QrCode::new(uri.as_bytes()).map_err(|_| AuthFailure::Unavailable)?;
        let qr: Vec<String> = encoded
            .to_colors()
            .chunks(encoded.width())
            .map(|row| {
                row.iter()
                    .map(|c| if *c == qrcode::Color::Dark { '1' } else { '0' })
                    .collect()
            })
            .collect();
        state.pairing = None;
        state.enrollment = Some(Enrollment {
            digest: token_digest(&enrollment_id),
            secret,
            expires: now.saturating_add(PAIR_SECONDS),
        });
        Ok(Json(
            json!({"enrollment_id":enrollment_id,"otpauth_uri":uri,"qr":qr}),
        ))
    })
    .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PairConfirm {
    enrollment_id: String,
    code: String,
}

pub(super) async fn confirm(
    State(state): State<Arc<ControlState>>,
    Json(input): Json<PairConfirm>,
) -> Result<Json<Value>, AuthFailure> {
    let auth = verifier(&state)?;
    auth.update(move |state, now| {
        if state.binding.is_some() {
            return Err(AuthFailure::Conflict);
        }
        let proof = token_digest(&input.enrollment_id);
        let enrollment = state
            .enrollment
            .as_ref()
            .filter(|pending| now < pending.expires && bool::from(pending.digest.ct_eq(&proof)))
            .ok_or(AuthFailure::Invalid)?;
        let step = matching_step(&enrollment.secret, &input.code, now, None)
            .ok_or(AuthFailure::Invalid)?;
        state.binding = Some(Binding {
            secret: enrollment.secret,
            last_step: step,
        });
        state.enrollment = None;
        Ok(())
    })
    .await?;
    auth.session()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Login {
    code: String,
}

pub(super) async fn login(
    State(state): State<Arc<ControlState>>,
    Json(input): Json<Login>,
) -> Result<Json<Value>, AuthFailure> {
    let auth = verifier(&state)?;
    auth.update(move |state, now| {
        let binding = state.binding.as_mut().ok_or(AuthFailure::Conflict)?;
        binding.last_step =
            matching_step(&binding.secret, &input.code, now, Some(binding.last_step))
                .ok_or(AuthFailure::Invalid)?;
        Ok(())
    })
    .await?;
    auth.session()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Logout {}

pub(super) async fn logout(
    State(state): State<Arc<ControlState>>,
    Extension(access): Extension<Access>,
    Json(_input): Json<Logout>,
) -> Result<StatusCode, AuthFailure> {
    verifier(&state)?;
    let session = access.session.ok_or(AuthFailure::Invalid)?;
    session.revoked.cancel();
    Ok(StatusCode::NO_CONTENT)
}

fn unix_seconds() -> io::Result<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|t| t.as_secs())
        .map_err(io::Error::other)
}

fn random_bytes<const LENGTH: usize>() -> io::Result<[u8; LENGTH]> {
    let mut bytes = [0; LENGTH];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| io::Error::other("control credential generation failed"))?;
    Ok(bytes)
}

fn random_token() -> io::Result<String> {
    Ok(BASE64URL_NOPAD.encode(&random_bytes::<32>()?))
}

fn token_digest(token: &str) -> [u8; 32] {
    let digest = digest::digest(&digest::SHA256, token.as_bytes());
    let mut output = [0; 32];
    output.copy_from_slice(digest.as_ref());
    output
}

fn matching_step(secret: &[u8; 20], code: &str, unix: u64, previous: Option<u64>) -> Option<u64> {
    if code.len() != 6 || !code.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let step = unix / STEP_SECONDS;
    let key = hmac::Key::new(hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY, secret);
    [step.checked_sub(1), Some(step), step.checked_add(1)]
        .into_iter()
        .flatten()
        .filter(|step| previous.map_or(true, |previous| *step > previous))
        .filter(|step| {
            bool::from(
                format!("{:06}", hotp(&key, *step) % 1_000_000)
                    .as_bytes()
                    .ct_eq(code.as_bytes()),
            )
        })
        .max()
}

fn hotp(key: &hmac::Key, step: u64) -> u32 {
    let tag = hmac::sign(key, &step.to_be_bytes());
    let bytes = tag.as_ref();
    let offset = usize::from(bytes[19] & 0x0f);
    u32::from_be_bytes([
        bytes[offset] & 0x7f,
        bytes[offset + 1],
        bytes[offset + 2],
        bytes[offset + 3],
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn official_sha1_vectors_and_replay_window() {
        let secret = b"12345678901234567890";
        let now = 59;
        assert_eq!(matching_step(secret, "287082", now, None), Some(1));
        assert_eq!(matching_step(secret, "287082", 60, None), Some(1));
        assert_eq!(matching_step(secret, "287082", 90, None), None);
        assert_eq!(matching_step(secret, "287082", now, Some(1)), None);
        assert_eq!(
            matching_step(secret, "081804", 1_111_111_109, None),
            Some(37_037_036)
        );
    }

    #[tokio::test]
    async fn expired_session_closes_an_idle_event_stream() -> Result<(), Box<dyn std::error::Error>>
    {
        let (_sender, receiver) = tokio::sync::broadcast::channel(1);
        let session = SessionLease {
            expires: Instant::now(),
            revoked: CancellationToken::new(),
        };
        let response =
            super::super::stream_events(receiver, CancellationToken::new(), true, Some(session));
        let body = tokio::time::timeout(
            Duration::from_secs(1),
            axum::body::to_bytes(response.into_body(), 1024),
        )
        .await??;
        assert!(body.is_empty());
        Ok(())
    }
}
