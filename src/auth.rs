use std::{sync::Arc, time::Duration};

use anyhow::{Result, anyhow, ensure};
use jsonwebtoken::{
    Algorithm, DecodingKey, Validation, dangerous, decode, decode_header, jwk::JwkSet,
};
use serde::Deserialize;
use tokio::{sync::Mutex, time::Instant};
use tonic::Status;

use crate::config::{JwtConfig, Listener};

const ISSUERS: [&str; 6] = [
    "https://idbrokerbts.webex.com/idb",
    "https://idbrokerbts-eu.webex.com/idb",
    "https://idbroker.webex.com/idb",
    "https://idbroker-eu.webex.com/idb",
    "https://idbroker-b-us.webex.com/idb",
    "https://idbroker-ca.webex.com/idb",
];

#[derive(Clone)]
pub struct Auth {
    profile: Option<JwtConfig>,
    keys: Arc<KeyCache>,
}

#[derive(Clone)]
pub struct KeyCache {
    http: reqwest::Client,
    issuers: Arc<[Mutex<Keys>; ISSUERS.len()]>,
}

#[derive(Default)]
struct Keys {
    jwks: Option<JwkSet>,
    fetched: Option<Instant>,
    attempted: Option<Instant>,
}

#[derive(Deserialize)]
struct Issuer {
    iss: String,
}

#[derive(Deserialize)]
struct Claims {
    jti: String,
    #[serde(rename = "com.cisco.datasource.url")]
    url: String,
    #[serde(rename = "com.cisco.datasource.schema.uuid")]
    schema: String,
}

impl KeyCache {
    pub fn new() -> Result<Self> {
        Ok(Self {
            http: http_client()?,
            issuers: Arc::new(std::array::from_fn(|_| Mutex::new(Keys::default()))),
        })
    }

    async fn lookup(&self, index: usize, kid: &str) -> Result<DecodingKey> {
        let mut slot = self.issuers[index].lock().await;
        if slot
            .fetched
            .is_some_and(|time| time.elapsed() < Duration::from_secs(3600))
            && let Some(jwk) = slot.jwks.as_ref().and_then(|keys| keys.find(kid))
        {
            return Ok(DecodingKey::from_jwk(jwk)?);
        }
        if slot
            .attempted
            .is_none_or(|time| time.elapsed() >= Duration::from_secs(20))
        {
            slot.attempted = Some(Instant::now());
            let url = format!("{}/oauth2/v2/keys/verificationjwk", ISSUERS[index]);
            let response = self.http.get(url).send().await?.error_for_status()?;
            let jwks: JwkSet = serde_json::from_slice(&read_limited(response, 128 * 1024).await?)?;
            slot.jwks = Some(jwks);
            slot.fetched = Some(Instant::now());
        }
        ensure!(
            slot.fetched
                .is_some_and(|time| time.elapsed() < Duration::from_secs(3600)),
            "JWKS unavailable"
        );
        let jwk = slot
            .jwks
            .as_ref()
            .and_then(|keys| keys.find(kid))
            .ok_or_else(|| anyhow!("unknown JWT key"))?;
        Ok(DecodingKey::from_jwk(jwk)?)
    }
}

impl Auth {
    pub fn new(listener: &Listener, keys: Arc<KeyCache>) -> Self {
        Self {
            profile: listener.jwt.clone(),
            keys,
        }
    }

    pub async fn authorize(&self, header: Option<&str>, loopback: bool) -> Result<(), Status> {
        let Some(profile) = &self.profile else {
            return if loopback {
                Ok(())
            } else {
                Err(Status::unauthenticated("loopback required"))
            };
        };
        let result = match header {
            Some(header) => self.validate(header, profile).await,
            None => Err(anyhow!("missing authorization")),
        };
        result.map_err(|_| Status::unauthenticated("invalid datasource authorization"))
    }

    async fn validate(&self, header: &str, profile: &JwtConfig) -> Result<()> {
        let header = header.trim();
        let token = match header.split_once(' ') {
            Some((scheme, token)) if scheme.eq_ignore_ascii_case("bearer") => token.trim(),
            _ => header,
        };
        ensure!((1..=8192).contains(&token.len()), "invalid token length");
        let header = decode_header(token)?;
        ensure!(header.alg == Algorithm::RS256, "unexpected token algorithm");
        let kid = header
            .kid
            .filter(|kid| !kid.is_empty() && kid.len() <= 256)
            .ok_or_else(|| anyhow!("token key ID is required"))?;
        let issuer = dangerous::insecure_decode::<Issuer>(token)?.claims.iss;
        let index = ISSUERS
            .iter()
            .position(|value| *value == issuer)
            .ok_or_else(|| anyhow!("unknown token issuer"))?;
        let key = self.keys.lookup(index, &kid).await?;
        let mut validation = Validation::new(Algorithm::RS256);
        validation.set_issuer(&[issuer]);
        validation.set_audience(&[&profile.audience]);
        validation.sub = Some(profile.subject.clone());
        validation.set_required_spec_claims(&["exp", "iss", "aud", "sub"]);
        validation.validate_nbf = true;
        validation.leeway = 15;
        let claims = decode::<Claims>(token, &key, &validation)?.claims;
        ensure!(
            !claims.jti.trim().is_empty()
                && claims.url == profile.datasource_url
                && claims.schema == profile.schema_id,
            "JWT datasource claims do not match"
        );
        Ok(())
    }
}

pub(crate) fn http_client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::none())
        .https_only(true)
        .build()?)
}

pub(crate) async fn read_limited(mut response: reqwest::Response, max: usize) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            body.len().saturating_add(chunk.len()) <= max,
            "upstream reply exceeds size limit"
        );
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}
