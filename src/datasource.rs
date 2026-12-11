use std::{path::Path, time::Duration};

use anyhow::{Context, Result, anyhow, ensure};
use reqwest::{Method, StatusCode, Url};
use serde::Deserialize;
use serde_json::{Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio_util::sync::CancellationToken;

use crate::{
    auth::{http_client, read_limited},
    config::{DataSourceAuth, JwtConfig, Listener, RefreshConfig},
};

const API: &str = "https://webexapis.com/v1/dataSources";
const RENEW_BEFORE: i64 = 3600;

pub async fn start(listener: &Listener, shutdown: CancellationToken) -> Result<()> {
    let Some(ds) = &listener.datasource else {
        return Ok(());
    };
    let jwt = listener
        .jwt
        .clone()
        .context("datasource profile requires JWT settings")?;
    let http = http_client()?;
    let credentials = match &ds.auth {
        DataSourceAuth::Static { access_token_env } => Credential::Static(env(access_token_env)?),
        DataSourceAuth::OauthRefresh {
            client_id_env,
            client_secret_env,
            refresh_token_env,
            refresh_token_file,
        } => Credential::Refresh(RefreshCredential::load(&RefreshConfig {
            client_id_env: client_id_env.clone(),
            client_secret_env: client_secret_env.clone(),
            refresh_token_env: refresh_token_env.clone(),
            refresh_token_file: refresh_token_file.clone(),
        })?),
        DataSourceAuth::ServiceApp {
            app_id_env,
            client_id_env,
            client_secret_env,
            org_id_env,
            owner_token_env,
            owner_oauth,
        } => {
            let owner = match (owner_token_env.as_ref(), owner_oauth.as_ref()) {
                (Some(name), None) => Owner::Static(env(name)?),
                (None, Some(config)) => Owner::Refresh(RefreshCredential::load(config)?),
                _ => {
                    return Err(anyhow!(
                        "configure exactly one Service App owner credential"
                    ));
                }
            };
            Credential::ServiceApp {
                app_id: env(app_id_env)?,
                id: env(client_id_env)?,
                secret: env(client_secret_env)?,
                org: env(org_id_env)?,
                owner,
            }
        }
    };
    let mut manager = Manager {
        http,
        jwt,
        credentials,
        access: None,
    };
    let explicit = ds
        .id_env
        .as_ref()
        .map(|name| std::env::var(name).unwrap_or_default())
        .filter(|value| !value.trim().is_empty());
    let (id, delay) = manager
        .initialize(explicit)
        .await
        .context("initialize managed Webex datasource")?;
    tokio::spawn(async move {
        let mut delay = delay;
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = tokio::time::sleep(delay) => {}
            }
            delay = match manager.renew(&id).await {
                Ok(delay) => {
                    tracing::info!("Webex datasource JWS renewed");
                    delay
                }
                Err(_) => {
                    tracing::warn!("Webex datasource renewal failed; retrying in 60 seconds");
                    Duration::from_secs(60)
                }
            };
        }
    });
    Ok(())
}

struct Manager {
    http: reqwest::Client,
    jwt: JwtConfig,
    credentials: Credential,
    access: Option<(String, tokio::time::Instant)>,
}

enum Credential {
    Static(String),
    Refresh(RefreshCredential),
    ServiceApp {
        app_id: String,
        id: String,
        secret: String,
        org: String,
        owner: Owner,
    },
}

enum Owner {
    Static(String),
    Refresh(RefreshCredential),
}

struct RefreshCredential {
    id: String,
    secret: String,
    refresh: String,
    file: Option<std::path::PathBuf>,
}

impl RefreshCredential {
    fn load(config: &RefreshConfig) -> Result<Self> {
        let refresh = match &config.refresh_token_file {
            Some(path) if path.exists() => std::fs::read_to_string(path)?.trim().to_owned(),
            _ => env(&config.refresh_token_env)?,
        };
        ensure!(!refresh.is_empty(), "missing Webex refresh token");
        Ok(Self {
            id: env(&config.client_id_env)?,
            secret: env(&config.client_secret_env)?,
            refresh,
            file: config.refresh_token_file.clone(),
        })
    }

    async fn exchange(&mut self, http: &reqwest::Client) -> Result<OAuth> {
        let response = oauth_response(http.post("https://webexapis.com/v1/access_token").form(&[
            ("grant_type", "refresh_token"),
            ("client_id", self.id.as_str()),
            ("client_secret", self.secret.as_str()),
            ("refresh_token", self.refresh.as_str()),
        ]))
        .await?;
        if let Some(new) = response
            .refresh_token
            .as_ref()
            .filter(|value| !value.is_empty() && *value != &self.refresh)
        {
            self.refresh.clone_from(new);
            if let Some(file) = &self.file {
                persist_token(file, &self.refresh)?;
            }
        }
        Ok(response)
    }
}

async fn oauth_response(request: reqwest::RequestBuilder) -> Result<OAuth> {
    let response = request.send().await?.error_for_status()?;
    let response: OAuth = serde_json::from_slice(&read_limited(response, 65536).await?)?;
    ensure!(
        !response.access_token.is_empty(),
        "Webex response lacked an access token"
    );
    Ok(response)
}

#[derive(Deserialize)]
struct OAuth {
    access_token: String,
    refresh_token: Option<String>,
    #[serde(default = "default_access_lifetime")]
    expires_in: u64,
}

fn default_access_lifetime() -> u64 {
    3600
}

impl Manager {
    async fn token(&mut self) -> Result<String> {
        if let Credential::Static(value) = &self.credentials {
            return Ok(value.clone());
        }
        if self
            .access
            .as_ref()
            .is_none_or(|(_, expiry)| *expiry <= tokio::time::Instant::now())
        {
            let response = match &mut self.credentials {
                Credential::Refresh(credentials) => credentials.exchange(&self.http).await?,
                Credential::ServiceApp {
                    app_id,
                    id,
                    secret,
                    org,
                    owner,
                } => {
                    let owner_token = match owner {
                        Owner::Static(token) => token.clone(),
                        Owner::Refresh(credentials) => {
                            credentials.exchange(&self.http).await?.access_token
                        }
                    };
                    let mut url = Url::parse("https://webexapis.com/v1/applications")?;
                    url.path_segments_mut()
                        .map_err(|_| anyhow!("invalid Service App URL"))?
                        .push(app_id)
                        .push("token");
                    oauth_response(self.http.post(url).bearer_auth(owner_token).json(&json!({
                        "clientId": id, "clientSecret": secret, "targetOrgId": org,
                    })))
                    .await?
                }
                Credential::Static(_) => unreachable!("handled above"),
            };
            let validity = response.expires_in.saturating_sub(60).clamp(1, 86400);
            self.access = Some((
                response.access_token,
                tokio::time::Instant::now() + Duration::from_secs(validity),
            ));
        }
        Ok(self.access.as_ref().expect("access initialized").0.clone())
    }

    async fn send(
        &mut self,
        method: Method,
        url: Url,
        body: Option<&Value>,
    ) -> Result<(Value, Option<Url>)> {
        for _ in 0..2 {
            let http = self.http.clone();
            let token = self.token().await?;
            let mut request = http.request(method.clone(), url.clone()).bearer_auth(token);
            if let Some(body) = body {
                request = request.json(body);
            }
            let response = request.send().await?;
            if response.status() == StatusCode::UNAUTHORIZED && self.access.take().is_some() {
                continue;
            }
            let response = response.error_for_status()?;
            let next = next_page(response.headers(), &url)?;
            return Ok((
                serde_json::from_slice(&read_limited(response, 4 * 1024 * 1024).await?)?,
                next,
            ));
        }
        Err(anyhow!("Webex rejected datasource authorization"))
    }

    async fn initialize(&mut self, explicit: Option<String>) -> Result<(String, Duration)> {
        let id = match explicit {
            Some(id) => Some(id),
            None => self.discover().await?,
        };
        let Some(id) = id else {
            let body = self.desired(false);
            let (source, _) = self
                .send(Method::POST, Url::parse(API)?, Some(&body))
                .await?;
            let id = id_of(&source)?.to_owned();
            return Ok((id, renewal_delay(&source)?));
        };
        let (source, _) = self.send(Method::GET, source_url(&id)?, None).await?;
        self.check_endpoint(&source)?;
        let delay = if self.matches(&source) {
            renewal_delay(&source).ok().filter(|delay| !delay.is_zero())
        } else {
            None
        };
        let delay = match delay {
            Some(delay) => delay,
            None => self.renew(&id).await?,
        };
        Ok((id, delay))
    }

    async fn discover(&mut self) -> Result<Option<String>> {
        let mut page = Some(Url::parse(API)?);
        let mut endpoint = Vec::new();
        let mut exact = Vec::new();
        for _ in 0..100 {
            let Some(url) = page else {
                break;
            };
            let (data, next) = self.send(Method::GET, url, None).await?;
            let items = data
                .get("items")
                .and_then(Value::as_array)
                .context("invalid datasource list")?;
            for source in items {
                if self.check_endpoint(source).is_ok() {
                    endpoint.push(id_of(source)?.to_owned());
                    if self.matches(source) {
                        exact.push(id_of(source)?.to_owned());
                    }
                }
            }
            page = next;
        }
        ensure!(
            page.is_none(),
            "datasource listing exceeds pagination limit"
        );
        let mut matches = if exact.is_empty() { endpoint } else { exact };
        ensure!(
            matches.len() <= 1,
            "ambiguous Webex datasource; configure an explicit ID"
        );
        Ok(matches.pop())
    }

    async fn renew(&mut self, id: &str) -> Result<Duration> {
        let url = source_url(id)?;
        let (current, _) = self.send(Method::GET, url.clone(), None).await?;
        self.check_endpoint(&current)?;
        let body = self.desired(true);
        let (source, _) = self.send(Method::PUT, url, Some(&body)).await?;
        let delay = renewal_delay(&source)?;
        ensure!(
            !delay.is_zero(),
            "Webex returned a datasource token with insufficient lifetime"
        );
        Ok(delay)
    }

    fn desired(&self, updating: bool) -> Value {
        let mut body = json!({
            "schemaId": self.jwt.schema_id, "url": self.jwt.datasource_url,
            "audience": self.jwt.audience, "subject": self.jwt.subject,
            "nonce": uuid::Uuid::new_v4().to_string(), "tokenLifetimeMinutes": 1440,
        });
        if updating {
            body["status"] = json!("active");
        }
        body
    }

    fn check_endpoint(&self, source: &Value) -> Result<()> {
        let claims = claims(source);
        ensure!(
            source["url"].as_str() == Some(&self.jwt.datasource_url)
                && field(
                    source,
                    "schemaId",
                    &claims,
                    "com.cisco.datasource.schema.uuid"
                ) == Some(&self.jwt.schema_id),
            "datasource URL or schema differs from the configured endpoint"
        );
        Ok(())
    }

    fn matches(&self, source: &Value) -> bool {
        let claims = claims(source);
        field(source, "audience", &claims, "aud") == Some(&self.jwt.audience)
            && field(source, "subject", &claims, "sub") == Some(&self.jwt.subject)
            && source["status"].as_str().unwrap_or("active") == "active"
    }
}

fn next_page(headers: &reqwest::header::HeaderMap, current: &Url) -> Result<Option<Url>> {
    for value in headers.get_all(reqwest::header::LINK) {
        for link in value.to_str()?.split(',') {
            let Some((url, relation)) = link.split_once('>') else {
                continue;
            };
            if !relation
                .split(';')
                .any(|item| matches!(item.trim(), "rel=next" | "rel=\"next\""))
            {
                continue;
            }
            let next = current.join(
                url.trim()
                    .strip_prefix('<')
                    .context("invalid datasource pagination")?,
            )?;
            ensure!(
                next.origin() == current.origin()
                    && next.path() == "/v1/dataSources"
                    && next.username().is_empty()
                    && next.password().is_none(),
                "unexpected datasource pagination URL"
            );
            return Ok(Some(next));
        }
    }
    Ok(None)
}

fn field<'a>(source: &'a Value, key: &str, claims: &'a Value, claim: &str) -> Option<&'a str> {
    source[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .or_else(|| claims[claim].as_str())
}

fn id_of(source: &Value) -> Result<&str> {
    source["id"]
        .as_str()
        .filter(|id| !id.is_empty())
        .context("Webex response lacked datasource ID")
}

fn source_url(id: &str) -> Result<Url> {
    let mut url = Url::parse(API)?;
    ensure!(
        !id.trim().is_empty() && id.len() <= 512 && id != "." && id != "..",
        "invalid datasource ID"
    );
    url.path_segments_mut()
        .map_err(|_| anyhow!("invalid datasource API URL"))?
        .push(id);
    Ok(url)
}

fn claims(source: &Value) -> Value {
    source["jwsToken"]
        .as_str()
        .or_else(|| source["jwtToken"].as_str())
        .and_then(|token| jsonwebtoken::dangerous::insecure_decode::<Value>(token).ok())
        .map_or(Value::Null, |token| token.claims)
}

fn renewal_delay(source: &Value) -> Result<Duration> {
    let expires = source["tokenExpiryTime"]
        .as_str()
        .and_then(|value| OffsetDateTime::parse(value, &Rfc3339).ok())
        .map(|value| value.unix_timestamp())
        .or_else(|| claims(source)["exp"].as_i64())
        .context("Webex response lacked datasource token expiry")?;
    let seconds = expires
        .saturating_sub(OffsetDateTime::now_utc().unix_timestamp())
        .saturating_sub(RENEW_BEFORE);
    Ok(Duration::from_secs(seconds.max(0) as u64))
}

fn env(name: &str) -> Result<String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| anyhow!("required environment variable {name} is missing"))
}

fn persist_token(path: &Path, token: &str) -> Result<()> {
    use std::{fs::OpenOptions, io::Write, os::unix::fs::OpenOptionsExt};
    let temporary = path.with_extension(format!("{}.tmp", uuid::Uuid::new_v4().simple()));
    let result = (|| -> Result<()> {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&temporary)?;
        file.write_all(token.as_bytes())?;
        file.sync_all()?;
        std::fs::rename(&temporary, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(temporary);
    }
    result.context("store rotated Webex refresh token")
}
