use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::json;
use spora_core::{relay::Relay, *};
use std::{
    io::Read,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

pub struct HttpTransport {
    client: reqwest::blocking::Client,
}
pub fn validate_endpoint(endpoint: &str) -> Result<()> {
    let url = reqwest::Url::parse(endpoint).map_err(|_| Error::InvalidArgument("test endpoint"))?;
    let loopback = url
        .host_str()
        .and_then(|h| h.trim_matches(['[', ']']).parse::<IpAddr>().ok())
        .is_some_and(|a| a.is_loopback());
    if url.scheme() != "http"
        || !loopback
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
    {
        return Err(Error::InvalidArgument(
            "synthetic transport requires a numeric loopback HTTP origin",
        ));
    }
    Ok(())
}
impl HttpTransport {
    pub fn new() -> Result<Self> {
        Ok(Self {
            client: reqwest::blocking::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .no_proxy()
                .timeout(Duration::from_secs(5))
                .connect_timeout(Duration::from_secs(2))
                .build()
                .map_err(|_| Error::Transport)?,
        })
    }
    fn url(endpoint: &str, path: &str) -> Result<String> {
        validate_endpoint(endpoint)?;
        Ok(format!("{}{path}", endpoint.trim_end_matches('/')))
    }
    fn check(response: &mut reqwest::blocking::Response) -> Result<()> {
        if response
            .headers()
            .get("x-spora-test-only")
            .and_then(|h| h.to_str().ok())
            != Some(TEST_SUITE)
        {
            return Err(Error::TestProfileRequired);
        }
        if response.status().is_success() {
            return Ok(());
        }
        let status = response.status().as_u16();
        if status == 429 || status >= 500 {
            let mut body = Vec::new();
            response
                .take(65_537)
                .read_to_end(&mut body)
                .map_err(|_| Error::Transport)?;
            if body.len() > 65_536 {
                return Err(Error::Binding);
            }
            return Err(http_retry_error(status, &body));
        }
        Err(match response.status().as_u16() {
            401 | 403 => Error::Unauthorized,
            404 => Error::NotFound,
            409 => Error::Conflict,
            410 => Error::Expired,
            413 => Error::InvalidArgument("too large"),
            422 => Error::RetentionLimit,
            429 => Error::Quota,
            _ => Error::Transport,
        })
    }
    fn decode<T: DeserializeOwned>(mut response: reqwest::blocking::Response) -> Result<T> {
        Self::check(&mut response)?;
        let mut bytes = Vec::new();
        response
            .take(10_485_761)
            .read_to_end(&mut bytes)
            .map_err(|_| Error::Transport)?;
        if bytes.len() > 10_485_760 {
            return Err(Error::InvalidArgument("response too large"));
        }
        serde_json::from_slice(&bytes).map_err(|_| Error::Binding)
    }
    pub fn provision(&self, endpoint: &str, token: &str, queue: &QueueCreate) -> Result<()> {
        let r = self
            .client
            .post(Self::url(endpoint, "/v1/queues")?)
            .bearer_auth(token)
            .json(queue)
            .send()
            .map_err(|_| Error::Transport)?;
        Self::check(&mut { r })
    }
    pub fn service_id(&self, endpoint: &str) -> Result<String> {
        let response = self
            .client
            .get(Self::url(endpoint, "/v1/capabilities")?)
            .send()
            .map_err(|_| Error::Transport)?;
        let value: serde_json::Value = Self::decode(response)?;
        value["service_id"]
            .as_str()
            .filter(|id| valid_id(id))
            .map(str::to_string)
            .ok_or(Error::Binding)
    }
}
impl Transport for HttpTransport {
    fn put(&self, r: &Route, id: &str, p: &MessagePut, _: i64) -> Result<StorageReceipt> {
        if !valid_id(&r.queue_id) || !valid_id(id) {
            return Err(Error::Binding);
        }
        Self::decode(
            self.client
                .put(Self::url(
                    &r.endpoint,
                    &format!("/v1/queues/{}/messages/{id}", r.queue_id),
                )?)
                .bearer_auth(&r.write_token)
                .json(p)
                .send()
                .map_err(|_| Error::Transport)?,
        )
    }
    fn fetch(&self, s: &Source, after: u64, limit: usize, _: i64) -> Result<MessagePage> {
        if !valid_id(&s.queue_id) {
            return Err(Error::Binding);
        }
        Self::decode(
            self.client
                .get(Self::url(
                    &s.endpoint,
                    &format!("/v1/queues/{}/messages", s.queue_id),
                )?)
                .bearer_auth(&s.read_token)
                .query(&[
                    ("generation", s.generation.clone()),
                    ("after", after.to_string()),
                    ("limit", limit.to_string()),
                ])
                .send()
                .map_err(|_| Error::Transport)?,
        )
    }
    fn consume(&self, s: &Source, id: &str, _: i64) -> Result<()> {
        if !valid_id(&s.queue_id) || !valid_id(id) {
            return Err(Error::Binding);
        }
        let response = self
            .client
            .put(Self::url(
                &s.endpoint,
                &format!("/v1/queues/{}/messages/{id}/consumption", s.queue_id),
            )?)
            .bearer_auth(&s.read_token)
            .json(&GenerationRequest {
                generation: s.generation.clone(),
            })
            .send()
            .map_err(|_| Error::Transport)?;
        let mut response = response;
        Self::check(&mut response)?;
        if response.status().as_u16() != 204 {
            return Err(Error::Binding);
        }
        Ok(())
    }
}

#[derive(Clone)]
struct AppState {
    path: Arc<PathBuf>,
}
struct ApiError(Error);
impl From<Error> for ApiError {
    fn from(e: Error) -> Self {
        Self(e)
    }
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match self.0 {
            Error::Unauthorized => StatusCode::UNAUTHORIZED,
            Error::NotFound => StatusCode::NOT_FOUND,
            Error::Conflict | Error::Generation => StatusCode::CONFLICT,
            Error::Expired => StatusCode::GONE,
            Error::RetentionLimit => StatusCode::UNPROCESSABLE_ENTITY,
            Error::Quota => StatusCode::TOO_MANY_REQUESTS,
            Error::InvalidArgument(_) | Error::Json(_) | Error::Binding => StatusCode::BAD_REQUEST,
            _ => StatusCode::SERVICE_UNAVAILABLE,
        };
        let retry = self.0.retryable() || matches!(self.0, Error::Quota);
        (status,Json(json!({"code":self.0.code(),"retryable":retry,"request_id":new_id(),"retry_after_ms":if retry{Some(1000)}else{None}}))).into_response()
    }
}
fn token(headers: &HeaderMap) -> std::result::Result<String, ApiError> {
    headers
        .get("authorization")
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
        .map(str::to_string)
        .ok_or(ApiError(Error::Unauthorized))
}
async fn blocking<T: Send + 'static>(
    state: AppState,
    f: impl FnOnce(&mut Relay) -> Result<T> + Send + 'static,
) -> std::result::Result<T, ApiError> {
    tokio::task::spawn_blocking(move || f(&mut Relay::open(&state.path)?))
        .await
        .map_err(|_| ApiError(Error::Internal))?
        .map_err(ApiError)
}
async fn capabilities(
    State(s): State<AppState>,
) -> std::result::Result<Json<serde_json::Value>, ApiError> {
    blocking(s,|r|Ok(Json(json!({"contract_version":"0.1.0","service_id":r.service_id(),"roles":["relay"],"max_envelope_bytes":MAX_ENVELOPE,"max_retention_ms":RETENTION_MS})))).await
}
async fn provision(
    State(s): State<AppState>,
    headers: HeaderMap,
    Json(q): Json<QueueCreate>,
) -> std::result::Result<StatusCode, ApiError> {
    let t = token(&headers)?;
    blocking(s, move |r| r.provision(&t, &q)).await?;
    Ok(StatusCode::CREATED)
}
async fn put_message(
    State(s): State<AppState>,
    Path((queue, id)): Path<(String, String)>,
    headers: HeaderMap,
    Json(p): Json<MessagePut>,
) -> std::result::Result<Json<StorageReceipt>, ApiError> {
    let t = token(&headers)?;
    blocking(s, move |r| r.put(&queue, &id, &t, &p, now_ms()).map(Json)).await
}
#[derive(Deserialize)]
struct PageQuery {
    generation: String,
    after: u64,
    #[serde(default = "default_limit")]
    limit: usize,
}
fn default_limit() -> usize {
    50
}
async fn messages(
    State(s): State<AppState>,
    Path(queue): Path<String>,
    Query(q): Query<PageQuery>,
    headers: HeaderMap,
) -> std::result::Result<Json<MessagePage>, ApiError> {
    let t = token(&headers)?;
    blocking(s, move |r| {
        r.fetch(&queue, &q.generation, &t, q.after, q.limit, now_ms())
            .map(Json)
    })
    .await
}
async fn consume(
    State(s): State<AppState>,
    Path((queue, id)): Path<(String, String)>,
    headers: HeaderMap,
    Json(g): Json<GenerationRequest>,
) -> std::result::Result<StatusCode, ApiError> {
    let t = token(&headers)?;
    blocking(s, move |r| r.consume(&queue, &g.generation, &id, &t)).await?;
    Ok(StatusCode::NO_CONTENT)
}
pub async fn serve(path: PathBuf, address: SocketAddr) -> Result<()> {
    if !address.ip().is_loopback() {
        return Err(Error::InvalidArgument("test relay must bind loopback"));
    }
    let router = Router::new()
        .route("/v1/capabilities", get(capabilities))
        .route("/v1/queues", post(provision))
        .route("/v1/queues/{queue}/messages/{id}", put(put_message))
        .route("/v1/queues/{queue}/messages", get(messages))
        .route("/v1/queues/{queue}/messages/{id}/consumption", put(consume))
        .layer(DefaultBodyLimit::max(131_072))
        .layer(axum::middleware::map_response(
            |mut response: Response| async move {
                response
                    .headers_mut()
                    .insert("x-spora-test-only", HeaderValue::from_static(TEST_SUITE));
                response
            },
        ))
        .with_state(AppState {
            path: Arc::new(path),
        });
    let listener = tokio::net::TcpListener::bind(address).await?;
    eprintln!(
        "SYNTHETIC TEST RELAY listening on {}",
        listener.local_addr()?
    );
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
