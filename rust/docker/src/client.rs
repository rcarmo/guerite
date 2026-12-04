use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use bollard::query_parameters::{ListContainersOptionsBuilder, ListImagesOptionsBuilder};
use bollard::{API_DEFAULT_VERSION, Docker};
use futures_core::Stream;
use futures_util::StreamExt;
use http::Method;
use http_body_util::BodyExt;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::time::{Instant, Sleep, sleep, timeout};
use tokio_util::io::StreamReader;
use tokio_util::sync::CancellationToken;

use crate::config::DockerClientConfig;
use crate::error::{DockerError, ErrorKind};
use crate::model::{
    ContainerInspect, ContainerSummary, DockerEvent, EventOptions, ImageInspect, ImageSummary,
    ListOptions, RawRequest, RawResponse,
};
use crate::options::{ApiVersion, ClientOptions, MINIMUM_DOCKER_API_VERSION, ParsedHost};
use crate::transport::{
    RawTransport, check_pull_stream, json_body, path_without_api_version, response_headers,
    version_from_response,
};

#[derive(Clone, Debug)]
pub struct Client {
    inner: Arc<Docker>,
    raw: Arc<RawTransport>,
    timeout: Duration,
    api_version: ApiVersion,
    config: Arc<DockerClientConfig>,
}

impl Client {
    pub async fn connect_with_docker_config(options: ClientOptions) -> Result<Self, DockerError> {
        let config = DockerClientConfig::load(options.host.clone());
        let mut client = Self::connect(options).await?;
        client.config = Arc::new(config);
        Ok(client)
    }

    pub async fn connect(options: ClientOptions) -> Result<Self, DockerError> {
        let parsed = options.parsed_host()?;
        let raw = Arc::new(RawTransport::new(parsed.clone())?);
        let version_document = timeout(options.timeout, async {
            let response = raw
                .send(Method::GET, "/version", &[], None, None, None)
                .await?;
            json_body(response).await
        })
        .await
        .map_err(|error| {
            DockerError::with_source(
                ErrorKind::Timeout,
                "Docker Engine version request timed out",
                error,
            )
        })??;
        let (server_api, daemon_minimum) = version_from_response(&version_document)?;
        let api_version = options.api_version.unwrap_or_else(|| {
            let client = ApiVersion {
                major: API_DEFAULT_VERSION.major_version,
                minor: API_DEFAULT_VERSION.minor_version,
            };
            if server_api.at_least(client) {
                client
            } else {
                server_api
            }
        });
        if !server_api.at_least(api_version) {
            return Err(DockerError::new(
                ErrorKind::UnsupportedApi,
                format!(
                    "Docker daemon supports API up to {server_api}, but {api_version} was requested"
                ),
            ));
        }
        if let Some(daemon_minimum) = daemon_minimum {
            if !api_version.at_least(daemon_minimum) {
                return Err(DockerError::new(
                    ErrorKind::UnsupportedApi,
                    format!(
                        "Docker daemon requires API {daemon_minimum}, but Guerite negotiated {api_version}"
                    ),
                ));
            }
        }
        let timeout_seconds = options.timeout.as_secs().max(1);
        let bollard_version = api_version.bollard();
        let docker = match parsed {
            ParsedHost::Unix(path) => Docker::connect_with_unix(
                &path.to_string_lossy(),
                timeout_seconds,
                &bollard_version,
            ),
            ParsedHost::Http(address) => {
                Docker::connect_with_http(&address, timeout_seconds, &bollard_version)
            }
            ParsedHost::Https { address, tls } => Docker::connect_with_ssl(
                &address,
                &tls.key(),
                &tls.cert(),
                &tls.ca(),
                timeout_seconds,
                &bollard_version,
            ),
        }
        .map_err(DockerError::from)?;
        let minimum = ApiVersion::parse(MINIMUM_DOCKER_API_VERSION)?;
        if !api_version.at_least(minimum) {
            return Err(DockerError::unsupported_api(
                &api_version.to_string(),
                MINIMUM_DOCKER_API_VERSION,
            ));
        }

        Ok(Self {
            inner: Arc::new(docker),
            raw,
            timeout: options.timeout,
            api_version,
            config: Arc::default(),
        })
    }

    #[must_use]
    pub const fn api_version(&self) -> ApiVersion {
        self.api_version
    }

    #[must_use]
    pub const fn request_timeout(&self) -> Duration {
        self.timeout
    }

    fn versioned_path(&self, path: &str) -> String {
        if path == "/version" || path_without_api_version(path) != path {
            path.to_owned()
        } else {
            format!("/v{}{}", self.api_version, path)
        }
    }

    pub async fn request(&self, request: RawRequest) -> Result<RawResponse, DockerError> {
        let body = request.body.as_ref().map(serde_json::to_vec).transpose()?;
        let path = self.versioned_path(&request.path);
        let deadline = request.timeout.unwrap_or(self.timeout);
        timeout(deadline, async {
            let response = self
                .raw
                .send(
                    request.method,
                    &path,
                    &request.query,
                    body.as_deref(),
                    None,
                    None,
                )
                .await?;
            let status = response.status().as_u16();
            let headers = response_headers(response.headers());
            let body = json_body(response).await?;
            Ok(RawResponse {
                status,
                headers,
                body,
            })
        })
        .await
        .map_err(|error| {
            DockerError::with_source(ErrorKind::Timeout, "Docker Engine request timed out", error)
        })?
    }

    pub async fn pull_image(
        &self,
        from_image: &str,
        tag: Option<&str>,
        request_timeout: Option<Duration>,
    ) -> Result<(), DockerError> {
        let mut query = vec![("fromImage".into(), from_image.to_owned())];
        if let Some(tag) = tag {
            query.push(("tag".into(), tag.to_owned()));
        }
        let deadline = request_timeout.unwrap_or(self.timeout);
        timeout(deadline, async {
            let auth = self.config.registry_header(from_image).await?;
            let response = self
                .raw
                .send(
                    Method::POST,
                    &self.versioned_path("/images/create"),
                    &query,
                    None,
                    None,
                    auth,
                )
                .await?;
            check_pull_stream(response).await
        })
        .await
        .map_err(|error| {
            DockerError::with_source(ErrorKind::Timeout, "Docker image pull timed out", error)
        })?
    }
}

async fn request_with_timeout<T>(
    duration: Duration,
    future: impl Future<Output = Result<T, bollard::errors::Error>>,
) -> Result<Result<T, DockerError>, DockerError> {
    match timeout(duration, future).await {
        Ok(result) => Ok(result.map_err(DockerError::from)),
        Err(error) => Err(DockerError::with_source(
            ErrorKind::Timeout,
            "Docker Engine request timed out",
            error,
        )),
    }
}

#[async_trait]
pub trait ReadEngine: Send + Sync {
    async fn list_containers(
        &self,
        options: ListOptions,
    ) -> Result<Vec<ContainerSummary>, DockerError>;

    async fn inspect_container(&self, container: &str) -> Result<ContainerInspect, DockerError>;

    async fn list_images(&self, options: ListOptions) -> Result<Vec<ImageSummary>, DockerError>;

    async fn inspect_image(&self, image: &str) -> Result<ImageInspect, DockerError>;

    fn events(&self, options: EventOptions, cancellation: CancellationToken) -> EventStream<'_>;
}

#[async_trait]
pub trait MutationEngine: Send + Sync {
    async fn request_raw(&self, request: RawRequest) -> Result<RawResponse, DockerError>;

    async fn create_container(
        &self,
        name: &str,
        body: serde_json::Value,
        timeout: Option<Duration>,
    ) -> Result<serde_json::Value, DockerError>;

    async fn pull_image(
        &self,
        from_image: &str,
        tag: Option<&str>,
        timeout: Option<Duration>,
    ) -> Result<(), DockerError>;

    async fn prune_images(
        &self,
        filters: serde_json::Value,
        timeout: Option<Duration>,
    ) -> Result<serde_json::Value, DockerError>;
}

#[async_trait]
impl MutationEngine for Client {
    async fn request_raw(&self, request: RawRequest) -> Result<RawResponse, DockerError> {
        self.request(request).await
    }

    async fn create_container(
        &self,
        name: &str,
        mut body: serde_json::Value,
        timeout: Option<Duration>,
    ) -> Result<serde_json::Value, DockerError> {
        self.config.apply_proxy_defaults(&mut body);
        let mut request = RawRequest::post("/containers/create", body).with_query("name", name);
        request.timeout = timeout;
        Ok(self.request(request).await?.body)
    }

    async fn pull_image(
        &self,
        from_image: &str,
        tag: Option<&str>,
        timeout: Option<Duration>,
    ) -> Result<(), DockerError> {
        Self::pull_image(self, from_image, tag, timeout).await
    }

    async fn prune_images(
        &self,
        filters: serde_json::Value,
        timeout: Option<Duration>,
    ) -> Result<serde_json::Value, DockerError> {
        let mut request = RawRequest::post("/images/prune", serde_json::Value::Null)
            .with_query("filters", filters.to_string());
        request.timeout = timeout;
        Ok(self.request(request).await?.body)
    }
}

#[async_trait]
impl ReadEngine for Client {
    async fn list_containers(
        &self,
        options: ListOptions,
    ) -> Result<Vec<ContainerSummary>, DockerError> {
        let filters = hash_filters(options.filters);
        let mut builder = ListContainersOptionsBuilder::new().all(options.all);
        if let Some(limit) = options.limit {
            builder = builder.limit(limit.try_into().map_err(|_| {
                DockerError::new(
                    ErrorKind::InvalidConfiguration,
                    "container limit is out of range",
                )
            })?);
        }
        if !filters.is_empty() {
            builder = builder.filters(&filters);
        }
        let summaries = request_with_timeout(
            self.timeout,
            self.inner.list_containers(Some(builder.build())),
        )
        .await??;
        summaries
            .iter()
            .map(deserialize_summary::<ContainerSummary>)
            .collect()
    }

    async fn inspect_container(&self, container: &str) -> Result<ContainerInspect, DockerError> {
        let reference = escape_reference(container);
        let response = self
            .request(RawRequest::get(format!("/containers/{reference}/json")))
            .await?;
        Ok(ContainerInspect::from_value(response.body))
    }

    async fn list_images(&self, options: ListOptions) -> Result<Vec<ImageSummary>, DockerError> {
        let filters = hash_filters(options.filters);
        let mut builder = ListImagesOptionsBuilder::new().all(options.all);
        if !filters.is_empty() {
            builder = builder.filters(&filters);
        }
        let summaries =
            request_with_timeout(self.timeout, self.inner.list_images(Some(builder.build())))
                .await??;
        summaries
            .iter()
            .map(deserialize_summary::<ImageSummary>)
            .collect()
    }

    async fn inspect_image(&self, image: &str) -> Result<ImageInspect, DockerError> {
        let reference = escape_reference(image);
        let response = self
            .request(RawRequest::get(format!("/images/{reference}/json")))
            .await?;
        Ok(ImageInspect::from_value(response.body))
    }

    fn events(&self, options: EventOptions, cancellation: CancellationToken) -> EventStream<'_> {
        let mut query = Vec::new();
        if let Some(since) = options.since {
            query.push(("since".into(), since));
        }
        if let Some(until) = options.until {
            query.push(("until".into(), until));
        }
        if !options.filters.is_empty() {
            let filters = serde_json::to_string(&options.filters)
                .expect("BTreeMap<String, Vec<String>> always serializes");
            query.push(("filters".into(), filters));
        }
        let path = self.versioned_path("/events");
        let raw = Arc::clone(&self.raw);
        let stream_cancellation = cancellation.clone();
        let stream = async_stream::stream! {
            let response = tokio::select! {
                () = stream_cancellation.cancelled() => return,
                result = raw.send(Method::GET, &path, &query, None, None, None) => result,
            };
            let response = match response {
                Ok(response) => response,
                Err(error) => {
                    yield Err(error);
                    return;
                }
            };
            let body = response.into_body().into_data_stream().map(|frame| {
                frame.map_err(std::io::Error::other)
            });
            let mut lines = BufReader::new(StreamReader::new(body)).lines();
            loop {
                let line = tokio::select! {
                    () = stream_cancellation.cancelled() => break,
                    line = lines.next_line() => line,
                };
                match line {
                    Ok(Some(line)) => {
                        let event = serde_json::from_str::<DockerEvent>(&line)
                            .map_err(DockerError::from);
                        yield event;
                    }
                    Ok(None) => break,
                    Err(error) => {
                        yield Err(DockerError::with_source(
                            ErrorKind::Transport,
                            error.to_string(),
                            error,
                        ));
                        break;
                    }
                }
            }
        }
        .boxed();
        EventStream::new(stream, cancellation, options.idle_timeout)
    }
}

fn hash_filters(
    filters: std::collections::BTreeMap<String, Vec<String>>,
) -> HashMap<String, Vec<String>> {
    filters.into_iter().collect()
}

fn escape_reference(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

fn deserialize_summary<T>(value: &impl serde::Serialize) -> Result<T, DockerError>
where
    T: serde::de::DeserializeOwned,
{
    serde_json::from_value(serde_json::to_value(value)?).map_err(DockerError::from)
}

pub struct EventStream<'a> {
    inner: Pin<Box<dyn Stream<Item = Result<DockerEvent, DockerError>> + Send + 'a>>,
    cancellation: CancellationToken,
    cancelled: Pin<Box<dyn Future<Output = ()> + Send + 'a>>,
    timeout: Option<Duration>,
    deadline: Option<Pin<Box<Sleep>>>,
    timed_out: bool,
}

impl std::fmt::Debug for EventStream<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EventStream")
            .field("cancelled", &self.cancellation.is_cancelled())
            .field("idle_timeout", &self.timeout)
            .field("timed_out", &self.timed_out)
            .finish_non_exhaustive()
    }
}

impl<'a> EventStream<'a> {
    fn new(
        inner: Pin<Box<dyn Stream<Item = Result<DockerEvent, DockerError>> + Send + 'a>>,
        cancellation: CancellationToken,
        timeout: Option<Duration>,
    ) -> Self {
        let cancellation_future = cancellation.clone().cancelled_owned();
        Self {
            inner,
            cancellation,
            cancelled: Box::pin(cancellation_future),
            timeout,
            deadline: timeout.map(|timeout| Box::pin(sleep(timeout))),
            timed_out: false,
        }
    }

    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    pub fn cancel(&self) {
        self.cancellation.cancel();
    }

    fn reset_deadline(&mut self) {
        if let (Some(deadline), Some(timeout)) = (&mut self.deadline, self.timeout) {
            deadline.as_mut().reset(Instant::now() + timeout);
        }
        self.timed_out = false;
    }
}

impl Stream for EventStream<'_> {
    type Item = Result<DockerEvent, DockerError>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.timed_out || self.cancellation.is_cancelled() {
            return Poll::Ready(None);
        }
        if self.cancelled.as_mut().poll(context).is_ready() {
            return Poll::Ready(None);
        }
        if let Some(deadline) = &mut self.deadline {
            if deadline.as_mut().poll(context).is_ready() {
                self.timed_out = true;
                return Poll::Ready(Some(Err(DockerError::new(
                    ErrorKind::Timeout,
                    "Docker event stream idle timeout",
                ))));
            }
        }

        match self.inner.as_mut().poll_next(context) {
            Poll::Ready(Some(item)) => {
                self.reset_deadline();
                Poll::Ready(Some(item))
            }
            other => other,
        }
    }
}
