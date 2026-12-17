//! DashScope native multimodal embedding operation.
use super::{inference, post_with_provider, run_request, validate_vector, ProtocolTransport};
use crate::presets::ResolvedProvider;
use base64::{engine::general_purpose::STANDARD, Engine};
use pcs_core::{
    error::PcsError,
    schema::{MediaRef, ModelSpec, QoSClass},
};
use reqwest::Url;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

pub(crate) fn is_vl(provider: &ResolvedProvider, model: &ModelSpec) -> bool {
    provider.preset.as_deref() == Some("dashscope") && model.remote_name == "qwen3-vl-embedding"
}

pub(super) fn accepts_image(mime: &str) -> bool {
    matches!(
        mime,
        "image/jpeg"
            | "image/png"
            | "image/webp"
            | "image/bmp"
            | "image/tiff"
            | "image/x-icon"
            | "image/vnd.microsoft.icon"
            | "image/dib"
            | "image/icns"
            | "image/sgi"
    )
}

#[derive(Deserialize)]
struct Response {
    output: Output,
    usage: Option<Usage>,
}
#[derive(Deserialize)]
struct Output {
    embeddings: Vec<Row>,
}
#[derive(Deserialize)]
struct Row {
    index: usize,
    embedding: Vec<f32>,
}
#[derive(Deserialize)]
struct Usage {
    total_tokens: u64,
}

pub(super) async fn embed(
    transport: ProtocolTransport<'_>,
    provider: &ResolvedProvider,
    model: &ModelSpec,
    dim: usize,
    input: (&str, &[MediaRef]),
    qos: QoSClass,
    cancel: CancellationToken,
) -> Result<Vec<f32>, PcsError> {
    let (text, attachments) = input;
    let mut url = Url::parse(&provider.endpoint)
        .map_err(|_| inference("invalid DashScope endpoint", false))?;
    let path = url.path().trim_end_matches('/');
    let prefix = path
        .strip_suffix("/compatible-mode/v1")
        .or_else(|| path.strip_suffix("/api/v1"))
        .ok_or_else(|| {
            inference(
                "DashScope expects a compatible-mode/v1 or api/v1 base URL",
                false,
            )
        })?;
    url.set_path(&format!(
        "{prefix}/api/v1/services/embeddings/multimodal-embedding/multimodal-embedding"
    ));
    let mut contents = Vec::new();
    if !text.is_empty() {
        contents.push(json!({"text":text}));
    }
    if !attachments.is_empty() {
        let store = transport
            .media
            .ok_or_else(|| inference("media store unavailable", false))?;
        let parts = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(PcsError::Cancelled("embedding cancelled".into())),
            result = store.resolve(attachments.to_vec()) => result?,
        };
        for pcs_core::ports::ResolvedMedia {
            reference: part,
            bytes,
        } in parts
        {
            let data = STANDARD.encode(bytes);
            contents.push(json!({"image":format!("data:{};base64,{data}", part.media_type)}));
        }
    }
    let mut params = json!({"enable_fusion":contents.len() > 1});
    if model.request_dimension == Some(true) {
        params["dimension"] = json!(dim);
    }
    let payload: Value =
        json!({"model":model.remote_name,"input":{"contents":contents},"parameters":params});
    let key = provider.resolve_api_key();
    let permit = transport.limiter.acquire(qos, &cancel).await?;
    let response = run_request(&permit, &cancel, async {
        let response = transport
            .usage
            .send(
                post_with_provider(transport.client, url, provider, key.as_deref())?.json(&payload),
            )
            .await?;
        transport.usage.decode::<Response>(response).await
    })
    .await?;
    drop(permit);
    transport
        .usage
        .record(response.usage.map(|u| u.total_tokens));
    let mut rows = response.output.embeddings.into_iter();
    match (rows.next(), rows.next()) {
        (Some(row), None) if row.index == 0 => validate_vector(row.embedding, dim),
        _ => Err(inference(
            "DashScope must return one vector at index zero",
            false,
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        media::MediaStore,
        presets::resolve_provider,
        protocols::{accepts_media, embed_with_provider, test_http, Operation, UsageReporter},
        qos_limiter::TieredQoSLimiter,
    };
    use pcs_core::{
        bus::{ReliableControlBus, TelemetryBroadcast},
        ports::{MediaIngress, MediaResolver},
        schema::{MediaUpload, ProviderSpec},
    };
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    struct Fixture {
        provider: ResolvedProvider,
        model: ModelSpec,
        client: reqwest::Client,
        limiter: TieredQoSLimiter,
        usage: UsageReporter,
        billed: Arc<Mutex<Option<u64>>>,
    }

    impl Fixture {
        fn new(endpoint: &str) -> Result<Self, Box<dyn std::error::Error>> {
            let spec = serde_json::from_value::<ProviderSpec>(json!({
                "id":"local", "preset":"dashscope", "endpoint":endpoint,
                "api_key_env":"", "api_key":"test-only-key"
            }))?;
            let billed = Arc::new(Mutex::new(None));
            Ok(Self {
                provider: resolve_provider(&spec)?,
                model: ModelSpec {
                    id: "vl".into(),
                    provider: "local".into(),
                    remote_name: "qwen3-vl-embedding".into(),
                    dimension: Some(2),
                    ..ModelSpec::default()
                },
                client: reqwest::Client::builder().no_proxy().build()?,
                limiter: TieredQoSLimiter::new(1, 1, Duration::from_millis(80))?,
                usage: UsageReporter::new(ReliableControlBus::new(TelemetryBroadcast::new()))
                    .observing(billed.clone(), true),
                billed,
            })
        }

        async fn request(
            &self,
            media: Option<&dyn MediaResolver>,
            text: &str,
            refs: &[MediaRef],
            cancel: CancellationToken,
        ) -> Result<Vec<f32>, PcsError> {
            let result = embed_with_provider(
                ProtocolTransport {
                    media,
                    client: &self.client,
                    limiter: &self.limiter,
                    usage: &self.usage,
                },
                &self.provider,
                &self.model,
                2,
                (text, refs),
                QoSClass::Background,
                cancel,
            )
            .await;
            assert_eq!(self.limiter.available_permits(), 1);
            result
        }
    }

    #[tokio::test]
    async fn native_embedding_fuses_ordered_media_and_preserves_endpoint_prefix() -> TestResult {
        let dir = tempfile::tempdir()?;
        let store = MediaStore::for_database(&dir.path().join("state"));
        let refs = store
            .save(vec![
                MediaUpload {
                    media_type: "image/png".into(),
                    data_base64: "AQID".into(),
                },
                MediaUpload {
                    media_type: "image/webp".into(),
                    data_base64: "BAU=".into(),
                },
            ])
            .await?;
        let (endpoint, requests) = test_http::script(vec![
            (200, r#"{"output":{"embeddings":[{"index":0,"embedding":[0.25,-0.5]}]},"usage":{"total_tokens":23}}"#.into()),
            (200, r#"{"output":{"embeddings":[{"index":0,"embedding":[0.5,0.25]}]}}"#.into()),
        ])?;
        let mut f = Fixture::new(&format!("{endpoint}/region/compatible-mode/v1/"))?;
        assert!(accepts_media(
            &f.provider,
            &f.model,
            Operation::Embed,
            refs.clone()
        ));
        f.model.request_dimension = Some(true);
        let fused = f
            .request(Some(&store), "caption", &refs, CancellationToken::new())
            .await?;
        assert_eq!(fused, [0.25, -0.5]);
        f.provider.endpoint = format!("{endpoint}/region/api/v1");
        f.model.request_dimension = None;
        let single = f
            .request(Some(&store), "", &refs[1..], CancellationToken::new())
            .await?;
        assert_eq!(single, [0.5, 0.25]);
        let recorded = requests.await??;
        assert_eq!(recorded.len(), 2);
        for request in &recorded {
            assert_eq!(request.request_line.trim(), "POST /region/api/v1/services/embeddings/multimodal-embedding/multimodal-embedding HTTP/1.1");
            assert!(request
                .headers
                .to_ascii_lowercase()
                .contains("authorization: bearer test-only-key"));
        }
        assert_eq!(
            serde_json::from_str::<Value>(&recorded[0].body)?,
            json!({
                "model":"qwen3-vl-embedding",
                "input":{"contents":[{"text":"caption"},{"image":"data:image/png;base64,AQID"},{"image":"data:image/webp;base64,BAU="}]},
                "parameters":{"enable_fusion":true,"dimension":2}
            })
        );
        let image_only: Value = serde_json::from_str(&recorded[1].body)?;
        assert_eq!(
            image_only["input"]["contents"],
            json!([{"image":"data:image/webp;base64,BAU="}])
        );
        assert_eq!(image_only["parameters"], json!({"enable_fusion":false}));
        assert_eq!(*f.billed.lock().map_err(|_| "usage lock")?, Some(23));
        Ok(())
    }

    #[tokio::test]
    async fn native_embedding_rejects_bad_rows_and_classifies_transport_failures() -> TestResult {
        let cases = [
            (200, r#"{"output":{"embeddings":[]}}"#, false),
            (
                200,
                r#"{"output":{"embeddings":[{"index":1,"embedding":[1,2]}]}}"#,
                false,
            ),
            (
                200,
                r#"{"output":{"embeddings":[{"index":0,"embedding":[1,2]},{"index":1,"embedding":[3,4]}]}}"#,
                false,
            ),
            (
                200,
                r#"{"output":{"embeddings":[{"index":0,"embedding":[1]}]}}"#,
                false,
            ),
            (
                200,
                r#"{"output":{"embeddings":[{"index":0,"embedding":[1e50,2]}]}}"#,
                false,
            ),
            (200, r#"{"error":"missing output"}"#, false),
            (401, "private upstream text", false),
            (429, "private upstream text", true),
        ];
        let (endpoint, requests) = test_http::script(
            cases
                .iter()
                .map(|&(code, body, _)| (code, body.into()))
                .collect(),
        )?;
        let f = Fixture::new(&format!("{endpoint}/api/v1"))?;
        for (_, body, retry) in cases {
            let result = f.request(None, "text", &[], CancellationToken::new()).await;
            assert!(
                matches!(result, Err(PcsError::Inference{retriable, ref message}) if retriable == retry && !message.contains("private upstream text")),
                "{body}: {result:?}"
            );
        }
        assert_eq!(requests.await??.len(), cases.len());
        assert_eq!(*f.billed.lock().map_err(|_| "usage lock")?, None);
        Ok(())
    }

    #[tokio::test]
    async fn missing_media_bad_endpoints_and_cancellation_do_not_fall_back_to_text() -> TestResult {
        let dir = tempfile::tempdir()?;
        let store = MediaStore::for_database(&dir.path().join("state"));
        let mut f = Fixture::new("http://127.0.0.1:0/api/v1")?;
        let image = MediaRef {
            id: uuid::Uuid::new_v4(),
            media_type: "image/jpeg".into(),
        };
        let refs = std::slice::from_ref(&image);
        let unsupported = MediaRef {
            media_type: "image/svg+xml".into(),
            ..image.clone()
        };
        assert!(!accepts_media(
            &f.provider,
            &f.model,
            Operation::Embed,
            [image.clone(), unsupported]
        ));
        assert!(matches!(
            f.request(None, "text", refs, CancellationToken::new())
                .await,
            Err(PcsError::Inference {
                retriable: false,
                ..
            })
        ));
        assert!(matches!(
            f.request(Some(&store), "text", refs, CancellationToken::new())
                .await,
            Err(PcsError::Storage(_))
        ));
        let cancel = CancellationToken::new();
        cancel.cancel();
        assert!(matches!(
            f.request(Some(&store), "text", refs, cancel).await,
            Err(PcsError::Cancelled(_))
        ));
        f.model.remote_name = "text-embedding-v4".into();
        assert!(!accepts_media(
            &f.provider,
            &f.model,
            Operation::Embed,
            [image.clone()]
        ));
        assert!(matches!(
            f.request(Some(&store), "text", refs, CancellationToken::new())
                .await,
            Err(PcsError::Inference {
                retriable: false,
                ..
            })
        ));
        f.model.remote_name = "qwen3-vl-embedding".into();
        for invalid in ["not a URL", "http://127.0.0.1:0/unknown"] {
            f.provider.endpoint = invalid.into();
            assert!(matches!(
                f.request(None, "text", &[], CancellationToken::new()).await,
                Err(PcsError::Inference {
                    retriable: false,
                    ..
                })
            ));
        }
        Ok(())
    }
}
