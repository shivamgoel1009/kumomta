//! Batched HTTP injection, preserving the semantics of /api/inject/v1.

use super::inject_v1::{extract_json_or_cbor, inject_v1, InjectV1Request};
use axum::extract::{FromRequest, Json, Request, State};
use axum::response::Response as AxumResponse;
use axum_client_ip::ClientIp;
use futures_util::stream::{FuturesUnordered, StreamExt};
use kumo_api_types::InjectV1Response;
use kumo_server_common::authn_authz::AuthInfo;
use kumo_server_common::http_server::{AppError, AppState};
use reqwest::StatusCode;
use rfc5321::parser::EnvelopeAddress;
use serde::{Deserialize, Serialize};
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use utoipa::ToSchema;

// The HTTP listener separately applies its configured request-body byte limit.
const MAX_BATCH_REQUESTS: usize = 500;
const MAX_BATCH_RECIPIENTS: usize = 10_000;
static BATCH_CONCURRENCY: AtomicUsize = AtomicUsize::new(10);

pub fn set_httpinject_batch_concurrency(concurrency: usize) -> anyhow::Result<()> {
    anyhow::ensure!(concurrency >= 1, "batch concurrency must be at least 1");
    BATCH_CONCURRENCY.store(concurrency, Ordering::SeqCst);
    Ok(())
}

/// Each request has the same schema as POST /api/inject/v1.
#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct InjectBatchV1Request {
    pub requests: Vec<InjectV1Request>,
}

impl<S: Send + Sync> FromRequest<S> for InjectBatchV1Request {
    type Rejection = AxumResponse;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        extract_json_or_cbor(req, state).await
    }
}

/// The outcome of a single entry, identified by its input array index.
#[derive(Serialize, ToSchema)]
pub struct InjectBatchV1EntryResult {
    pub index: usize,
    /// Status of the underlying single-request injection call.
    pub status: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response: Option<InjectV1Response>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Serialize, ToSchema)]
pub struct InjectBatchV1Response {
    pub results: Vec<InjectBatchV1EntryResult>,
}

fn validate_counts(request_count: usize, recipient_count: usize) -> Result<(), AppError> {
    if request_count == 0 {
        return Err(AppError::new(
            StatusCode::BAD_REQUEST,
            "requests must not be empty",
        ));
    }
    if request_count > MAX_BATCH_REQUESTS {
        return Err(AppError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("a batch may contain at most {MAX_BATCH_REQUESTS} injection requests"),
        ));
    }
    if recipient_count > MAX_BATCH_RECIPIENTS {
        return Err(AppError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("a batch may contain at most {MAX_BATCH_RECIPIENTS} recipients"),
        ));
    }
    Ok(())
}

/// Validate all addresses before the first message is enqueued.
///
/// This prevents a malformed address in a later entry from producing
/// avoidable partial admission. Content rendering and queue failures retain
/// the per-entry and per-recipient semantics of /api/inject/v1.
fn validate_addresses(batch: &InjectBatchV1Request) -> Result<(), AppError> {
    for (index, request) in batch.requests.iter().enumerate() {
        EnvelopeAddress::parse(&request.envelope_sender).map_err(|err| {
            AppError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                format!("requests[{index}].envelope_sender: {err:#}"),
            )
        })?;
        for (recipient_index, recipient) in request.recipients.iter().enumerate() {
            EnvelopeAddress::parse(&recipient.email).map_err(|err| {
                AppError::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    format!("requests[{index}].recipients[{recipient_index}].email: {err:#}"),
                )
            })?;
        }
    }
    Ok(())
}

/// Inject independently rendered messages in a single HTTP POST.
///
/// Body: {"requests": [<InjectV1Request>, ...]}.
///
/// The entire batch is rejected if any sender or recipient address is
/// invalid. After address validation, the operation is non-atomic. An outer
/// 200 response can contain individual failures, reported in input order.
/// When an entry returns HTTP 503, no further entries are submitted.
/// Already submitted entries finish, and unsubmitted entries are explicitly
/// marked as not attempted.
/// Retry only failed entries/recipients; avoid replaying successful ones.
/// A transport failure with no response is ambiguous.
/// In deferred_generation mode, success_count=0 retains its existing meaning:
/// the request was queued for later generation, not expanded immediately.
///
/// Each entry is processed through the existing HTTP injection handler, which
/// retains its activity checks, recipient throttling, concurrency controls,
/// queuing and response behavior.
/// Up to 10 entries are processed concurrently by default; configure this with
/// `kumo.set_httpinject_batch_concurrency(N)`. Set N to 1 for serial processing.
#[utoipa::path(
    post,
    tag = "inject",
    path = "/api/inject/batch/v1",
    request_body(content(
        (InjectBatchV1Request = "application/json"),
        (InjectBatchV1Request = "application/cbor")
    )),
    responses(
        (
            status = 200,
            description = "Ordered injection results (possibly with per-entry errors)",
            body = InjectBatchV1Response
        ),
        (status = 400, description = "Invalid or empty batch"),
        (status = 413, description = "Request count, recipient count or body size exceeded"),
        (status = 422, description = "An entry contains a malformed sender or recipient address"),
    ),
)]
pub async fn inject_batch_v1(
    auth: AuthInfo,
    ClientIp(peer_address): ClientIp,
    State(app_state): State<AppState>,
    // Body extractor must be last.
    batch: InjectBatchV1Request,
) -> Result<Json<InjectBatchV1Response>, AppError> {
    let recipient_count = batch.requests.iter().fold(0usize, |sum, request| {
        sum.saturating_add(request.recipients.len())
    });
    validate_counts(batch.requests.len(), recipient_count)?;
    validate_addresses(&batch)?;

    let concurrency = BATCH_CONCURRENCY.load(Ordering::SeqCst);
    let results = process_batch(batch.requests, concurrency, |request| {
        inject_v1(
            auth.clone(),
            ClientIp(peer_address),
            State(app_state.clone()),
            request,
        )
    })
    .await;

    Ok(Json(InjectBatchV1Response { results }))
}

async fn process_batch<T, F, Fut>(
    requests: Vec<T>,
    concurrency: usize,
    mut inject: F,
) -> Vec<InjectBatchV1EntryResult>
where
    F: FnMut(T) -> Fut,
    Fut: Future<Output = Result<Json<InjectV1Response>, AppError>>,
{
    let mut results = Vec::with_capacity(requests.len());
    let mut requests = requests.into_iter().enumerate();
    let mut in_flight = FuturesUnordered::new();
    let mut overloaded = false;

    loop {
        if !overloaded {
            while in_flight.len() < concurrency {
                let Some((index, request)) = requests.next() else {
                    break;
                };
                let future = inject(request);
                in_flight.push(async move { (index, future.await) });
            }
        }

        let Some((index, result)) = in_flight.next().await else {
            break;
        };
        match result {
            Ok(Json(response)) => results.push(InjectBatchV1EntryResult {
                index,
                status: StatusCode::OK.as_u16(),
                response: Some(response),
                error: None,
            }),
            Err(err) => {
                overloaded |= err.code == StatusCode::SERVICE_UNAVAILABLE;
                results.push(InjectBatchV1EntryResult {
                    index,
                    status: err.code.as_u16(),
                    response: None,
                    error: Some(format!("{:#}", err.err)),
                });
            }
        }
    }

    results.extend(requests.map(|(index, _)| InjectBatchV1EntryResult {
        index,
        status: StatusCode::SERVICE_UNAVAILABLE.as_u16(),
        response: None,
        error: Some("not attempted: previous entry returned HTTP 503".to_string()),
    }));
    results.sort_unstable_by_key(|entry| entry.index);
    results
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::{Arc, Mutex};
    use tokio::sync::oneshot;

    fn success(index: usize) -> Result<Json<InjectV1Response>, AppError> {
        Ok(Json(InjectV1Response {
            success_count: index,
            fail_count: 0,
            failed_recipients: vec![],
            errors: vec![],
        }))
    }

    #[tokio::test]
    async fn bounds_concurrency_and_preserves_result_order() {
        for concurrency in [1, 2, 10] {
            let started = Arc::new(Mutex::new(Vec::new()));
            let completed = Arc::new(Mutex::new(Vec::new()));
            let (mut senders, mut receivers): (Vec<_>, Vec<_>) = (0..4)
                .map(|_| {
                    let (sender, receiver) = oneshot::channel::<()>();
                    (Some(sender), Some(receiver))
                })
                .unzip();
            let mut batch = Box::pin(process_batch((0..4).collect(), concurrency, |index| {
                let receiver = receivers[index].take().unwrap();
                let started = started.clone();
                let completed = completed.clone();
                async move {
                    started.lock().unwrap().push(index);
                    receiver.await.unwrap();
                    completed.lock().unwrap().push(index);
                    success(index)
                }
            }));

            assert!(futures_util::poll!(batch.as_mut()).is_pending());
            assert_eq!(started.lock().unwrap().len(), concurrency.min(4));

            let completion_order = match concurrency {
                1 => [0, 1, 2, 3],
                2 => [1, 2, 3, 0],
                _ => [3, 2, 1, 0],
            };
            for index in &completion_order[..3] {
                senders[*index].take().unwrap().send(()).unwrap();
                assert!(futures_util::poll!(batch.as_mut()).is_pending());
                let in_flight = started.lock().unwrap().len() - completed.lock().unwrap().len();
                assert_eq!(
                    in_flight,
                    concurrency.min(4 - completed.lock().unwrap().len())
                );
            }
            senders[completion_order[3]]
                .take()
                .unwrap()
                .send(())
                .unwrap();

            let results = batch.await;
            assert_eq!(*completed.lock().unwrap(), completion_order);
            assert_eq!(results.len(), 4);
            for (index, entry) in results.iter().enumerate() {
                assert_eq!(entry.index, index);
                assert_eq!(entry.status, StatusCode::OK.as_u16());
                assert_eq!(entry.response.as_ref().unwrap().success_count, index);
            }
        }
    }

    #[tokio::test]
    async fn stops_after_overload_and_finishes_submitted_entries() {
        let started = Arc::new(Mutex::new(Vec::new()));
        let (sender, receiver) = oneshot::channel::<()>();
        let mut receiver = Some(receiver);
        let mut batch = Box::pin(process_batch(vec![0, 1, 2, 3], 2, |index| {
            let started = started.clone();
            let receiver = if index == 0 { receiver.take() } else { None };
            async move {
                started.lock().unwrap().push(index);
                if let Some(receiver) = receiver {
                    receiver.await.unwrap();
                }
                if index == 1 {
                    Err(AppError::new(StatusCode::SERVICE_UNAVAILABLE, "overloaded"))
                } else {
                    success(index)
                }
            }
        }));

        assert!(futures_util::poll!(batch.as_mut()).is_pending());
        assert_eq!(*started.lock().unwrap(), vec![0, 1]);
        sender.send(()).unwrap();
        let results = batch.await;

        assert_eq!(*started.lock().unwrap(), vec![0, 1]);
        assert_eq!(results.len(), 4);
        assert_eq!(results[0].status, StatusCode::OK.as_u16());
        assert!(results[0].response.is_some());
        assert_eq!(results[1].error.as_deref(), Some("overloaded"));
        for (index, entry) in results.iter().enumerate().skip(1) {
            assert_eq!(entry.index, index);
            assert_eq!(entry.status, StatusCode::SERVICE_UNAVAILABLE.as_u16());
            assert!(entry.response.is_none());
        }
        for entry in &results[2..] {
            assert_eq!(
                entry.error.as_deref(),
                Some("not attempted: previous entry returned HTTP 503")
            );
        }
    }

    #[tokio::test]
    async fn continues_after_non_overload_errors() {
        let results = process_batch(vec![0, 1, 2], 2, |index| async move {
            if index == 0 {
                Err(AppError::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "bad template",
                ))
            } else {
                success(index)
            }
        })
        .await;
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].status, StatusCode::UNPROCESSABLE_ENTITY.as_u16());
        assert_eq!(results[0].error.as_deref(), Some("bad template"));
        for entry in &results[1..] {
            assert_eq!(entry.status, StatusCode::OK.as_u16());
            assert!(entry.response.is_some());
        }
    }

    #[test]
    fn rejects_zero_concurrency() {
        assert_eq!(
            set_httpinject_batch_concurrency(0).unwrap_err().to_string(),
            "batch concurrency must be at least 1"
        );
    }

    #[test]
    fn accepts_independent_requests() {
        let batch: InjectBatchV1Request = serde_json::from_value(json!({
            "requests": [
                {
                    "envelope_sender": "sender@example.com",
                    "content": "Subject: A\n\nA",
                    "recipients": [{"email": "a@example.com"}]
                },
                {
                    "envelope_sender": "sender@example.com",
                    "content": "Subject: B\n\nB",
                    "recipients": [{"email": "b@example.com"}]
                }
            ]
        }))
        .unwrap();
        assert_eq!(batch.requests.len(), 2);
        validate_counts(2, 2).unwrap();
    }

    #[test]
    fn rejects_unexpected_top_level_fields() {
        assert!(serde_json::from_value::<InjectBatchV1Request>(json!([])).is_err());
        assert!(serde_json::from_value::<InjectBatchV1Request>(json!({
            "requests": [],
            "unexpected": true
        }))
        .is_err());
    }

    #[test]
    fn enforces_count_limits() {
        assert_eq!(
            validate_counts(0, 0).unwrap_err().code,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            validate_counts(501, 1).unwrap_err().code,
            StatusCode::PAYLOAD_TOO_LARGE
        );
        assert_eq!(
            validate_counts(1, MAX_BATCH_RECIPIENTS + 1)
                .unwrap_err()
                .code,
            StatusCode::PAYLOAD_TOO_LARGE
        );
        validate_counts(500, MAX_BATCH_RECIPIENTS).unwrap();
    }

    #[test]
    fn rejects_invalid_addresses_before_processing() {
        let batch: InjectBatchV1Request = serde_json::from_value(json!({
            "requests": [
                {
                    "envelope_sender": "sender@example.com",
                    "content": "Subject: One\\n\\nOne",
                    "recipients": [{"email": "one@example.com"}]
                },
                {
                    "envelope_sender": "sender@example.com",
                    "content": "Subject: Two\\n\\nTwo",
                    "recipients": [{"email": "not-an-email"}]
                }
            ]
        }))
        .unwrap();

        let err = validate_addresses(&batch).unwrap_err();
        assert_eq!(err.code, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(format!("{:#}", err.err).contains("requests[1].recipients[0].email"));
    }

    #[test]
    fn serializes_positional_errors() {
        let response = InjectBatchV1Response {
            results: vec![InjectBatchV1EntryResult {
                index: 1,
                status: 422,
                response: None,
                error: Some("bad template".into()),
            }],
        };
        let json = serde_json::to_value(response).unwrap();
        assert_eq!(json["results"][0]["index"], 1);
        assert_eq!(json["results"][0]["status"], 422);
        assert!(json["results"][0].get("response").is_none());
    }

    #[tokio::test]
    async fn extracts_json_and_cbor_batch_requests() {
        let payload = json!({
            "requests": [
                {
                    "envelope_sender": "sender@example.com",
                    "content": {"subject": "A", "html_body": "<p>Hello</p>"},
                    "recipients": [{"email": "a@example.com"}],
                    "deferred_generation": false,
                    "deferred_spool": false,
                    "template_dialect": "Static"
                },
                {
                    "envelope_sender": "sender@example.com",
                    "content": "Subject: B\r\n\r\nB",
                    "recipients": [{"email": "b@example.com"}]
                }
            ]
        });
        let json_bytes = serde_json::to_vec(&payload).unwrap();
        let mut cbor_bytes = vec![];
        ciborium::into_writer(&payload, &mut cbor_bytes).unwrap();

        for (ct, body) in [
            ("application/json", json_bytes),
            ("application/cbor", cbor_bytes.clone()),
            ("application/cbor; charset=utf-8", cbor_bytes.clone()),
        ] {
            let req = Request::builder()
                .header(axum::http::header::CONTENT_TYPE, ct)
                .body(axum::body::Body::from(body))
                .unwrap();
            let batch = InjectBatchV1Request::from_request(req, &()).await.unwrap();
            assert_eq!(batch.requests.len(), 2);
        }

        let mut trailing = cbor_bytes.clone();
        trailing.push(0xf6);
        let req = Request::builder()
            .header(axum::http::header::CONTENT_TYPE, "application/cbor")
            .body(axum::body::Body::from(trailing))
            .unwrap();
        let resp = InjectBatchV1Request::from_request(req, &())
            .await
            .err()
            .expect("expected 400 for trailing CBOR data");
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let req = Request::builder()
            .header(axum::http::header::CONTENT_TYPE, "application/octet-stream")
            .body(axum::body::Body::from(cbor_bytes))
            .unwrap();
        let resp = InjectBatchV1Request::from_request(req, &())
            .await
            .err()
            .expect("expected 415 for unsupported media type");
        assert_eq!(resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }
}
