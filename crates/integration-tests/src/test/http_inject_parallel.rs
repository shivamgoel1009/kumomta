use crate::kumod::DaemonWithMaildirOptions;
use anyhow::Context;
use k9::assert_equal;
use std::time::Duration;

const RECIPIENTS: usize = 12;

fn is_failing(index: usize) -> bool {
    matches!(index, 2 | 7 | 11)
}

fn recipient(index: usize) -> String {
    if is_failing(index) {
        format!("fail{index}@example.com")
    } else {
        format!("user{index}@example.com")
    }
}

#[derive(Default)]
struct Observed {
    extra_workers_started: f64,
    batch_saves: f64,
    messages_batch_saved: f64,
}

/// Injects a single request whose recipients are rejected by the policy at
/// known positions, and verifies that the response reports each recipient's
/// outcome in input order and that the accepted messages are delivered.
async fn inject_and_verify(
    parallel: Option<usize>,
    batch: Option<usize>,
) -> anyhow::Result<Observed> {
    let mut opts = DaemonWithMaildirOptions::new().policy_file("source-httpinject-parallel.lua");
    if let Some(parallel) = parallel {
        opts = opts.env("KUMOD_HTTPINJECT_PARALLEL", parallel.to_string());
    }
    if let Some(batch) = batch {
        opts = opts.env("KUMOD_HTTPINJECT_BATCH", batch.to_string());
    }
    let mut daemon = opts.start().await.context("DaemonWithMaildir::start")?;

    let recipients: Vec<_> = (0..RECIPIENTS)
        .map(|i| serde_json::json!({ "email": recipient(i) }))
        .collect();
    let payload = serde_json::json!({
        "envelope_sender": "sender@example.com",
        "recipients": recipients,
        "content": { "subject": "parallel", "text_body": "Hello {{ email }}" },
    });

    let body = daemon.source.api_client().inject_v1(&payload).await?;

    let expected_failed: Vec<String> = (0..RECIPIENTS)
        .filter(|&i| is_failing(i))
        .map(recipient)
        .collect();
    assert_equal!(body.success_count, RECIPIENTS - expected_failed.len());
    assert_equal!(body.fail_count, expected_failed.len());
    assert_equal!(&body.failed_recipients, &expected_failed);
    assert_equal!(body.errors.len(), expected_failed.len());
    for (error, email) in body.errors.iter().zip(&expected_failed) {
        assert!(
            error.starts_with(&format!("{email}: "))
                && error.contains(&format!("rejected {email}")),
            "unexpected error {error:?} for {email}"
        );
    }

    assert!(
        daemon
            .wait_for_maildir_count(RECIPIENTS - expected_failed.len(), Duration::from_secs(10))
            .await
    );
    let mut observed = Observed::default();
    daemon
        .source
        .api_client()
        .get_metrics(|m| {
            match m.name().as_str() {
                "httpinject_extra_workers_started_total" => {
                    observed.extra_workers_started += m.value()
                }
                "message_save_batch_size" => {
                    let h = m.as_histogram();
                    observed.batch_saves += h.count;
                    observed.messages_batch_saved += h.sum;
                }
                _ => {}
            }
            None::<()>
        })
        .await?;

    daemon.stop_both().await.context("stop_both")?;
    Ok(observed)
}

/// With parallelism enabled, additional workers process recipients
/// concurrently while the response preserves input order.
#[tokio::test]
async fn http_inject_parallel_preserves_order() -> anyhow::Result<()> {
    let observed = inject_and_verify(Some(4), None).await?;
    assert!(
        observed.extra_workers_started >= 1.0,
        "expected additional workers, got {}",
        observed.extra_workers_started
    );
    assert_equal!(observed.batch_saves, 0.0);
    Ok(())
}

/// By default, recipients are processed serially by the request's own task,
/// and each message is saved individually.
#[tokio::test]
async fn http_inject_serial_by_default() -> anyhow::Result<()> {
    let observed = inject_and_verify(None, None).await?;
    assert_equal!(observed.extra_workers_started, 0.0);
    assert_equal!(observed.batch_saves, 0.0);
    Ok(())
}

/// With batched saves, every accepted message is saved in a batch of at
/// most the configured size, and the response preserves input order.
#[tokio::test]
async fn http_inject_batch_save() -> anyhow::Result<()> {
    let observed = inject_and_verify(None, Some(4)).await?;
    assert_equal!(observed.messages_batch_saved, 9.0);
    // 9 accepted messages in batches of at most 4
    assert_equal!(observed.batch_saves, 3.0);
    Ok(())
}

/// Parallel workers each save their own batches.
#[tokio::test]
async fn http_inject_parallel_batch_save() -> anyhow::Result<()> {
    let observed = inject_and_verify(Some(4), Some(4)).await?;
    assert_equal!(observed.messages_batch_saved, 9.0);
    assert!(observed.batch_saves >= 3.0);
    Ok(())
}
