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

/// Injects a single request whose recipients are rejected by the policy at
/// known positions, and verifies that the response reports each recipient's
/// outcome in input order.
async fn inject_and_verify(parallel: Option<usize>) -> anyhow::Result<f64> {
    let mut opts = DaemonWithMaildirOptions::new().policy_file("source-httpinject-parallel.lua");
    if let Some(parallel) = parallel {
        opts = opts.env("KUMOD_HTTPINJECT_PARALLEL", parallel.to_string());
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

    let started: f64 = daemon
        .source
        .api_client()
        .get_metrics(|m| {
            (m.name().as_str() == "httpinject_extra_workers_started_total").then(|| m.value())
        })
        .await?
        .into_iter()
        .sum();

    daemon.stop_both().await.context("stop_both")?;
    Ok(started)
}

/// With parallelism enabled, additional workers process recipients
/// concurrently while the response preserves input order.
#[tokio::test]
async fn http_inject_parallel_preserves_order() -> anyhow::Result<()> {
    let started = inject_and_verify(Some(4)).await?;
    assert!(started >= 1.0, "expected additional workers, got {started}");
    Ok(())
}

/// By default, recipients are processed serially by the request's own task.
#[tokio::test]
async fn http_inject_serial_by_default() -> anyhow::Result<()> {
    let started = inject_and_verify(None).await?;
    assert_equal!(started, 0.0);
    Ok(())
}
