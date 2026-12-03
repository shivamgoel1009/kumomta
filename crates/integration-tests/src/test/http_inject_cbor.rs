use crate::kumod::DaemonWithMaildir;
use anyhow::Context;
use flate2::write::GzEncoder;
use flate2::Compression;
use k9::assert_equal;
use std::io::Write;
use std::time::Duration;

const CBOR: &str = "application/cbor";
const HTML: &str = "<p title=\"a & b\">Hello {{ profile.name }}!\nC:\\work \u{2603}</p>";

fn payload(html: &str) -> serde_json::Value {
    serde_json::json!({
        "envelope_sender": "sender@example.com",
        "recipients": [{
            "email": "recipient@example.com",
            "substitutions": {"profile": {"name": "Ada"}}
        }],
        "content": {
            "subject": "CBOR injection",
            "html_body": html
        }
    })
}

fn encode_cbor(payload: &serde_json::Value) -> anyhow::Result<Vec<u8>> {
    let mut bytes = vec![];
    ciborium::into_writer(payload, &mut bytes)?;
    Ok(bytes)
}

fn gzip(bytes: &[u8]) -> anyhow::Result<Vec<u8>> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(bytes)?;
    Ok(encoder.finish()?)
}

#[tokio::test]
async fn http_inject_cbor_delivers_same_html_as_json() -> anyhow::Result<()> {
    let mut daemon = DaemonWithMaildir::start().await?;
    let url = format!("http://{}/api/inject/v1", daemon.source.listener("http"));
    let client = kumo_http_client::builder().build()?;
    let payload = payload(HTML);
    let cbor = encode_cbor(&payload)?;

    for request in [
        client.post(&url).json(&payload),
        client
            .post(&url)
            .header("Content-Type", CBOR)
            .body(cbor.clone()),
        client
            .post(&url)
            .header("Content-Type", CBOR)
            .header("Content-Encoding", "gzip")
            .body(gzip(&cbor)?),
    ] {
        let response = request.send().await?.error_for_status()?;
        let response: kumo_api_types::InjectV1Response = response.json().await?;
        assert_equal!(response.success_count, 1);
        assert_equal!(response.fail_count, 0);
    }

    assert!(
        daemon
            .wait_for_maildir_count(3, Duration::from_secs(10))
            .await
    );
    daemon.stop_both().await?;
    let mut messages = daemon.extract_maildir_messages()?;
    assert_equal!(messages.len(), 3);
    let expected = HTML.replace("{{ profile.name }}", "Ada");
    for message in &mut messages {
        let parsed = message.parsed()?;
        let mailparsing::DecodedBody::Text(text) = parsed.body()? else {
            anyhow::bail!("expected an HTML body");
        };
        let text = text.to_str()?.replace("\r\n", "\n");
        assert_equal!(text.trim_end(), expected);
    }
    Ok(())
}

#[tokio::test]
async fn http_inject_cbor_rejects_invalid_requests_before_accepting_mail() -> anyhow::Result<()> {
    let mut daemon = DaemonWithMaildir::start().await?;
    let url = format!("http://{}/api/inject/v1", daemon.source.listener("http"));
    let client = kumo_http_client::builder().build()?;
    let mut payload = payload(HTML);
    let valid = encode_cbor(&payload)?;
    let mut truncated = valid.clone();
    truncated.pop();
    let mut trailing = valid.clone();
    trailing.push(0xf6); // CBOR null; the body must encode exactly one item.
    payload["unexpected"] = serde_json::json!(true);

    for (media_type, body, expected) in [
        (CBOR, truncated, 400),
        (CBOR, trailing, 400),
        (CBOR, encode_cbor(&payload)?, 400),
        ("application/octet-stream", valid, 415),
    ] {
        let response = client
            .post(&url)
            .header("Content-Type", media_type)
            .body(body)
            .send()
            .await?;
        assert_equal!(response.status().as_u16(), expected);
    }

    daemon.stop_both().await?;
    assert!(daemon.extract_maildir_messages()?.is_empty());
    let summary = daemon.dump_logs().await.context("dump_logs")?;
    assert_equal!(
        summary
            .source_counts
            .get(&kumo_log_types::RecordType::Reception),
        None
    );
    Ok(())
}

#[tokio::test]
async fn http_inject_cbor_applies_body_limit_after_decompression() -> anyhow::Result<()> {
    let mut daemon = DaemonWithMaildir::start().await?;
    let url = format!("http://{}/api/inject/v1", daemon.source.listener("http"));
    let client = kumo_http_client::builder().build()?;
    let limit = 2 * 1024 * 1024;
    let cbor = encode_cbor(&payload(&"x".repeat(limit)))?;
    let compressed = gzip(&cbor)?;
    assert!(cbor.len() > limit && compressed.len() < limit);

    for request in [
        client.post(&url).body(cbor),
        client
            .post(&url)
            .header("Content-Encoding", "gzip")
            .body(compressed),
    ] {
        let response = request.header("Content-Type", CBOR).send().await?;
        assert_equal!(response.status().as_u16(), 413);
    }
    daemon.stop_both().await?;
    Ok(())
}
