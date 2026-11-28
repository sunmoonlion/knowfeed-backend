from app.application.services.info_crawl_service import _distribution_status_payload


def test_distribution_status_payload_appends_history() -> None:
    payload = _distribution_status_payload(
        existing={"document_id": "doc-1"},
        status="failed",
        last_error="timeout",
        metadata={"remote_id": "remote-1"},
    )

    assert payload["document_id"] == "doc-1"
    assert len(payload["status_history"]) == 1
    assert payload["last_status_update"]["status"] == "failed"
    assert payload["last_status_update"]["last_error"] == "timeout"
    assert payload["last_status_update"]["metadata"]["remote_id"] == "remote-1"
