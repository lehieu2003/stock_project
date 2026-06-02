from __future__ import annotations

from stock_project.api_clients import BaseApiClient


class FakeResponse:
    def raise_for_status(self):
        return None

    def json(self):
        return {"ok": True}


class FakeSession:
    def __init__(self):
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append({"url": url, "params": params, "timeout": timeout})
        return FakeResponse()


def test_base_api_client_builds_get_request():
    session = FakeSession()
    client = BaseApiClient("https://example.com", session=session)

    payload = client.get_json("/query", params={"a": "b"})

    assert payload == {"ok": True}
    assert session.calls[0]["url"] == "https://example.com/query"
    assert session.calls[0]["params"] == {"a": "b"}
