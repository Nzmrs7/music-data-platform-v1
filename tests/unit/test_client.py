"""ListenBrainz-specific behaviour: User-Agent, token, rate-limit headers, 204, error body."""

import pytest
import responses

from extractor.client import API_BASE, ListenBrainzClient
from extractor.http import ApiError

URL = f"{API_BASE}/1/stats/sitewide/artists"


@responses.activate
def test_user_agent_names_app_and_contact(client):
    responses.get(URL, json={"payload": {}})
    client.get("/1/stats/sitewide/artists")
    ua = responses.calls[0].request.headers["User-Agent"]
    assert "music-data-platform" in ua and "me@example.com" in ua
    assert "Authorization" not in responses.calls[0].request.headers


@responses.activate
def test_optional_token_is_sent(sleeps):
    c = ListenBrainzClient("me@example.com", token="abc", sleep=sleeps.append, min_interval=0)
    responses.get(URL, json={"payload": {}})
    c.get("/1/stats/sitewide/artists")
    assert responses.calls[0].request.headers["Authorization"] == "Token abc"


@responses.activate
def test_429_waits_for_ratelimit_reset_in(client, sleeps):
    responses.get(URL, status=429, headers={"X-RateLimit-Reset-In": "9"})
    responses.get(URL, json={"payload": {}})
    client.get("/1/stats/sitewide/artists")
    assert sleeps == [10.0]  # Reset-In + 1s margin, not our own backoff


@responses.activate
def test_pauses_proactively_when_window_is_used_up(client, sleeps):
    responses.get(
        URL,
        json={"payload": {}},
        headers={"X-RateLimit-Remaining": "0", "X-RateLimit-Reset-In": "5"},
    )
    responses.get(URL, json={"payload": {}})
    client.get("/1/stats/sitewide/artists")
    assert sleeps == []  # the first call itself succeeded
    client.get("/1/stats/sitewide/artists")
    assert sleeps and sleeps[0] == pytest.approx(6.0, abs=0.1)  # waited before the 2nd call


@responses.activate
def test_204_means_not_calculated_yet(client):
    responses.get(URL, status=204)
    assert client.get("/1/stats/sitewide/artists") == {}


@responses.activate
def test_400_uses_message_from_error_body(client, sleeps):
    responses.get(URL, status=400, json={"code": 400, "error": "Invalid range: nope"})
    with pytest.raises(ApiError, match="Invalid range: nope") as exc:
        client.get("/1/stats/sitewide/artists")
    assert exc.value.status == 400 and sleeps == []


@responses.activate
def test_5xx_still_retried_through_base_client(client, sleeps):
    responses.get(URL, status=503, body="down")
    responses.get(URL, json={"payload": {}})
    assert client.get("/1/stats/sitewide/artists") == {"payload": {}}
    assert len(sleeps) == 1
