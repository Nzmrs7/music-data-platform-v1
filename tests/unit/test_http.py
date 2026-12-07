"""Shared retry/throttle behaviour, tested through a bare ApiClient."""

import pytest
import requests
import responses

from extractor.http import ApiClient, ApiError

URL = "https://api.example.test/x"


@pytest.fixture
def api(sleeps):
    return ApiClient("test-agent", sleep=sleeps.append, min_interval=0)


@responses.activate
def test_success_returns_json_and_sends_user_agent(api):
    responses.get(URL, json={"ok": True})
    assert api.get(URL) == {"ok": True}
    assert responses.calls[0].request.headers["User-Agent"] == "test-agent"


@responses.activate
def test_429_honours_retry_after(api, sleeps):
    responses.get(URL, status=429, headers={"Retry-After": "7"})
    responses.get(URL, json={"ok": True})
    assert api.get(URL) == {"ok": True}
    assert sleeps == [8.0]  # server's 7s + 1s margin


@responses.activate
def test_429_without_header_falls_back_to_backoff(api, sleeps):
    responses.get(URL, status=429)
    responses.get(URL, json={"ok": True})
    api.get(URL)
    assert 0.5 <= sleeps[0] <= 1.0


@responses.activate
def test_5xx_retries_with_exponential_backoff(api, sleeps):
    responses.get(URL, status=503)
    responses.get(URL, status=502)
    responses.get(URL, json={"ok": True})
    assert api.get(URL) == {"ok": True}
    assert 0.5 <= sleeps[0] <= 1.0 and 1.0 <= sleeps[1] <= 2.0  # doubling, with jitter


@responses.activate
def test_gives_up_after_max_retries(sleeps):
    api = ApiClient("t", max_retries=2, sleep=sleeps.append, min_interval=0)
    for _ in range(3):
        responses.get(URL, status=500)
    with pytest.raises(ApiError) as exc:
        api.get(URL)
    assert exc.value.status == 500 and len(responses.calls) == 3


@pytest.mark.parametrize("status", [400, 401, 403, 404])
@responses.activate
def test_other_4xx_fail_fast(api, sleeps, status):
    responses.get(URL, status=status)
    with pytest.raises(ApiError) as exc:
        api.get(URL)
    assert exc.value.status == status and sleeps == [] and len(responses.calls) == 1


@responses.activate
def test_non_json_200_is_retried(api, sleeps):
    responses.get(URL, body="<html>Checking your browser...</html>", content_type="text/html")
    responses.get(URL, json={"ok": True})
    assert api.get(URL) == {"ok": True}
    assert len(sleeps) == 1


@responses.activate
def test_persistent_non_json_200_reports_content_type_and_body(sleeps):
    api = ApiClient("t", max_retries=1, sleep=sleeps.append, min_interval=0)
    for _ in range(2):
        responses.get(URL, body="<html>Checking your browser...</html>", content_type="text/html")
    with pytest.raises(ApiError, match=r"non-JSON response \(text/html.*Checking your browser"):
        api.get(URL)


@responses.activate
def test_empty_200_is_reported_clearly(sleeps):
    api = ApiClient("t", max_retries=0, sleep=sleeps.append, min_interval=0)
    responses.get(URL, body="")
    with pytest.raises(ApiError, match="<empty body>"):
        api.get(URL)


@responses.activate
def test_network_error_is_retried(api):
    responses.get(URL, body=requests.ConnectionError("boom"))
    responses.get(URL, json={"ok": True})
    assert api.get(URL) == {"ok": True}


@responses.activate
def test_network_error_raises_after_max_retries(sleeps):
    api = ApiClient("t", max_retries=1, sleep=sleeps.append, min_interval=0)
    responses.get(URL, body=requests.ConnectionError("boom"))
    responses.get(URL, body=requests.ConnectionError("boom"))
    with pytest.raises(requests.ConnectionError):
        api.get(URL)


def test_throttle_enforces_min_interval():
    sleeps, now = [], [100.0]
    api = ApiClient("t", sleep=sleeps.append, clock=lambda: now[0], min_interval=0.5)
    api._throttle()
    now[0] += 0.2
    api._throttle()
    assert sleeps == [pytest.approx(0.3)]


def test_pause_for_delays_next_request():
    sleeps, now = [], [100.0]
    api = ApiClient("t", sleep=sleeps.append, clock=lambda: now[0], min_interval=0)
    api.pause_for(10)
    api._throttle()
    assert sleeps == [pytest.approx(10)]
