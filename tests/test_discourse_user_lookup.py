"""`fetch_discourse_user` backs /register, so a wrong answer here links the wrong person.

The lookup must distinguish three outcomes: the account exists (200 with a user object),
it does not (404, or a 200 with no user), and the forum is unhappy (429/5xx).
"""

from unittest.mock import MagicMock, patch

import pytest

from app.discourse_api import (
    DiscourseApiError,
    DiscourseNotFoundError,
    DiscourseRateLimitError,
    fetch_discourse_user,
)

USER_ID = 323_638_897_081_057_291

PROFILE = {
    "user": {
        "id": 11919,
        "username": "AdamK",
        "name": "Adam",
        "title": "GL.iNet Staff",
        "created_at": "2023-06-30T01:26:21.287Z",
        "last_seen_at": "2026-12-11T02:25:11.836Z",
        "trust_level": 2,
        "bio_raw": f"Discord: {USER_ID}",
        "moderator": True,
        "admin": False,
    }
}


def _response(status_code: int, payload=None):
    response = MagicMock()
    response.status_code = status_code
    response.json.return_value = payload if payload is not None else {}
    return response


def _call(username="AdamK"):
    return fetch_discourse_user(
        base_url="https://forum.gl-inet.com/",
        username=username,
        timeout_seconds=10,
        user_agent="test-agent",
        api_key="key",
        api_username="system",
    )


def test_fetch_discourse_user_returns_the_profile_fields_register_needs():
    with patch("app.discourse_api.requests.get", return_value=_response(200, PROFILE)) as get:
        profile = _call()

    assert profile["id"] == 11919
    assert profile["username"] == "AdamK"
    assert profile["name"] == "Adam"
    assert profile["title"] == "GL.iNet Staff"
    assert profile["created_at"].startswith("2023-06-30")
    assert profile["trust_level"] == 2
    assert profile["moderator"] is True
    assert profile["bio_raw"] == f"Discord: {USER_ID}"
    assert profile["profile_url"] == "https://forum.gl-inet.com/u/AdamK"

    url = get.call_args.args[0]
    assert url == "https://forum.gl-inet.com/u/AdamK.json"
    headers = get.call_args.kwargs["headers"]
    assert headers["Api-Key"] == "key"
    assert headers["Api-Username"] == "system"


def test_fetch_discourse_user_accepts_an_at_prefixed_handle():
    with patch("app.discourse_api.requests.get", return_value=_response(200, PROFILE)) as get:
        _call("@AdamK")

    assert get.call_args.args[0].endswith("/u/AdamK.json")


def test_missing_account_raises_not_found():
    with patch("app.discourse_api.requests.get", return_value=_response(404, {"errors": ["not found"]})):
        with pytest.raises(DiscourseNotFoundError):
            _call("ghost-user")


def test_200_without_a_user_object_is_treated_as_not_found():
    with patch("app.discourse_api.requests.get", return_value=_response(200, {"users": []})):
        with pytest.raises(DiscourseNotFoundError):
            _call("ghost-user")


def test_rate_limit_has_its_own_exception():
    with patch("app.discourse_api.requests.get", return_value=_response(429)):
        with pytest.raises(DiscourseRateLimitError):
            _call()


def test_server_error_raises_the_generic_api_error():
    with patch("app.discourse_api.requests.get", return_value=_response(503)):
        with pytest.raises(DiscourseApiError) as excinfo:
            _call()

    assert not isinstance(excinfo.value, DiscourseNotFoundError)


def test_not_found_is_still_an_api_error_for_existing_callers():
    assert issubclass(DiscourseNotFoundError, DiscourseApiError)
