"""The forum activity export: route, permissions, and the button that reaches it."""

from __future__ import annotations

import csv
import io
from pathlib import Path

import pytest

from tests.test_web_admin import _login, _login_as, _make_app, _select_guild
from tests.test_web_permission_groups import _create_account

BASE_URL = "https://docker.example:8443"

PAYLOAD = {
    "ok": True,
    "days": 90,
    "activity": [
        {"username": "AdamK", "posts": 64, "topics": 40, "handled": 31},
        {"username": "charles2", "posts": 12, "topics": 9, "handled": 0},
    ],
    "responses": [{"username": "AdamK", "mean_seconds": 5400}],
}


def _admin_client(tmp_path: Path):
    app = _make_app(tmp_path, discourse_activity_payload=lambda days=90: PAYLOAD)
    client = app.test_client()
    _login(client)
    _select_guild(client)
    return client


def test_admin_downloads_a_csv(tmp_path: Path):
    client = _admin_client(tmp_path)

    response = client.get(
        "/admin/discourse-activity/export?days=90", base_url=BASE_URL
    )

    assert response.status_code == 200
    assert response.mimetype == "text/csv"
    disposition = response.headers["Content-Disposition"]
    assert "attachment" in disposition
    assert "discourse-activity-90d-" in disposition
    rows = list(csv.reader(io.StringIO(response.get_data(as_text=True))))
    assert rows[0] == ["rank", "username", "posts", "topics", "handled", "mean_reply_seconds"]
    assert rows[1] == ["1", "AdamK", "64", "40", "31", "5400"]
    assert rows[2] == ["2", "charles2", "12", "9", "0", "0"]


def test_unknown_window_falls_back_to_ninety_days(tmp_path: Path):
    client = _admin_client(tmp_path)

    response = client.get(
        "/admin/discourse-activity/export?days=17", base_url=BASE_URL
    )

    assert response.status_code == 200
    assert "discourse-activity-90d-" in response.headers["Content-Disposition"]


def test_page_offers_the_download(tmp_path: Path):
    client = _admin_client(tmp_path)

    page = client.get("/admin/discourse-activity?days=90", base_url=BASE_URL)

    assert page.status_code == 200
    html = page.get_data(as_text=True)
    assert "/admin/discourse-activity/export?days=90" in html
    assert "Download Activity Export" in html


@pytest.mark.parametrize("role", ["glinet_read_only", "glinet_rw", "read_only"])
def test_glinet_and_read_only_roles_cannot_download_the_forum_export(tmp_path: Path, role):
    """The forum has its own audience; Discord-scoped roles are not it."""
    app = _make_app(tmp_path, discourse_activity_payload=lambda days=90: PAYLOAD)
    admin_client = app.test_client()
    _login(admin_client)
    email = f"{role.replace('_', '-')}@example.com"
    _create_account(admin_client, email, role)

    client = app.test_client()
    _login_as(client, email, "Ab!12xy")

    response = client.get(
        "/admin/discourse-activity/export?days=90", base_url=BASE_URL
    )

    assert response.status_code == 302
    assert response.headers["Location"].endswith("/admin/dashboard")
    assert response.mimetype != "text/csv"


@pytest.mark.parametrize("role", ["glinet_read_only", "glinet_rw", "read_only"])
def test_forum_activity_page_is_closed_to_those_roles(tmp_path: Path, role):
    app = _make_app(tmp_path, discourse_activity_payload=lambda days=90: PAYLOAD)
    admin_client = app.test_client()
    _login(admin_client)
    email = f"page-{role.replace('_', '-')}@example.com"
    _create_account(admin_client, email, role)

    client = app.test_client()
    _login_as(client, email, "Ab!12xy")

    response = client.get("/admin/discourse-activity?days=90", base_url=BASE_URL)

    assert response.status_code == 302
    assert response.headers["Location"].endswith("/admin/dashboard")
