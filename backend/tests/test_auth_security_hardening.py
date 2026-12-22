"""阶段4安全加固测试：Cookie Secure、跨进程会话失效、token 哈希存储、API 404 与文档鉴权。"""
from __future__ import annotations

import json
import time
from pathlib import Path

import pytest
from starlette.requests import Request
from starlette.responses import Response

from app import config as app_config
from app.api import auth as auth_api
from app.services import auth


@pytest.fixture(autouse=True)
def isolated_auth(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(app_config.settings, "data_dir", tmp_path)
    auth._sessions.clear()
    auth._configured_cache = None
    auth._last_disk_check = 0.0
    auth._disk_sig = None
    yield tmp_path
    auth._sessions.clear()
    auth._configured_cache = None


def _make_request(scheme: str = "http", xfp: str | None = None) -> Request:
    headers = [(b"host", b"testserver")]
    if xfp:
        headers.append((b"x-forwarded-proto", xfp.encode()))
    return Request({
        "type": "http", "http_version": "1.1", "method": "POST",
        "scheme": scheme, "path": "/api/auth/login", "raw_path": b"/api/auth/login",
        "query_string": b"", "headers": headers,
        "client": ("127.0.0.1", 50000), "server": ("127.0.0.1", 3018),
    })


def test_cookie_secure_flag_on_https_and_off_on_http():
    auth.set_password("secret-pass-123")
    r_https = Response()
    auth_api.login(auth_api.LoginIn(password="secret-pass-123"), _make_request(xfp="https"), r_https)
    sc1 = r_https.headers.get("set-cookie", "")
    assert "Secure" in sc1 and "HttpOnly" in sc1 and "samesite=lax" in sc1.lower()

    r_http = Response()
    auth_api.login(auth_api.LoginIn(password="secret-pass-123"), _make_request(scheme="http"), r_http)
    sc2 = r_http.headers.get("set-cookie", "")
    assert "Secure" not in sc2 and "HttpOnly" in sc2


def test_token_stored_as_hash_on_disk():
    auth.set_password("secret-pass-123")
    token = auth.verify_and_create_session("secret-pass-123")
    assert token and auth.is_valid_session(token)
    raw = Path(auth._path()).read_text(encoding="utf-8")
    assert token not in raw
    d = json.loads(raw)
    assert all(len(k) == 64 for k in d["sessions"])


def test_external_password_change_revokes_in_memory_sessions():
    auth.set_password("first-pass-123")
    token = auth.verify_and_create_session("first-pass-123")
    assert token and auth.is_valid_session(token)

    # 模拟另一个进程调用 set_password：清空磁盘 sessions 并换哈希，本进程内存仍留有旧 _sessions
    auth.set_password("second-pass-456")
    assert auth.is_valid_session(token) is False

    # 再模拟外部直接写盘改密（不经过本进程 set_password 的内存清理）
    token2 = auth.verify_and_create_session("second-pass-456")
    assert token2 and auth.is_valid_session(token2)
    p = Path(auth._path())
    d = json.loads(p.read_text(encoding="utf-8"))
    d["sessions"] = {}
    d["password_hash"] = "0" * 64
    time.sleep(0.01)
    p.write_text(json.dumps(d), encoding="utf-8")
    auth._last_disk_check = 0.0  # 让节流窗口立即触发
    assert auth.is_valid_session(token2) is False


def test_unknown_api_route_returns_404_json_and_docs_require_login(monkeypatch):
    from fastapi.testclient import TestClient

    from app.main import app

    auth.set_password("secret-pass-123")
    token = auth.verify_and_create_session("secret-pass-123")
    client = TestClient(app)  # 不进入 with 上下文，不触发 lifespan 启动后台调度/预热

    r = client.get("/api/definitely-not-a-real-endpoint", cookies={"tf_session": token})
    assert r.status_code == 404
    assert r.headers["content-type"].startswith("application/json")
    assert r.json()["detail"] == "接口不存在"

    assert client.get("/openapi.json").status_code == 401
    assert client.get("/openapi.json", cookies={"tf_session": token}).status_code == 200
