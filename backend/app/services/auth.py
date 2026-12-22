"""访问密码认证 — 单用户, 自托管场景。

设计:
  - 密码用 PBKDF2-HMAC-SHA256 哈希(标准库 hashlib, 无新依赖), 加随机 salt。
    即使 auth.json 泄露, 也无法逆向出明文密码。
  - 会话用随机 token(token_urlsafe), 内存 + 文件双存(支持多进程/重启不丢失)。
  - 存储: data/user_data/auth.json (chmod 0600), 仿 secrets_store 模式。

安全要点:
  - 设密码接口必须限制本机/内网(见 auth router), 防黑客抢占域名抢先设密码。
  - 登录限流: 错5次锁5分钟(见 auth router 内存计数)。
  - 单密码, 不做多用户(避免重构全项目数据层)。
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import secrets as _secrets
import threading
import time
from pathlib import Path

logger = logging.getLogger(__name__)

# PBKDF2 参数(NIST 推荐, 单次校验 ~100ms, 兼顾安全与响应)
_PBKDF2_ITER = 200_000
_SALT_LEN = 16
_TOKEN_BYTES = 32

# 会话有效期: 30 天(自托管单用户, 长一点减少重登频率)
SESSION_TTL = 30 * 24 * 3600

_lock = threading.Lock()
# 内存中的有效会话: { sha256(token): expire_ts }。磁盘 auth.json 同样只存哈希，防文件泄露直接冒用。
_sessions: dict[str, float] = {}
_disk_sig: tuple[int, int] | None = None
_last_disk_check: float = 0.0
_DISK_SYNC_INTERVAL = 2.0  # 秒: 跨进程改密/登出最迟 2 秒内对在线内存会话生效


def _token_key(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _is_hex64(s: str) -> bool:
    return len(s) == 64 and all(c in "0123456789abcdef" for c in s)


def _normalize_disk_sessions(raw: dict, now: float) -> dict[str, float]:
    """把磁盘 sessions（新格式哈希 key / 兼容旧格式明文 key）归一化为哈希 key，剔除过期项。"""
    out: dict[str, float] = {}
    for k, exp in (raw or {}).items():
        if isinstance(exp, (int, float)) and exp > now and isinstance(k, str) and k:
            key = k if _is_hex64(k) else _token_key(k)
            out[key] = exp
    return out

# 「是否已设密码」缓存: 每个 /api/ 请求都要判定, auth_middleware 原先每次 read_text
# 磁盘 (阻塞事件循环)。此处懒加载缓存, set_password 后失效重算 (仍返回最新真值)。
_configured_cache: bool | None = None


def _path() -> Path:
    from app.config import settings
    p = settings.data_dir / "user_data" / "auth.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    return p


def _load() -> dict:
    p = _path()
    if p.exists():
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except Exception as e:  # noqa: BLE001
            logger.warning("auth.json malformed: %s", e)
    return {}


def _save(data: dict) -> None:
    p = _path()
    p.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
    try:
        os.chmod(p, 0o600)
    except OSError:
        pass


def _hash_password(password: str, salt: bytes | None = None) -> tuple[str, str]:
    """返回 (salt_hex, hash_hex)。salt 为 None 时生成新 salt。"""
    if salt is None:
        salt = os.urandom(_SALT_LEN)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, _PBKDF2_ITER)
    return salt.hex(), dk.hex()


def _verify_password(password: str, salt_hex: str, hash_hex: str) -> bool:
    """恒定时间比较, 防时序攻击。"""
    try:
        salt = bytes.fromhex(salt_hex)
        expected = bytes.fromhex(hash_hex)
    except ValueError:
        return False
    actual = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, _PBKDF2_ITER)
    return _secrets.compare_digest(actual, expected)


# ================================================================
# 密码管理
# ================================================================

def is_configured() -> bool:
    """是否已设置访问密码 (带缓存)。

    热路径 (auth_middleware 每请求调用): 命中缓存则不碰磁盘, 不阻塞事件循环。
    首次或 set_password 失效后, 懒加载重读一次 auth.json, 保证返回最新真值。
    """
    global _configured_cache
    if _configured_cache is None:
        d = _load()
        _configured_cache = bool(d.get("password_hash"))
    return _configured_cache


def set_password(password: str) -> None:
    """设置/修改访问密码。清空所有现有会话(强制重新登录，跨进程在线会话也会同步失效)。"""
    global _configured_cache, _disk_sig, _last_disk_check
    if len(password) < 6:
        raise ValueError("密码至少 6 位")
    salt_hex, hash_hex = _hash_password(password)
    with _lock:
        _sessions.clear()  # 改密码 = 旧会话全部失效
        _save({
            "password_hash": hash_hex,
            "password_salt": salt_hex,
            "updated_at": int(time.time()),
            "sessions": {},  # 清空持久化会话
        })
        _disk_sig = _current_file_sig()
        _last_disk_check = time.monotonic()
    _configured_cache = None  # 失效缓存, 下次 is_configured 重读最新真值
    logger.info("access password set")


def bootstrap_from_env() -> bool:
    """首次初始化: 若环境变量 AUTH_PASSWORD 已配置且尚未设过密码, 则用它设密码。

    公网服务器部署场景: 避免每次都要 SSH 端口转发才能设首个密码。
    明文密码只在内存/配置中, 经 set_password() 哈希后写入 auth.json (chmod 0600)。
    一旦设置成功, 后续重启不再覆盖 (用户改密码走 UI, 不受环境变量影响)。

    Returns:
        True 表示本次用环境变量初始化了密码; False 表示无需初始化。
    """
    from app.config import _ENV_FILE, settings

    pwd = (settings.auth_password or "").strip()
    # Compose 会对 env_file 中未加单引号的 $VAR 做插值。Docker 部署时同时
    # 只读挂载原始 .env,首次初始化密码直接按 dotenv 语义读取,避免特殊字符被截断。
    if _ENV_FILE.is_file():
        from dotenv import dotenv_values

        raw_pwd = dotenv_values(_ENV_FILE, encoding="utf-8", interpolate=False).get("AUTH_PASSWORD")
        if isinstance(raw_pwd, str) and raw_pwd.strip():
            pwd = raw_pwd.strip()
    if not pwd:
        return False
    if is_configured():
        # 已设过密码, 不覆盖 (避免环境变量反复重置用户在 UI 改的密码)
        return False
    try:
        set_password(pwd)
        logger.info("access password bootstrapped from AUTH_PASSWORD env (one-time)")
        return True
    except ValueError as e:
        # 密码不合规 (< 6 位), 记日志但不阻断启动
        logger.warning("AUTH_PASSWORD bootstrap skipped: %s", e)
        return False


def _current_file_sig() -> tuple[int, int] | None:
    try:
        st = _path().stat()
        return (st.st_mtime_ns, st.st_size)
    except OSError:
        return None


def verify_and_create_session(password: str) -> str | None:
    """验证密码, 成功则创建会话并返回 token, 失败返回 None。"""
    global _disk_sig, _last_disk_check
    d = _load()
    if not d.get("password_hash"):
        return None
    if not _verify_password(password, d.get("password_salt", ""), d["password_hash"]):
        return None
    token = _secrets.token_urlsafe(_TOKEN_BYTES)
    expire = time.time() + SESSION_TTL
    with _lock:
        # 先合并其他进程刚写入的未过期会话，避免单进程覆盖互相踢下线
        disk_sessions = _normalize_disk_sessions(_load().get("sessions") or {}, time.time())
        for k, exp in disk_sessions.items():
            if exp >= _sessions.get(k, 0):
                _sessions[k] = exp
        _sessions[_token_key(token)] = expire
        _persist_sessions_locked()
        _disk_sig = _current_file_sig()
        _last_disk_check = time.monotonic()
    return token


def revoke_session(token: str) -> None:
    """注销会话(登出)。"""
    global _disk_sig, _last_disk_check
    if not token:
        return
    with _lock:
        _sessions.pop(_token_key(token), None)
        _persist_sessions_locked()
        _disk_sig = _current_file_sig()
        _last_disk_check = time.monotonic()


def is_valid_session(token: str) -> bool:
    """检查会话是否有效(存在且未过期)。节流感知其他进程的改密/登出写盘。"""
    global _disk_sig, _last_disk_check
    if not token:
        return False
    now_mono = time.monotonic()
    with _lock:
        if now_mono - _last_disk_check >= _DISK_SYNC_INTERVAL:
            _last_disk_check = now_mono
            sig = _current_file_sig()
            if sig != _disk_sig:
                now = time.time()
                disk_map = _normalize_disk_sessions(_load().get("sessions") or {}, now)
                _sessions.clear()
                _sessions.update(disk_map)
                _disk_sig = sig
        key = _token_key(token)
        expire = _sessions.get(key)
        if expire is None:
            return False
        if time.time() > expire:
            _sessions.pop(key, None)
            _persist_sessions_locked()
            return False
        return True


def _persist_sessions_locked() -> None:
    """把当前内存会话写回 auth.json(需持锁调用)，只存哈希后的 token key。"""
    d = _load()
    now = time.time()
    d["sessions"] = {k: exp for k, exp in _sessions.items() if exp > now}
    _save(d)


def _restore_sessions() -> None:
    """启动时从 auth.json 恢复未过期会话(支持进程重启不丢登录态，兼容旧明文 key 迁移为哈希)。"""
    global _disk_sig, _last_disk_check
    with _lock:
        d = _load()
        now = time.time()
        raw = d.get("sessions") or {}
        _sessions.clear()
        _sessions.update(_normalize_disk_sessions(raw, now))
        _disk_sig = _current_file_sig()
        _last_disk_check = time.monotonic()


# 模块加载时恢复会话
try:
    _restore_sessions()
except Exception as e:  # noqa: BLE001
    logger.warning("restore sessions failed: %s", e)
