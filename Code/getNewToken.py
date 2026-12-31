import base64
import json
import threading

import requests

from util import update_message_status_box


def _read_cfg(config_file="config.json"):
    with open(config_file, "r", encoding="utf-8") as f:
        return json.load(f)


def _write_cfg(cfg, config_file="config.json"):
    with open(config_file, "w", encoding="utf-8") as f:
        json.dump(cfg, f, indent=4)


def _resolve_bundle(cfg, env):
    try:
        from secret_provider import resolve_secret_bundle

        return resolve_secret_bundle(cfg, env)
    except Exception:
        return {
            "bearertoken": cfg.get("bearertoken", {}) or {},
            "headers": cfg.get("headers", {}) or {},
        }


def get_new_token(self, config_file="config.json"):
    cfg = _read_cfg(config_file)
    env = (self.envCombobox.currentText() if hasattr(self, "envCombobox") else "TEST").strip().upper()

    api_home_test = cfg.get("envData", {}).get("API_HOME_TEST", "")
    api_home_stg = cfg.get("envData", {}).get("API_HOME_STG", "")
    token_path = cfg.get("envData", {}).get("URL", "")
    api_home = api_home_stg if env == "STG" else api_home_test
    if not isinstance(api_home, str) or not isinstance(token_path, str) or not api_home or not token_path:
        update_message_status_box(self, "Config URL/host is invalid.")
        return None

    url = api_home + token_path
    bundle = _resolve_bundle(cfg, env)
    bearer_cfg = bundle.get("bearertoken", {}) or {}

    username = bearer_cfg.get("username", "")
    password = bearer_cfg.get("password", "")
    if not username or not password:
        update_message_status_box(self, "Bearer username/password is missing.")
        return None

    basic_auth_str = f"{username}:{password}"
    encoded_auth = base64.b64encode(basic_auth_str.encode("utf-8")).decode("utf-8")

    token_headers = {
        "Authorization": f"Basic {encoded_auth}",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    if bearer_cfg.get("apikey"):
        token_headers["apikey"] = bearer_cfg["apikey"]

    try:
        response = requests.post(url, headers=token_headers, timeout=(10, 30))
        if response.status_code != 200:
            raise RuntimeError(f"Token request failed [{response.status_code}]")
        token_data = response.json()
    except (requests.RequestException, ValueError) as exc:
        raise RuntimeError(f"Token request failed ({type(exc).__name__})") from None
    token = token_data.get("access_token") or token_data.get("token")
    if not isinstance(token, str) or not token.strip():
        raise RuntimeError("Token not found in response")
    update_message_status_box(self, "Token refreshed successfully")
    return token.strip()


def updateConfigToken(self, config_file="config.json"):
    try:
        new_token = get_new_token(self, config_file=config_file)
        if not new_token:
            return None
        cfg = _read_cfg(config_file)
        cfg.setdefault("headers", {})
        cfg["headers"]["Authorization"] = f"Bearer {new_token}"
        _write_cfg(cfg, config_file=config_file)
        update_message_status_box(self, "Token updated successfully")
        return cfg
    except Exception as e:
        update_message_status_box(self, f"Error updating token: {str(e)}")
        return None


class BatchAuth:
    """One shared header snapshot per batch, refreshed once per expired token."""

    def __init__(self, ui, headers):
        self.ui = ui
        self.headers = dict(headers)
        self._lock = threading.Lock()
        self._failure = None
        self._confirmed = self.headers

    def snapshot(self):
        if self._failure:
            raise RuntimeError(self._failure)
        return self.headers

    def accepted(self, sent):
        if sent is self.headers:
            self._confirmed = sent

    def refresh(self, sent):
        # Called on a worker thread, never on the asyncio event loop.
        with self._lock:
            current = self.snapshot()
            if sent is not current:
                return current
            if self._confirmed is not current:
                self.rejected()
            cfg = updateConfigToken(self.ui)
            auth = (cfg or {}).get("headers", {}).get("Authorization")
            if not auth:
                self._failure = "HTTP 401: không lấy được token mới. Kiểm tra cấu hình đăng nhập."
                raise RuntimeError(self._failure)
            # Preserve API credentials resolved from the environment or keyring.
            self.headers = {**current, "Authorization": auth}
            return self.headers

    def rejected(self, response=None):
        # Only surface the known diagnostic, never the raw auth challenge or response.
        challenge = response.headers.get("WWW-Authenticate", "") if response is not None else ""
        reason = " (Bad credentials)" if "bad credentials" in challenge.lower() else ""
        self._failure = (
            f"HTTP 401{reason}: API dữ liệu vẫn từ chối yêu cầu sau khi cấp token mới. "
            "Kiểm tra tài khoản API, API key và quyền truy cập môi trường."
        )
        raise RuntimeError(self._failure)

