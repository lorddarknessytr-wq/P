#!/usr/bin/env python3
"""GitHub Contents queue worker for TLP and other compatible bots.

Default queues (request -> response):
  requests/          -> responses/
  decision_requests/ -> decision_responses/
  market_requests/   -> market_responses/
  hunter37/requests/ -> hunter37/responses/

Each request is a JSON object. See PROXY_PROTOCOL.md for the portable format.
Legacy TLP requests using {api_key: base64, prompt, model} remain supported.
"""

from __future__ import annotations

import base64
import binascii
import ipaddress
import json
import logging
import os
import re
import sys
import time
from collections import deque
from typing import Any, Optional
from urllib.parse import quote, urlsplit, urlunsplit

import requests

GITHUB_API = "https://api.github.com"
DEFAULT_GEMINI_ENDPOINT = "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
DEFAULT_GEMINI_INTERACTIONS_ENDPOINT = "https://generativelanguage.googleapis.com/v1beta/interactions"
DEFAULT_MODEL = "gemini-4-hydrogen"
USER_AGENT = "TLP-GitHub-Proxy-Worker/3.0"
DEFAULT_QUEUE_MAP = (
    ("requests", "responses"),
    ("decision_requests", "decision_responses"),
    ("market_requests", "market_responses"),
    ("hunter37/requests", "hunter37/responses"),
)
TRANSIENT_PROVIDER_STATUSES = {408, 425, 429, 500, 502, 503, 504}


def _json_body_size(value: Any) -> int:
    return len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


def _clip_utf8(value: Any, max_bytes: int) -> str:
    text = str(value or "").strip()
    raw = text.encode("utf-8")
    limit = max(0, int(max_bytes))
    if len(raw) <= limit:
        return text
    if limit <= 0:
        return ""
    clipped = raw[:limit].decode("utf-8", errors="ignore").rstrip()
    cut = max(clipped.rfind(" "), clipped.rfind("،"), clipped.rfind("؛"), clipped.rfind(","))
    if cut >= max(12, int(len(clipped) * 0.62)):
        clipped = clipped[:cut]
    return clipped.rstrip(" ،؛,.:-")


def _compact_choice_payload(payload: Any, max_bytes: int) -> Optional[dict[str, Any]]:
    """Return a smaller choice payload without deleting or renumbering options."""
    if not isinstance(payload, dict):
        return None
    try:
        candidate = json.loads(json.dumps(payload, ensure_ascii=False))
    except (TypeError, ValueError):
        return None
    questions = candidate.get("questions")
    if not isinstance(questions, dict):
        return None

    descriptors: list[tuple[dict[str, Any], str]] = []
    for question in questions.values():
        if not isinstance(question, dict):
            continue
        criteria = question.get("criteria")
        if not isinstance(criteria, dict):
            continue
        for key, option in criteria.items():
            if isinstance(option, dict) and isinstance(option.get("description"), str):
                descriptors.append((option, "description"))
            elif isinstance(option, str):
                # String-valued criteria are also descriptions; keep the key.
                descriptors.append((criteria, str(key)))
    if not descriptors:
        return None

    limit = max(2048, int(max_bytes))
    original_size = _json_body_size(candidate)
    empty = json.loads(json.dumps(candidate, ensure_ascii=False))
    empty_questions = empty.get("questions", {})
    for question in empty_questions.values() if isinstance(empty_questions, dict) else []:
        if not isinstance(question, dict):
            continue
        criteria = question.get("criteria")
        if not isinstance(criteria, dict):
            continue
        for key, option in list(criteria.items()):
            if isinstance(option, dict) and isinstance(option.get("description"), str):
                option["description"] = ""
            elif isinstance(option, str):
                criteria[key] = ""
    base_size = _json_body_size(empty)

    if base_size >= limit:
        # Preserve every option and code, but shorten unusually long prompt/name
        # metadata before allocating remaining bytes to meaningful descriptions.
        candidate["state"] = _clip_utf8(candidate.get("state", ""), min(1600, limit // 10))
        for question in questions.values():
            if not isinstance(question, dict):
                continue
            if "instructions" in question:
                question["instructions"] = _clip_utf8(question.get("instructions", ""), min(3200, limit // 5))
            criteria = question.get("criteria")
            if isinstance(criteria, dict):
                for option in criteria.values():
                    if isinstance(option, dict) and "name" in option:
                        option["name"] = _clip_utf8(option.get("name", ""), 180)
        empty = json.loads(json.dumps(candidate, ensure_ascii=False))
        for question in empty.get("questions", {}).values() if isinstance(empty.get("questions"), dict) else []:
            if not isinstance(question, dict):
                continue
            criteria = question.get("criteria")
            if isinstance(criteria, dict):
                for key, option in list(criteria.items()):
                    if isinstance(option, dict) and isinstance(option.get("description"), str):
                        option["description"] = ""
                    elif isinstance(option, str):
                        criteria[key] = ""
        base_size = _json_body_size(empty)

    available = max(0, limit - base_size - 128)
    per_description = max(0, available // max(1, len(descriptors)))
    for option, field in descriptors:
        option[field] = _clip_utf8(option.get(field, ""), per_description)

    compacted_size = _json_body_size(candidate)
    if compacted_size >= original_size:
        return None

    # When metadata alone is bigger than an aggressive retry budget, keep all
    # option keys and shrink the remaining descriptions to empty rather than
    # silently dropping candidates.
    if compacted_size > limit:
        for option, field in descriptors:
            option[field] = ""
        compacted_size = _json_body_size(candidate)
    if compacted_size > limit:
        return None
    return candidate


def _env_float(name: str, default: float, minimum: float, maximum: float) -> float:
    try:
        value = float(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        value = default
    return max(minimum, min(maximum, value))


def _env_int(name: str, default: int, minimum: int, maximum: int) -> int:
    try:
        value = int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        value = default
    return max(minimum, min(maximum, value))


def _safe_relative_path(value: str) -> Optional[str]:
    value = str(value or "").strip().replace("\\", "/").strip("/")
    if not value or any(part in ("", ".", "..") for part in value.split("/")):
        return None
    if not re.fullmatch(r"[A-Za-z0-9_.\-/]+", value):
        return None
    return value


def load_queue_map(value: Optional[str] = None) -> tuple[tuple[str, str], ...]:
    """Load optional `inbox:outbox,inbox2:outbox2` configuration."""
    value = os.getenv("PROXY_QUEUE_MAP", "") if value is None else value
    if not value.strip():
        return DEFAULT_QUEUE_MAP

    pairs: list[tuple[str, str]] = []
    seen_inboxes: set[str] = set()
    for item in value.split(","):
        if ":" not in item:
            raise ValueError("PROXY_QUEUE_MAP entries must use inbox:outbox")
        inbox_raw, outbox_raw = item.split(":", 1)
        inbox = _safe_relative_path(inbox_raw)
        outbox = _safe_relative_path(outbox_raw)
        if not inbox or not outbox or inbox == outbox:
            raise ValueError("PROXY_QUEUE_MAP contains an invalid directory pair")
        if inbox in seen_inboxes:
            raise ValueError("PROXY_QUEUE_MAP contains a duplicate inbox")
        seen_inboxes.add(inbox)
        pairs.append((inbox, outbox))
    if not pairs:
        raise ValueError("PROXY_QUEUE_MAP cannot be empty")
    return tuple(pairs)


def decode_base64_text(value: Any) -> Optional[str]:
    """Decode standard or URL-safe Base64 UTF-8 text, including missing padding."""
    if not isinstance(value, str) or not value.strip():
        return None
    compact = "".join(value.strip().split())
    compact += "=" * ((4 - len(compact) % 4) % 4)
    try:
        decoded = base64.b64decode(compact.encode("ascii"), altchars=b"-_", validate=True)
        return decoded.decode("utf-8").strip() or None
    except (UnicodeEncodeError, UnicodeDecodeError, binascii.Error, ValueError):
        return None


def decode_api_key(encoded: Any) -> Optional[str]:
    """Backward-compatible decoder for the Base64 key used by earlier TLP bots."""
    return decode_base64_text(encoded)


def extract_gemini_text(payload: Any) -> str:
    """Extract text from a Gemini generateContent response."""
    if not isinstance(payload, dict):
        return ""
    candidates = payload.get("candidates")
    if not isinstance(candidates, list):
        return ""
    pieces: list[str] = []
    for candidate in candidates:
        if not isinstance(candidate, dict):
            continue
        content = candidate.get("content")
        parts = content.get("parts") if isinstance(content, dict) else None
        if not isinstance(parts, list):
            continue
        for part in parts:
            if isinstance(part, dict) and isinstance(part.get("text"), str):
                pieces.append(part["text"])
    return "".join(pieces).strip()


def extract_openai_text(payload: Any) -> str:
    """Extract text from Chat Completions or Responses-style JSON."""
    if not isinstance(payload, dict):
        return ""
    for key in ("output_text", "reply", "response", "text"):
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()

    choices = payload.get("choices")
    if isinstance(choices, list):
        for choice in choices:
            if not isinstance(choice, dict):
                continue
            message = choice.get("message") or choice.get("delta") or {}
            content = message.get("content") if isinstance(message, dict) else None
            if isinstance(content, str) and content.strip():
                return content.strip()
            if isinstance(content, list):
                pieces = [
                    str(part.get("text", ""))
                    for part in content
                    if isinstance(part, dict) and isinstance(part.get("text"), str)
                ]
                if "".join(pieces).strip():
                    return "".join(pieces).strip()

    output = payload.get("output")
    if isinstance(output, list):
        pieces: list[str] = []
        for item in output:
            if not isinstance(item, dict):
                continue
            content = item.get("content")
            if isinstance(content, list):
                for part in content:
                    if isinstance(part, dict) and isinstance(part.get("text"), str):
                        pieces.append(part["text"])
        if "".join(pieces).strip():
            return "".join(pieces).strip()
    return ""


def _decode_request_document(raw: str) -> Any:
    """Read ordinary JSON or a Base64-encoded JSON envelope."""
    try:
        value = json.loads(raw)
    except (ValueError, TypeError):
        decoded = decode_base64_text(raw)
        if not decoded:
            raise ValueError("request file is neither JSON nor Base64 JSON")
        value = json.loads(decoded)

    if isinstance(value, dict):
        # Portable optional envelope: {"encoding":"base64","data":"..."}.
        has_request_fields = any(key in value for key in ("prompt", "text", "message", "api_key", "api_key_b64", "endpoint", "endpoint_b64"))
        if isinstance(value.get("data"), str) and (str(value.get("encoding", "")).lower() == "base64" or not has_request_fields):
            decoded = decode_base64_text(value["data"])
            if not decoded:
                raise ValueError("invalid Base64 request envelope")
            value = json.loads(decoded)
    return value


def _first_value(data: dict[str, Any], names: tuple[str, ...]) -> Any:
    for name in names:
        value = data.get(name)
        if value is not None and value != "":
            return value
    return None


def _read_text_field(
    data: dict[str, Any],
    plain_names: tuple[str, ...],
    b64_names: tuple[str, ...] = (),
    decode_plain_when_marked: bool = False,
) -> Optional[str]:
    encoded = _first_value(data, b64_names)
    if encoded is not None:
        return decode_base64_text(encoded)
    value = _first_value(data, plain_names)
    if not isinstance(value, str):
        return None
    if decode_plain_when_marked:
        return decode_base64_text(value)
    return value.strip() or None


def _normalise_provider(provider: str, endpoint: str) -> str:
    provider = (provider or "").strip().lower().replace("-", "_")
    if provider in {"google", "gemini", "google_gemini", "gemini_generate_content"}:
        if urlsplit(endpoint).path.rstrip("/").endswith("/interactions"):
            return "gemini_interactions"
        return "gemini"
    if provider in {"gemini_interactions", "google_interactions", "interactions"}:
        return "gemini_interactions"
    if provider in {"openai", "openai_compatible", "chat_completions", "responses_api"}:
        return "openai"
    if provider in {"custom", "generic", "http", "rest"}:
        return "generic"
    if provider in {"", "auto"}:
        provider = ""
    if provider:
        return "generic"
    host = (urlsplit(endpoint).hostname or "").lower()
    path = urlsplit(endpoint).path.lower()
    if path.rstrip("/").endswith("/interactions"):
        return "gemini_interactions"
    if host == "generativelanguage.googleapis.com" or ":generatecontent" in path:
        return "gemini"
    if path.endswith("/chat/completions") or path.endswith("/responses"):
        return "openai"
    return "generic"


def _validate_endpoint(endpoint: str) -> tuple[bool, str]:
    """Require public HTTPS and optionally enforce AI_ALLOWED_HOSTS."""
    try:
        parsed = urlsplit(endpoint)
        host = parsed.hostname or ""
        if parsed.scheme.lower() != "https" or not host or parsed.username or parsed.password:
            return False, "ENDPOINT_MUST_BE_HTTPS"
        if parsed.fragment:
            return False, "ENDPOINT_FRAGMENT_NOT_ALLOWED"
        lowered = host.lower().rstrip(".")
        if lowered in {"localhost", "localhost.localdomain"} or lowered.endswith((".localhost", ".local", ".internal")):
            return False, "ENDPOINT_HOST_NOT_PUBLIC"
        try:
            ip = ipaddress.ip_address(lowered)
            if not ip.is_global:
                return False, "ENDPOINT_HOST_NOT_PUBLIC"
        except ValueError:
            pass
        allow_raw = os.getenv("AI_ALLOWED_HOSTS", "").strip()
        if allow_raw:
            allowed = [x.strip().lower().lstrip(".") for x in allow_raw.split(",") if x.strip()]
            if not any(lowered == item or lowered.endswith("." + item) for item in allowed):
                return False, "ENDPOINT_HOST_NOT_ALLOWED"
        return True, ""
    except ValueError:
        return False, "INVALID_ENDPOINT"


class ProxyWorker:
    def __init__(
        self,
        token: str,
        repository: str,
        branch: str = "main",
        session: Optional[requests.Session] = None,
        provider_session: Optional[requests.Session] = None,
        queue_map: Optional[tuple[tuple[str, str], ...]] = None,
    ) -> None:
        if not token or not repository or "/" not in repository:
            raise ValueError("GH_TOKEN and GITHUB_REPOSITORY are required")

        self.token = token.strip()
        self.repository = repository.strip()
        self.branch = (branch or "main").strip()
        self.queue_map = queue_map or load_queue_map()
        # GitHub credentials stay on a dedicated session and are never sent to AI providers.
        self.session = session or requests.Session()
        self.provider_session = provider_session or requests.Session()
        self.provider_session.headers.update({"User-Agent": USER_AGENT})
        self.session.headers.update({
            "Authorization": f"Bearer {self.token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": USER_AGENT,
        })
        self.log = logging.getLogger("tlp_proxy_worker")
        self.api_root = f"{GITHUB_API}/repos/{self.repository}"
        self._last_queue_counts: Optional[dict[str, int]] = None

    def _contents_url(self, path: str) -> str:
        safe_path = "/".join(quote(part, safe="") for part in path.strip("/").split("/"))
        return f"{self.api_root}/contents/{safe_path}"

    def list_json_files(self, directory: str) -> list[dict[str, Any]]:
        try:
            response = self.session.get(
                self._contents_url(directory),
                params={"ref": self.branch, "per_page": 100},
                timeout=(5, 15),
            )
        except requests.RequestException as exc:
            self.log.warning("GitHub list failed for %s (%s)", directory, type(exc).__name__)
            return []

        if response.status_code == 404:
            return []
        if response.status_code != 200:
            self.log.warning("GitHub list failed for %s: HTTP %s", directory, response.status_code)
            return []

        try:
            items = response.json()
        except ValueError:
            self.log.warning("GitHub returned invalid JSON while listing %s", directory)
            return []
        if not isinstance(items, list):
            return []
        return sorted(
            [item for item in items if isinstance(item, dict)
             and item.get("type") == "file"
             and str(item.get("name", "")).lower().endswith(".json")],
            key=lambda item: str(item.get("name", "")),
        )

    def get_text_file(self, path: str) -> tuple[Optional[str], Optional[str], int]:
        try:
            response = self.session.get(
                self._contents_url(path),
                params={"ref": self.branch},
                timeout=(5, 15),
            )
        except requests.RequestException as exc:
            self.log.warning("GitHub read failed for %s (%s)", path, type(exc).__name__)
            return None, None, 0

        if response.status_code != 200:
            if response.status_code in (401, 403):
                self.log.error(
                    "GitHub contents read rejected: HTTP %s path=%s; check Actions token Contents: write permission",
                    response.status_code, path,
                )
            return None, None, response.status_code
        try:
            data = response.json()
            if not isinstance(data, dict) or data.get("encoding") != "base64":
                return None, None, 502
            raw_content = str(data.get("content", "")).replace("\n", "").strip()
            content = base64.b64decode(raw_content, validate=True).decode("utf-8")
            return content, data.get("sha"), 200
        except (ValueError, TypeError, KeyError, binascii.Error, UnicodeDecodeError):
            self.log.warning("Could not decode repository file %s", path)
            return None, None, 502

    def put_text_file(self, path: str, content: str) -> bool:
        """Create/update a GitHub Contents file; retry one SHA conflict."""
        url = self._contents_url(path)
        encoded = base64.b64encode(content.encode("utf-8")).decode("ascii")

        for attempt in range(2):
            _old_content, sha, status = self.get_text_file(path)
            if status not in (200, 404):
                self.log.warning("Cannot prepare write for %s: HTTP %s", path, status)
                return False

            payload: dict[str, Any] = {
                "message": f"Proxy response: {path.rsplit('/', 1)[-1]}",
                "content": encoded,
                "branch": self.branch,
            }
            if sha:
                payload["sha"] = sha
            try:
                response = self.session.put(url, json=payload, timeout=(5, 20))
            except requests.RequestException as exc:
                self.log.warning("GitHub write failed for %s (%s)", path, type(exc).__name__)
                return False

            if response.status_code in (200, 201):
                return True
            if response.status_code == 409 and attempt == 0:
                continue
            self.log.warning("GitHub write failed for %s: HTTP %s", path, response.status_code)
            return False
        return False

    def delete_file(self, path: str) -> bool:
        _content, sha, status = self.get_text_file(path)
        if status == 404:
            return True
        if status != 200 or not sha:
            return False
        payload = {
            "message": f"Remove processed queue item: {path.rsplit('/', 1)[-1]}",
            "sha": sha,
            "branch": self.branch,
        }
        try:
            response = self.session.delete(
                self._contents_url(path), json=payload, timeout=(5, 15)
            )
            return response.status_code in (200, 204, 404)
        except requests.RequestException as exc:
            self.log.warning("GitHub delete failed for %s (%s)", path, type(exc).__name__)
            return False

    @staticmethod
    def _provider_error(code: str) -> str:
        return f"AI_BACKEND_UNAVAILABLE: {code}"

    def _resolve_request(self, request_data: dict[str, Any]) -> tuple[str, str, str, str, dict[str, Any]]:
        marked_base64 = str(request_data.get("encoding", "")).lower() == "base64"

        key_b64 = _first_value(request_data, ("api_key_b64", "api_key_base64", "key_b64", "key_base64", "token_b64", "access_token_b64", "apiKeyBase64"))
        raw_key = _first_value(request_data, ("api_key", "key", "apiKey", "token", "api_token", "access_token"))
        if key_b64 is not None:
            api_key = decode_base64_text(key_b64) or ""
        elif raw_key is not None:
            # Legacy TLP field `api_key` is Base64; accept a plain key as a portable fallback.
            api_key = decode_api_key(raw_key) or (str(raw_key).strip() if not marked_base64 else "")
        else:
            api_key = ""
        # No Actions Secret fallback: authenticated requests must carry their own
        # Base64 API key in the queue document (api_key_b64).

        prompt = _read_text_field(
            request_data,
            ("prompt", "text", "message", "input", "query", "question", "content"),
            ("prompt_b64", "prompt_base64", "text_b64", "text_base64", "message_b64", "message_base64", "input_b64", "query_b64", "question_b64", "content_b64"),
            decode_plain_when_marked=marked_base64,
        ) or ""

        endpoint = _read_text_field(
            request_data,
            ("endpoint", "api_url", "api_endpoint", "connection_url", "connect_url", "api_address", "connection_address", "url", "base_url", "address", "connection"),
            ("endpoint_b64", "endpoint_base64", "api_url_b64", "api_url_base64", "api_endpoint_b64", "connection_url_b64", "connect_url_b64", "api_address_b64", "connection_address_b64", "url_b64", "base_url_b64"),
            decode_plain_when_marked=marked_base64,
        ) or (os.getenv("AI_ENDPOINT", "") or os.getenv("GEMINI_ENDPOINT", "")).strip()
        if endpoint and not endpoint.lower().startswith(("https://", "http://")):
            decoded_endpoint = decode_base64_text(endpoint)
            if decoded_endpoint and decoded_endpoint.lower().startswith(("https://", "http://")):
                endpoint = decoded_endpoint

        supplied_model = _read_text_field(
            request_data,
            ("model", "model_name", "model_id"),
            ("model_b64", "model_base64"),
            decode_plain_when_marked=marked_base64,
        )
        model = str(supplied_model or os.getenv("AI_MODEL", DEFAULT_MODEL)).strip()
        model = model.removeprefix("models/")
        if not re.fullmatch(r"[A-Za-z0-9._:-]{2,160}", model):
            return api_key, prompt, endpoint, "invalid", {"model": model}

        provider_value = _read_text_field(
            request_data, ("provider", "provider_name"), ("provider_b64",),
            decode_plain_when_marked=marked_base64,
        ) or ""
        provider = _normalise_provider(provider_value, endpoint)
        raw_payload = _first_value(request_data, ("payload", "request_body", "body"))
        payload_b64 = _first_value(request_data, ("payload_b64", "request_body_b64", "body_b64"))
        if payload_b64 is not None:
            decoded_payload = decode_base64_text(payload_b64)
            try:
                payload = json.loads(decoded_payload) if decoded_payload else None
            except ValueError:
                payload = None
        elif isinstance(raw_payload, str):
            try:
                payload = json.loads(raw_payload)
            except ValueError:
                payload = None
        else:
            payload = raw_payload
        if not isinstance(payload, dict):
            payload = {}

        auth_type = (_read_text_field(
            request_data, ("auth_type",), ("auth_type_b64",),
            decode_plain_when_marked=marked_base64,
        ) or "").strip().lower()
        supplied_provider = str(provider_value or "").strip().lower()
        meta = {
            "model": model,
            "provider": provider,
            "payload": payload,
            "auth_type": auth_type,
            "supplied_model": bool(supplied_model),
            "provider_explicit": supplied_provider not in {"", "auto"},
        }
        return api_key, prompt, endpoint, provider, meta

    @staticmethod
    def _build_provider_url(endpoint: str, model: str, provider: str) -> str:
        if not endpoint:
            endpoint = DEFAULT_GEMINI_ENDPOINT
        endpoint = endpoint.strip()
        if "{model}" in endpoint:
            return endpoint.replace("{model}", quote(model, safe=""))
        parsed = urlsplit(endpoint)
        path = parsed.path.rstrip("/")
        if provider == "gemini_interactions":
            if path.endswith("/interactions"):
                return endpoint
            if path.endswith("/v1beta") or path.endswith("/v1"):
                new_path = path + "/interactions"
            else:
                new_path = path + "/v1beta/interactions"
            return urlunsplit((parsed.scheme, parsed.netloc, new_path, parsed.query, ""))
        if provider == "openai":
            if path.endswith("/chat/completions") or path.endswith("/responses"):
                return endpoint
            new_path = path + "/chat/completions" if path else "/v1/chat/completions"
            return urlunsplit((parsed.scheme, parsed.netloc, new_path, parsed.query, ""))
        if provider == "gemini":
            if path.endswith(":generateContent"):
                return endpoint
            if "/models/" in path:
                return urlunsplit((parsed.scheme, parsed.netloc, path + ":generateContent", parsed.query, ""))
            if path.endswith("/models"):
                new_path = path + "/" + quote(model, safe="") + ":generateContent"
            elif path.endswith("/v1beta") or path.endswith("/v1"):
                new_path = path + "/models/" + quote(model, safe="") + ":generateContent"
            else:
                new_path = path + "/v1beta/models/" + quote(model, safe="") + ":generateContent"
            return urlunsplit((parsed.scheme, parsed.netloc, new_path, parsed.query, ""))
        return endpoint

    @staticmethod
    def _extract_generic_text(payload: Any, raw_text: str = "") -> str:
        if isinstance(payload, str):
            return payload.strip()
        if isinstance(payload, dict):
            text = extract_openai_text(payload)
            if text:
                return text
            for key in ("data", "result"):
                child = payload.get(key)
                if isinstance(child, str) and child.strip():
                    return child.strip()
                if isinstance(child, dict):
                    nested = extract_openai_text(child)
                    if nested:
                        return nested
        return raw_text.strip()

    def generate_reply(self, request_data: Any) -> str:
        if not isinstance(request_data, dict):
            return self._provider_error("INVALID_REQUEST")

        api_key, prompt, endpoint, provider, meta = self._resolve_request(request_data)
        if not api_key and meta.get("auth_type") != "none":
            return self._provider_error("MISSING_API_KEY")
        if not prompt and not meta["payload"]:
            return self._provider_error("EMPTY_PROMPT")
        if provider == "invalid":
            return self._provider_error("INVALID_MODEL")

        model = meta["model"]
        if not endpoint:
            if provider == "gemini_interactions":
                endpoint = DEFAULT_GEMINI_INTERACTIONS_ENDPOINT
            elif provider in {"openai", "generic"} and meta.get("provider_explicit"):
                return self._provider_error("MISSING_ENDPOINT")
            elif meta.get("provider_explicit") or meta.get("supplied_model"):
                # Preserve the previous TLP request format when it supplied a model.
                endpoint = DEFAULT_GEMINI_ENDPOINT
                provider = "gemini"
            else:
                # New clients with no explicit endpoint use Google's current Interactions API.
                endpoint = DEFAULT_GEMINI_INTERACTIONS_ENDPOINT
                provider = "gemini_interactions"
        url = self._build_provider_url(endpoint, model, provider)
        valid, reason = _validate_endpoint(url)
        if not valid:
            return self._provider_error(reason)

        custom_payload = meta["payload"]
        if custom_payload:
            payload = custom_payload
        elif provider == "gemini":
            payload = {"contents": [{"parts": [{"text": prompt[:180000]}]}]}
        elif provider == "gemini_interactions":
            payload = {"model": model, "input": prompt[:180000]}
        elif provider == "openai":
            payload = {
                "model": model,
                "messages": [{"role": "user", "content": prompt[:180000]}],
            }
        else:
            payload = {"model": model, "prompt": prompt[:180000]}

        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        auth_type = meta["auth_type"]
        if auth_type == "none":
            pass
        elif auth_type in {"x_api_key", "x-api-key"}:
            headers["x-api-key"] = api_key
        elif provider in {"gemini", "gemini_interactions"} or auth_type in {"google", "x_goog_api_key", "x-goog-api-key"}:
            headers["x-goog-api-key"] = api_key
        else:
            headers["Authorization"] = f"Bearer {api_key}"

        attempts = _env_int("PROVIDER_MAX_ATTEMPTS", 3, 1, 4)
        # Jev-style choice requests can exceed the provider's body limit after
        # the full catalog is uploaded. Prepare smaller fallbacks in advance;
        # every option/code/name remains present, only descriptions are reduced.
        payload_variants = [payload]
        if isinstance(payload, dict) and isinstance(payload.get("questions"), dict):
            for target_bytes in (36000, 24000, 16000, 10000, 7000):
                compact = _compact_choice_payload(payload, target_bytes)
                if compact is not None:
                    compact_size = _json_body_size(compact)
                    if all(_json_body_size(item) != compact_size for item in payload_variants):
                        payload_variants.append(compact)
        variant_index = 0
        transient_attempt = 0
        response = None
        while variant_index < len(payload_variants):
            try:
                response = self.provider_session.post(
                    url,
                    json=payload_variants[variant_index],
                    headers=headers,
                    timeout=(8, _env_int("PROVIDER_TIMEOUT_SECONDS", 55, 10, 120)),
                    allow_redirects=False,
                )
            except requests.RequestException as exc:
                self.log.warning("AI provider request failed (%s), attempt=%s/%s", type(exc).__name__, transient_attempt + 1, attempts)
                if transient_attempt + 1 < attempts:
                    time.sleep(min(2.0, 0.4 * (2 ** transient_attempt)))
                    transient_attempt += 1
                    continue
                return self._provider_error("NETWORK")

            if response.status_code == 413 and variant_index + 1 < len(payload_variants):
                previous_size = _json_body_size(payload_variants[variant_index])
                variant_index += 1
                next_size = _json_body_size(payload_variants[variant_index])
                transient_attempt = 0
                self.log.warning(
                    "AI provider returned HTTP 413; retrying compact choice payload bytes=%s->%s "
                    "options=%s",
                    previous_size, next_size,
                    sum(len(q.get("criteria", {})) for q in payload_variants[variant_index].get("questions", {}).values() if isinstance(q, dict)),
                )
                continue

            if response.status_code in TRANSIENT_PROVIDER_STATUSES and transient_attempt + 1 < attempts:
                self.log.warning("AI provider returned HTTP %s; retrying attempt=%s/%s", response.status_code, transient_attempt + 1, attempts)
                retry_after = response.headers.get("Retry-After") if hasattr(response, "headers") else None
                try:
                    delay = min(3.0, max(0.25, float(retry_after))) if retry_after else min(2.0, 0.4 * (2 ** transient_attempt))
                except (TypeError, ValueError):
                    delay = min(2.0, 0.4 * (2 ** transient_attempt))
                time.sleep(delay)
                transient_attempt += 1
                continue
            break

        if response is None:
            return self._provider_error("NETWORK")

        provider_name = "Gemini Interactions API" if provider == "gemini_interactions" else ("Gemini GenerateContent API" if provider == "gemini" else ("OpenAI-compatible API" if provider == "openai" else "Custom AI API"))
        if not 200 <= response.status_code < 300:
            try:
                payload_error = response.json().get("error", {})
            except Exception:
                payload_error = {}
            if not isinstance(payload_error, dict):
                payload_error = {}
            details = payload_error.get("details") or []
            reason = ""
            for detail in details:
                if isinstance(detail, dict) and detail.get("reason"):
                    reason = str(detail.get("reason"))[:100]
                    break
            message = " ".join(str(payload_error.get("message") or "").split())[:220]
            message = message.replace(api_key, "[redacted]") if api_key else message
            self.log.error(
                "AI provider error: provider=%s HTTP=%s status=%s reason=%s message=%s",
                provider_name,
                response.status_code,
                str(payload_error.get("status") or "-")[:80],
                reason or "-",
                message or "-",
            )
            return self._provider_error(f"HTTP_{response.status_code}")

        try:
            data = response.json()
        except ValueError:
            data = None
        raw_text = str(getattr(response, "text", "") or "")
        if provider == "gemini":
            reply = extract_gemini_text(data)
        elif provider in {"gemini_interactions", "openai"}:
            reply = extract_openai_text(data)
        else:
            reply = self._extract_generic_text(data, raw_text)
        if not reply:
            self.log.warning("AI provider response contained no usable text; provider=%s", provider_name)
            return self._provider_error("EMPTY_PROVIDER_RESPONSE")
        return reply[:30000]

    def _response_directory_for(self, request_path: str) -> Optional[str]:
        clean = request_path.strip("/")
        for inbox, outbox in self.queue_map:
            if clean.startswith(inbox.rstrip("/") + "/"):
                return outbox
        return None

    def process_request_file(self, request_path: str) -> bool:
        message_id = request_path.rsplit("/", 1)[-1].removesuffix(".json")
        if not re.fullmatch(r"[A-Za-z0-9_-]{8,100}", message_id):
            self.log.warning("Skipping invalid queue filename")
            return False

        response_directory = self._response_directory_for(request_path)
        if not response_directory:
            self.log.warning("Skipping request from unconfigured queue: %s", request_path)
            return False
        response_path = f"{response_directory}/{message_id}.json"
        self.log.info("Processing request id=%s queue=%s", message_id, request_path.rsplit("/", 1)[0])

        # A committed response makes the operation idempotent if request deletion failed.
        _existing_response, _sha, response_status = self.get_text_file(response_path)
        if response_status == 200:
            self.delete_file(request_path)
            return True
        if response_status not in (0, 404):
            self.log.warning("Could not check response slot for %s: HTTP %s", message_id, response_status)
            return False
        if response_status == 0:
            return False

        raw_request, _request_sha, status = self.get_text_file(request_path)
        if status != 200 or raw_request is None:
            self.log.warning("Could not read queue item %s: HTTP %s", message_id, status)
            return False

        request_data: Any = None
        try:
            request_data = _decode_request_document(raw_request)
        except (ValueError, TypeError, json.JSONDecodeError):
            reply = self._provider_error("INVALID_QUEUE_JSON")
        else:
            reply = self.generate_reply(request_data)

        error_code = ""
        if isinstance(reply, str) and reply.startswith("AI_BACKEND_UNAVAILABLE:"):
            error_code = reply.split(":", 1)[-1].strip()[:100]
        if isinstance(request_data, dict):
            request_model = str(request_data.get("model") or request_data.get("model_name") or request_data.get("model_id") or os.getenv("AI_MODEL", DEFAULT_MODEL))
            request_provider = str(request_data.get("provider") or "")
        else:
            request_model = os.getenv("AI_MODEL", DEFAULT_MODEL)
            request_provider = ""
        response_body = json.dumps({
            "request_id": message_id,
            "status": "error" if error_code else "ok",
            "ok": not bool(error_code),
            "reply": reply,
            "response": reply,
            "answer": reply,
            "result": reply,
            "error_code": error_code,
            "model": request_model,
            "provider": request_provider or "auto",
        }, ensure_ascii=False)
        if not self.put_text_file(response_path, response_body):
            return False

        self.delete_file(request_path)
        self.log.info("Processed queue item %s from %s -> %s", message_id, request_path.rsplit("/", 1)[0], response_directory)
        return True

    def process_pending_requests(self, max_batch: int = 12) -> int:
        """Poll every configured inbox fairly, not just the root requests/ folder."""
        if max_batch <= 0:
            return 0
        queues: list[deque[tuple[str, str]]] = []
        counts: dict[str, int] = {}
        for inbox, _outbox in self.queue_map:
            items = self.list_json_files(inbox)
            valid_items = [
                item for item in items
                if isinstance(item, dict)
                and str(item.get("name", "")).lower().endswith(".json")
            ]
            counts[inbox] = len(valid_items)
            queue = deque(
                (inbox, str(item.get("name", "")))
                for item in valid_items
            )
            queues.append(queue)

        # Emit a compact status only when queue counts change. This proves that
        # the worker is scanning the folders without flooding the Actions log.
        if counts != self._last_queue_counts:
            summary = ", ".join(f"{name}={count}" for name, count in counts.items())
            self.log.info("Queue scan: %s", summary)
            self._last_queue_counts = dict(counts)

        processed = 0
        while processed < max_batch:
            did_work = False
            for queue in queues:
                if not queue or processed >= max_batch:
                    continue
                inbox, name = queue.popleft()
                if not name or "/" in name or name in {".", ".."}:
                    continue
                did_work = True
                if self.process_request_file(f"{inbox}/{name}"):
                    processed += 1
            if not did_work:
                break
        return processed

    def run_forever(self) -> int:
        """Poll all queues until GitHub Actions rotates or stops this run."""
        poll_seconds = _env_float("POLL_SECONDS", 2.0, 1.0, 15.0)
        max_runtime = _env_int("WORKER_MAX_RUNTIME_SECONDS", 21300, 600, 21300)
        started = time.monotonic()
        queues_text = ", ".join(f"{source}->{target}" for source, target in self.queue_map)
        self.log.info("TLP GitHub proxy worker started for %s (branch %s)", self.repository, self.branch)
        self.log.info("Queue map: %s", queues_text)
        self.log.info("Queue polling interval: %.1fs", poll_seconds)
        self.log.info("Provider credentials: Base64 key must be included in each request; no Actions AI Secret is used")

        while True:
            elapsed = time.monotonic() - started
            if elapsed >= max_runtime:
                self.log.warning("Worker reached its safety runtime limit; a scheduled run can restart it")
                return 0
            try:
                processed = self.process_pending_requests()
                if processed:
                    self.log.info("Queue cycle completed: processed=%s", processed)
            except Exception as exc:
                self.log.exception("Queue cycle failed (%s)", type(exc).__name__)
            remaining = max_runtime - (time.monotonic() - started)
            if remaining <= 0:
                return 0
            time.sleep(min(poll_seconds, remaining))


def main() -> int:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(message)s",
    )

    token = (os.getenv("GH_TOKEN", "") or os.getenv("GITHUB_TOKEN", "")).strip()
    repository = os.getenv("GITHUB_REPOSITORY", "").strip()
    branch = os.getenv("GITHUB_REF_NAME", "main").strip() or "main"

    if not token or not repository:
        logging.error("Missing GH_TOKEN/GITHUB_TOKEN or GITHUB_REPOSITORY environment variable")
        return 2

    try:
        worker = ProxyWorker(token=token, repository=repository, branch=branch)
    except ValueError as exc:
        logging.error("Worker configuration error: %s", exc)
        return 2
    return worker.run_forever()


if __name__ == "__main__":
    sys.exit(main())
