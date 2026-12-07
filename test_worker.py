import base64
import json
import os
import unittest
from unittest.mock import patch
from urllib.parse import unquote

from worker import (
    DEFAULT_QUEUE_MAP,
    ProxyWorker,
    decode_api_key,
    extract_gemini_text,
    extract_openai_text,
    load_queue_map,
)


class FakeResponse:
    def __init__(self, status_code=200, payload=None, text=None, headers=None):
        self.status_code = status_code
        self._payload = payload if payload is not None else {}
        self.text = text if text is not None else json.dumps(self._payload)
        self.headers = headers or {}

    def json(self):
        return self._payload


class FakeGitHubSession:
    def __init__(self):
        self.headers = {}
        self.files = {}
        self.counter = 0
        self.listed_directories = []

    @staticmethod
    def _path(url):
        marker = "/contents/"
        return unquote(url.split(marker, 1)[1]) if marker in url else ""

    def get(self, url, params=None, timeout=None):
        path = self._path(url)
        self.listed_directories.append(path)
        if path not in self.files:
            prefix = path.rstrip("/") + "/"
            rows = []
            for name in self.files:
                if name.startswith(prefix):
                    rest = name[len(prefix):]
                    if rest and "/" not in rest and rest.lower().endswith(".json"):
                        rows.append({"name": rest, "type": "file"})
            if rows:
                return FakeResponse(200, rows)
            return FakeResponse(404, {"message": "Not Found"})
        content, sha = self.files[path]
        return FakeResponse(200, {
            "encoding": "base64",
            "content": base64.b64encode(content.encode()).decode(),
            "sha": sha,
        })

    def put(self, url, json=None, timeout=None):
        path = self._path(url)
        self.counter += 1
        content = base64.b64decode(json["content"]).decode()
        self.files[path] = (content, f"sha-{self.counter}")
        return FakeResponse(201, {})

    def delete(self, url, json=None, timeout=None):
        path = self._path(url)
        self.files.pop(path, None)
        return FakeResponse(200, {})


class FakeProviderSession:
    def __init__(self, responses=None):
        self.headers = {}
        self.responses = list(responses or [FakeResponse(200, {
            "candidates": [{"content": {"parts": [{"text": "سلام، پاسخ آزمایشی."}]}}]
        })])
        self.calls = []

    def post(self, url, json=None, headers=None, timeout=None, allow_redirects=True):
        self.calls.append({
            "url": url,
            "json": json,
            "headers": headers or {},
            "timeout": timeout,
            "allow_redirects": allow_redirects,
        })
        if len(self.responses) > 1:
            return self.responses.pop(0)
        return self.responses[0]


def b64(value):
    return base64.b64encode(value.encode()).decode()


class ProxyWorkerTests(unittest.TestCase):
    def make_worker(self, provider=None, queue_map=None):
        github = FakeGitHubSession()
        provider = provider or FakeProviderSession()
        worker = ProxyWorker(
            "gh-test-token", "owner/P", session=github,
            provider_session=provider, queue_map=queue_map,
        )
        return worker, github, provider

    def test_decode_api_key_supports_standard_and_urlsafe_base64(self):
        self.assertEqual(decode_api_key(b64("sample-key-123")), "sample-key-123")
        self.assertEqual(decode_api_key(base64.urlsafe_b64encode(b"key-123").decode().rstrip("=")), "key-123")
        self.assertIsNone(decode_api_key("not-base64!"))

    def test_extractors_support_gemini_and_openai(self):
        gemini = {"candidates": [{"content": {"parts": [{"text": "A"}, {"text": "B"}]}}]}
        self.assertEqual(extract_gemini_text(gemini), "AB")
        openai = {"choices": [{"message": {"content": "OpenAI reply"}}]}
        self.assertEqual(extract_openai_text(openai), "OpenAI reply")
        self.assertEqual(extract_openai_text({"output_text": "Interaction reply"}), "Interaction reply")

    def test_legacy_tlp_request_uses_gemini_and_separate_auth_session(self):
        worker, gh, provider = self.make_worker()
        request = {"api_key": b64("gemini-secret"), "model": "gemini-test-model", "prompt": "hello"}
        self.assertEqual(worker.generate_reply(request), "سلام، پاسخ آزمایشی.")
        call = provider.calls[0]
        self.assertEqual(call["headers"]["x-goog-api-key"], "gemini-secret")
        self.assertTrue(call["url"].endswith("/models/gemini-test-model:generateContent"))
        self.assertNotIn("key=", call["url"])
        self.assertFalse(call["allow_redirects"])
        self.assertIn("Authorization", gh.headers)
        self.assertNotIn("Authorization", provider.headers)

    def test_base64_endpoint_and_prompt_are_decoded(self):
        worker, _gh, provider = self.make_worker()
        request = {
            "encoding": "base64",
            "api_key": b64("key-123"),
            "endpoint": b64("https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"),
            "model": "gemini-test-model",
            "prompt": b64("prompt encoded"),
        }
        self.assertEqual(worker.generate_reply(request), "سلام، پاسخ آزمایشی.")
        self.assertEqual(provider.calls[0]["json"]["contents"][0]["parts"][0]["text"], "prompt encoded")

    def test_gemini_interactions_endpoint(self):
        worker, _gh, provider = self.make_worker(FakeProviderSession([
            FakeResponse(200, {"output_text": "Interactions API reply"})
        ]))
        request = {
            "provider": "gemini_interactions",
            "endpoint_b64": b64("https://generativelanguage.googleapis.com/v1beta/interactions"),
            "api_key_b64": b64("gemini-secret"),
            "model": "gemini-4-hydrogen",
            "prompt": "find a mod",
        }
        self.assertEqual(worker.generate_reply(request), "Interactions API reply")
        call = provider.calls[0]
        self.assertEqual(call["url"], "https://generativelanguage.googleapis.com/v1beta/interactions")
        self.assertEqual(call["json"], {"model": "gemini-4-hydrogen", "input": "find a mod"})
        self.assertEqual(call["headers"]["x-goog-api-key"], "gemini-secret")

    def test_openai_compatible_custom_endpoint(self):
        provider = FakeProviderSession([FakeResponse(200, {
            "choices": [{"message": {"content": "custom endpoint reply"}}]
        })])
        worker, _gh, _provider = self.make_worker(provider)
        request = {
            "provider": "openai_compatible",
            "endpoint": "https://ai.example.org/v1/chat/completions",
            "api_key_b64": b64("provider-secret"),
            "model": "test-model",
            "prompt": "hello",
        }
        self.assertEqual(worker.generate_reply(request), "custom endpoint reply")
        call = provider.calls[0]
        self.assertEqual(call["headers"]["Authorization"], "Bearer provider-secret")
        self.assertEqual(call["json"]["messages"][0]["content"], "hello")

    def test_generic_custom_payload_and_x_api_key_auth(self):
        provider = FakeProviderSession([FakeResponse(200, {"result": "custom result"})])
        worker, _gh, _provider = self.make_worker(provider)
        request = {
            "provider": "generic",
            "endpoint": "https://service.example.org/ai/run",
            "api_key_b64": b64("custom-key"),
            "model": "custom-model",
            "auth_type": "x-api-key",
            "payload": {"query": "search this"},
        }
        self.assertEqual(worker.generate_reply(request), "custom result")
        self.assertEqual(provider.calls[0]["headers"]["x-api-key"], "custom-key")
        self.assertEqual(provider.calls[0]["json"], {"query": "search this"})



    def test_api_key_must_be_sent_in_each_request_as_base64_not_from_actions_secret(self):
        provider = FakeProviderSession([FakeResponse(200, {"output_text": "must not be called"})])
        worker, _gh, _provider = self.make_worker(provider)
        request = {"prompt": "hello"}
        with patch.dict(os.environ, {"AI_API_KEY": "ignored-env-key", "GEMINI_API_KEY": "ignored-env-key"}, clear=False):
            reply = worker.generate_reply(request)
        self.assertEqual(reply, "AI_BACKEND_UNAVAILABLE: MISSING_API_KEY")
        self.assertEqual(provider.calls, [])

    def test_jevstyle_payload_uses_per_request_base64_key_endpoint_and_bearer_auth(self):
        jev_body = {
            "model": "Jev-Style-2B-v4",
            "answers": {"selection": {"choice": "72", "probabilities": {"72": 0.91, "73": 0.09}}},
        }
        provider = FakeProviderSession([FakeResponse(200, jev_body)])
        worker, _gh, _provider = self.make_worker(provider)
        request = {
            "provider": "jevstyle",
            "endpoint": "https://api.jevstyle.com/v1/systemone",
            "api_key_b64": b64("jev-test-key"),
            "auth_type": "bearer",
            "model": "Jev-Style-2B-v4",
            "payload": {"model": "Jev-Style-2B-v4", "state": "search", "questions": {"selection": {"type": "choice"}}},
        }
        reply = worker.generate_reply(request)
        self.assertEqual(json.loads(reply), jev_body)
        call = provider.calls[0]
        self.assertEqual(call["url"], "https://api.jevstyle.com/v1/systemone")
        self.assertEqual(call["headers"]["Authorization"], "Bearer jev-test-key")
        self.assertEqual(call["json"], request["payload"])

    def test_generic_endpoint_can_be_configured_without_auth(self):
        provider = FakeProviderSession([FakeResponse(200, {"reply": "public endpoint"})])
        worker, _gh, _provider = self.make_worker(provider)
        request = {
            "provider": "generic",
            "endpoint": "https://public.example.org/query",
            "auth_type": "none",
            "prompt": "hello",
        }
        self.assertEqual(worker.generate_reply(request), "public endpoint")
        self.assertNotIn("Authorization", provider.calls[0]["headers"])

    def test_http_and_private_endpoints_are_rejected(self):
        worker, _gh, provider = self.make_worker()
        request = {"api_key": b64("key"), "endpoint": "http://example.org/api", "prompt": "hi"}
        self.assertEqual(worker.generate_reply(request), "AI_BACKEND_UNAVAILABLE: ENDPOINT_MUST_BE_HTTPS")
        self.assertEqual(provider.calls, [])
        request["endpoint"] = "https://127.0.0.1/api"
        self.assertEqual(worker.generate_reply(request), "AI_BACKEND_UNAVAILABLE: ENDPOINT_HOST_NOT_PUBLIC")

    def test_provider_failure_does_not_return_raw_provider_body(self):
        provider = FakeProviderSession([FakeResponse(401, {"error": {"message": "private detail"}})])
        worker, _gh, _provider = self.make_worker(provider)
        request = {"api_key": b64("bad-key"), "model": "gemini-test-model", "prompt": "hello"}
        reply = worker.generate_reply(request)
        self.assertIn("AI_BACKEND_UNAVAILABLE", reply)
        self.assertIn("401", reply)
        self.assertNotIn("private detail", reply)
        self.assertEqual(len(provider.calls), 1)

    def test_transient_provider_error_is_retried(self):
        provider = FakeProviderSession([
            FakeResponse(503, {"error": {"message": "busy"}}),
            FakeResponse(200, {"candidates": [{"content": {"parts": [{"text": "retry succeeded"}]}}]}),
        ])
        worker, _gh, _provider = self.make_worker(provider)
        request = {"api_key": b64("key"), "model": "gemini-test-model", "prompt": "hello"}
        with patch("worker.time.sleep", return_value=None):
            self.assertEqual(worker.generate_reply(request), "retry succeeded")
        self.assertEqual(len(provider.calls), 2)

    def test_all_default_queues_are_polled_and_write_matching_response(self):
        worker, gh, provider = self.make_worker()
        request = {"api_key": b64("key"), "model": "gemini-test-model", "prompt": "hello"}
        message_ids = [
            ("requests", "11111111-root"),
            ("decision_requests", "22222222-decision"),
            ("market_requests", "33333333-market"),
            ("hunter37/requests", "44444444-hunter"),
        ]
        for directory, message_id in message_ids:
            gh.files[f"{directory}/{message_id}.json"] = (json.dumps(request), "request-sha")
        self.assertEqual(worker.process_pending_requests(max_batch=10), 4)
        for directory, message_id in message_ids:
            outbox = dict(DEFAULT_QUEUE_MAP)[directory]
            response_path = f"{outbox}/{message_id}.json"
            self.assertIn(response_path, gh.files)
            saved = json.loads(gh.files[response_path][0])
            self.assertEqual(saved["reply"], "سلام، پاسخ آزمایشی.")
            self.assertEqual(saved["request_id"], message_id)
            self.assertNotIn(f"{directory}/{message_id}.json", gh.files)
        self.assertGreaterEqual(len(provider.calls), 4)


    def test_decision_queue_writes_matching_jevstyle_response_folder(self):
        jev_body = {"answers": {"selection": {"choice": "72", "probabilities": {"72": 0.93}}}}
        provider = FakeProviderSession([FakeResponse(200, jev_body)])
        worker, gh, _provider = self.make_worker(provider)
        request_id = "abcd1234-decision-queue"
        request = {
            "provider": "jevstyle",
            "endpoint": "https://api.jevstyle.com/v1/systemone",
            "api_key_b64": b64("jev-key"),
            "auth_type": "bearer",
            "model": "Jev-Style-2B-v4",
            "payload": {"model": "Jev-Style-2B-v4", "state": "query", "questions": {"selection": {"type": "choice"}}},
        }
        gh.files[f"decision_requests/{request_id}.json"] = (json.dumps(request), "request-sha")
        self.assertEqual(worker.process_pending_requests(max_batch=4), 1)
        self.assertNotIn(f"decision_requests/{request_id}.json", gh.files)
        saved = json.loads(gh.files[f"decision_responses/{request_id}.json"][0])
        self.assertEqual(json.loads(saved["reply"]), jev_body)
        self.assertTrue(saved["ok"])

    def test_process_queue_writes_response_then_deletes_request(self):
        worker, gh, _provider = self.make_worker()
        message_id = "12345678-abcd-1234-abcd-123456789abc"
        request = {"api_key": b64("key"), "model": "gemini-test-model", "prompt": "hello"}
        gh.files[f"requests/{message_id}.json"] = (json.dumps(request), "request-sha")
        self.assertEqual(worker.process_pending_requests(), 1)
        self.assertNotIn(f"requests/{message_id}.json", gh.files)
        saved = json.loads(gh.files[f"responses/{message_id}.json"][0])
        self.assertEqual(saved["reply"], "سلام، پاسخ آزمایشی.")
        self.assertTrue(saved["ok"])

    def test_provider_error_code_is_saved_for_diagnostics_without_key(self):
        provider = FakeProviderSession([FakeResponse(429, {"error": {"status": "RESOURCE_EXHAUSTED", "message": "quota test"}})])
        worker, gh, _provider = self.make_worker(provider)
        message_id = "abcdef12-abcd-1234-abcd-123456789abc"
        secret = "not-to-be-saved"
        request = {"api_key": b64(secret), "model": "gemini-test-model", "prompt": "hello"}
        gh.files[f"decision_requests/{message_id}.json"] = (json.dumps(request), "request-sha")
        with patch("worker.time.sleep", return_value=None):
            self.assertEqual(worker.process_pending_requests(), 1)
        saved = json.loads(gh.files[f"decision_responses/{message_id}.json"][0])
        self.assertEqual(saved["error_code"], "HTTP_429")
        self.assertFalse(saved["ok"])
        self.assertNotIn(secret, gh.files[f"decision_responses/{message_id}.json"][0])

    def test_existing_response_prevents_duplicate_provider_call(self):
        worker, gh, provider = self.make_worker()
        message_id = "12345678-abcd-1234-abcd-123456789abc"
        gh.files[f"market_requests/{message_id}.json"] = ("{}", "request-sha")
        gh.files[f"market_responses/{message_id}.json"] = (json.dumps({"reply": "already done"}), "response-sha")
        self.assertTrue(worker.process_request_file(f"market_requests/{message_id}.json"))
        self.assertEqual(provider.calls, [])
        self.assertNotIn(f"market_requests/{message_id}.json", gh.files)

    def test_queue_map_is_configurable_and_validated(self):
        self.assertEqual(load_queue_map("bot/inbox:bot/outbox"), (("bot/inbox", "bot/outbox"),))
        with self.assertRaises(ValueError):
            load_queue_map("../inbox:outbox")
        with self.assertRaises(ValueError):
            load_queue_map("inbox:outbox,inbox:other")


    def test_base64_encoded_entire_request_document(self):
        from worker import _decode_request_document
        original = {"api_key": b64("whole-file-key"), "prompt": "full file request", "endpoint": "https://example.com/ai"}
        encoded = b64(json.dumps(original))
        self.assertEqual(_decode_request_document(encoded), original)


    def test_base64_encoded_model_and_provider_fields(self):
        provider = FakeProviderSession([FakeResponse(200, {"output_text": "encoded metadata works"})])
        worker, _gh, _provider = self.make_worker(provider)
        request = {
            "encoding": "base64",
            "api_key": b64("secret"),
            "provider": b64("gemini_interactions"),
            "endpoint": b64("https://generativelanguage.googleapis.com/v1beta/interactions"),
            "model": b64("gemini-4-hydrogen"),
            "prompt": b64("search query"),
        }
        self.assertEqual(worker.generate_reply(request), "encoded metadata works")
        self.assertEqual(provider.calls[0]["json"]["model"], "gemini-4-hydrogen")

    def test_implicit_default_uses_current_gemini_interactions_api(self):
        provider = FakeProviderSession([FakeResponse(200, {"output_text": "current API response"})])
        worker, _gh, _provider = self.make_worker(provider)
        request = {"api_key": b64("secret"), "prompt": "search mods"}
        self.assertEqual(worker.generate_reply(request), "current API response")
        call = provider.calls[0]
        self.assertEqual(call["url"], "https://generativelanguage.googleapis.com/v1beta/interactions")
        self.assertEqual(call["json"], {"model": "gemini-4-hydrogen", "input": "search mods"})

    def test_base64_endpoint_without_suffix_is_detected(self):
        provider = FakeProviderSession([FakeResponse(200, {"choices": [{"message": {"content": "ok"}}]})])
        worker, _gh, _provider = self.make_worker(provider)
        request = {
            "provider": "openai_compatible",
            "endpoint": b64("https://ai.example.org/v1/chat/completions"),
            "api_key": b64("key"),
            "model": "test-model",
            "prompt": "hello",
        }
        self.assertEqual(worker.generate_reply(request), "ok")
        self.assertEqual(provider.calls[0]["url"], "https://ai.example.org/v1/chat/completions")

    def test_round_robin_prevents_root_queue_from_starving_other_queues(self):
        worker, gh, _provider = self.make_worker()
        request = {"api_key": b64("key"), "model": "gemini-test-model", "prompt": "hello"}
        gh.files["requests/11111111-a.json"] = (json.dumps(request), "sha-a")
        gh.files["requests/11111111-b.json"] = (json.dumps(request), "sha-b")
        gh.files["decision_requests/22222222-a.json"] = (json.dumps(request), "sha-c")
        self.assertEqual(worker.process_pending_requests(max_batch=2), 2)
        self.assertIn("responses/11111111-a.json", gh.files)
        self.assertIn("decision_responses/22222222-a.json", gh.files)
        self.assertIn("requests/11111111-b.json", gh.files)

    def test_proxy_worker_is_dispatch_only_and_queue_commits_do_not_spawn_runs(self):
        from pathlib import Path
        workflow = (Path(__file__).parent / ".github" / "workflows" / "proxy.yml").read_text(encoding="utf-8")
        self.assertIn("workflow_dispatch:", workflow)
        self.assertNotIn("repository_dispatch:", workflow)
        self.assertNotIn("push:", workflow)
        self.assertNotIn("schedule:", workflow)
        self.assertIn("cancel-in-progress: false", workflow)
        self.assertNotIn("secrets.AI_API_KEY", workflow)
        self.assertNotIn("secrets.GEMINI_API_KEY", workflow)
        self.assertIn("PROXY_QUEUE_MAP: ${{ vars.PROXY_QUEUE_MAP }}", workflow)

    def test_provider_http_413_retries_with_compact_descriptions_and_keeps_all_options(self):
        provider = FakeProviderSession([
            FakeResponse(413, {"error": {"message": "request entity too large"}}),
            FakeResponse(200, {"reply": "{\"ok\":true}"}),
        ])
        worker, _gh, _provider = self.make_worker(provider)
        criteria = {
            str(i): {
                "code": str(i), "name": f"مود شماره {i}",
                "description": ("این مود قابلیت اضافه کردن موجودات و ابزارهای تازه را دارد. " * 120),
            }
            for i in range(1, 91)
        }
        request = {
            "provider": "jevstyle",
            "endpoint": "https://api.jevstyle.com/v1/systemone",
            "api_key_b64": b64("jev-test-key"),
            "auth_type": "bearer",
            "model": "Jev-Style-2B-v4",
            "payload": {
                "model": "Jev-Style-2B-v4", "state": "جست‌وجوی مود حیوانات",
                "questions": {"selection": {"type": "choice", "instructions": "از بین گزینه ها انتخاب کن", "criteria": criteria}},
            },
        }
        self.assertEqual(worker.generate_reply(request), "{\"ok\":true}")
        self.assertEqual(len(provider.calls), 2)
        original = provider.calls[0]["json"]["questions"]["selection"]["criteria"]
        compacted = provider.calls[1]["json"]["questions"]["selection"]["criteria"]
        self.assertEqual(set(compacted), set(original))
        self.assertEqual(compacted["90"]["code"], "90")
        self.assertEqual(compacted["90"]["name"], "مود شماره 90")
        self.assertLess(len(json.dumps(provider.calls[1]["json"], ensure_ascii=False).encode("utf-8")),
                        len(json.dumps(provider.calls[0]["json"], ensure_ascii=False).encode("utf-8")))


    def test_worker_never_truncates_string_option_names_on_http_413(self):
        provider = FakeProviderSession([
            FakeResponse(413, {"error": {"message": "request entity too large"}}),
            FakeResponse(200, {"reply": "should-not-be-used"}),
        ])
        worker, _gh, _provider = self.make_worker(provider)
        criteria = {str(i): f"Original GitHub filename for mod number {i}" for i in range(1, 91)}
        request = {
            "provider": "jevstyle",
            "endpoint": "https://api.jevstyle.com/v1/systemone",
            "api_key_b64": b64("jev-test-key"),
            "auth_type": "bearer",
            "model": "Jev-Style-2B-v4",
            "payload": {
                "model": "Jev-Style-2B-v4", "state": "find a mod",
                "questions": {"selection": {"type": "choice", "instructions": "select closest filename", "criteria": criteria}},
            },
        }
        reply = worker.generate_reply(request)
        self.assertTrue(str(reply).startswith("AI_BACKEND_UNAVAILABLE: HTTP_413"))
        self.assertEqual(len(provider.calls), 1)
        self.assertEqual(provider.calls[0]["json"]["questions"]["selection"]["criteria"], criteria)

    def test_worker_exits_cleanly_at_runtime_limit(self):
        worker, _gh, _provider = self.make_worker()
        worker.process_pending_requests = lambda max_batch=12: 0
        with patch.dict(os.environ, {"WORKER_MAX_RUNTIME_SECONDS": "600", "POLL_SECONDS": "1"}), \
             patch("worker.time.monotonic", side_effect=[0.0, 0.0, 601.0]):
            self.assertEqual(worker.run_forever(), 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
