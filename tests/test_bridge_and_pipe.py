"""Self-contained tests for openwebui-antigravity-bridge (no real `agy` needed)."""

import http.client
import json
import os
import stat
import sys
import tempfile
import threading
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "bridge"))

import agy_webui_bridge as bridge  # noqa: E402


FAKE_AGY_SCRIPT = r"""#!/usr/bin/env python3
import json, sys, time

if len(sys.argv) > 1 and sys.argv[1] == "usage":
    sys.stdout.write(json.dumps({
        "status": "SUCCESS",
        "command": {
            "name": "usage",
            "data": {
                "groups": [
                    {
                        "name": "Gemini Models",
                        "buckets": [
                            {"window": "weekly", "remaining_fraction": 0.25, "reset_time": "2026-12-13T11:37:14Z"},
                            {"window": "5h", "remaining_fraction": 0.96, "reset_time": "2026-12-12T21:10:13Z"},
                        ],
                    }
                ]
            },
        },
    }) + "\n")
    sys.exit(0)

prompt = ""
if "-p" in sys.argv:
    prompt = sys.argv[sys.argv.index("-p") + 1]

delay = 0.08
if "SLOW" in prompt:
    delay = 0.35

events = [
    {"event": "init", "conversation_id": "conv-test-12345678", "init": {"cwd": "/workspace", "model": "gemini-4-neon"}},
    {
        "event": "step_update",
        "step_update": {
            "conversation_id": "conv-test-12345678",
            "step_index": 1,
            "state": "ACTIVE",
            "step_type": "tool",
            "tool_name": "run_command",
            "tool_info": {"name": "run_command", "parameters": {"CommandLine": "echo ok"}},
        },
    },
    {
        "event": "step_update",
        "step_update": {
            "conversation_id": "conv-test-12345678",
            "step_index": 1,
            "state": "DONE",
            "step_type": "tool",
            "tool_name": "run_command",
            "duration_seconds": 0.1,
            "tool_info": {"name": "run_command", "parameters": {"CommandLine": "echo ok"}, "output": "ok\n"},
        },
    },
    {
        "event": "step_update",
        "step_update": {
            "conversation_id": "conv-test-12345678",
            "step_index": 2,
            "state": "ACTIVE",
            "step_type": "agent_response",
            "text_delta": "Hello ",
        },
    },
    {
        "event": "step_update",
        "step_update": {
            "conversation_id": "conv-test-12345678",
            "step_index": 2,
            "state": "DONE",
            "step_type": "agent_response",
            "text_delta": "world!",
        },
    },
    {
        "event": "result",
        "result": {
            "conversation_id": "conv-test-12345678",
            "status": "SUCCESS",
            "response": "Hello world!",
            "duration_seconds": 0.4,
            "usage": {"input_tokens": 50, "output_tokens": 5, "total_tokens": 55},
        },
    },
]

for ev in events:
    sys.stdout.write(json.dumps(ev) + "\n")
    sys.stdout.flush()
    time.sleep(delay)
"""


class BridgeIntegrationTest(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.fake_agy = os.path.join(self.tmpdir.name, "fake_agy.py")
        with open(self.fake_agy, "w", encoding="utf-8") as f:
            f.write(FAKE_AGY_SCRIPT)
        os.chmod(self.fake_agy, os.stat(self.fake_agy).st_mode | stat.S_IEXEC)

        self.cfg = bridge.Config()
        self.cfg.executor = "local"
        self.cfg.agy_bin = self.fake_agy
        self.cfg.workdir = self.tmpdir.name
        self.cfg.state_file = os.path.join(self.tmpdir.name, "state.json")
        self.cfg.max_concurrency = 1
        self.cfg.lock_wait = 10
        self.cfg.semaphore = threading.BoundedSemaphore(1)
        self.token = "test-secret-token"

        handler_cls = bridge.make_handler(self.cfg, self.token, quiet=True)
        self.srv = bridge.ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
        self.port = self.srv.server_address[1]
        self.thread = threading.Thread(target=self.srv.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.srv.shutdown()
        self.srv.server_close()
        self.tmpdir.cleanup()

    def test_health_and_auth(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        conn.request("GET", "/health")
        r = conn.getresponse()
        body = json.loads(r.read().decode())
        self.assertEqual(r.status, 200)
        self.assertTrue(body["ok"])
        self.assertTrue(body["streaming"])
        self.assertEqual(body["executor"], "local")

        # Unauthorized without Bearer token
        conn.request("POST", "/chat", body=json.dumps({"prompt": "hi"}), headers={"Content-Type": "application/json"})
        r2 = conn.getresponse()
        r2.read()
        self.assertEqual(r2.status, 401)
        conn.close()

    def test_usage_endpoint(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        conn.request("GET", "/usage")
        r_unauth = conn.getresponse()
        r_unauth.read()
        self.assertEqual(r_unauth.status, 401)

        conn.request("GET", "/usage", headers={"Authorization": f"Bearer {self.token}"})
        r = conn.getresponse()
        body = json.loads(r.read().decode())
        conn.close()
        self.assertEqual(r.status, 200)
        self.assertTrue(body["ok"])
        self.assertEqual(body["groups"][0]["name"], "Gemini Models")
        self.assertEqual(len(body["groups"][0]["buckets"]), 2)

    def test_attachment_staging_into_prompt(self):
        import base64

        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        b64 = base64.b64encode(b"fake-png-bytes").decode("ascii")
        payload = json.dumps(
            {
                "prompt": "",
                "model": "gemini-4-hydrogen",
                "chat_id": "chat-att-1",
                "attachments": [{"name": "demo.png", "mime": "image/png", "data_b64": b64}],
            }
        )
        conn.request(
            "POST",
            "/chat",
            body=payload,
            headers={"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"},
        )
        r = conn.getresponse()
        body = json.loads(r.read().decode())
        conn.close()
        self.assertEqual(r.status, 200)
        self.assertTrue(body["ok"])
        staged_files = os.listdir(os.path.join(self.tmpdir.name, ".agy_uploads"))
        self.assertEqual(len(staged_files), 1)
        self.assertTrue(staged_files[0].endswith("_demo.png"))

    def test_streaming_sse_and_conversation_persistence(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        payload = json.dumps({"prompt": "hi", "model": "gemini-4-neon", "chat_id": "chat-stream-1"})
        conn.request(
            "POST",
            "/chat/stream",
            body=payload,
            headers={"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"},
        )
        r = conn.getresponse()
        self.assertEqual(r.status, 200)
        self.assertIn("text/event-stream", r.getheader("Content-Type", ""))

        events = []
        timestamps = []
        t0 = time.monotonic()
        while True:
            line = r.readline()
            if not line:
                break
            s = line.decode("utf-8").strip()
            if not s.startswith("data:"):
                continue
            data = s[5:].strip()
            timestamps.append(time.monotonic() - t0)
            if data == "[DONE]":
                events.append("[DONE]")
                break
            events.append(json.loads(data))
        conn.close()

        names = [e if isinstance(e, str) else e.get("event") for e in events]
        self.assertIn("bridge_status", names)
        self.assertIn("init", names)
        self.assertIn("step_update", names)
        self.assertIn("result", names)
        self.assertIn("bridge_done", names)
        self.assertEqual(names[-1], "[DONE]")
        # Ensure events arrived incrementally rather than buffered all at once
        self.assertGreater(timestamps[-1] - timestamps[0], 0.25)
        self.assertEqual(self.cfg.get_conv("chat-stream-1"), "conv-test-12345678")

    def test_non_streaming_compat_and_delete_conversation(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        payload = json.dumps({"prompt": "hi", "model": "gemini-4-hydrogen", "chat_id": "chat-json-1"})
        conn.request(
            "POST",
            "/chat",
            body=payload,
            headers={"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"},
        )
        r = conn.getresponse()
        body = json.loads(r.read().decode())
        self.assertEqual(r.status, 200)
        self.assertTrue(body["ok"])
        self.assertEqual(body["response"], "Hello world!")
        self.assertEqual(body["conversation_id"], "conv-test-12345678")

        conn.request("DELETE", "/conversations/chat-json-1", headers={"Authorization": f"Bearer {self.token}"})
        r2 = conn.getresponse()
        del_body = json.loads(r2.read().decode())
        self.assertEqual(r2.status, 200)
        self.assertTrue(del_body["deleted"])
        self.assertEqual(self.cfg.get_conv("chat-json-1"), "")
        conn.close()

    def test_single_flight_queuing(self):
        results = []

        def run_one(tag):
            conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=15)
            payload = json.dumps({"prompt": f"SLOW {tag}", "model": "gemini-4-hydrogen", "chat_id": f"q-{tag}"})
            t_start = time.monotonic()
            conn.request(
                "POST",
                "/chat",
                body=payload,
                headers={"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"},
            )
            r = conn.getresponse()
            body = json.loads(r.read().decode())
            conn.close()
            results.append((tag, body["ok"], time.monotonic() - t_start))

        t1 = threading.Thread(target=run_one, args=("a",))
        t2 = threading.Thread(target=run_one, args=("b",))
        t1.start()
        time.sleep(0.05)
        t2.start()
        t1.join()
        t2.join()

        self.assertEqual(len(results), 2)
        self.assertTrue(all(ok for _, ok, _ in results))
        # Second request must wait behind first (~2x duration)
        durations = sorted(dt for _, _, dt in results)
        self.assertGreater(durations[1], durations[0] * 1.4)


if __name__ == "__main__":
    unittest.main()
