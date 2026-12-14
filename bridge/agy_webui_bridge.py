#!/usr/bin/env python3
"""Open WebUI -> Antigravity CLI (`agy`) streaming & JSON forwarding bridge.

Wraps the official, unmodified Antigravity CLI (`agy -p --output-format stream-json`)
and exposes a lightweight local HTTP/SSE API for Open WebUI.

Execution backends (set via AGY_EXECUTOR):
  * local      - Run `agy` directly on the local machine/container (default, stdlib only)
  * docker     - Run `docker exec ... <container> agy` locally (stdlib only)
  * ssh-docker - Run `docker exec ... <container> agy` over SSH (requires paramiko)

Design guardrails:
  * Never copies, proxies, or reuses OAuth tokens; `agy` uses its own local login.
  * Designed for personal / self-hosted use; defaults to single-flight concurrency (1).
  * Bearer token auth required by default; bind to private/internal networks only.

Endpoints:
  GET  /health       -> Bridge status, version, executor, and model list
  POST /chat/stream  -> Server-Sent Events (text/event-stream) real-time workflow + text
  POST /chat         -> Blocking JSON response (or SSE if "stream": true)
"""

import argparse
import base64
import codecs
import hmac
import json
import os
import re
import select
import shlex
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

VERSION = "2.4.0"
MAX_ATTACHMENT_BYTES = 50 * 1024 * 1024
BUSY_EXIT_CODE = 75
TIMEOUT_EXIT_CODE = 124
TRANSPORT_EXIT_CODE = 255


def _env_int(name: str, default: int, min_val: int = 0, max_val: int = 86400) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        val = int(raw.strip())
    except ValueError:
        return default
    return max(min_val, min(max_val, val))


def _env_list(name: str, default: tuple[str, ...]) -> tuple[str, ...]:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    items = tuple(x.strip() for x in raw.split(",") if x.strip())
    return items or default


class Config:
    def __init__(self):
        self.executor = os.getenv("AGY_EXECUTOR", "local").strip().lower()
        self.agy_bin = os.getenv("AGY_BIN", "agy").strip()
        self.workdir = os.getenv("AGY_WORKDIR", "/workspace").strip()
        self.agy_home = os.getenv("AGY_HOME", "").strip()
        self.docker_bin = os.getenv("AGY_DOCKER_BIN", "docker").strip()
        self.docker_container = os.getenv("AGY_DOCKER_CONTAINER", "agy-agent").strip()

        # SSH settings (only used when AGY_EXECUTOR=ssh-docker)
        self.ssh_host = os.getenv("AGY_SSH_HOST", "").strip()
        self.ssh_port = _env_int("AGY_SSH_PORT", 22, 1, 65535)
        self.ssh_user = os.getenv("AGY_SSH_USER", "").strip()
        self.ssh_password = os.getenv("AGY_SSH_PASSWORD", "")
        self.ssh_key = os.getenv("AGY_SSH_KEY", "").strip()
        self.ssh_lock_file = os.getenv("AGY_SSH_LOCK_FILE", "/tmp/agy-agent.dispatch.lock").strip()

        # Models & execution options
        self.models = _env_list("AGY_MODELS", ("gemini-4-hydrogen", "gemini-4-neon"))
        self.default_model = os.getenv("AGY_DEFAULT_MODEL", self.models[0]).strip()
        self.permission_flag = os.getenv("AGY_PERMISSION_FLAG", "--dangerously-skip-permissions").strip()
        self.print_timeout = _env_int("AGY_PRINT_TIMEOUT", 0, 0, 86400)
        self.idle_timeout = _env_int("AGY_IDLE_TIMEOUT", 1800, 0, 86400)
        self.max_prompt_chars = _env_int("AGY_MAX_PROMPT_CHARS", 100_000, 1000, 1_000_000)
        self.upload_dir = os.getenv("AGY_UPLOAD_DIR", "").strip()
        self.container_upload_dir = os.getenv("AGY_CONTAINER_UPLOAD_DIR", "").strip()
        self.ssh_upload_dir = os.getenv("AGY_SSH_UPLOAD_DIR", "").strip()

        # Concurrency & queuing (default 1 = single-flight)
        self.max_concurrency = _env_int("AGY_MAX_CONCURRENCY", 1, 1, 16)
        self.lock_wait = _env_int("AGY_LOCK_WAIT", 120, 0, 3600)
        self.heartbeat_interval = float(_env_int("AGY_HEARTBEAT_INTERVAL", 5, 1, 60))
        self.usage_cache_ttl = _env_int("AGY_USAGE_CACHE_TTL", 60, 0, 3600)

        # Auth & persistence
        self.token = os.getenv("AGY_BRIDGE_TOKEN", "").strip()
        self.token_file = os.getenv("AGY_TOKEN_FILE", "").strip()
        self.state_file = os.getenv("AGY_STATE_FILE", "./data/conversations.json").strip()
        self.log_file = os.getenv("AGY_LOG_FILE", "").strip()

        self.semaphore = threading.BoundedSemaphore(self.max_concurrency)
        self.state_lock = threading.Lock()
        self.usage_lock = threading.Lock()
        self.usage_cache: dict | None = None
        self.usage_cache_ts: float = 0.0

    def resolve_token(self, cli_token: str = "") -> str:
        if cli_token:
            return cli_token.strip()
        if self.token:
            return self.token
        if self.token_file and os.path.isfile(self.token_file):
            with open(self.token_file, encoding="utf-8") as f:
                return f.read().strip()
        return ""

    def log(self, message: str):
        ts = time.strftime("%Y-%m-%d %H:%M:%S")
        line = f"[{ts}] {message}\n"
        if self.log_file:
            try:
                parent = os.path.dirname(os.path.abspath(self.log_file))
                if parent:
                    os.makedirs(parent, exist_ok=True)
                with open(self.log_file, "a", encoding="utf-8") as f:
                    f.write(line)
            except Exception:
                pass
        sys.stderr.write(line)
        sys.stderr.flush()

    def load_state(self) -> dict:
        try:
            with open(self.state_file, encoding="utf-8") as f:
                data = json.load(f)
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def save_state(self, state: dict):
        parent = os.path.dirname(os.path.abspath(self.state_file))
        if parent:
            os.makedirs(parent, exist_ok=True)
        tmp = self.state_file + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False, indent=2)
        os.replace(tmp, self.state_file)

    def get_conv(self, chat_id: str) -> str:
        if not chat_id:
            return ""
        with self.state_lock:
            return str(self.load_state().get(chat_id) or "")

    def set_conv(self, chat_id: str, conv_id: str):
        if not chat_id or not conv_id:
            return
        with self.state_lock:
            state = self.load_state()
            if len(state) > 500:
                state = dict(list(state.items())[-400:])
            state[chat_id] = conv_id
            self.save_state(state)

    def delete_conv(self, chat_id: str) -> bool:
        if not chat_id:
            return False
        with self.state_lock:
            state = self.load_state()
            if chat_id in state:
                del state[chat_id]
                self.save_state(state)
                return True
            return False


def valid_conv_id(conv_id: str) -> bool:
    return bool(re.fullmatch(r"[A-Za-z0-9_-]{8,64}", conv_id or ""))


def build_agy_args(cfg: Config, prompt: str, model: str, conv_id: str) -> list[str]:
    args = [
        cfg.agy_bin,
        "-p",
        prompt,
        "--model",
        model,
        "--output-format",
        "stream-json",
    ]
    if cfg.permission_flag:
        args.extend(shlex.split(cfg.permission_flag))
    if cfg.print_timeout > 0:
        args.extend(["--print-timeout", f"{cfg.print_timeout}s"])
    if conv_id:
        args.extend(["--conversation", conv_id])
    return args


def build_local_or_docker_cmd(cfg: Config, prompt: str, model: str, conv_id: str) -> list[str]:
    agy_args = build_agy_args(cfg, prompt, model, conv_id)
    if cfg.executor == "docker":
        cmd = [cfg.docker_bin, "exec"]
        if cfg.workdir:
            cmd.extend(["-w", cfg.workdir])
        if cfg.agy_home:
            cmd.extend(["-e", f"HOME={cfg.agy_home}"])
        cmd.append(cfg.docker_container)
        cmd.extend(agy_args)
        return cmd
    return agy_args


def build_ssh_docker_shell(cfg: Config, prompt: str, model: str, conv_id: str, emit_lock_marker: bool) -> str:
    b64 = base64.b64encode(prompt.encode("utf-8")).decode("ascii")
    docker_parts = [shlex.quote(cfg.docker_bin), "exec"]
    if cfg.workdir:
        docker_parts.extend(["-w", shlex.quote(cfg.workdir)])
    if cfg.agy_home:
        docker_parts.extend(["-e", shlex.quote(f"HOME={cfg.agy_home}")])
    docker_parts.append(shlex.quote(cfg.docker_container))
    docker_parts.extend([shlex.quote(cfg.agy_bin), "-p", '"$P"', "--model", shlex.quote(model), "--output-format", "stream-json"])
    if cfg.permission_flag:
        docker_parts.append(cfg.permission_flag)
    if cfg.print_timeout > 0:
        docker_parts.extend(["--print-timeout", f"{cfg.print_timeout}s"])
    if conv_id:
        docker_parts.extend(["--conversation", shlex.quote(conv_id)])

    inner = " ".join(docker_parts)
    if emit_lock_marker:
        inner = 'printf \'{"event":"bridge_lock_acquired"}\\n\'; ' + inner

    if cfg.max_concurrency == 1 and cfg.ssh_lock_file:
        return (
            f"P=$(echo {b64} | base64 -d); export P; "
            f"flock -E {BUSY_EXIT_CODE} -w {cfg.lock_wait} {shlex.quote(cfg.ssh_lock_file)} -c {shlex.quote(inner)}; "
            "exit $?"
        )
    return f"P=$(echo {b64} | base64 -d); export P; {inner}; exit $?"


def _safe_filename(name: str, idx: int) -> str:
    base = os.path.basename(str(name or f"file_{idx}")).strip()
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", base).strip("._")
    return (cleaned or f"file_{idx}")[:80]


def _stage_attachments(cfg: Config, attachments: list) -> tuple[list[dict], str | None]:
    """Write uploaded attachments to disk/SFTP and return container/local paths for `agy`."""
    if not attachments:
        return [], None

    decoded = []
    for idx, att in enumerate(attachments):
        if not isinstance(att, dict):
            continue
        b64 = att.get("data_b64") or ""
        if not b64:
            continue
        try:
            raw = base64.b64decode(b64, validate=False)
        except Exception as exc:  # noqa: BLE001
            return [], f"Invalid attachment base64: {exc}"
        if len(raw) > MAX_ATTACHMENT_BYTES:
            return [], f"Attachment exceeds {MAX_ATTACHMENT_BYTES // (1024 * 1024)} MB limit"
        decoded.append((raw, _safe_filename(att.get("name") or "", idx), str(att.get("mime") or "")))

    if not decoded:
        return [], None

    ts = time.strftime("%Y%m%d-%H%M%S")
    staged = []

    if cfg.executor == "ssh-docker":
        import io
        import paramiko

        sftp_dir = cfg.ssh_upload_dir or "docker/agy-agent/inbox/webui"
        c_dir = cfg.container_upload_dir or "/inbox/webui"
        client = paramiko.SSHClient()
        client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        connect_kwargs = {"hostname": cfg.ssh_host, "port": cfg.ssh_port, "username": cfg.ssh_user, "timeout": 15}
        if cfg.ssh_key:
            connect_kwargs["key_filename"] = cfg.ssh_key
        elif cfg.ssh_password:
            connect_kwargs["password"] = cfg.ssh_password
        sftp = None
        try:
            client.connect(**connect_kwargs)
            sftp = client.open_sftp()
            try:
                sftp.stat(sftp_dir)
            except OSError:
                sftp.mkdir(sftp_dir)
            for raw, safe_name, mime in decoded:
                fname = f"{ts}_{uuid.uuid4().hex[:6]}_{safe_name}"
                sftp.putfo(io.BytesIO(raw), f"{sftp_dir}/{fname}")
                staged.append({"path": f"{c_dir.rstrip('/')}/{fname}", "mime": mime, "size": len(raw)})
        except Exception as exc:  # noqa: BLE001
            return [], f"Failed to stage attachment via SFTP: {type(exc).__name__}: {exc}"
        finally:
            try:
                if sftp is not None:
                    sftp.close()
            except Exception:
                pass
            try:
                client.close()
            except Exception:
                pass
        return staged, None

    host_dir = cfg.upload_dir or os.path.join(cfg.workdir or "/tmp", ".agy_uploads")
    c_dir = cfg.container_upload_dir or host_dir
    os.makedirs(host_dir, exist_ok=True)
    for raw, safe_name, mime in decoded:
        fname = f"{ts}_{uuid.uuid4().hex[:6]}_{safe_name}"
        with open(os.path.join(host_dir, fname), "wb") as f:
            f.write(raw)
        staged.append({"path": f"{c_dir.rstrip('/')}/{fname}", "mime": mime, "size": len(raw)})
    return staged, None


def _inject_attachments(prompt: str, staged: list[dict]) -> str:
    if not staged:
        return prompt
    lines = ["[Attached media/files from Open WebUI — inspect them using `read_file`:"]
    for item in staged:
        sz_kb = max(1, item["size"] // 1024)
        meta = f"{item['mime']}, {sz_kb} KB" if item.get("mime") else f"{sz_kb} KB"
        lines.append(f"- {item['path']} ({meta})")
    lines.append("]")
    body = (prompt or "").strip() or "Please inspect the attached file(s)."
    return "\n".join(lines) + "\n\n" + body


def _validate_request(cfg: Config, prompt: str, model: str, chat_id: str, conv_id: str):
    if cfg.models and model not in cfg.models:
        return None, f"Unsupported model: {model} (allowed: {', '.join(cfg.models)})"
    if not prompt.strip():
        return None, "Empty prompt"
    if len(prompt) > cfg.max_prompt_chars:
        return None, f"Prompt too long (>{cfg.max_prompt_chars} chars)"
    if not conv_id and chat_id:
        conv_id = cfg.get_conv(chat_id)
    if conv_id and not valid_conv_id(conv_id):
        return None, "Invalid conversation_id"
    return conv_id, None


class _StreamParser:
    def __init__(self, cfg: Config, emit_fn, model: str, chat_id: str, conv_id: str, started: float):
        self.cfg = cfg
        self.emit_fn = emit_fn
        self.model = model
        self.chat_id = chat_id
        self.started = started
        self.new_conv = conv_id
        self.conv_saved = False
        self.result_obj = None
        self.deltas: list[str] = []
        self.tools_used: list[str] = []
        self.diag: list[str] = []
        self.lock_acquired = False

    def remember_conv(self, cid: str):
        if cid and valid_conv_id(cid):
            if cid != self.new_conv or not self.conv_saved:
                self.new_conv = cid
                if self.chat_id:
                    self.cfg.set_conv(self.chat_id, self.new_conv)
                self.conv_saved = True

    def mark_started(self):
        if not self.lock_acquired:
            self.lock_acquired = True
            self.emit_fn(
                {
                    "event": "bridge_status",
                    "phase": "starting",
                    "model": self.model,
                    "conversation_id": self.new_conv,
                    "elapsed": round(time.time() - self.started, 2),
                }
            )

    def handle_line(self, raw_line: str):
        line = raw_line.strip()
        if not line:
            return
        if line.startswith("{") and line.endswith("}"):
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                self.diag.append(line[:300])
                return
            if not isinstance(obj, dict):
                self.diag.append(line[:300])
                return

            ev = obj.get("event")
            if ev == "bridge_lock_acquired":
                self.mark_started()
                return
            if ev == "init":
                self.remember_conv(obj.get("conversation_id") or "")
                self.emit_fn(obj)
                return
            if ev == "step_update":
                su = obj.get("step_update") or {}
                self.remember_conv(su.get("conversation_id") or "")
                td = su.get("text_delta")
                if td:
                    self.deltas.append(str(td))
                tn = su.get("tool_name")
                if tn and su.get("state") == "DONE":
                    self.tools_used.append(str(tn))
                self.emit_fn(obj)
                return
            if ev == "result":
                res = obj.get("result") or {}
                self.result_obj = res
                self.remember_conv(res.get("conversation_id") or "")
                self.emit_fn(obj)
                return
            if "response" in obj or "status" in obj:
                self.result_obj = obj
                self.remember_conv(obj.get("conversation_id") or "")
                self.emit_fn({"event": "result", "result": obj})
                return
            self.diag.append(line[:200])
        else:
            self.diag.append(line[:300])

    def build_done_payload(self, rc: int) -> dict:
        dt = round(time.time() - self.started, 2)
        deltas_text = "".join(self.deltas).strip()
        diag_tail = " | ".join(self.diag[-5:])[:400]

        if rc == BUSY_EXIT_CODE and self.result_obj is None and not deltas_text:
            self.cfg.log(f"busy model={self.model} chat={self.chat_id} dt={dt}s")
            return {
                "event": "bridge_done",
                "ok": False,
                "busy": True,
                "error": "Antigravity is busy with another task; please retry shortly.",
                "duration_seconds": dt,
                "rc": rc,
            }

        if rc in (TIMEOUT_EXIT_CODE, TRANSPORT_EXIT_CODE) and self.result_obj is None and not deltas_text:
            self.cfg.log(f"transport_err model={self.model} chat={self.chat_id} rc={rc} dt={dt}s diag={diag_tail}")
            return {
                "event": "bridge_done",
                "ok": False,
                "error": f"Executor error (rc={rc}): {diag_tail}",
                "duration_seconds": dt,
                "rc": rc,
            }

        if self.result_obj is None:
            if deltas_text:
                self.remember_conv(self.new_conv)
                self.cfg.log(
                    f"ok_deltas_only model={self.model} chat={self.chat_id} conv={self.new_conv} rc={rc} dt={dt}s len={len(deltas_text)}"
                )
                return {
                    "event": "bridge_done",
                    "ok": True,
                    "response": deltas_text,
                    "conversation_id": self.new_conv,
                    "model": self.model,
                    "duration_seconds": dt,
                    "tools_count": len(self.tools_used),
                    "rc": rc,
                }
            raw_text = "\n".join(self.diag).strip()
            self.cfg.log(f"no_json model={self.model} chat={self.chat_id} rc={rc} dt={dt}s raw={raw_text[:200]}")
            return {
                "event": "bridge_done",
                "ok": bool(raw_text) and rc == 0,
                "response": raw_text or f"(agy returned no output; rc={rc})",
                "error": "" if (raw_text and rc == 0) else (raw_text or f"agy exited with rc={rc}"),
                "raw": True,
                "duration_seconds": dt,
                "rc": rc,
            }

        status = (self.result_obj.get("status") or "").upper()
        text = (self.result_obj.get("response") or "").strip() or deltas_text
        if self.result_obj.get("error") or status not in ("", "SUCCESS"):
            err_msg = (self.result_obj.get("error") or f"agy status {status}").strip()
            self.cfg.log(
                f"agy_err model={self.model} chat={self.chat_id} conv={self.new_conv} rc={rc} status={status} dt={dt}s err={err_msg[:200]}"
            )
            return {
                "event": "bridge_done",
                "ok": False,
                "busy": "Busy" in err_msg,
                "error": err_msg,
                "conversation_id": self.new_conv,
                "duration_seconds": dt,
                "tools_count": len(self.tools_used),
                "usage": self.result_obj.get("usage") or {},
                "rc": rc,
            }

        self.remember_conv(self.new_conv)
        if not text:
            parts = [f"status={status or 'SUCCESS'}", f"rc={rc}"]
            if self.tools_used:
                parts.append("tools=" + ",".join(self.tools_used[:8]))
            if diag_tail:
                parts.append(f"diag={diag_tail}")
            text = "(agy finished with no text output: " + "; ".join(parts) + ")"
        self.cfg.log(
            f"ok model={self.model} chat={self.chat_id} conv={self.new_conv} rc={rc} dt={dt}s len={len(text)} tools={len(self.tools_used)}"
        )
        return {
            "event": "bridge_done",
            "ok": True,
            "response": text,
            "conversation_id": self.new_conv,
            "model": self.model,
            "duration_seconds": dt,
            "tools_count": len(self.tools_used),
            "usage": self.result_obj.get("usage") or {},
            "rc": rc,
        }


def _acquire_slot(cfg: Config, emit_fn, started: float) -> bool:
    """Acquire concurrency semaphore while emitting queue heartbeats."""
    deadline = started + cfg.lock_wait
    last_hb = started
    while True:
        if cfg.semaphore.acquire(timeout=min(1.0, max(0.05, deadline - time.time()))):
            return True
        now = time.time()
        if now >= deadline:
            return False
        if now - last_hb >= cfg.heartbeat_interval:
            emit_fn({"event": "heartbeat", "phase": "queued", "elapsed": round(now - started, 1)})
            last_hb = now


def _run_subprocess_stream(cfg: Config, parser: _StreamParser, prompt: str, model: str, conv_id: str) -> int:
    cmd = build_local_or_docker_cmd(cfg, prompt, model, conv_id)
    env = os.environ.copy()
    if cfg.executor == "local" and cfg.agy_home:
        env["HOME"] = cfg.agy_home
    cwd = cfg.workdir if (cfg.executor == "local" and cfg.workdir and os.path.isdir(cfg.workdir)) else None

    parser.mark_started()
    idle_timeout = float(cfg.idle_timeout)

    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        cwd=cwd,
        env=env,
        start_new_session=True,
    )
    fd = proc.stdout.fileno()
    decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
    buf = ""
    last_emit = time.time()
    last_activity = time.time()
    rc = None

    try:
        while True:
            now = time.time()
            if idle_timeout > 0 and (now - last_activity > idle_timeout):
                rc = TIMEOUT_EXIT_CODE
                parser.diag.append(f"EXECUTOR_IDLE_TIMEOUT: {int(idle_timeout)}s without output")
                break

            rlist, _, _ = select.select([fd], [], [], 1.0)
            if rlist:
                chunk = os.read(fd, 4096)
                if chunk:
                    last_activity = time.time()
                    buf += decoder.decode(chunk, final=False)
                    while "\n" in buf:
                        line, buf = buf.split("\n", 1)
                        parser.handle_line(line)
                        last_emit = time.time()
                else:
                    break
            else:
                if proc.poll() is not None:
                    # Drain any unread bytes
                    while True:
                        r2, _, _ = select.select([fd], [], [], 0.05)
                        if not r2:
                            break
                        chunk = os.read(fd, 4096)
                        if not chunk:
                            break
                        buf += decoder.decode(chunk, final=False)
                    break
                if time.time() - last_emit >= cfg.heartbeat_interval:
                    parser.emit_fn(
                        {
                            "event": "heartbeat",
                            "phase": "running",
                            "elapsed": round(time.time() - parser.started, 1),
                        }
                    )
                    last_emit = time.time()

        buf += decoder.decode(b"", final=True)
        if buf:
            for line in buf.splitlines():
                parser.handle_line(line)

        if rc is None:
            rc = proc.wait(timeout=15)
        return rc
    finally:
        if proc.poll() is None:
            try:
                os.killpg(proc.pid, signal.SIGTERM)
                proc.wait(timeout=3)
            except Exception:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except Exception:
                    pass
        try:
            proc.stdout.close()
        except Exception:
            pass


def _run_ssh_docker_stream(cfg: Config, parser: _StreamParser, prompt: str, model: str, conv_id: str) -> int:
    try:
        import paramiko
    except ModuleNotFoundError as exc:
        raise RuntimeError("AGY_EXECUTOR=ssh-docker requires paramiko (`pip install paramiko`)") from exc

    if not cfg.ssh_host or not cfg.ssh_user:
        raise RuntimeError("AGY_SSH_HOST and AGY_SSH_USER must be set for ssh-docker executor")

    cmd = build_ssh_docker_shell(cfg, prompt, model, conv_id, emit_lock_marker=True)
    idle_timeout = float(cfg.idle_timeout)

    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    chan = None
    rc = None

    connect_kwargs = {
        "hostname": cfg.ssh_host,
        "port": cfg.ssh_port,
        "username": cfg.ssh_user,
        "timeout": 15,
    }
    if cfg.ssh_key:
        connect_kwargs["key_filename"] = cfg.ssh_key
    elif cfg.ssh_password:
        connect_kwargs["password"] = cfg.ssh_password

    try:
        client.connect(**connect_kwargs)
        transport = client.get_transport()
        if transport is not None:
            transport.set_keepalive(15)
        chan = transport.open_session(timeout=15)
        chan.set_combine_stderr(True)
        chan.exec_command(cmd)

        decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        buf = ""
        last_emit = time.time()
        last_activity = time.time()

        while True:
            now = time.time()
            if idle_timeout > 0 and (now - last_activity > idle_timeout):
                rc = TIMEOUT_EXIT_CODE
                parser.diag.append(f"SSH_IDLE_TIMEOUT: {int(idle_timeout)}s without output")
                break

            rlist, _, _ = select.select([chan], [], [], 1.0)
            got_data = False
            if rlist and chan.recv_ready():
                chunk = chan.recv(4096)
                if chunk:
                    got_data = True
                    last_activity = time.time()
                    buf += decoder.decode(chunk, final=False)
                    while "\n" in buf:
                        line, buf = buf.split("\n", 1)
                        parser.handle_line(line)
                        last_emit = time.time()
                else:
                    break

            if not got_data:
                if chan.exit_status_ready() and not chan.recv_ready():
                    break
                if time.time() - last_emit >= cfg.heartbeat_interval:
                    parser.emit_fn(
                        {
                            "event": "heartbeat",
                            "phase": "running" if parser.lock_acquired else "queued",
                            "elapsed": round(time.time() - parser.started, 1),
                        }
                    )
                    last_emit = time.time()

        while chan.recv_ready():
            chunk = chan.recv(4096)
            if not chunk:
                break
            buf += decoder.decode(chunk, final=False)
        buf += decoder.decode(b"", final=True)
        if buf:
            for line in buf.splitlines():
                parser.handle_line(line)

        if rc is None:
            rc = chan.recv_exit_status()
        return rc
    finally:
        try:
            if chan is not None:
                chan.close()
        except Exception:
            pass
        try:
            client.close()
        except Exception:
            pass


def stream_agy(
    cfg: Config,
    prompt: str,
    emit_fn,
    model: str = "",
    chat_id: str = "",
    conv_id: str = "",
    attachments: list | None = None,
) -> dict:
    """Execute one agy turn and push real-time event dicts to emit_fn. Returns the final bridge_done dict."""
    started = time.time()
    model = model or cfg.default_model
    if attachments:
        staged, att_err = _stage_attachments(cfg, attachments)
        if att_err:
            done = {"event": "bridge_done", "ok": False, "error": att_err, "duration_seconds": 0.0}
            emit_fn(done)
            return done
        prompt = _inject_attachments(prompt, staged)
    conv_id, err = _validate_request(cfg, prompt, model, chat_id, conv_id)
    if err:
        done = {"event": "bridge_done", "ok": False, "error": err, "duration_seconds": 0.0}
        emit_fn(done)
        return done

    emit_fn(
        {
            "event": "bridge_status",
            "phase": "queued",
            "model": model,
            "conversation_id": conv_id,
            "resuming": bool(conv_id),
        }
    )

    slot_held = False
    parser = _StreamParser(cfg, emit_fn, model, chat_id, conv_id, started)
    try:
        # Local/docker uses in-process semaphore; ssh-docker may also use host flock
        if cfg.executor != "ssh-docker" or not cfg.ssh_lock_file:
            slot_held = _acquire_slot(cfg, emit_fn, started)
            if not slot_held:
                done = parser.build_done_payload(BUSY_EXIT_CODE)
                emit_fn(done)
                return done

        if cfg.executor == "ssh-docker":
            rc = _run_ssh_docker_stream(cfg, parser, prompt, model, conv_id)
        elif cfg.executor in ("local", "docker"):
            rc = _run_subprocess_stream(cfg, parser, prompt, model, conv_id)
        else:
            raise RuntimeError(f"Unknown AGY_EXECUTOR: {cfg.executor!r} (expected local, docker, or ssh-docker)")
    except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
        dt = round(time.time() - started, 2)
        cfg.log(f"client_disconnected model={model} chat={chat_id} conv={parser.new_conv} dt={dt}s")
        return {"event": "bridge_done", "ok": False, "error": "client disconnected", "duration_seconds": dt}
    except Exception as exc:  # noqa: BLE001
        dt = round(time.time() - started, 2)
        cfg.log(f"exec_exc model={model} chat={chat_id} dt={dt}s err={type(exc).__name__}: {exc}")
        done = {
            "event": "bridge_done",
            "ok": False,
            "error": f"Executor failed: {type(exc).__name__}: {exc}",
            "duration_seconds": dt,
            "conversation_id": parser.new_conv,
        }
        try:
            emit_fn(done)
        except Exception:
            pass
        return done
    finally:
        if slot_held:
            cfg.semaphore.release()

    done = parser.build_done_payload(rc)
    try:
        emit_fn(done)
    except Exception:
        pass
    return done


def build_usage_cmd(cfg: Config) -> list[str]:
    args = [cfg.agy_bin, "usage", "--json"]
    if cfg.executor == "docker":
        cmd = [cfg.docker_bin, "exec"]
        if cfg.workdir:
            cmd.extend(["-w", cfg.workdir])
        if cfg.agy_home:
            cmd.extend(["-e", f"HOME={cfg.agy_home}"])
        cmd.append(cfg.docker_container)
        cmd.extend(args)
        return cmd
    return args


def _query_usage_live(cfg: Config) -> dict:
    """Run `agy usage --json` without acquiring the agent concurrency slot."""
    started = time.time()
    out = ""
    rc = -1
    try:
        if cfg.executor in ("local", "docker"):
            cmd = build_usage_cmd(cfg)
            env = os.environ.copy()
            if cfg.executor == "local" and cfg.agy_home:
                env["HOME"] = cfg.agy_home
            cwd = cfg.workdir if (cfg.executor == "local" and cfg.workdir and os.path.isdir(cfg.workdir)) else None
            proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, cwd=cwd, env=env, timeout=30)
            rc = proc.returncode
            out = proc.stdout.decode("utf-8", "replace")
        elif cfg.executor == "ssh-docker":
            import paramiko

            if not cfg.ssh_host or not cfg.ssh_user:
                return {"ok": False, "error": "AGY_SSH_HOST and AGY_SSH_USER must be set for ssh-docker"}
            parts = [shlex.quote(cfg.docker_bin), "exec"]
            if cfg.workdir:
                parts.extend(["-w", shlex.quote(cfg.workdir)])
            if cfg.agy_home:
                parts.extend(["-e", shlex.quote(f"HOME={cfg.agy_home}")])
            parts.extend([shlex.quote(cfg.docker_container), shlex.quote(cfg.agy_bin), "usage", "--json"])
            client = paramiko.SSHClient()
            client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            connect_kwargs = {"hostname": cfg.ssh_host, "port": cfg.ssh_port, "username": cfg.ssh_user, "timeout": 15}
            if cfg.ssh_key:
                connect_kwargs["key_filename"] = cfg.ssh_key
            elif cfg.ssh_password:
                connect_kwargs["password"] = cfg.ssh_password
            try:
                client.connect(**connect_kwargs)
                _, stdout, _ = client.exec_command(" ".join(parts), timeout=30)
                stdout.channel.set_combine_stderr(True)
                out = stdout.read().decode("utf-8", "replace")
                rc = stdout.channel.recv_exit_status()
            finally:
                client.close()
        else:
            return {"ok": False, "error": f"Unknown AGY_EXECUTOR: {cfg.executor!r}"}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": f"Failed to query usage: {type(exc).__name__}: {exc}"}

    dt = round(time.time() - started, 2)
    parsed = None
    for raw in out.splitlines():
        line = raw.strip()
        if line.startswith("{") and line.endswith("}"):
            try:
                obj = json.loads(line)
                if isinstance(obj, dict):
                    parsed = obj
            except json.JSONDecodeError:
                pass

    if not parsed:
        return {"ok": False, "error": f"agy usage returned no valid JSON (rc={rc}): {out.strip()[:300]}", "rc": rc}

    status = (parsed.get("status") or "").upper()
    if parsed.get("error") or status not in ("", "SUCCESS"):
        return {"ok": False, "error": (parsed.get("error") or f"agy usage status {status}").strip(), "rc": rc}

    cmd_data = ((parsed.get("command") or {}).get("data")) or {}
    return {
        "ok": True,
        "groups": cmd_data.get("groups") or [],
        "description": cmd_data.get("description") or "",
        "response": parsed.get("response") or "",
        "duration_seconds": dt,
    }


def get_usage(cfg: Config, force_refresh: bool = False) -> dict:
    """Return quota info with short TTL caching and stale fallback on transient errors."""
    with cfg.usage_lock:
        now = time.time()
        if (
            not force_refresh
            and cfg.usage_cache_ttl > 0
            and cfg.usage_cache is not None
            and (now - cfg.usage_cache_ts) < cfg.usage_cache_ttl
        ):
            cached = dict(cfg.usage_cache)
            cached["cached"] = True
            return cached

        res = _query_usage_live(cfg)
        if res.get("ok"):
            cfg.usage_cache = dict(res)
            cfg.usage_cache_ts = time.time()
            res["cached"] = False
            return res

        if not force_refresh and cfg.usage_cache is not None:
            stale = dict(cfg.usage_cache)
            stale["cached"] = True
            stale["stale"] = True
            return stale
        return res


def make_handler(cfg: Config, token: str, allow_no_auth: bool = False, quiet: bool = True):
    class Handler(BaseHTTPRequestHandler):
        server_version = f"openwebui-antigravity-bridge/{VERSION}"

        def log_message(self, fmt, *args):
            if not quiet:
                sys.stderr.write("%s %s\n" % (self.address_string(), fmt % args))

        def _send_json(self, code: int, obj: dict):
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _auth_ok(self) -> bool:
            if allow_no_auth and not token:
                return True
            got = (self.headers.get("Authorization") or "").strip()
            if got.lower().startswith("bearer "):
                got = got[7:].strip()
            return bool(token) and bool(got) and hmac.compare_digest(got, token)

        def do_GET(self):
            path, _, query = self.path.partition("?")
            if path == "/usage":
                if not self._auth_ok():
                    return self._send_json(401, {"ok": False, "error": "unauthorized"})
                q_low = query.lower()
                force_refresh = "refresh=1" in q_low or "refresh=true" in q_low
                return self._send_json(200, get_usage(cfg, force_refresh=force_refresh))
            if path == "/health":
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "service": "openwebui-antigravity-bridge",
                        "version": VERSION,
                        "streaming": True,
                        "executor": cfg.executor,
                        "max_concurrency": cfg.max_concurrency,
                        "default_model": cfg.default_model,
                        "models": list(cfg.models),
                        "conversations": len(cfg.load_state()),
                    },
                )
            self._send_json(404, {"ok": False, "error": "not found"})

        def do_DELETE(self):
            path = self.path.split("?")[0]
            if not self._auth_ok():
                return self._send_json(401, {"ok": False, "error": "unauthorized"})
            if path.startswith("/conversations/"):
                chat_id = path[len("/conversations/") :].strip("/")
                deleted = cfg.delete_conv(chat_id)
                return self._send_json(200, {"ok": True, "deleted": deleted, "chat_id": chat_id})
            self._send_json(404, {"ok": False, "error": "not found"})

        def _handle_stream(self, prompt: str, model: str, chat_id: str, conv_id: str, attachments: list | None = None):
            try:
                self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except Exception:
                pass
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache, no-transform")
            self.send_header("X-Accel-Buffering", "no")
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True

            def emit(obj: dict):
                chunk = ("data: " + json.dumps(obj, ensure_ascii=False) + "\n\n").encode("utf-8")
                self.wfile.write(chunk)
                self.wfile.flush()

            stream_agy(cfg, prompt, emit, model=model, chat_id=chat_id, conv_id=conv_id, attachments=attachments)
            try:
                self.wfile.write(b"data: [DONE]\n\n")
                self.wfile.flush()
            except Exception:
                pass

        def do_POST(self):
            path = self.path.split("?")[0]
            if path not in ("/chat", "/chat/stream"):
                return self._send_json(404, {"ok": False, "error": "not found"})
            if not self._auth_ok():
                return self._send_json(401, {"ok": False, "error": "unauthorized"})
            try:
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length).decode("utf-8") or "{}")
            except Exception:
                return self._send_json(400, {"ok": False, "error": "invalid json"})

            prompt = body.get("prompt") or body.get("message") or ""
            model = body.get("model") or cfg.default_model
            chat_id = str(body.get("chat_id") or "")
            conv_id = str(body.get("conversation_id") or "")
            attachments = body.get("attachments") or []
            want_stream = path == "/chat/stream" or bool(body.get("stream"))
            if isinstance(prompt, list):
                prompt = "".join(p.get("text", "") for p in prompt if isinstance(p, dict))
            if not chat_id:
                chat_id = f"anon-{uuid.uuid4().hex[:8]}"

            if want_stream:
                return self._handle_stream(prompt, model, chat_id, conv_id, attachments=attachments)

            done = stream_agy(
                cfg,
                prompt,
                lambda _ev: None,
                model=model,
                chat_id=chat_id,
                conv_id=conv_id,
                attachments=attachments,
            )
            resp = {k: v for k, v in done.items() if k != "event"}
            self._send_json(200, resp)

    return Handler


def main():
    ap = argparse.ArgumentParser(description="Open WebUI -> Antigravity CLI streaming bridge")
    ap.add_argument("--host", default=os.getenv("AGY_BRIDGE_HOST", "127.0.0.1"))
    ap.add_argument("--port", type=int, default=_env_int("AGY_BRIDGE_PORT", 8771, 1, 65535))
    ap.add_argument("--token", default="", help="Bearer token (or set AGY_BRIDGE_TOKEN / AGY_TOKEN_FILE)")
    ap.add_argument("--allow-no-auth", action="store_true", help="Allow requests without Bearer token (local dev only)")
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()

    cfg = Config()
    token = cfg.resolve_token(args.token)
    if not token and not args.allow_no_auth:
        sys.stderr.write(
            "ERROR: No Bearer token configured. Set AGY_BRIDGE_TOKEN, AGY_TOKEN_FILE, --token, "
            "or pass --allow-no-auth for local testing.\n"
        )
        raise SystemExit(2)

    handler_cls = make_handler(cfg, token, allow_no_auth=args.allow_no_auth, quiet=not args.verbose)
    srv = ThreadingHTTPServer((args.host, args.port), handler_cls)
    cfg.log(
        f"started v{VERSION} on {args.host}:{args.port} "
        f"(executor={cfg.executor}, max_concurrency={cfg.max_concurrency}, print_timeout={cfg.print_timeout}s)"
    )
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()


if __name__ == "__main__":
    main()
