"""
title: Antigravity CLI (Streaming)
id: antigravity_cli_pipe
description: Async streaming Open WebUI Pipe for Antigravity CLI (`agy`) with real-time token streaming, collapsible native tool workflow cards, live status updates, and zero UI event-loop blocking.
version: 2.6.0
license: MIT
"""

import asyncio
import base64
import glob
import hashlib
import json
import mimetypes
import os
import re
import time
import uuid

import httpx
from pydantic import BaseModel, Field
from starlette.responses import StreamingResponse

TOOL_LABELS_ZH = {
    "run_command": "执行命令",
    "read_file": "读取文件",
    "edit_file": "修改文件",
    "write_file": "写入文件",
    "write_to_file": "写入文件",
    "search_web": "联网搜索",
    "grep_search": "搜索代码",
    "find_by_name": "查找文件",
    "list_dir": "列出目录",
    "call_mcp_tool": "调用 MCP 工具",
    "invoke_subagent": "调度子代理",
    "define_subagent": "定义子代理",
    "manage_subagents": "管理子代理",
    "send_message": "发送代理消息",
    "manage_task": "管理后台任务",
    "update_steps": "更新任务进度",
    "run_workflow": "执行工作流",
    "schedule": "设置定时任务",
    "ask_question": "请求确认",
}

TOOL_LABELS_EN = {
    "run_command": "Running command",
    "read_file": "Reading file",
    "edit_file": "Editing file",
    "write_file": "Writing file",
    "write_to_file": "Writing file",
    "search_web": "Searching web",
    "grep_search": "Searching code",
    "find_by_name": "Finding files",
    "list_dir": "Listing directory",
    "call_mcp_tool": "Calling MCP tool",
    "invoke_subagent": "Invoking subagent",
    "define_subagent": "Defining subagent",
    "manage_subagents": "Managing subagents",
    "send_message": "Sending agent message",
    "manage_task": "Managing background task",
    "update_steps": "Updating progress",
    "run_workflow": "Running workflow",
    "schedule": "Scheduling task",
    "ask_question": "Asking question",
}


def _truncate(text: str, limit: int, lang: str = "zh") -> str:
    if not text or len(text) <= limit:
        return text
    suffix = f"\n...（已截断，共 {len(text)} 字符）" if lang == "zh" else f"\n... (truncated, {len(text)} chars total)"
    return text[:limit] + suffix


def _compact_params(params: dict, lang: str = "zh") -> dict:
    if not isinstance(params, dict):
        return {}
    out = {}
    for k, v in params.items():
        if isinstance(v, str) and len(v) > 1200:
            out[k] = _truncate(v, 1200, lang)
        elif isinstance(v, list) and len(v) > 30:
            out[k] = v[:30] + [f"... (+{len(v) - 30} items)"]
        else:
            out[k] = v
    return out


def _describe_tool(tool_name: str, params: dict, lang: str = "zh") -> str:
    labels = TOOL_LABELS_ZH if lang == "zh" else TOOL_LABELS_EN
    label = labels.get(tool_name, tool_name or ("执行工具" if lang == "zh" else "Running tool"))
    sep = "：" if lang == "zh" else ": "
    if not isinstance(params, dict):
        return f"正在{label}..." if lang == "zh" else f"{label}..."

    if tool_name == "run_command":
        summary = params.get("toolSummary") or ""
        cmd = (params.get("CommandLine") or "").strip().splitlines()[0] if params.get("CommandLine") else ""
        detail = summary or cmd
        return f"{label}{sep}{_truncate(detail, 60, lang)}" if detail else f"{label}..."

    if tool_name in ("read_file", "edit_file", "write_file", "write_to_file"):
        path = params.get("Path") or params.get("TargetFile") or ""
        name = os.path.basename(path) if path else ""
        return f"{label}{sep}{name}" if name else f"{label}..."

    if tool_name == "call_mcp_tool":
        srv = params.get("ServerName") or ""
        tn = params.get("ToolName") or ""
        target = f"{srv}/{tn}".strip("/")
        return f"{label}{sep}{target}" if target else f"{label}..."

    if tool_name == "search_web":
        q = params.get("query") or ""
        return f"{label}{sep}{_truncate(q, 50, lang)}" if q else f"{label}..."

    if tool_name == "invoke_subagent":
        role = params.get("Role") or params.get("TypeName") or ""
        return f"{label}{sep}{role}" if role else f"{label}..."

    if tool_name == "update_steps":
        steps = params.get("steps") or []
        if isinstance(steps, list) and steps:
            done = sum(1 for s in steps if isinstance(s, dict) and s.get("status") == "done")
            cur = next(
                (s.get("title") for s in steps if isinstance(s, dict) and s.get("status") == "in_progress"),
                "",
            )
            prefix = f"进度 {done}/{len(steps)}" if lang == "zh" else f"Progress {done}/{len(steps)}"
            return f"{prefix}{sep}{cur}" if cur else prefix

    return f"正在{label}..." if lang == "zh" else f"{label}..."


def _format_tool_output(tool_name: str, params: dict, output, error_obj, duration, lang: str = "zh") -> str:
    parts = []
    if tool_name == "update_steps" and isinstance(params, dict) and isinstance(params.get("steps"), list):
        icons = {"done": "✅", "in_progress": "🔄", "pending": "⏳", "skipped": "⏭️", "failed": "❌"}
        lines = [
            f"{icons.get(s.get('status', ''), '•')} {s.get('title', '')}"
            for s in params["steps"]
            if isinstance(s, dict)
        ]
        if lines:
            parts.append("\n".join(lines))

    if error_obj:
        if isinstance(error_obj, dict):
            et = error_obj.get("type") or "error"
            em = error_obj.get("message") or json.dumps(error_obj, ensure_ascii=False)
            parts.append(f"❌ {et}: {em}")
        else:
            parts.append(f"❌ {error_obj}")

    if output is not None:
        out_s = output if isinstance(output, str) else json.dumps(output, ensure_ascii=False)
        out_s = out_s.strip()
        if out_s and not (tool_name == "update_steps" and out_s == "OK"):
            parts.append(_truncate(out_s, 3500, lang))

    if not parts:
        if duration is not None:
            parts.append(f"已完成（{duration:.2f}s）" if lang == "zh" else f"Done ({duration:.2f}s)")
        else:
            parts.append("已完成" if lang == "zh" else "Done")
    elif duration is not None and duration >= 0.5:
        parts.append(f"\n（耗时 {duration:.1f}s）" if lang == "zh" else f"\n(took {duration:.1f}s)")

    return "\n".join(parts)


USAGE_COMMANDS = {"/usage", "/quota", "/额度", "查看额度", "额度"}
COMPACT_COMMANDS = {"//compact", "/agy-compact", "/agy compact", "/压缩"}


def _format_reset_time(iso_str: str, lang: str = "zh") -> str:
    if not iso_str:
        return "—"
    try:
        from datetime import datetime, timedelta, timezone

        s = iso_str.strip()
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        dt = datetime.fromisoformat(s)
        tz8 = timezone(timedelta(hours=8))
        local_dt = dt.astimezone(tz8) if lang == "zh" else dt.astimezone(timezone.utc)
        now = datetime.now(local_dt.tzinfo)
        diff = int((local_dt - now).total_seconds())
        if diff <= 0:
            rel = "即将刷新" if lang == "zh" else "soon"
        elif diff < 3600:
            mins = max(1, diff // 60)
            rel = f"{mins} 分钟后" if lang == "zh" else f"in {mins}m"
        elif diff < 86400:
            h, m = divmod(diff // 60, 60)
            rel = f"{h} 小时 {m} 分钟后" if lang == "zh" else f"in {h}h {m}m"
        else:
            d, rem = divmod(diff // 60, 1440)
            h = rem // 60
            rel = f"{d} 天 {h} 小时后" if lang == "zh" else f"in {d}d {h}h"
        tz_label = "CST" if lang == "zh" else "UTC"
        return f"{local_dt.strftime('%m-%d %H:%M')} {tz_label} ({rel})"
    except Exception:
        return iso_str


def _progress_bar(frac: float, width: int = 10) -> str:
    frac = max(0.0, min(1.0, float(frac)))
    filled = round(frac * width)
    return "█" * filled + "░" * (width - filled)


def _fmt_tokens(n: int) -> str:
    n = int(n or 0)
    if n >= 1_000_000:
        return f"{n / 1_000_000:.2f}M"
    if n >= 1_000:
        return f"{n / 1_000:.1f}k"
    return str(n)


def _extract_quota_summary(usage_data: dict, model: str = "") -> str:
    if not isinstance(usage_data, dict) or not usage_data.get("ok"):
        return ""
    groups = usage_data.get("groups") or []
    if not groups:
        return ""
    target = None
    m_low = (model or "").lower()
    for g in groups:
        gname = (g.get("name") or "").lower()
        if ("gemini" in m_low or not m_low) and "gemini" in gname:
            target = g
            break
    if target is None:
        target = groups[0]
    pct_5h = None
    pct_wk = None
    for b in target.get("buckets") or []:
        win = b.get("window")
        frac = b.get("remaining_fraction")
        if frac is None:
            continue
        pct = round(float(frac) * 100)
        if win == "5h":
            pct_5h = f"{pct}%"
        elif win == "weekly":
            pct_wk = f"{pct}%"
    parts = []
    if pct_5h is not None:
        parts.append(f"5h: {pct_5h}")
    if pct_wk is not None:
        parts.append(f"Weekly: {pct_wk}")
    return " · ".join(parts)


def _format_usage_markdown(data: dict, lang: str = "zh") -> str:
    if not data.get("ok"):
        prefix = "⚠️ 查询额度失败：" if lang == "zh" else "⚠️ Failed to query usage: "
        return prefix + str(data.get("error") or ("未知错误" if lang == "zh" else "Unknown error"))
    groups = data.get("groups") or []
    if not groups:
        raw = (data.get("response") or "").strip()
        return f"```\n{raw}\n```" if raw else ("（未返回额度信息）" if lang == "zh" else "(No usage data returned)")

    lines = ["### 📊 Antigravity 账号额度" if lang == "zh" else "### 📊 Antigravity Account Quota"]
    for grp in groups:
        if not isinstance(grp, dict):
            continue
        lines.append(f"\n**{grp.get('name') or 'Unknown'}**")
        if lang == "zh":
            lines.append("| 窗口 | 剩余额度 | 进度条 | 重置时间 |")
        else:
            lines.append("| Window | Remaining | Bar | Resets |")
        lines.append("| --- | ---: | --- | --- |")
        for b in grp.get("buckets") or []:
            if not isinstance(b, dict):
                continue
            win = b.get("window") or b.get("name") or ""
            if lang == "zh":
                win_label = {"5h": "5 小时额度", "weekly": "周额度"}.get(win, b.get("name") or win)
            else:
                win_label = {"5h": "5-Hour Limit", "weekly": "Weekly Limit"}.get(win, b.get("name") or win)
            frac = b.get("remaining_fraction")
            if frac is None:
                pct_str, bar = "—", "—"
            else:
                pct_str = f"{float(frac) * 100.0:.1f}%"
                bar = f"`{_progress_bar(frac)}`"
            reset = _format_reset_time(b.get("reset_time") or "", lang)
            lines.append(f"| {win_label} | {pct_str} | {bar} | {reset} |")

    dt = data.get("duration_seconds")
    if dt is not None:
        note = (
            f"\n> 查询耗时 {dt:.1f}s（输入 `/usage` 或 `/额度` 可随时刷新，不占用对话队列）"
            if lang == "zh"
            else f"\n> Queried in {dt:.1f}s (send `/usage` or `/quota` anytime; bypasses agent queue)"
        )
        lines.append(note)
    return "\n".join(lines)


MAX_ATTACHMENT_BYTES = 50 * 1024 * 1024
UPLOADS_DIR = "/app/backend/data/uploads"


def _read_openwebui_file(file_id: str, fallback_path: str = "", fallback_name: str = "") -> tuple[bytes, str, str] | None:
    path = fallback_path if (fallback_path and os.path.isfile(fallback_path)) else ""
    if not path and file_id:
        matches = glob.glob(os.path.join(UPLOADS_DIR, f"{file_id}_*"))
        if matches and os.path.isfile(matches[0]):
            path = matches[0]
    if not path and file_id:
        try:
            from open_webui.models.files import Files

            fobj = Files.get_file_by_id(file_id)
            if fobj and getattr(fobj, "path", None) and os.path.isfile(fobj.path):
                path = fobj.path
                if not fallback_name:
                    fallback_name = getattr(fobj, "filename", "") or ""
        except Exception:
            pass
    if not path or not os.path.isfile(path) or os.path.getsize(path) > MAX_ATTACHMENT_BYTES:
        return None
    with open(path, "rb") as f:
        raw = f.read()
    name = fallback_name or os.path.basename(path)
    if file_id and name.startswith(file_id + "_"):
        name = name[len(file_id) + 1 :]
    mime = mimetypes.guess_type(name)[0] or "application/octet-stream"
    return raw, name, mime


def _extract_attachments(messages, files_meta) -> list[dict]:
    attachments = []
    seen_hashes = set()

    def _add(raw: bytes, name: str, mime: str):
        if not raw or len(raw) > MAX_ATTACHMENT_BYTES:
            return
        digest = hashlib.sha256(raw).hexdigest()
        if digest in seen_hashes:
            return
        seen_hashes.add(digest)
        attachments.append(
            {
                "name": name or "attachment",
                "mime": mime or "application/octet-stream",
                "data_b64": base64.b64encode(raw).decode("ascii"),
            }
        )

    for m in reversed(messages or []):
        if m.get("role") != "user":
            continue
        c = m.get("content")
        if isinstance(c, list):
            for idx, part in enumerate(c):
                if not isinstance(part, dict):
                    continue
                ptype = part.get("type")
                url = ""
                if ptype == "image_url":
                    iu = part.get("image_url")
                    url = iu.get("url", "") if isinstance(iu, dict) else str(iu or "")
                elif ptype in ("file", "video_url", "audio_url"):
                    obj = part.get(ptype) or {}
                    url = obj.get("url", "") if isinstance(obj, dict) else str(obj or "")
                if not url:
                    continue
                if url.startswith("data:") and ";base64," in url:
                    head, b64 = url.split(";base64,", 1)
                    mime = head[5:].strip() or "image/png"
                    ext = mimetypes.guess_extension(mime) or ".bin"
                    try:
                        _add(base64.b64decode(b64, validate=False), f"image_{idx}{ext}", mime)
                    except Exception:
                        pass
                else:
                    m_fid = re.search(r"/files/([A-Za-z0-9_-]{8,64})", url)
                    if m_fid:
                        res = _read_openwebui_file(m_fid.group(1))
                        if res:
                            _add(*res)
        break

    for fitem in files_meta or []:
        if not isinstance(fitem, dict):
            continue
        fobj = fitem.get("file") if isinstance(fitem.get("file"), dict) else {}
        fid = str(fitem.get("id") or fobj.get("id") or "")
        fpath = str(fobj.get("path") or fitem.get("path") or "")
        fname = str(fitem.get("name") or fobj.get("filename") or "")
        if not fid and fitem.get("url"):
            m_fid = re.search(r"/files/([A-Za-z0-9_-]{8,64})", str(fitem.get("url")))
            if m_fid:
                fid = m_fid.group(1)
        if fid or fpath:
            res = _read_openwebui_file(fid, fpath, fname)
            if res:
                raw, rname, rmime = res
                meta_mime = (fobj.get("meta") or {}).get("content_type") if isinstance(fobj.get("meta"), dict) else ""
                _add(raw, rname, meta_mime or rmime)
        elif isinstance(fitem.get("url"), str) and fitem["url"].startswith("data:") and ";base64," in fitem["url"]:
            head, b64 = fitem["url"].split(";base64,", 1)
            mime = head[5:].strip() or "application/octet-stream"
            ext = mimetypes.guess_extension(mime) or ".bin"
            try:
                _add(base64.b64decode(b64, validate=False), fname or f"upload{ext}", mime)
            except Exception:
                pass

    return attachments


class Pipe:
    class Valves(BaseModel):
        base_url: str = Field(
            default="http://host.docker.internal:8771",
            description="URL of the openwebui-antigravity-bridge service",
        )
        api_key: str = Field(
            default="",
            description="Bearer token matching AGY_BRIDGE_TOKEN on the bridge",
        )
        models: str = Field(
            default="gemini-4-hydrogen,gemini-4-neon",
            description="Comma-separated list of Antigravity CLI model IDs to expose",
        )
        timeout: int = Field(
            default=0,
            description="Inactivity timeout in seconds (0 = unlimited while workflow is actively streaming)",
        )
        show_workflow: bool = Field(
            default=True,
            description="Show collapsible native tool-call workflow cards in chat",
        )
        show_quota_in_status: bool = Field(
            default=True,
            description="Show conversation context tokens and 5h/weekly quota in the final status bar",
        )
        ui_language: str = Field(
            default="en",
            description="Status bar & workflow language: 'en' or 'zh'",
        )

    def __init__(self):
        self.type = "pipe"
        self.id = "antigravity_cli_pipe"
        self.name = "Antigravity"
        self.valves = self.Valves()

    def _model_list(self) -> list[str]:
        items = [m.strip() for m in (self.valves.models or "").split(",") if m.strip()]
        return items or ["gemini-4-hydrogen", "gemini-4-neon"]

    def pipes(self):
        return [{"id": m, "name": f" {m}"} for m in self._model_list()]

    @staticmethod
    def _user_text(messages) -> str:
        for m in reversed(messages or []):
            if m.get("role") != "user":
                continue
            c = m.get("content")
            if isinstance(c, str):
                return c
            if isinstance(c, list):
                return "".join(p.get("text", "") for p in c if isinstance(p, dict))
        return ""

    def _resolve_model(self, raw_model: str) -> str:
        allowed = self._model_list()
        if raw_model in allowed:
            return raw_model
        if "." in raw_model:
            suffix = raw_model.split(".", 1)[1]
            if suffix in allowed:
                return suffix
        for candidate in allowed:
            if candidate in raw_model:
                return candidate
        return allowed[0]

    def _headers(self, accept_sse: bool = False) -> dict:
        h = {}
        if self.valves.api_key:
            h["Authorization"] = f"Bearer {self.valves.api_key}"
        if accept_sse:
            h["Accept"] = "text/event-stream"
        return h

    async def pipe(
        self,
        body: dict,
        __metadata__: dict = None,
        __event_emitter__=None,
        __task__=None,
        __files__: list = None,
    ):
        body = body or {}
        meta = body.get("metadata") or {}
        chat_id = str(
            (__metadata__ or {}).get("chat_id")
            or meta.get("chat_id")
            or meta.get("chatId")
            or ""
        )

        # Skip Open WebUI background tasks (title/tag/follow-up generation)
        if __task__:
            return ""
        text = self._user_text(body.get("messages"))
        if text.lstrip().startswith("### Task:"):
            return ""
        files_meta = __files__ if __files__ is not None else (meta.get("files") or [])
        attachments = _extract_attachments(body.get("messages"), files_meta)
        if not text.strip() and not attachments:
            return "（没有收到用户消息）" if self.valves.ui_language == "zh" else "(Empty user message)"

        if text.strip().lower() in USAGE_COMMANDS:
            if not body.get("stream", False):
                return await self._fetch_usage_markdown()
            return StreamingResponse(
                self._stream_usage(__event_emitter__),
                media_type="text/event-stream",
                headers={
                    "Cache-Control": "no-cache, no-transform",
                    "X-Accel-Buffering": "no",
                },
            )

        stripped = text.strip()
        low = stripped.lower()
        if low in COMPACT_COMMANDS:
            text = "/compact"
        elif stripped.startswith("//") and len(stripped) > 2 and not stripped.startswith("///"):
            # Universal passthrough: `//<cmd>` -> `/<cmd>` bypasses Open WebUI's frontend slash interception.
            text = stripped[1:]
        elif low.startswith("/agy ") and len(stripped) > 5:
            arg = stripped[5:].strip()
            text = arg if arg.startswith("/") else "/" + arg
        elif low.startswith("/agy-") and len(stripped) > 5:
            text = "/" + stripped[5:].strip()

        model = self._resolve_model(str(body.get("model") or ""))
        payload = {"prompt": text, "model": model, "chat_id": chat_id, "attachments": attachments}

        if not body.get("stream", False):
            return await self._call_non_stream(payload)

        return StreamingResponse(
            self._stream_responses_api(payload, __event_emitter__),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache, no-transform",
                "X-Accel-Buffering": "no",
            },
        )

    async def _fetch_usage_json(self, timeout_sec: float = 25.0) -> dict:
        url = self.valves.base_url.rstrip("/") + "/usage"
        timeout = httpx.Timeout(connect=5.0, read=timeout_sec, write=5.0, pool=5.0)
        try:
            async with httpx.AsyncClient(timeout=timeout) as client:
                r = await client.get(url, headers=self._headers())
                if r.status_code != 200:
                    return {"ok": False}
                return r.json()
        except Exception:  # noqa: BLE001
            return {"ok": False}

    async def _fetch_usage_markdown(self) -> str:
        lang = "en" if (self.valves.ui_language or "").lower().startswith("en") else "zh"
        url = self.valves.base_url.rstrip("/") + "/usage?refresh=1"
        timeout = httpx.Timeout(connect=10.0, read=35.0, write=10.0, pool=10.0)
        try:
            async with httpx.AsyncClient(timeout=timeout) as client:
                r = await client.get(url, headers=self._headers())
                if r.status_code == 404:
                    return "⚠️ Bridge does not support `/usage` yet (requires v2.2+)."
                data = r.json()
        except Exception as e:  # noqa: BLE001
            return f"⚠️ Failed to query usage: {type(e).__name__}: {e}"
        return _format_usage_markdown(data, lang)

    async def _stream_usage(self, event_emitter):
        lang = "en" if (self.valves.ui_language or "").lower().startswith("en") else "zh"

        def sse(obj: dict) -> str:
            return "data: " + json.dumps(obj, ensure_ascii=False) + "\n\n"

        async def emit_status(desc: str, done: bool = False):
            if not event_emitter:
                return
            try:
                await event_emitter({"type": "status", "data": {"description": desc, "done": done, "hidden": False}})
            except Exception:
                pass

        await emit_status("正在查询 Antigravity 额度..." if lang == "zh" else "Querying Antigravity quota...", done=False)
        md = await self._fetch_usage_markdown()
        msg_id = f"msg_{uuid.uuid4().hex[:12]}"
        yield sse({
            "type": "response.output_item.added",
            "output_index": 0,
            "item": {"type": "message", "id": msg_id, "role": "assistant", "status": "in_progress", "content": [{"type": "output_text", "text": ""}]},
        })
        yield sse({"type": "response.output_text.delta", "item_id": msg_id, "output_index": 0, "content_index": 0, "delta": md})
        yield sse({
            "type": "response.output_item.done",
            "output_index": 0,
            "item": {"type": "message", "id": msg_id, "role": "assistant", "status": "completed", "content": [{"type": "output_text", "text": md}]},
        })
        yield sse({"type": "response.completed", "response": {"status": "completed"}})
        await emit_status("额度查询完成" if lang == "zh" else "Quota check complete", done=True)
        yield "data: [DONE]\n\n"

    async def _call_non_stream(self, payload: dict) -> str:
        url = self.valves.base_url.rstrip("/") + "/chat"
        read_to = float(self.valves.timeout) if self.valves.timeout > 0 else 7200.0
        timeout = httpx.Timeout(connect=15.0, read=read_to, write=30.0, pool=15.0)
        try:
            async with httpx.AsyncClient(timeout=timeout) as client:
                r = await client.post(url, json=payload, headers=self._headers())
                data = r.json()
        except Exception as e:  # noqa: BLE001
            return f"⚠️ Bridge unreachable: {type(e).__name__}: {e}"

        if data.get("ok"):
            return data.get("response") or "(No text returned)"
        if data.get("busy"):
            return "⏳ " + (data.get("error") or "Antigravity is busy, please retry later.")
        return "⚠️ " + (data.get("error") or "Antigravity call failed.")

    async def _stream_responses_api(self, payload: dict, event_emitter):
        lang = "en" if (self.valves.ui_language or "").lower().startswith("en") else "zh"
        t = (lambda zh, en: en if lang == "en" else zh)

        base = self.valves.base_url.rstrip("/")
        stream_url = base + "/chat/stream"
        headers = self._headers(accept_sse=True)
        # Bridge emits heartbeats every 5s, so read=120s detects dead sockets without killing long runs
        http_timeout = httpx.Timeout(connect=15.0, read=120.0, write=30.0, pool=15.0)
        started = time.monotonic()
        max_total = float(self.valves.timeout)
        show_wf = bool(self.valves.show_workflow)

        output_index = 0
        active_msg_idx = None
        active_msg_id = None
        active_msg_text = ""
        open_tools = {}
        streamed_any_text = False
        tool_count = 0
        max_ctx_tokens = 0
        last_status = ""
        last_step_desc = ""

        def sse(obj: dict) -> str:
            return "data: " + json.dumps(obj, ensure_ascii=False) + "\n\n"

        async def emit_status(desc: str, done: bool = False):
            nonlocal last_status
            if not event_emitter:
                return
            if not done and desc == last_status:
                return
            last_status = desc
            try:
                await event_emitter(
                    {"type": "status", "data": {"description": desc, "done": done, "hidden": False}}
                )
            except Exception:
                pass

        def close_active_message() -> list[str]:
            nonlocal active_msg_idx, active_msg_id, active_msg_text
            if active_msg_idx is None:
                return []
            ev = sse(
                {
                    "type": "response.output_item.done",
                    "output_index": active_msg_idx,
                    "item": {
                        "type": "message",
                        "id": active_msg_id,
                        "role": "assistant",
                        "status": "completed",
                        "content": [{"type": "output_text", "text": active_msg_text}],
                    },
                }
            )
            active_msg_idx = None
            active_msg_id = None
            active_msg_text = ""
            return [ev]

        def emit_text(delta: str) -> list[str]:
            nonlocal output_index, active_msg_idx, active_msg_id, active_msg_text, streamed_any_text
            if not delta:
                return []
            chunks = []
            if active_msg_idx is None:
                active_msg_idx = output_index
                output_index += 1
                active_msg_id = f"msg_{uuid.uuid4().hex[:12]}"
                active_msg_text = ""
                chunks.append(
                    sse(
                        {
                            "type": "response.output_item.added",
                            "output_index": active_msg_idx,
                            "item": {
                                "type": "message",
                                "id": active_msg_id,
                                "role": "assistant",
                                "status": "in_progress",
                                "content": [{"type": "output_text", "text": ""}],
                            },
                        }
                    )
                )
            active_msg_text += delta
            streamed_any_text = True
            chunks.append(
                sse(
                    {
                        "type": "response.output_text.delta",
                        "item_id": active_msg_id,
                        "output_index": active_msg_idx,
                        "content_index": 0,
                        "delta": delta,
                    }
                )
            )
            return chunks

        def start_tool_card(step_key, tool_name: str, params: dict) -> list[str]:
            nonlocal output_index
            if not show_wf or step_key in open_tools:
                return []
            chunks = close_active_message()
            call_id = f"fc_{uuid.uuid4().hex[:12]}"
            fc_idx = output_index
            output_index += 1
            args_str = json.dumps(_compact_params(params, lang), ensure_ascii=False)
            open_tools[step_key] = {
                "call_id": call_id,
                "fc_idx": fc_idx,
                "name": tool_name or "tool",
                "args_str": args_str,
            }
            chunks.append(
                sse(
                    {
                        "type": "response.output_item.added",
                        "output_index": fc_idx,
                        "item": {
                            "type": "function_call",
                            "id": call_id,
                            "call_id": call_id,
                            "name": tool_name or "tool",
                            "arguments": args_str,
                            "status": "in_progress",
                        },
                    }
                )
            )
            return chunks

        def finish_tool_card(step_key, tool_name: str, params: dict, output_val, error_obj, duration) -> list[str]:
            nonlocal output_index, tool_count
            tool_count += 1
            if not show_wf:
                return []
            chunks = []
            if step_key not in open_tools:
                chunks.extend(start_tool_card(step_key, tool_name, params))
            info = open_tools.pop(step_key, None)
            if not info:
                return chunks

            args_str = info["args_str"]
            if params and args_str == "{}":
                args_str = json.dumps(_compact_params(params, lang), ensure_ascii=False)

            chunks.append(
                sse(
                    {
                        "type": "response.output_item.done",
                        "output_index": info["fc_idx"],
                        "item": {
                            "type": "function_call",
                            "id": info["call_id"],
                            "call_id": info["call_id"],
                            "name": info["name"],
                            "arguments": args_str,
                            "status": "completed",
                        },
                    }
                )
            )

            out_text = _format_tool_output(info["name"], params, output_val, error_obj, duration, lang)
            fco_idx = output_index
            output_index += 1
            fco_id = f"fco_{uuid.uuid4().hex[:12]}"
            fco_status = "failed" if error_obj else "completed"
            fco_item = {
                "type": "function_call_output",
                "id": fco_id,
                "call_id": info["call_id"],
                "output": [{"type": "input_text", "text": out_text}],
                "status": fco_status,
            }
            chunks.append(sse({"type": "response.output_item.added", "output_index": fco_idx, "item": fco_item}))
            chunks.append(sse({"type": "response.output_item.done", "output_index": fco_idx, "item": fco_item}))
            return chunks

        def flush_open_tools(reason: str) -> list[str]:
            nonlocal output_index
            chunks = []
            for key in list(open_tools.keys()):
                info = open_tools.pop(key)
                chunks.append(
                    sse(
                        {
                            "type": "response.output_item.done",
                            "output_index": info["fc_idx"],
                            "item": {
                                "type": "function_call",
                                "id": info["call_id"],
                                "call_id": info["call_id"],
                                "name": info["name"],
                                "arguments": info["args_str"],
                                "status": "completed",
                            },
                        }
                    )
                )
                fco_idx = output_index
                output_index += 1
                fco_id = f"fco_{uuid.uuid4().hex[:12]}"
                fco_item = {
                    "type": "function_call_output",
                    "id": fco_id,
                    "call_id": info["call_id"],
                    "output": [{"type": "input_text", "text": reason}],
                    "status": "completed",
                }
                chunks.append(sse({"type": "response.output_item.added", "output_index": fco_idx, "item": fco_item}))
                chunks.append(sse({"type": "response.output_item.done", "output_index": fco_idx, "item": fco_item}))
            return chunks

        await emit_status(t("正在连接 Antigravity...", "Connecting to Antigravity..."), done=False)
        finished_normally = False

        try:
            async with httpx.AsyncClient(timeout=http_timeout) as client:
                async with client.stream("POST", stream_url, json=payload, headers=headers) as resp:
                    if resp.status_code == 404:
                        await emit_status(t("桥接不支持流式接口，正在回退等待...", "Falling back to non-streaming /chat..."), done=False)
                        fallback_text = await self._call_non_stream(payload)
                        for ch in emit_text(fallback_text):
                            yield ch
                        for ch in close_active_message():
                            yield ch
                        yield sse({"type": "response.completed", "response": {"status": "completed"}})
                        await emit_status(t("已完成", "Done"), done=True)
                        finished_normally = True
                        return

                    if resp.status_code != 200:
                        raw = (await resp.aread()).decode("utf-8", "replace")[:400]
                        for ch in emit_text(f"⚠️ Bridge returned HTTP {resp.status_code}: {raw}"):
                            yield ch
                        for ch in close_active_message():
                            yield ch
                        yield sse({"type": "response.completed", "response": {"status": "completed"}})
                        await emit_status(t("调用失败", "Request failed"), done=True)
                        finished_normally = True
                        return

                    last_activity = time.monotonic()
                    async for raw_line in resp.aiter_lines():
                        if max_total > 0 and (time.monotonic() - last_activity > max_total):
                            raise TimeoutError(f"Idle timeout exceeded ({int(max_total)}s)")
                        last_activity = time.monotonic()

                        line = raw_line.strip()
                        if not line or line.startswith(":") or not line.startswith("data:"):
                            continue

                        data_str = line[5:].strip()
                        if data_str == "[DONE]":
                            break
                        try:
                            ev = json.loads(data_str)
                        except json.JSONDecodeError:
                            continue
                        if not isinstance(ev, dict):
                            continue

                        ev_type = ev.get("event")

                        if ev_type == "bridge_status":
                            phase = ev.get("phase")
                            if phase == "queued":
                                msg = (
                                    t("正在续接上次会话（排队中）...", "Resuming session (queued)...")
                                    if ev.get("resuming")
                                    else t("正在排队等待空闲...", "Queued, waiting for slot...")
                                )
                                last_step_desc = msg
                                await emit_status(msg, done=False)
                            elif phase == "starting":
                                msg = t("会话已启动，正在初始化...", "Session started, initializing...")
                                last_step_desc = msg
                                await emit_status(msg, done=False)
                            continue

                        if ev_type == "heartbeat":
                            elapsed = int(ev.get("elapsed") or (time.monotonic() - started))
                            phase = ev.get("phase")
                            if phase == "queued":
                                await emit_status(
                                    t(f"排队等待其他任务结束（已等待 {elapsed}s）...", f"Queued ({elapsed}s)..."),
                                    done=False,
                                )
                            elif last_step_desc:
                                await emit_status(
                                    t(f"{last_step_desc}（已运行 {elapsed}s）", f"{last_step_desc} ({elapsed}s)"),
                                    done=False,
                                )
                            else:
                                await emit_status(
                                    t(f"正在思考/执行中（已运行 {elapsed}s）...", f"Working ({elapsed}s)..."),
                                    done=False,
                                )
                            yield ": heartbeat\n\n"
                            continue

                        if ev_type == "init":
                            last_step_desc = t("正在分析任务", "Analyzing task")
                            await emit_status(t("会话已就绪，正在分析任务...", "Session ready, analyzing task..."), done=False)
                            continue

                        if ev_type == "step_update":
                            su = ev.get("step_update") or {}
                            step_idx = su.get("step_index")
                            state = (su.get("state") or "").upper()
                            step_type = su.get("step_type") or ""
                            tool_name = su.get("tool_name") or ""
                            tool_info = su.get("tool_info") or {}
                            subagent_info = su.get("subagent_info") or {}
                            text_delta = su.get("text_delta") or ""
                            duration = su.get("duration_seconds")
                            su_usage = su.get("usage") or {}
                            if isinstance(su_usage, dict):
                                step_ctx = (
                                    int(su_usage.get("input_tokens") or 0)
                                    + int(su_usage.get("cache_read_tokens") or 0)
                                    + int(su_usage.get("output_tokens") or 0)
                                )
                                if step_ctx > max_ctx_tokens:
                                    max_ctx_tokens = step_ctx

                            if step_type == "tool" or tool_name or tool_info:
                                tname = tool_name or tool_info.get("name") or "tool"
                                params = tool_info.get("parameters") or {}
                                step_key = f"tool_{step_idx}_{tname}"
                                if state == "DONE":
                                    for ch in finish_tool_card(
                                        step_key,
                                        tname,
                                        params,
                                        tool_info.get("output"),
                                        tool_info.get("error"),
                                        duration,
                                    ):
                                        yield ch
                                    labels = TOOL_LABELS_ZH if lang == "zh" else TOOL_LABELS_EN
                                    last_step_desc = t(
                                        f"已完成{labels.get(tname, tname)}，继续分析中",
                                        f"Finished {tname}, continuing",
                                    )
                                    await emit_status(last_step_desc + "...", done=False)
                                else:
                                    desc = _describe_tool(tname, params, lang)
                                    last_step_desc = desc
                                    await emit_status(desc, done=False)
                                    for ch in start_tool_card(step_key, tname, params):
                                        yield ch

                            elif subagent_info:
                                subs = subagent_info.get("subagents") or []
                                step_key = f"subagent_{step_idx}"
                                roles = [s.get("role") or s.get("type_name") or "subagent" for s in subs if isinstance(s, dict)]
                                params = {"subagents": roles}
                                if state == "DONE":
                                    for ch in finish_tool_card(
                                        step_key,
                                        "invoke_subagent",
                                        params,
                                        t(f"子代理完成：{', '.join(roles)}", f"Subagents finished: {', '.join(roles)}"),
                                        None,
                                        duration,
                                    ):
                                        yield ch
                                else:
                                    desc = t(f"调度子代理：{', '.join(roles)}", f"Running subagents: {', '.join(roles)}") if roles else t("调度子代理...", "Running subagent...")
                                    last_step_desc = desc
                                    await emit_status(desc, done=False)
                                    for ch in start_tool_card(step_key, "invoke_subagent", params):
                                        yield ch

                            if text_delta:
                                last_step_desc = t("正在输出回复", "Streaming response")
                                await emit_status(t("正在生成回复...", "Streaming response..."), done=False)
                                for ch in emit_text(str(text_delta)):
                                    yield ch
                            continue

                        if ev_type == "bridge_done":
                            for ch in flush_open_tools(t("（步骤已结束）", "(Step ended)")):
                                yield ch
                            ok = bool(ev.get("ok"))
                            dt = float(ev.get("duration_seconds") or (time.monotonic() - started))
                            usage = ev.get("usage") or {}

                            if ok:
                                resp_text = (ev.get("response") or "").strip()
                                p_cmd = (payload.get("prompt") or "").strip()
                                if not streamed_any_text and p_cmd == "/compact":
                                    for ch in emit_text(
                                        t(
                                            "✅ 已执行 `/compact`：agy 会话上下文已压缩（已生成 Checkpoint 摘要）。",
                                            "✅ Executed `/compact`: Antigravity conversation context compacted (checkpoint created).",
                                        )
                                    ):
                                        yield ch
                                elif not streamed_any_text and not resp_text and p_cmd.startswith("/"):
                                    cmd_name = p_cmd.split()[0]
                                    for ch in emit_text(
                                        t(
                                            f"✅ 已向 agy 发送并执行 `{cmd_name}`（无额外文本输出）。",
                                            f"✅ Executed `{cmd_name}` on Antigravity (no text output).",
                                        )
                                    ):
                                        yield ch
                                elif not streamed_any_text and resp_text:
                                    for ch in emit_text(resp_text):
                                        yield ch
                                elif not streamed_any_text:
                                    for ch in emit_text(t("（agy 没有返回文本）", "(agy returned no text)")):
                                        yield ch
                                for ch in close_active_message():
                                    yield ch
                                done_resp = {"status": "completed"}
                                if usage:
                                    done_resp["usage"] = usage
                                yield sse({"type": "response.completed", "response": done_resp})
                                if self.valves.show_quota_in_status:
                                    ctx_tokens = max_ctx_tokens
                                    if ctx_tokens <= 0 and isinstance(usage, dict):
                                        ctx_tokens = int(usage.get("total_tokens") or 0) + int(
                                            usage.get("cache_read_tokens") or 0
                                        )
                                    quota_data = await self._fetch_usage_json(timeout_sec=25.0)
                                    quota_str = _extract_quota_summary(quota_data, payload.get("model") or "")
                                    status_parts = [f"Context: {_fmt_tokens(ctx_tokens)} tokens"]
                                    if quota_str:
                                        status_parts.append(quota_str)
                                    await emit_status(" · ".join(status_parts), done=True)
                                else:
                                    if tool_count > 0:
                                        summary = t(
                                            f"已完成（耗时 {dt:.1f}s，执行 {tool_count} 个步骤）",
                                            f"Done ({dt:.1f}s, {tool_count} tool steps)",
                                        )
                                    else:
                                        summary = t(f"已完成（耗时 {dt:.1f}s）", f"Done ({dt:.1f}s)")
                                    await emit_status(summary, done=True)
                            else:
                                err_msg = ev.get("error") or t("agy 调用失败", "agy call failed")
                                prefix = "⏳ " if ev.get("busy") else "⚠️ "
                                if streamed_any_text:
                                    prefix = "\n\n" + prefix
                                for ch in emit_text(prefix + err_msg):
                                    yield ch
                                for ch in close_active_message():
                                    yield ch
                                yield sse({"type": "response.completed", "response": {"status": "completed"}})
                                await emit_status(
                                    t("队列繁忙" if ev.get("busy") else "执行未完全成功", "Busy" if ev.get("busy") else "Incomplete"),
                                    done=True,
                                )

                            finished_normally = True
                            break

            if not finished_normally:
                for ch in flush_open_tools(t("（连接提前结束）", "(Stream ended early)")):
                    yield ch
                if not streamed_any_text:
                    for ch in emit_text(t("⚠️ 流式连接提前结束，未收到最终结果", "⚠️ Stream ended before final result")):
                        yield ch
                for ch in close_active_message():
                    yield ch
                yield sse({"type": "response.completed", "response": {"status": "completed"}})
                await emit_status(t("连接已结束", "Stream closed"), done=True)

        except asyncio.CancelledError:
            await emit_status(t("已停止生成", "Cancelled"), done=True)
            raise
        except Exception as e:  # noqa: BLE001
            for ch in flush_open_tools(t(f"（中断：{type(e).__name__}）", f"(Interrupted: {type(e).__name__})")):
                yield ch
            prefix = "\n\n⚠️ " if streamed_any_text else "⚠️ "
            for ch in emit_text(f"{prefix}Bridge connection error: {type(e).__name__}: {e}"):
                yield ch
            for ch in close_active_message():
                yield ch
            yield sse({"type": "response.completed", "response": {"status": "completed"}})
            await emit_status(t("连接异常", "Connection error"), done=True)
        finally:
            yield "data: [DONE]\n\n"
