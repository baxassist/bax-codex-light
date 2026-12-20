"""Параметры ответа из точного журнала Codex, без подстановки текущей модели.

SDK отдаёт ID хода и текст, но legacy history не содержит времени/модели элемента.
Путь берём только из проверенного thread/read. Сопоставляем по ID, не по тексту,
времени или порядку появления. Для несовместимых legacy ID оставляем поля пустыми.
"""

from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path
from uuid import uuid4


class ResponseMetadata:
    def __init__(self, thread: dict, codex_home: Path):
        self.thread_id = thread["id"]
        self.project = Path(thread["cwd"]).resolve()
        self.path: Path | None = None
        if thread.get("path"):
            candidate = Path(thread["path"])
            resolved = candidate.resolve()
            roots = [codex_home / "sessions", codex_home / "archived_sessions"]
            if candidate.is_absolute() and any(resolved.is_relative_to(root.resolve()) for root in roots):
                self.path = resolved
        self.offset = 0
        self.inode = None
        self.verified = False
        self.context: dict = {}
        self.by_id: dict[tuple[str, str, str], dict] = {}
        self.turns: dict[str, dict] = {}
        self.token_usage: dict = {}
        self.compactions: list[dict] = []
        self.last_read_ok = False

    def refresh(self) -> None:
        self.last_read_ok = False
        if not self.path:
            return
        fd = os.open(self.path, os.O_RDONLY | os.O_NOFOLLOW)
        with os.fdopen(fd, "rb") as file:
            stat = os.fstat(file.fileno())
            if stat.st_ino != self.inode or stat.st_size < self.offset:
                self.offset = 0
                self.inode = stat.st_ino
                self.verified = False
                self.context = {}
                self.by_id.clear()
                self.turns.clear()
                self.token_usage = {}
                self.compactions.clear()
            file.seek(self.offset)
            while line := file.readline(16 * 1024 * 1024):
                if not line.endswith(b"\n"):
                    # Незавершённую запись дочитаем при следующем событии.
                    break
                self.offset = file.tell()
                try:
                    row = json.loads(line)
                except (ValueError, UnicodeError):
                    continue
                self._record(row)
            self.last_read_ok = True

    def _record(self, row: dict) -> None:
        kind, payload = row.get("type"), row.get("payload")
        if not isinstance(payload, dict):
            return
        if kind == "session_meta":
            self.verified = payload.get("id") == self.thread_id and payload.get("cwd") == str(self.project)
            if not self.verified:
                raise ValueError("Журнал принадлежит другому разговору или проекту")
            return
        if not self.verified:
            return
        if kind == "compacted":
            try:
                date = datetime.fromisoformat(row["timestamp"].replace("Z", "+00:00"))
                if date.tzinfo is None:
                    return
                stamp = date.timestamp()
            except (ValueError, KeyError, TypeError):
                return
            self.compactions.append(
                {
                    "id": str(uuid4()),
                    "at": stamp,
                    "before": dict(self.token_usage) or None,
                    "after": None,
                }
            )
        elif kind == "turn_context":
            turn = payload.get("turn_id")
            if isinstance(turn, str) and turn and payload.get("cwd") == str(self.project):
                self.context = {"turn_id": turn}
                for field in ("model", "effort"):
                    value = payload.get(field)
                    if isinstance(value, str) and value:
                        self.context[field] = value
                self.turns[turn] = dict(self.context)
            else:
                self.context = {}
        elif kind == "event_msg" and payload.get("type") == "token_count":
            info = payload.get("info") or {}
            last = info.get("last_token_usage") or {}
            used, maximum = last.get("total_tokens"), info.get("model_context_window")
            if type(used) is int and used >= 0 and type(maximum) is int and maximum > 0:
                self.token_usage = {"used": used, "max": maximum, "model": self.context.get("model", "")}
                if self.compactions and self.compactions[-1]["after"] is None:
                    self.compactions[-1]["after"] = dict(self.token_usage)
        elif (
            kind == "response_item"
            and payload.get("type") == "message"
            and payload.get("role") in {"assistant", "user"}
        ):
            item_id = payload.get("id")
            if not isinstance(item_id, str) or not item_id:
                return
            role = payload["role"]
            if role == "assistant" and not self.context:
                return
            # ID пользователя однозначен в проверенном журнале даже до turn_context.
            metadata = (
                dict(self.context) if role == "assistant" else {"turn_id": self.context.get("turn_id", "")}
            )
            try:
                stamp = datetime.fromisoformat(row["timestamp"].replace("Z", "+00:00"))
                if stamp.tzinfo is not None:
                    metadata["created_at"] = stamp.timestamp()
            except (ValueError, KeyError, TypeError):
                pass
            self.by_id.setdefault((metadata["turn_id"], role, item_id), metadata)

    def decorate(self, entries: list[dict]) -> dict[tuple[str, str], dict]:
        self.refresh()
        result = {}
        for entry in entries:
            item, turn = entry["item"], entry["turnId"]
            item_id = item.get("id")
            if not isinstance(item_id, str) or not item_id:
                continue
            key = turn, item_id
            role = {"agentMessage": "assistant", "userMessage": "user"}.get(item.get("type"))
            if role:
                metadata = self.by_id.get((turn, role, item_id))
                if metadata is None and role == "user":
                    metadata = self.by_id.get(("", role, item_id))
                if metadata:
                    result[key] = dict(metadata)
            # В paginated API время элемента известно независимо от журнала.
            stamp = (
                (entry.get("startedAtMs") or entry.get("completedAtMs"))
                if item.get("type") == "userMessage"
                else (entry.get("completedAtMs") or entry.get("startedAtMs"))
            )
            if isinstance(stamp, (int, float)) and stamp > 0:
                result.setdefault(key, {})["created_at"] = stamp / 1000
        return result

    def live(self, item: dict, turn_id: str) -> dict:
        return self.decorate([{"item": item, "turnId": turn_id}]).get((turn_id, item.get("id")), {})
