"""Один MCP-процесс, один существующий разговор Codex, одна регистрация Бакса."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import time
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from uuid import UUID, uuid4

from . import __version__, attachments, files, images, output_images
from .approvals import permission_details, permission_profile, remember_approval
from .appserver import AccountUnavailable, AppServer, RPCError, RPCRejected
from .connection import Relay, network_error
from .errors import failure_fields, safe_message
from .history import History, message_id, message_key, render, stopped_entry, submission_key
from .history_page import HistoryPage
from .preferences import Preferences
from .registry import Registration, Registry
from .session_view import SessionView, validate_answer
from .tracing import command_context, valid_parent

log = logging.getLogger(__name__)
SUPPORTS = ["subscribe", "run", "answer", "history", "files.list", "files.read", "power.get", "power.set"]
SUPPORTS.append("attachments")
SUPPORTS.extend(["history.done", "history.fast.v1", "session.view"])


@dataclass
class Submission:
    text: str
    error: str = ""
    # Поздний ответ на async-вопрос не вмешивается в другой уже активный ход.
    steer_allowed: bool = True
    after_turn: str | None = None
    request_id: str | None = None
    delivery: str = "unknown"
    images: list[dict] = field(default_factory=list)
    image_count: int = 0
    accepted_text: str | None = None
    voice_job_id: str | None = None
    traceparent: str | None = None
    answer_question_ids: list[str] = field(default_factory=list)
    created_at: float | None = field(default_factory=time.time)
    account_scope: str | None = None

    @property
    def preview(self) -> str:
        return images.preview(self.text, self.image_count)


class Bridge:
    def __init__(
        self, project: Path | None, registry: Registry, thread_id: str = "", endpoint: str | None = None
    ):
        self.project = project.resolve() if project else None
        self.registry = registry
        self.preferences = Preferences(registry.path.with_name(f"{registry.path.stem}-settings.json"))
        self.power_error = ""
        self.thread_id = thread_id
        self.endpoint = endpoint
        self.app: AppServer | None = None
        self.relay: Relay | None = None
        self.history: History | None = None
        self.state = "offline"
        self.codex_status = "notLoaded"
        self.error = ""
        self.error_code = ""
        self.last_failure: dict | None = None
        self.failures: dict[str, dict] = {}
        self.history_turns: set[str] = set()
        self.project_ready = asyncio.Event()
        self.questions: dict[str, dict] = {}
        self.requests: dict[int | str, dict] = {}
        self.queue: deque[tuple[str, str]] = deque(maxlen=10)
        # До появления настоящей userMessage в Codex эхо не является историей.
        self.outbox: dict[str, Submission] = {}
        self.turn_traces: dict[str, str] = {}
        self.delivery_receipts: dict[str, dict] = {}
        self.turn_id = ""
        # Только начатый ход текущего потока событий, не снимок при attach.
        self.pending_completion: str | None = None
        self.streamed: set[tuple[str, str]] = set()
        self.metadata_tasks: dict[tuple[str, str, str], asyncio.Task] = {}
        self.metadata_retry_delays = (0.05, 0.2, 0.75, 2.0, 5.0)
        self.metadata_stopped = False
        self.seen_async_questions: set[str] = set()
        self.task: asyncio.Task | None = None
        self.lock = asyncio.Lock()
        self.input_lock = asyncio.Lock()
        self.view = SessionView()

    def status(self, thread_id: str = "") -> dict:
        if thread_id and thread_id != self.thread_id:
            raise ValueError("Этот MCP принадлежит другому разговору")
        error = self.error or (self.relay.error if self.relay else "")
        error_code = self.error_code or (self.relay.error_code if self.relay else "")
        needs_registration = False
        try:
            needs_registration = bool(self.project and not self.registry.get(self.project))
        except (OSError, ValueError, TypeError):
            error = (
                "Не удалось прочитать сохранённую регистрацию Бакса. Проверьте доступ к файлу регистрации."
            )
            error_code = "registration_unavailable"
        return {
            "plugin_version": __version__,
            "project": str(self.project) if self.project else None,
            "thread_id": self.thread_id or None,
            "state": self.state,
            "connected": bool(self.relay and self.relay.connected),
            "queued": len(self.queue),
            "unconfirmed": len(self.outbox),
            "delivery_errors": sum(bool(item.error) for item in self.outbox.values()),
            "pending_questions": len(self.questions),
            "async_questions": self.async_question_details(),
            "error": error,
            "error_code": error_code,
            "keep_awake": self.power_settings() if self.relay else None,
            "relay_connection": {
                "last_connected_at": self.relay.last_connected_at,
                "last_disconnected_at": self.relay.last_disconnected_at,
                "last_close_code": self.relay.last_close_code,
                "last_close_reason": self.relay.last_close_reason,
                "next_retry_seconds": self.relay.retry_delay,
            }
            if self.relay
            else None,
            "approvals": self.app.approvals if self.app else None,
            "needs_thread": not bool(self.thread_id),
            "needs_registration": needs_registration,
        }

    async def start(self) -> None:
        # MCP и его инструменты запускаются сразу; сокет Codex проверяется в фоне.
        if self.task is not None and self.task.done():
            self.task = None
        if self.thread_id and self.task is None:
            self.metadata_stopped = False
            self.task = asyncio.create_task(self._run(), name="bax-bridge")

    async def bind(self, thread_id: str) -> dict:
        async with self.lock:
            if not thread_id.strip():
                raise ValueError("Нужен точный CODEX_THREAD_ID")
            if self.thread_id:
                if thread_id != self.thread_id:
                    raise ValueError("Мост уже привязан к другому разговору; перезапустите MCP")
                return self.status()
            self.thread_id = thread_id
            await self.start()
            # У attach можно кратко дождаться метаданных, не задерживая запуск MCP.
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.project_ready.wait(), 2)
            return self.status()

    async def connect(self, key: str, server: str = "wss://relay.baxassist.com/agent") -> dict:
        async with self.lock:
            if not self.thread_id or self.project is None:
                detail = self.error or "Сначала вызовите bax_attach с точным CODEX_THREAD_ID этого разговора"
                raise ValueError(f"Папка разговора ещё не подтверждена. {detail}")
            registration = Registration.from_key(key, server)
            previous = self.registry.get(self.project)
            if previous and previous.agent != registration.agent:
                raise ValueError("Проект подключён к другому агенту. Существующая регистрация сохранена")
            changed = previous and (
                previous.key_id != registration.key_id
                or previous.secret != registration.secret
                or previous.server != registration.server
            )
            self.registry.put(self.project, registration)
            if changed and self.task is not None:
                self.task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self.task
                self.task = None
            if self.task is not None and self.task.done():
                self.task = None
            await self.start()
            return self.status()

    async def _run(self) -> None:
        attempt = 0
        while True:
            relay_task = None
            try:
                self.app = AppServer(self.endpoint)
                self.pending_completion = None
                await self.app.open(self.on_event)
                with contextlib.suppress(AccountUnavailable):
                    await self.app.account_scope()
                thread = await self.app.inspect(self.thread_id, self.project)
                self.project = await asyncio.to_thread(Path(thread["cwd"]).resolve)
                registration = self.registry.get(self.project)
                if not registration:
                    self.error = "Нет регистрации. Вставьте команду из Бакса и вызовите bax_connect"
                    self.error_code = "registration_missing"
                    return
                thread = await self.app.attach(self.thread_id, self.project)
                self._set_state(thread["status"])
                self.history = self.history or History(self.app, self.thread_id)
                self.history.app = self.app
                keep_awake = True
                try:
                    keep_awake = await asyncio.to_thread(
                        self.preferences.get, self.project, registration.agent
                    )
                    self.power_error = ""
                except (OSError, ValueError, TypeError):
                    self.power_error = (
                        "Не удалось прочитать настройки агента. Защита от сна включена по умолчанию. "
                        f"Проверьте файл {self.preferences.path}."
                    )
                self.relay = Relay(registration, self.project, self.thread_id, keep_awake=keep_awake)
                self.error = ""
                self.error_code = ""
                relay_task = asyncio.create_task(self.relay.run(self.on_ready, self.on_frame))
                self.project_ready.set()
                await self.app.closed.wait()
                raise RPCError("Сессия Codex отключилась")
            except Exception as error:
                self.state = "offline"
                if isinstance(error, PermissionError):
                    self.error_code = "codex_socket_permission_denied"
                    self.error = (
                        f"ОС запретила доступ к локальному сокету Codex: {self.app.endpoint}. "
                        "Запускайте MCP штатно из Codex. "
                        "Ручному запуску в песочнице нужно разрешение доступа."
                    )
                elif isinstance(error, (FileNotFoundError, ConnectionRefusedError)):
                    self.error_code = "codex_unavailable"
                    self.error = (
                        f"Локальный сервер Codex недоступен: {self.app.endpoint}. "
                        "Откройте Codex или перезапустите его; плагин повторит подключение."
                    )
                elif isinstance(error, RPCError):
                    self.error_code = "codex_rpc"
                    self.error = safe_message(error)
                else:
                    self.error_code, self.error = network_error(error, "локальному серверу Codex")
                self.project_ready.set()
                log.warning("%s (код: %s)", safe_message(self.error), self.error_code)
            finally:
                await self.cancel_metadata_tasks()
                self.questions.clear()
                self.requests.clear()
                if relay_task:
                    relay_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await relay_task
                if self.relay:
                    await self.relay.close()
                if self.app:
                    await self.app.close()
                self.project_ready.set()
            await asyncio.sleep(min(2**attempt, 30))
            attempt = min(attempt + 1, 5)

    def _set_state(self, status: dict) -> None:
        kind = status.get("type")
        self.codex_status = kind
        if kind == "active":
            flags = status.get("activeFlags", [])
            self.state = (
                "waiting" if any(f in flags for f in ["waitingOnApproval", "waitingOnUserInput"]) else "busy"
            )
        elif kind in {"idle", "systemError"}:
            self.state = "ready"
        else:
            self.state = "offline"

    async def send(self, frame_type: str, **fields) -> bool:
        await self.prepare_message(frame_type, fields)
        return await self._prepared(frame_type, **fields)

    async def _prepared(self, frame_type: str, **fields) -> bool:
        self.view.observe(frame_type, fields)
        if self.view.enabled and frame_type == "history.done":
            fields["view"] = self.make_view(force=True)
        sent = await self._send_raw(frame_type, **fields)
        if self.view.enabled and frame_type != "history.done":
            if snapshot := self.make_view():
                await self._send_raw("session.view", view=snapshot)
        return sent

    def make_view(self, *, force=False) -> dict | None:
        question = next(iter(self.questions.values()), None)
        return self.view.snapshot(
            state=self.state,
            question=question["card"] if question else None,
            supports=self.view_supports(),
            turn_id=self.turn_id,
            force=force,
        )

    def view_supports(self) -> list[str]:
        return SUPPORTS

    async def send_view(self, rid=None) -> None:
        if self.view.enabled:
            await self._send_raw(
                "session.view", view=self.make_view(force=True), **({"history_rid": rid} if rid else {})
            )

    async def _send_raw(self, frame_type: str, **fields) -> bool:
        if self.relay:
            return await self.relay.send(frame_type, session=self.thread_id, **fields)
        return False

    async def prepare_message(self, frame_type: str, fields: dict) -> None:
        if frame_type == "message" and fields.get("kind") == "assistant" and self.project:
            pictures = await asyncio.to_thread(
                output_images.collect, self.project, self.thread_id, fields.get("text", "")
            )
            if pictures:
                fields["images"] = pictures

    async def on_ready(self) -> None:
        await self.send("caps", mode="lite", supports=SUPPORTS, remember=True)
        await self.send("power.settings", **self.power_settings())
        await self.send("status", state=self.state)
        await self._drain()

    def power_settings(self) -> dict:
        if not self.relay:
            return {"enabled": True, "supported": False, "active": False, "error": self.power_error}
        return {
            **self.relay.sleep_guard.status(),
            "enabled": self.relay.keep_awake_enabled,
            "error": self.power_error or self.relay.sleep_guard.error,
        }

    async def set_power(self, frame: dict) -> None:
        error = ""
        try:
            enabled = frame.get("keep_awake")
            if type(enabled) is not bool:
                raise ValueError("Для защиты от сна нужен переключатель true или false")
            if not self.relay or not self.project:
                raise ValueError("Агент ещё не подключён; повторите после подключения")
            agent = self.relay.registration.agent
            if frame.get("agent", agent) != agent:
                raise ValueError("Настройки относятся к другому агенту")
            await asyncio.to_thread(self.preferences.put, self.project, agent, enabled)
            self.power_error = ""
            await self.relay.set_keep_awake(enabled)
        except (OSError, ValueError, TypeError) as failure:
            error = (
                str(failure)
                if isinstance(failure, ValueError)
                else (
                    "Не удалось сохранить настройку защиты от сна. "
                    f"Проверьте доступ к {self.preferences.path}. "
                    "Предыдущий выбор сохранён."
                )
            )
        settings = self.power_settings()
        await self.send(
            "power.settings", **{**settings, "error": error or settings["error"]}, rid=frame.get("rid")
        )

    async def confirm_submission(self, client_id: str) -> None:
        if submission := self.outbox.get(client_id):
            await self.confirm_answers(submission)
        submission = self.outbox.pop(client_id, None)
        if client_id in self.delivery_receipts:
            self.delivery_receipts[client_id]["state"] = "accepted"
            self.persist_delivery()
        if submission and submission.error:
            code = "delivery_rejected" if submission.delivery == "rejected" else "delivery_uncertain"
            rid = submission.request_id or client_id
            await self.send("error.resolved", error_id=f"run:{rid}:{code}", rid=rid, delivery="accepted")

    async def confirm_answers(self, submission: Submission) -> None:
        remaining = []
        for question_id in submission.answer_question_ids:
            if not await self.send("question.resolved", question_id=question_id, delivery="accepted"):
                remaining.append(question_id)
        submission.answer_question_ids = remaining

    async def send_history(self, before: int | None = None, limit: int = 50) -> HistoryPage:
        if not self.history:
            raise RPCError("Codex ещё не подключён")
        rows = await self.history.page(before, limit)
        self.history_turns = {row["turn_id"] for row in rows if row.get("turn_id")}
        for client_id in list(self.outbox):
            if client_id in self.history.recorded:
                await self.confirm_submission(client_id)
        if before is None:
            for client_id, submission in self.outbox.items():
                rows.append(
                    {
                        "id": self.history.preview_id(client_id),
                        "kind": "user",
                        "text": submission.preview,
                        **({"created_at": submission.created_at} if submission.created_at else {}),
                        "rid": client_id if submission.voice_job_id else submission.request_id,
                        **(
                            {"accepted_text": submission.accepted_text}
                            if submission.accepted_text is not None
                            else {}
                        ),
                    }
                )
                if submission.error:
                    rows.append(
                        {
                            "id": self.history.preview_id(client_id) + 1,
                            "kind": "error",
                            "text": safe_message(submission.error),
                            **failure_fields(
                                "account_unavailable"
                                if submission.delivery == "queued"
                                else "delivery_rejected"
                                if submission.delivery == "rejected"
                                else "delivery_uncertain",
                                AccountUnavailable(submission.error)
                                if submission.delivery == "queued"
                                else submission.error,
                                operation="run",
                                rid=submission.request_id or client_id,
                                delivery=submission.delivery,
                            ),
                        }
                    )
        page = HistoryPage()
        for row in rows:
            if row["kind"] == "assistant":
                await self.prepare_message("message", row)
        for kind, fields in page.frames(sorted(rows, key=lambda row: row["id"])):
            if not await self._prepared(kind, **fields):
                raise ConnectionError("Передача страницы истории прервана")
        return page

    async def send_failures(self) -> None:
        baseline = self.view.revision
        try:
            turns = await self.app.recent_turns(self.thread_id)
        except (RPCError, OSError, TimeoutError):
            turns = []
        # Снимок, начатый до live-события, не возвращает снятую ошибку и не
        # стирает новый сбой. Следующая загрузка сверит уже актуальные исходы.
        if self.view.revision != baseline:
            return
        resolved = self.view.reconcile_turns(turns, baseline)
        for identity in resolved:
            self.failures.pop(identity, None)
        # Только адаптер знает порядок recent_turns. Оба ID обязаны быть в
        # ответе Codex: неполная страница не доказывает судьбу другого хода.
        if turns and turns[-1].get("status") in {"inProgress", "completed", "interrupted", "failed"}:
            current = turns[-1].get("id")
            previous = {t["id"] for t in turns[:-1] if isinstance(t.get("id"), str) and t["id"].strip()}
            if isinstance(current, str) and current.strip():
                for identity, failure in list(self.view.failures.items()):
                    if failure.get("operation") == "turn" and failure.get("turn_id") in previous - {current}:
                        self.view.observe(
                            "error.resolved", {"error_id": identity, "superseded_by_turn_id": current}
                        )
                        self.failures.pop(identity, None)
        sent = set()
        # Старые неудачные ходы остаются в Codex, но после продолжения работы
        # больше не являются текущей проблемой разговора.
        for turn in turns[-1:]:
            if not turn.get("error"):
                continue
            fields = await self.send_turn_failure(turn)
            sent.add(fields["error_id"])
        if turns and not turns[-1].get("error"):
            self.last_failure = None
        for key, fields in self.failures.copy().items():
            if key not in sent and (fields["turn_id"] in self.history_turns or fields == self.last_failure):
                await self.send("error", **fields)
        if self.codex_status == "systemError" and not turns and not self.last_failure:
            await self.send_turn_failure()

    async def finish_history(self, page: HistoryPage) -> None:
        await self.send_failures()
        if not await self.send("history.done"):
            return
        for fields in page.media:
            if not await self.send("history.images", **fields):
                break

    async def send_turn_failure(self, turn: dict | None = None, *, will_retry: bool = False) -> dict:
        if turn is None:
            try:
                turn = await self.app.last_turn_failure(self.thread_id)
            except (RPCError, OSError, TimeoutError):
                turn = {}
        error = turn.get("error") or {}
        fields = failure_fields(
            "codex_turn_failed",
            error.get("message") or "Последний запрос Codex завершился ошибкой",
            operation="turn",
            turn_id=turn.get("id") or self.turn_id,
            delivery="accepted",
            info=error.get("codexErrorInfo"),
            will_retry=will_retry,
        )
        self.last_failure = None if will_retry else fields
        if not will_retry:
            self.failures[fields["error_id"]] = fields
            if len(self.failures) > 100:
                self.failures.pop(next(iter(self.failures)))
        await self.send("error", **fields)
        return fields

    async def resolve_turn_retry(self, turn_id: str) -> None:
        if not turn_id:
            return
        for identity, failure in list(self.view.failures.items()):
            if (
                failure.get("operation") == "turn"
                and failure.get("turn_id") == turn_id
                and failure.get("will_retry")
            ):
                await self.send("error.resolved", error_id=identity, turn_id=turn_id)
                return

    async def send_failure(
        self,
        code: str,
        message: object,
        *,
        operation: str,
        rid: str | None = None,
        delivery: str = "not_applicable",
        turn_id: str = "",
    ) -> None:
        await self.send(
            "error",
            **failure_fields(code, message, operation=operation, rid=rid, delivery=delivery, turn_id=turn_id),
        )

    async def on_frame(self, frame: dict) -> None:
        try:
            kind = frame.get("type")
            if kind == "subscribe":
                self.view.enabled = self.view.enabled or frame.get("view_protocol") == 1
                await self.on_ready()
                await self.send_view(frame.get("rid"))
                page = await self.send_history(limit=max(1, min(int(frame.get("limit", 50)), 100)))
                await self.show_question(replay=True)
                await self.send("background", tasks=[])
                await self.send("status", state=self.state)
                await self.finish_history(page)
            elif kind == "history":
                page = await self.send_history(
                    int(frame.get("before", 0)), max(1, min(int(frame.get("limit", 50)), 100))
                )
                await self.finish_history(page)
            elif kind == "run":
                await self.accept_run(frame)
                await self._drain()
            elif kind == "answer":
                await self.answer(frame)
            elif kind == "power.get":
                await self.send("power.settings", **self.power_settings(), rid=frame.get("rid"))
            elif kind == "power.set":
                await self.set_power(frame)
            elif kind == "files.list":
                paths = await files.tracked(self.project)
                await self.send(
                    "files",
                    rid=frame.get("rid"),
                    paths=paths[: files.MAX_PATHS],
                    truncated=len(paths) > files.MAX_PATHS,
                )
            elif kind == "files.read":
                path = str(frame.get("path", ""))
                paths = await files.tracked(self.project)
                result = await asyncio.to_thread(files.read, self.project, path, paths)
                await self.send("file.text", rid=frame.get("rid"), path=path, **result)
            else:
                await self.send_failure(
                    "unsupported",
                    f"Команда {kind!r} не поддерживается",
                    operation=str(kind),
                    rid=frame.get("rid"),
                )
        except (ValueError, RPCError, TimeoutError, OSError) as error:
            await self.send_failure(
                "invalid_request",
                error,
                operation=str(frame.get("type") or "command"),
                rid=frame.get("rid"),
                delivery="rejected" if frame.get("type") == "run" else "not_applicable",
            )

    def persist_delivery(self) -> None:
        """Project-режим переопределяет: запись на диск до подтверждения и RPC."""

    async def repeat_delivery(self, client_id: str, frame: dict, fingerprint: str) -> bool:
        receipt = self.delivery_receipts.get(client_id)
        if receipt is None:
            return False
        if receipt["fingerprint"] != fingerprint:
            raise ValueError("Ключ сообщения уже использован с другим содержимым")
        state = receipt["state"]
        if state in {"inflight", "unknown"}:
            cursor = None
            while True:
                page = await self.app.items(self.thread_id, cursor, 100)
                if any(item["item"].get("clientId") == client_id for item in page["data"]):
                    receipt["state"] = state = "accepted"
                    self.persist_delivery()
                    break
                cursor = page.get("nextCursor")
                if not cursor:
                    break
        if state == "accepted":
            await self.send("error.resolved", rid=frame.get("rid"), delivery="accepted")
        elif state == "queued":
            # Очередь уже сохранена; on_frame вызовет _drain без второго элемента.
            pending = self.outbox.get(client_id)
            if pending and pending.error:
                await self.send_failure(
                    "account_unavailable",
                    AccountUnavailable(pending.error),
                    operation="run",
                    rid=frame.get("rid"),
                    delivery="queued",
                )
            else:
                await self.send("run.received", rid=frame.get("rid"), delivery="queued")
        elif state == "rejected":
            self.delivery_receipts.pop(client_id)
            self.outbox.pop(client_id, None)
            return False
        else:
            await self.send_failure(
                "delivery_uncertain",
                "Codex пока не подтвердил приём. Проверяю тот же ключ без повторного запуска.",
                operation="run",
                rid=frame.get("rid"),
                delivery="unknown",
            )
        return True

    async def accept_run(self, frame: dict) -> None:
        # Подготовка большой картинки не меняет порядок следующих текстовых комментариев.
        async with self.input_lock:
            text = frame.get("text")
            if not isinstance(text, str) or len(text) > 100_000:
                raise ValueError("Текст задачи должен быть не длиннее 100000 символов")
            try:
                raw_id = frame["client_id"]
                if not isinstance(raw_id, str):
                    raise ValueError
                client_id = str(UUID(raw_id))
            except (KeyError, ValueError, TypeError):
                raise ValueError("Задаче нужен постоянный UUID client_id") from None
            payload = {"text": text, "attachments": frame.get("attachments", [])}
            separate = "intent" in frame or "expected_turn" in frame
            if separate:
                turn = frame.get("expected_turn")
                if frame.get("intent") != "next" or not isinstance(turn, str) or not turn.strip():
                    raise ValueError("Укажите способ отправки и идентификатор хода")
                payload.update(intent="next", expected_turn=turn)
            fingerprint = hashlib.sha256(
                json.dumps(
                    payload,
                    sort_keys=True,
                    ensure_ascii=False,
                    separators=(",", ":"),
                ).encode()
            ).hexdigest()
            if await self.repeat_delivery(client_id, frame, fingerprint):
                return
            if len(self.queue) == self.queue.maxlen:
                raise ValueError("Очередь заполнена; дождитесь выполнения задач")
            if not self.history or not self.app or self.app.closed.is_set():
                raise RPCError("Сессия Codex недоступна")
            raw = frame.get("attachments")
            picture_inputs, document_text = await asyncio.to_thread(attachments.prepare, self.project, raw)
            text += document_text
            if not text.strip() and not picture_inputs:
                raise ValueError("Нужен текст задачи или картинка")
            voice_job_id = str(UUID(frame["voice_job_id"])) if frame.get("voice_job_id") else None
            if voice_job_id and client_id in self.outbox:
                return
            account_scope, _ = await self.app.account_scope()
            if separate and await self.app.active_turn(self.thread_id) != frame["expected_turn"]:
                raise ValueError("Ход изменился. Проверьте разговор.")
            self.queue.append((client_id, text))
            submission = Submission(
                text,
                images=picture_inputs,
                steer_allowed=not separate,
                after_turn=frame.get("expected_turn"),
                image_count=len(picture_inputs),
                accepted_text=frame["text"] if document_text else None,
                request_id=frame.get("rid"),
                voice_job_id=voice_job_id,
                traceparent=frame.get("traceparent") if valid_parent(frame.get("traceparent")) else None,
                account_scope=account_scope,
            )
            self.outbox[client_id] = submission
            self.delivery_receipts[client_id] = {"fingerprint": fingerprint, "state": "queued"}
            self.persist_delivery()
            if voice_job_id:
                await self.send("voice.queued", rid=voice_job_id, client_id=client_id)
            await self.send(
                "message",
                id=self.history.preview_id(client_id),
                kind="user",
                text=submission.preview,
                created_at=submission.created_at,
                # Voice commands use the job UUID for receipts, but the native
                # message and all its previews share the recording clientId.
                rid=client_id if submission.voice_job_id else submission.request_id,
                **(
                    {"accepted_text": submission.accepted_text}
                    if submission.accepted_text is not None
                    else {}
                ),
            )

    def start_options(self) -> dict:
        return {}

    async def model_started(self) -> None:
        pass

    async def block_account(self, client_id: str, message: str) -> None:
        submission = self.outbox[client_id]
        changed = submission.error != message
        submission.error = message
        submission.delivery = "queued"
        self.persist_delivery()
        if changed:
            await self.send_failure(
                "account_unavailable",
                AccountUnavailable(message),
                operation="run",
                rid=submission.request_id or client_id,
                delivery="queued",
            )

    async def _drain(self) -> None:
        # Очередь может содержать другую команду, принятую до текущего callback.
        # Привязка её исполнения требует сохранённого контекста самой Submission.
        with command_context():
            await self._drain_queue()

    async def _drain_queue(self) -> None:
        async with self.lock:
            rejected_steers = set()
            deferred = set()
            while self.queue and self.app:
                index = next((i for i, (cid, _) in enumerate(self.queue) if cid not in deferred), None)
                if index is None:
                    return
                client_id, text = self.queue[index]
                with command_context({"traceparent": self.outbox[client_id].traceparent}):
                    thread = await self.app.inspect(self.thread_id, self.project)
                    self._set_state(thread["status"])
                    try:
                        scope, revision = await self.app.account_scope()
                        if self.outbox[client_id].account_scope != scope:
                            raise AccountUnavailable(
                                "Задача сохранена, но не отправлена: аккаунт Codex изменился "
                                "или прежняя привязка неизвестна. Вернитесь в прежний аккаунт "
                                "либо отправьте новую задачу."
                            )
                    except AccountUnavailable as error:
                        await self.block_account(client_id, str(error))
                        await self.send("status", state=self.state, authentication=self.app.account_state)
                        deferred.add(client_id)
                        continue
                    target_turn = ""
                    if self.state in {"busy", "waiting"}:
                        # Способ ввода не превращает уточнение в отдельную задачу.
                        # Явная следующая задача ждёт свободного хода даже после восстановления.
                        item = self.outbox[client_id]
                        if not item.after_turn and (item.steer_allowed or item.voice_job_id):
                            target_turn = self.turn_id or await self.app.active_turn(self.thread_id)
                        if not target_turn:
                            deferred.add(client_id)
                            await self.send("status", state=self.state)
                            continue
                    elif self.state != "ready":
                        await self.send("status", state=self.state)
                        return
                    elif self.pending_completion is not None:
                        # idle может прийти во время account/read, раньше turn/completed.
                        return
                    await self.send("status", state="busy" if not target_turn else self.state)
                    # Между проверкой входа и отправкой статус/ошибки могли ждать сеть.
                    if revision != self.app.account_revision:
                        await self.send("status", state=self.state, authentication=self.app.account_state)
                        continue
                    # За время отправки статуса мог начаться ход из терминала.
                    if not target_turn and self.pending_completion is not None:
                        return
                    receipt = self.delivery_receipts.get(client_id)
                    # Убираем до отправки: при обрыве повторять уже доставленную задачу нельзя.
                    if receipt is not None:
                        receipt["state"] = "inflight"
                        self.persist_delivery()
                    del self.queue[index]
                    if not target_turn:
                        self.state = "busy"
                    try:
                        submission = self.outbox[client_id]
                        submission.error = ""
                        extra = {"images": submission.images} if submission.images else {}
                        if target_turn:
                            await self.app.steer_turn(self.thread_id, target_turn, text, client_id, **extra)
                        else:
                            extra.update(self.start_options())
                            result = await self.app.start_turn(self.thread_id, text, client_id, **extra)
                            self.turn_id = result["turn"]["id"]
                            if submission.traceparent:
                                self.turn_traces.setdefault(self.turn_id, submission.traceparent)
                                while len(self.turn_traces) > 128:
                                    self.turn_traces.pop(next(iter(self.turn_traces)))
                                self.persist_delivery()
                            # Не превращаем уже принятое сообщение в ошибку доставки,
                            # если дополнительный запрос настроек временно недоступен.
                            with contextlib.suppress(RPCError, OSError, TimeoutError):
                                await self.model_started()
                        if receipt is not None:
                            receipt["state"] = "accepted"
                            self.persist_delivery()
                            await self.send("error.resolved", rid=submission.request_id, delivery="accepted")
                        if submission.voice_job_id:
                            await self.send(
                                "voice.accepted",
                                rid=submission.voice_job_id,
                                turn_id=target_turn or self.turn_id,
                            )
                        # После приёма изображение хранит Codex; мост оставляет только метаданные эха.
                        await self.confirm_answers(submission)
                        submission.images = []
                        log.info(
                            "Codex: сообщение %s принято, ход %s", client_id, target_turn or self.turn_id
                        )
                    except Exception as error:
                        if target_turn and isinstance(error, RPCRejected):
                            # Явный отказ означает, что сообщение не принято. Ход мог
                            # закончиться между проверкой и steer: сверяем ID ещё один раз.
                            self.turn_id = ""
                            if len(self.queue) == self.queue.maxlen:
                                message = (
                                    "Codex не принял комментарий, а очередь уже заполнена. "
                                    "Текст сохранён в ленте; повторите отправку после доставки "
                                    "ожидающих сообщений."
                                )
                                self.outbox[client_id].error = message
                                self.outbox[client_id].delivery = "rejected"
                                await self.send_failure(
                                    "delivery_rejected",
                                    message,
                                    operation="run",
                                    rid=self.outbox[client_id].request_id or client_id,
                                    delivery="rejected",
                                )
                                return
                            self.queue.insert(index, (client_id, text))
                            if receipt is not None:
                                receipt["state"] = "queued"
                                self.persist_delivery()
                            if client_id not in rejected_steers:
                                rejected_steers.add(client_id)
                                continue
                            await self.send(
                                "error",
                                **failure_fields(
                                    "message_queued",
                                    "Codex пока не принял комментарий. Сообщение сохранено в очереди "
                                    "и будет доставлено, когда ход станет доступен.",
                                    operation="run",
                                    rid=self.outbox[client_id].request_id or client_id,
                                ),
                            )
                            return
                        # Повтор требует решения человека; предварительное эхо остаётся
                        # видимым до подтверждения настоящей историей Codex.
                        message = (
                            f"Codex отклонил сообщение: {safe_message(error)}"
                            if isinstance(error, RPCRejected)
                            else (
                                "Доставка задачи не подтверждена. "
                                "Проверьте разговор перед повторной отправкой"
                            )
                        )
                        if receipt is not None:
                            receipt["state"] = "rejected" if isinstance(error, RPCRejected) else "unknown"
                        if submission := self.outbox.get(client_id):
                            submission.error = message
                            submission.delivery = "rejected" if isinstance(error, RPCRejected) else "unknown"
                        self.persist_delivery()
                        log.warning("Codex: доставка сообщения %s — %s", client_id, type(error).__name__)
                        await self.send(
                            "error",
                            **failure_fields(
                                "delivery_rejected"
                                if isinstance(error, RPCRejected)
                                else "delivery_uncertain",
                                message,
                                operation="run",
                                rid=self.outbox[client_id].request_id or client_id,
                                delivery="rejected" if isinstance(error, RPCRejected) else "unknown",
                                info=getattr(error, "native_info", None),
                            ),
                        )
                        if isinstance(error, RPCRejected):
                            with contextlib.suppress(Exception):
                                thread = await self.app.inspect(self.thread_id, self.project)
                                self._set_state(thread["status"])
                                await self.send("status", state=self.state)

    async def cancel_metadata_tasks(self) -> None:
        tasks = list(self.metadata_tasks.values())
        self.metadata_tasks.clear()
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    def refresh_reply_metadata(self, item: dict, turn: str, entry_id: int, text: str, known: dict) -> None:
        """item/completed может опережать flush журнала; повтор не блокирует команды."""
        if self.metadata_stopped or not self.app or not hasattr(self.app, "response_metadata"):
            return
        if known.get("model") and known.get("created_at"):
            return
        # Ограниченный хвост обычных ответов; большие ответы доступны через историю.
        if len(text.encode()) > 128 * 1024:
            return
        key = self.thread_id, turn, item["id"]
        if previous := self.metadata_tasks.pop(key, None):
            previous.cancel()
        if len(self.metadata_tasks) >= 16:
            oldest = self.metadata_tasks.pop(next(iter(self.metadata_tasks)))
            oldest.cancel()
        app, history, relay, thread = self.app, self.history, self.relay, self.thread_id
        source = {key: item[key] for key in ("id", "type", "text", "phase") if key in item}

        def current() -> bool:
            return (
                not self.metadata_stopped
                and self.app is app
                and self.history is history
                and self.relay is relay
                and self.thread_id == thread
                and history is not None
                and history.ids.get(message_key(turn, source["id"])) == entry_id
            )

        async def refresh() -> None:
            previous = dict(known)
            try:
                for delay in self.metadata_retry_delays:
                    await asyncio.sleep(delay)
                    if not current():
                        return
                    values = await app.response_metadata(thread, [{"turnId": turn, "item": source}])
                    if not current():
                        return
                    detail = values.get((turn, item["id"]), {})
                    if detail and any(previous.get(field) != value for field, value in detail.items()):
                        sent = await self.send(
                            "message",
                            id=entry_id,
                            message_id=message_id(thread, turn, item["id"]),
                            kind="assistant",
                            text=text,
                            **{**detail, "turn_id": turn},
                        )
                        if sent:
                            previous.update(detail)
                    if previous.get("model") and previous.get("created_at"):
                        return
            except Exception as error:
                # Диагностика метаданных не меняет выполнение запроса и не раскрывает текст.
                log.warning("Не удалось дочитать подпись ответа: %s", type(error).__name__)
            finally:
                if self.metadata_tasks.get(key) is asyncio.current_task():
                    self.metadata_tasks.pop(key, None)

        self.metadata_tasks[key] = asyncio.create_task(refresh(), name="bax-reply-metadata")

    async def on_event(self, event: dict) -> None:
        params = event.get("params", {})
        turn = params.get("turn")
        turn_id = params.get("turnId") or (turn.get("id") if isinstance(turn, dict) else None)
        if not isinstance(turn_id, str):
            turn_id = None
        # Только подтверждённый native turn; текущая сессия/последний run не доказательство.
        with command_context({"traceparent": self.turn_traces.get(turn_id)}):
            await self._on_event(event)

    async def _on_event(self, event: dict) -> None:
        if event["method"] == "account/updated":
            if self.queue:
                await self._drain()
            else:
                with contextlib.suppress(AccountUnavailable):
                    await self.app.account_scope()
            return
        params = event.get("params", {})
        if params.get("threadId") != self.thread_id:
            return
        method = event["method"]
        if "id" in event:
            await self.question(event)
            return
        if method in {"thread/archived", "thread/closed"}:
            self.state = "offline"
            self.error = "Этот разговор Codex закрыт. Подключите новый разговор его точным CODEX_THREAD_ID."
            self.error_code = "codex_thread_closed"
            if self.task:
                self.task.cancel()
            return
        if method == "thread/status/changed":
            self._set_state(params["status"])
            await self.send("status", state=self.state)
            if params["status"]["type"] == "systemError":
                await self.send_turn_failure()
            if self.state == "offline" and self.app:
                await self.app.close()
            elif self.state in {"ready", "busy", "waiting"}:
                await self._drain()
        elif method == "error":
            await self.send_turn_failure(
                {"id": params.get("turnId", ""), "error": params.get("error")},
                will_retry=params.get("willRetry", False),
            )
        elif method == "turn/started":
            self.last_failure = None
            self.turn_id = params["turn"]["id"]
            self.pending_completion = self.turn_id
            self.state = "busy"
            for identity, failure in (self.view.failures | self.failures).items():
                if failure.get("operation") == "turn" and failure.get("turn_id") != self.turn_id:
                    self.failures.pop(identity, None)
                    await self.send(
                        "error.resolved",
                        error_id=identity,
                        turn_id=failure.get("turn_id", ""),
                        superseded_by_turn_id=self.turn_id,
                    )
            await self.send("status", state=self.state)
            await self._drain()
        elif method == "turn/completed":
            turn = params.get("turn", {})
            if (
                not isinstance(turn, dict)
                or not isinstance(turn.get("id"), str)
                or not turn["id"].strip()
                or turn.get("status") not in ("completed", "interrupted", "failed")
            ):
                await self.send(
                    "error",
                    code="invalid_turn_result",
                    operation="turn",
                    message="Codex не подтвердил исход хода. Обновите состояние разговора.",
                )
                return
            if self.turn_id and self.turn_id != turn["id"]:
                return
            if self.pending_completion is not None and self.pending_completion != turn["id"]:
                return
            marker = stopped_entry(turn)
            if marker and self.history:
                stamp = marker.get("created_at")
                await self.send(
                    "message",
                    id=self.history.live_id(marker["item"]["id"], turn["id"]),
                    message_id=message_id(self.thread_id, turn["id"], marker["item"]["id"]),
                    kind="event",
                    event="stopped",
                    text="Работа остановлена",
                    turn_id=turn["id"],
                    **({"created_at": stamp} if stamp else {}),
                )
            if turn["status"] == "failed" or turn.get("error"):
                await self.send_turn_failure(turn)
            else:
                self.last_failure = None
                for identity, failure in list(self.failures.items()):
                    if failure.get("turn_id") == turn.get("id"):
                        del self.failures[identity]
                await self.send("error.resolved", turn_id=turn["id"], turn_status=turn["status"])
            self.turn_id = ""
            # Асинхронный вопрос остаётся доступным и после завершения хода.
            for request_id, request in list(self.requests.items()):
                if request["method"] != "agentMessage/asyncQuestion":
                    self.requests.pop(request_id)
                    for qid in request["question_ids"]:
                        self.questions.pop(qid, None)
                        await self.send("question.resolved", question_id=qid)
            await self.send(
                "done",
                status=turn["status"],
                turn_id=turn["id"],
                **({"id": self.history.high} if self.history else {}),
            )
            self.pending_completion = None
            if self.queue and self.state == "ready":
                await self._drain()
        elif method in {"item/started", "item/completed"} and self.history:
            item = params["item"]
            if item.get("type") == "agentMessage" and item.get("delivery") == "async":
                await self.async_questions(item, params["turnId"])
            view = render(item)
            if view and view[1]:
                if method == "item/completed" and view[0] == "assistant" and view[1].strip():
                    await self.resolve_turn_retry(params["turnId"])
                item_id = submission_key(item)
                if item.get("type") == "userMessage":
                    self.history.recorded.add(item_id)
                    pending = self.outbox.get(item_id)
                    if pending and pending.request_id:
                        # Дополнительное подтверждение привязано к UUID команды телефона.
                        await self.send("error.resolved", rid=pending.request_id, delivery="accepted")
                    await self.confirm_submission(item_id)
                entry_id = self.history.live_id(item["id"], params["turnId"], client_id=item.get("clientId"))
                # Готовый ответ заменяет потоковую строку с тем же ID.
                metadata = {}
                if view[0] == "user":
                    pictures = await images.from_item(item)
                    if pictures:
                        metadata["images"] = pictures
                    if item.get("clientId"):
                        metadata["rid"] = item["clientId"]
                if view[0] in {"assistant", "user"} and hasattr(self.app, "response_metadata"):
                    turn = params["turnId"]
                    values = await self.app.response_metadata(
                        self.thread_id, [{"turnId": turn, "item": item}]
                    )
                    detail = values.get((turn, item["id"]), {})
                    if view[0] == "assistant":
                        metadata.update(detail)
                    elif "created_at" in detail:
                        metadata["created_at"] = detail["created_at"]
                metadata.setdefault("turn_id", params.get("turnId", ""))
                await self.send(
                    "message",
                    id=entry_id,
                    message_id=message_id(self.thread_id, params["turnId"], item["id"]),
                    kind=view[0],
                    text=view[1],
                    **metadata,
                )
                self.streamed.add(message_key(params["turnId"], item["id"]))
                if method == "item/completed" and view[0] == "assistant" and params.get("turnId"):
                    self.refresh_reply_metadata(item, params["turnId"], entry_id, view[1], metadata)
        elif method == "item/agentMessage/delta" and self.history:
            if params["delta"].strip():
                await self.resolve_turn_retry(params["turnId"])
            item_id = params["itemId"]
            entry_id = self.history.live_id(item_id, params["turnId"])
            self.streamed.add(message_key(params["turnId"], item_id))
            await self.send(
                "delta",
                id=entry_id,
                message_id=message_id(self.thread_id, params["turnId"], item_id),
                chunk=params["delta"],
                turn_id=params["turnId"],
            )
        elif method == "serverRequest/resolved":
            request_id = params.get("requestId")
            resolved = [qid for qid, value in self.questions.items() if value["request_id"] == request_id]
            self.requests.pop(request_id, None)
            self.questions = {
                qid: value for qid, value in self.questions.items() if value["request_id"] != request_id
            }
            for qid in resolved:
                await self.send("question.resolved", question_id=qid)
            await self.show_question()

    async def question(self, event: dict) -> None:
        method, params, request_id = event["method"], event["params"], event["id"]
        if method not in {
            "item/commandExecution/requestApproval",
            "item/fileChange/requestApproval",
            "item/permissions/requestApproval",
            "item/tool/requestUserInput",
        }:
            return  # Другие виды разрешений остаются в локальном клиенте Codex.
        if not all(
            isinstance(params.get(key), str) and params[key] for key in ("threadId", "turnId", "itemId")
        ):
            return
        if self.turn_id and params["turnId"] != self.turn_id:
            return
        if request_id in self.requests:
            return
        permissions = None
        if method == "item/permissions/requestApproval":
            try:
                if not isinstance(params.get("cwd"), str) or not Path(params["cwd"]).is_absolute():
                    raise ValueError("Рабочий каталог должен быть абсолютным")
                permissions = permission_profile(params.get("permissions"))
            except ValueError:
                log.warning("Codex запросил доступ в неподдерживаемом формате; запрос остаётся в Codex")
                await self.send(
                    "error",
                    **failure_fields(
                        "unsupported_permissions",
                        "Не удалось прочитать запрошенный доступ. Подтвердите этот запрос в самом Codex.",
                        operation="permission.request",
                        turn_id=params.get("turnId", ""),
                    ),
                )
                return
        self.requests[request_id] = {
            "method": method,
            "turn_id": params["turnId"],
            "answers": {},
            "question_ids": [],
        }
        remembered = remember_approval(method, params, permissions)
        self.requests[request_id]["remembered"] = remembered
        cards = []
        if method == "item/tool/requestUserInput":
            questions = params.get("questions", [])
            if not questions or any(q.get("isSecret") for q in questions):
                self.requests.pop(request_id, None)
                return
            for question in questions:
                options = [option["label"] for option in question.get("options") or []]
                cards.append(
                    (
                        {
                            "kind": "choice",
                            "tool": "request_user_input",
                            "text": question["question"],
                            "options": options,
                            "allow_custom_answer": not options or question.get("isOther") is True,
                            "input": {},
                            "rule": "",
                        },
                        question["id"],
                    )
                )
        elif method == "item/permissions/requestApproval":
            self.requests[request_id]["permissions"] = permissions
            details = permission_details(permissions)
            details["Рабочая папка"] = params["cwd"]
            text = params.get("reason") or "Codex запрашивает дополнительный доступ к сети или файлам"
            cards.append(
                (
                    {
                        "kind": "permission",
                        "tool": "Доступ к сети и файлам",
                        "text": f"{text}\n«Разрешить» — до окончания текущего хода.",
                        "input": details,
                        "options": [],
                        "rule": "",
                    },
                    None,
                )
            )
        else:
            tool = "command" if "commandExecution" in method else "file_change"
            text = params.get("reason") or "Codex запрашивает разрешение на действие"
            details = {key: str(params[key]) for key in ("command", "cwd", "grantRoot") if params.get(key)}
            if isinstance(params.get("networkApprovalContext"), dict):
                network = params["networkApprovalContext"]
                tool = "Доступ к сети"
                details = {
                    label: str(network[key])
                    for key, label in (("host", "Адрес"), ("protocol", "Протокол"))
                    if network.get(key)
                }
            cards.append(
                (
                    {
                        "kind": "permission",
                        "tool": tool,
                        "text": text,
                        "input": details,
                        "options": [],
                        "rule": "",
                    },
                    None,
                )
            )
        for card, field_id in cards:
            if card["kind"] == "permission":
                card["remember"] = remembered is not None
                card["remember_label"] = remembered.label if remembered else ""
                card["rule"] = remembered.rule if remembered else ""
                if remembered:
                    card["text"] += f"\n«{remembered.label}»: {remembered.rule}."
            qid = str(uuid4())
            card["question_id"] = qid
            self.requests[request_id]["question_ids"].append(qid)
            self.questions[qid] = {"request_id": request_id, "field_id": field_id, "card": card}
        await self.show_question()

    async def async_questions(self, item: dict, turn_id: str) -> None:
        if item["id"] in self.seen_async_questions:
            return
        questions = item.get("questions") or []
        if not questions:
            return
        self.seen_async_questions.add(item["id"])
        request_id = f"async:{item['id']}"
        self.requests[request_id] = {
            "method": "agentMessage/asyncQuestion",
            "turn_id": turn_id,
            "answers": {},
            "question_ids": [],
            "titles": {},
        }
        for question in questions:
            qid = str(uuid4())
            field_id = qid
            self.requests[request_id]["question_ids"].append(qid)
            self.requests[request_id]["titles"][field_id] = question["title"]
            self.questions[qid] = {
                "request_id": request_id,
                "field_id": field_id,
                "card": {
                    "question_id": qid,
                    "kind": "choice",
                    "tool": "request_user_input_async",
                    "text": question["title"],
                    "options": question.get("options") or [],
                    "allow_custom_answer": True,
                    "input": {},
                    "rule": "",
                },
            }
        await self.show_question()

    async def show_question(self, *, replay: bool = False) -> None:
        # Нынешний UI Бакса показывает одну карточку; вопросы передаём по очереди.
        if self.questions:
            question = next(iter(self.questions.values()))
            replay_fields = {"replay": True} if replay or question.get("announced") else {}
            if await self.send("question", **question["card"], **replay_fields):
                question["announced"] = True

    def async_question_details(self) -> list[dict]:
        return [
            {"question_id": qid, "text": question["card"]["text"]}
            for qid, question in self.questions.items()
            if self.requests.get(question["request_id"], {}).get("method") == "agentMessage/asyncQuestion"
        ]

    async def resolve_question(self, question_id: str, thread_id: str = "") -> dict:
        """Закрыть уже отвеченный обычным сообщением вопрос, без повторной отправки ответа."""
        if thread_id and thread_id != self.thread_id:
            raise ValueError("Этот MCP принадлежит другому разговору")
        question = self.questions.get(question_id)
        if question is None:
            return {"question_id": question_id, "resolved": False}
        request_id = question["request_id"]
        request = self.requests[request_id]
        if request["method"] != "agentMessage/asyncQuestion":
            raise ValueError("Запрос разрешения закрывается только настоящим решением пользователя в Codex")
        self.questions.pop(question_id)
        if not any(qid in self.questions for qid in request["question_ids"]):
            self.requests.pop(request_id)
        await self.send("question.resolved", question_id=question_id, delivery="accepted")
        await self.show_question()
        return {"question_id": question_id, "resolved": True}

    async def answer(self, frame: dict) -> None:
        qid = frame.get("question_id")
        question = self.questions.get(qid) if isinstance(qid, str) else None
        if question is None:
            raise ValueError("Вопрос уже решён или относится к другой сессии")
        request_id = question["request_id"]
        request = self.requests[request_id]
        card = question["card"]
        label = card.get("remember_label")
        validate_answer(
            frame,
            card["kind"],
            can_remember=request.get("remembered") is not None
            and card.get("remember") is True
            and isinstance(label, str)
            and bool(label.strip()),
        )
        if (
            request["method"] != "agentMessage/asyncQuestion"
            and self.turn_id
            and request["turn_id"] != self.turn_id
        ):
            raise ValueError("Этот запрос относится к уже завершённому ходу")
        if request["method"] == "agentMessage/asyncQuestion":
            if len(self.queue) == self.queue.maxlen:
                raise ValueError("Очередь заполнена; дождитесь выполнения задач")
            if not self.app or self.app.closed.is_set():
                raise RPCError("Сессия Codex недоступна; вопрос сохранён для повторной подписки")
            scope, _ = await self.app.account_scope()
            if request.setdefault("answer_account_scope", scope) != scope:
                raise AccountUnavailable(
                    "Аккаунт Codex изменился во время ответа на вопрос. Вернитесь в него."
                )
        if request["method"] in {"item/tool/requestUserInput", "agentMessage/asyncQuestion"}:
            option = frame["option"]
            if not question["card"]["allow_custom_answer"] and option not in question["card"]["options"]:
                raise ValueError("Выберите один из предложенных вариантов")
            request["answers"][question["field_id"]] = {"answers": [option]}
            self.questions.pop(qid)
            await self.send("question.resolved", question_id=qid)
            if any(other in self.questions for other in request["question_ids"]):
                await self.show_question()
                return
            result = {"answers": request["answers"]}
        else:
            verdict = frame["verdict"]
            if frame["remember"]:
                result = request["remembered"].response
            elif request["method"] == "item/permissions/requestApproval":
                result = {
                    "permissions": request["permissions"] if verdict == "allow" else {},
                    "scope": "turn",
                }
            else:
                result = {"decision": "accept" if verdict == "allow" else "decline"}
        if not self.app:
            raise RPCError("Codex не подключён")
        if request["method"] == "agentMessage/asyncQuestion":
            await self.submit_async_answer(request)
        else:
            await self.app.respond(request_id, result)
        self.requests.pop(request_id, None)
        for other in request["question_ids"]:
            self.questions.pop(other, None)
        # send публикует и session.view: подтверждённый RPC сначала меняет
        # источник карточки. При ошибке respond вопрос остаётся выше нетронутым.
        if request["method"] != "agentMessage/asyncQuestion":
            for answered_id in request["question_ids"]:
                await self.send("question.resolved", question_id=answered_id, delivery="accepted")
        await self.show_question()

    async def submit_async_answer(self, request: dict) -> None:
        text = "\n\n".join(
            f"{request['titles'][field_id]}\nОтвет: {answer['answers'][0]}"
            for field_id, answer in request["answers"].items()
        )
        if len(self.queue) == self.queue.maxlen:
            raise ValueError("Очередь заполнена; дождитесь выполнения задач")
        client_id = str(uuid4())
        scope = request.get("answer_account_scope") or (await self.app.account_scope())[0]
        submission = Submission(
            text,
            steer_allowed=False,
            answer_question_ids=list(request["question_ids"]),
            account_scope=scope,
        )
        self.outbox[client_id] = submission
        receipt = self.delivery_receipts[client_id] = {
            "fingerprint": hashlib.sha256(text.encode()).hexdigest(),
            "state": "queued",
        }
        self.persist_delivery()
        await self.send(
            "message",
            id=self.history.preview_id(client_id),
            kind="user",
            text=text,
            created_at=submission.created_at,
        )
        if self.state in {"busy", "waiting"}:
            try:
                current, _ = await self.app.account_scope()
                if scope != current:
                    raise AccountUnavailable(
                        "Аккаунт Codex изменился. Ответ сохранён и ожидает прежнего входа."
                    )
                receipt["state"] = "inflight"
                self.persist_delivery()
                # Ответ идёт в тот ход, который задал вопрос. Другой ход не затрагиваем.
                await self.app.steer_turn(self.thread_id, request["turn_id"], text, client_id)
                receipt["state"] = "accepted"
                await self.confirm_answers(submission)
                self.persist_delivery()
                return
            except AccountUnavailable as error:
                self.queue.append((client_id, text))
                await self.block_account(client_id, str(error))
                return
            except RPCRejected:
                receipt["state"] = "queued"  # Ход завершился: обычная очередь того же разговора.
            except Exception:
                receipt["state"] = "unknown"
                message = "Доставка ответа не подтверждена. Проверьте разговор перед повторной отправкой."
                self.outbox[client_id].error = message
                self.persist_delivery()
                await self.send_failure(
                    "delivery_uncertain",
                    message,
                    operation="run",
                    rid=self.outbox[client_id].request_id or client_id,
                    delivery="unknown",
                )
                return
        self.queue.append((client_id, text))
        self.persist_delivery()
        await self._drain()

    async def close(self) -> None:
        self.metadata_stopped = True
        await self.cancel_metadata_tasks()
        if self.task:
            self.task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.task
        if self.relay:
            await self.relay.close()
        if self.app:
            await self.app.close()
