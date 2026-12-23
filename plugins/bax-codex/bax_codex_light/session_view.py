"""Полное состояние управления сессией; правила актуальности принадлежат источнику."""

from __future__ import annotations

import re
from copy import deepcopy
from uuid import uuid4

# Свойства профиля (run.next, attachments и т. п.) не являются командами.
COMMANDS = frozenset(
    (
        "subscribe",
        "history",
        "run",
        "answer",
        "cancel",
        "sessions.list",
        "session.select",
        "session.rename",
        "session.close",
        "session.status.get",
        "context.get",
        "session.compact",
        "model.get",
        "model.set",
        "permissions.get",
        "permissions.set",
        "power.get",
        "power.set",
        "files.list",
        "files.read",
        "skills.list",
        "background.get",
        "background.stop",
    )
)


# Те же ограничения на детали, что у steps[].file и steps[].command в v1.
_SOURCE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.+-]{0,70}\.(?:swift|py|js|ts|mjs|md|css|html|sh|rs|go)")
_PROGRAM = re.compile(
    r"(?:git (?:status|diff|log|fetch|push|commit|add)|npm (?:test|run build)|rg|ls|find|pytest|"
    r"xcodebuild|scripts/unittest\.sh)(?=\s|$)"
)
_ACTIONS = {
    "bash": "Выполняет команду",
    "read": "Читает файл",
    "write": "Записывает файл",
    "edit": "Изменяет файл",
    "grep": "Ищет в проекте",
    "find": "Ищет файлы",
    "search": "Ищет в интернете",
    "fetch": "Читает страницу",
    "agent": "Запускает агента",
    "thinking": "Обдумывает ответ",
}


def activity_label(action: str, *, path=None, command=None) -> str:
    """Безопасная строка для ленты и истории, не для карточки разрешения."""
    label = _ACTIONS.get(action, "Использует инструмент")
    if action in ("read", "write", "edit", "grep") and isinstance(path, str):
        name = path.replace("\\", "/").rsplit("/", 1)[-1]
        if _SOURCE.fullmatch(name):
            return f"{label} · {name}"
    if action == "bash" and isinstance(command, str):
        match = _PROGRAM.match(command)
        if match:
            return f"{label} · {match.group()}"
    return label


def validate_answer(frame: dict, kind: str, *, can_remember: bool = False) -> None:
    """Проверить намерение до обращения к SDK или возврата прежней квитанции."""
    identity = frame.get("question_id")
    if not isinstance(identity, str) or not identity.strip():
        raise ValueError("Нужен ID вопроса")
    remember = frame.get("remember")
    if remember is not True and remember is not False:
        raise ValueError("Нужен логический признак сохранения разрешения")
    verdict, option = frame.get("verdict"), frame.get("option")
    if kind == "choice":
        if verdict != "choice" or not isinstance(option, str) or not option.strip() or remember:
            raise ValueError("Нужен текст ответа на вопрос без сохранения разрешения")
    elif kind == "permission":
        if verdict not in ("allow", "deny") or ("option" in frame and option != ""):
            raise ValueError("Нужно разрешить или запретить действие без текстового ответа")
        if remember and (verdict != "allow" or can_remember is not True):
            raise ValueError("Нельзя сохранить разрешение для этого запроса")
    else:
        raise ValueError("Неизвестный вид вопроса")


class SessionView:
    def __init__(self):
        self.epoch = str(uuid4())
        self.revision = 0
        self.failures: dict[str, dict] = {}
        self.failure_versions: dict[str, int] = {}
        self.positions: dict[str, dict] = {}
        self.enabled = False
        self._last: dict | None = None

    def observe(self, kind: str, fields: dict) -> None:
        if kind not in {
            "message",
            "delta",
            "done",
            "status",
            "question",
            "question.resolved",
            "error",
            "error.resolved",
            "history.done",
        }:
            return
        self.revision += 1
        if kind == "message" and fields.get("turn_id"):
            self.positions[fields["turn_id"]] = {
                "after_message_id": fields.get("message_id"),
                "after_entry": fields.get("id"),
            }
        if kind == "message" and fields.get("kind") == "error":
            kind = "error"
        if kind == "error" and fields.get("scope", "session") == "session":
            if fields.get("operation") in {"subscribe", "history"}:
                return
            identity = fields.get("error_id") or fields.get("rid") or str(uuid4())
            self.failures[identity] = {**deepcopy(fields), "error_id": identity}
            self.failure_versions[identity] = self.revision
        elif kind == "error.resolved":
            for identity, failure in list(self.failures.items()):
                turn_resolved = (
                    fields.get("turn_id")
                    and failure.get("turn_id") == fields["turn_id"]
                    and (
                        failure.get("will_retry") is True
                        or (
                            failure.get("operation") == "turn"
                            and fields.get("turn_status") in {"completed", "interrupted"}
                        )
                    )
                )
                delivery_resolved = (
                    fields.get("delivery") == "accepted"
                    and (
                        (fields.get("error_id") and identity == fields["error_id"])
                        or (fields.get("rid") and failure.get("rid") == fields["rid"])
                    )
                    and (
                        failure.get("delivery") in {"unknown", "rejected", "queued"}
                        or failure.get("code") == "message_queued"
                    )
                )
                superseded = (
                    fields.get("superseded_by_turn_id")
                    and fields.get("error_id") == identity
                    and failure.get("operation") == "turn"
                    and failure.get("turn_id") != fields["superseded_by_turn_id"]
                )
                if turn_resolved or delivery_resolved or superseded:
                    del self.failures[identity]
                    self.failure_versions.pop(identity, None)
        if (
            kind == "message"
            and fields.get("kind") == "user"
            and fields.get("rid")
            and fields.get("message_id")
        ):
            # История с точным RID является квитанцией даже после потери live ACK.
            # Предварительное эхо outbox ещё не является native-сообщением.
            self.observe("error.resolved", {"rid": fields["rid"], "delivery": "accepted"})

    def reconcile_turns(self, turns: list[dict], baseline: int) -> set[str]:
        completed = {
            turn["id"]
            for turn in turns
            if isinstance(turn.get("id"), str)
            and turn["id"].strip()
            and turn.get("status") in {"completed", "interrupted"}
            and not turn.get("error")
        }
        resolved = {
            identity
            for identity, failure in self.failures.items()
            if failure.get("turn_id") in completed
            and identity in self.failure_versions
            and self.failure_versions[identity] <= baseline
        }
        for identity in resolved:
            del self.failures[identity]
            self.failure_versions.pop(identity, None)
        if resolved:
            self.revision += 1
        return resolved

    def snapshot(
        self,
        *,
        state: str,
        question: dict | None,
        supports: list[str],
        turn_id: str | None = None,
        force=False,
    ) -> dict | None:
        actions = set(supports).intersection(COMMANDS)
        if state not in {"ready", "busy", "waiting"}:
            actions = set()
        if state != "ready":
            actions.discard("session.compact")
        if state not in {"busy", "waiting"} or not isinstance(turn_id, str) or not turn_id.strip():
            turn_id = None
        if not turn_id:
            actions.discard("cancel")
        if question is None:
            actions.discard("answer")
        failures = [
            {**deepcopy(failure), **self.positions.get(failure.get("turn_id", ""), {})}
            for failure in self.failures.values()
        ]
        value = {
            "state": state,
            "turn_id": turn_id or None,
            "question": deepcopy(question),
            "failures": failures,
            "actions": sorted(actions),
        }
        if not force and value == self._last:
            return None
        self.revision += 1
        self._last = deepcopy(value)
        return {"epoch": self.epoch, "revision": self.revision, **value}
