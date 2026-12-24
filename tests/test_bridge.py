import asyncio
from uuid import uuid4

import pytest
from conftest import entry

from bax_codex_light.appserver import RPCRejected
from bax_codex_light.bridge import Bridge
from bax_codex_light.history import History
from bax_codex_light.power import IdleSleepGuard
from bax_codex_light.registry import Registry


class FakeApp:
    def __init__(self):
        self.closed = asyncio.Event()
        self.state = "active"
        self.active_turn_id = ""
        self.steers = []
        self.calls = []
        self.responses = []
        self.fail = False
        self.history_items = []
        self.approvals = {}
        self.account_revision = 0
        self.account_state = "ready"

    async def account_scope(self):
        return "synthetic-account", self.account_revision

    async def inspect(self, thread_id, project):
        return {"status": {"type": self.state, "activeFlags": []}}

    async def start_turn(self, thread_id, text, client_id):
        self.calls.append((thread_id, text))
        self.state = "active"
        if self.fail:
            raise TimeoutError
        return {"turn": {"id": "turn"}}

    async def active_turn(self, thread_id):
        return self.active_turn_id if self.state == "active" else ""

    async def steer_turn(self, thread_id, turn_id, text, client_id):
        self.steers.append((thread_id, turn_id, text, client_id))
        return {"turnId": turn_id}

    async def respond(self, request_id, result):
        self.responses.append((request_id, result))

    async def recent_turns(self, thread_id):
        return []

    async def last_turn_failure(self, thread_id):
        return {}

    async def items(self, thread_id, cursor, limit):
        return {"data": self.history_items, "nextCursor": None}


class FakeRelay:
    connected = True
    keep_awake_enabled = True
    error = ""
    error_code = ""
    last_connected_at = None
    last_disconnected_at = None
    last_close_code = None
    last_close_reason = ""
    retry_delay = 0

    def __init__(self):
        self.sent = []
        self.sleep_guard = IdleSleepGuard()
        self.sleep_guard.supported = False

    async def send(self, frame_type, **fields):
        self.sent.append({"type": frame_type, **fields})
        return True


def bridge(tmp_path):
    result = Bridge(tmp_path, Registry(tmp_path / "registry.json"), "current")
    result.app = FakeApp()
    result.relay = FakeRelay()
    result.history = History(result.app, "current")
    return result


@pytest.mark.parametrize(
    "item,label",
    [
        (
            {"type": "commandExecution", "command": "git diff -- private-value"},
            "Выполняет команду · git diff",
        ),
        ({"type": "commandExecution", "command": "private-value"}, "Выполняет команду"),
        ({"type": "fileChange", "changes": [{"path": "/private-value/main.py"}]}, "Изменяет файл · main.py"),
        ({"type": "fileChange", "changes": [{"path": "/private-value/.env"}]}, "Изменяет файл"),
        ({"type": "webSearch", "query": "private-value"}, "Ищет в интернете"),
        (
            {"type": "mcpToolCall", "tool": "private-value", "server": "private-value"},
            "Использует инструмент",
        ),
        ({"type": "dynamicToolCall", "tool": "private-value"}, "Использует инструмент"),
        ({"type": "reasoning", "text": "private-value"}, "Обдумывает ответ"),
    ],
)
async def test_step_is_safe_and_stable_in_live_and_history(tmp_path, item, label):
    b = bridge(tmp_path)
    item = {**item, "id": "step", "aggregatedOutput": "private-value"}
    params = {"threadId": "current", "turnId": "turn", "item": item}
    for method in ("item/started", "item/completed"):
        await b.on_event({"method": method, "params": params})
    live = [f for f in b.relay.sent if f["type"] == "message"]
    assert [row["text"] for row in live] == [label, label]
    assert "private-value" not in str(b.relay.sent)
    b.relay.sent.clear()
    b.app.history_items = [{"turnId": "turn", "item": item}]
    await b.on_frame({"type": "subscribe", "rid": "history", "view_protocol": 1})
    (batch,) = [f for f in b.relay.sent if f["type"] == "history.tools"]
    (step,) = batch["items"]
    assert step["kind"] == live[0]["kind"] and step["text"] == label
    assert step["turn_id"] == "turn" and batch["session"] == "current"
    assert step["message_id"] == live[0]["message_id"] == live[1]["message_id"]
    assert any(f["type"] == "history.done" for f in b.relay.sent)
    assert "private-value" not in str(b.relay.sent)


async def test_failed_step_write_never_acknowledges_partial_history(tmp_path):
    b = bridge(tmp_path)
    b.app.history_items = [
        {"turnId": "turn", "item": {"id": str(n), "type": "commandExecution", "command": "git diff"}}
        for n in range(65)
    ]
    send = b.relay.send

    async def interrupted(kind, **fields):
        await send(kind, **fields)
        return kind != "history.tools"

    b.relay.send = interrupted
    await b.on_frame({"type": "subscribe", "rid": "read", "view_protocol": 1})
    (batch,) = [row for row in b.relay.sent if row["type"] == "history.tools"]
    assert len(batch["items"]) == 64
    assert not any(row["type"] == "history.done" for row in b.relay.sent)
    assert any(row["type"] == "error" and row.get("rid") == "read" for row in b.relay.sent)


async def test_opted_in_history_contains_final_control_snapshot_and_reconciles_native_success(tmp_path):
    b = bridge(tmp_path)
    b.state = "ready"
    await b.send_turn_failure({"id": "turn", "error": {"message": "Старый сбой"}})
    b.app.history_items = [entry("answer", text="Готовый ответ")]

    async def completed(thread_id):
        return [{"id": "turn", "status": "completed", "error": None}]

    b.app.recent_turns = completed
    await b.on_frame({"type": "subscribe", "rid": "current-read", "view_protocol": 1})
    done = next(f for f in reversed(b.relay.sent) if f["type"] == "history.done")
    assert done["view"]["failures"] == []
    assert done["view"]["question"] is None
    assert "run" in done["view"]["actions"]
    assert not b.failures
    initial = next(
        f for f in b.relay.sent if f["type"] == "session.view" and f.get("history_rid") == "current-read"
    )
    assert initial["view"]["revision"] < done["view"]["revision"]
    await b.send_turn_failure({"id": "next", "error": {"message": "Новая ошибка"}})
    live = b.relay.sent[-1]
    assert live["type"] == "session.view"
    assert live["view"]["revision"] > done["view"]["revision"]
    assert [f["message"] for f in live["view"]["failures"]] == ["Новая ошибка"]


async def test_live_reused_item_id_updates_only_its_turn_and_matches_history(tmp_path):
    b = bridge(tmp_path)
    b.metadata_retry_delays = ()
    try:
        for turn, text in [("old", "Старый ответ"), ("new", "Новый ответ")]:
            await b.on_event(
                {
                    "method": "item/agentMessage/delta",
                    "params": {"threadId": "current", "turnId": turn, "itemId": "item-2", "delta": text},
                }
            )
            await b.on_event(
                {
                    "method": "item/completed",
                    "params": {
                        "threadId": "current",
                        "turnId": turn,
                        "item": {"id": "item-2", "type": "agentMessage", "text": text},
                    },
                }
            )
        sent = [frame for frame in b.relay.sent if frame["type"] in {"delta", "message"}]
        assert sent[0]["id"] == sent[1]["id"] < sent[2]["id"] == sent[3]["id"]
        assert sent[0]["message_id"] == sent[1]["message_id"]
        assert sent[2]["message_id"] == sent[3]["message_id"] != sent[0]["message_id"]

        async def items(thread, cursor, limit):
            return {
                "data": [
                    {"turnId": turn, "item": {"id": "item-2", "type": "agentMessage", "text": text}}
                    for turn, text in [("new", "Новый ответ"), ("old", "Старый ответ")]
                ],
                "nextCursor": None,
            }

        b.app.items = items
        rows = await b.history.page()
        assert [r["message_id"] for r in rows] == [sent[0]["message_id"], sent[2]["message_id"]]
        assert [(row["id"], row["text"]) for row in rows] == [
            (sent[1]["id"], "Старый ответ"),
            (sent[3]["id"], "Новый ответ"),
        ]
    finally:
        await b.cancel_metadata_tasks()


async def test_next_task_is_never_steered_and_keeps_its_identity(tmp_path):
    b = bridge(tmp_path)
    b.app.active_turn_id = b.turn_id = "active"
    cid = str(uuid4())
    frame = dict(type="run", rid=cid, client_id=cid, text="Задача", intent="next", expected_turn="active")
    for target in [None, "other", 1, ""]:
        await b.on_frame({**frame, "expected_turn": target})
        assert b.relay.sent[-1]["type"] == "error"
        assert not b.queue and not b.app.calls and not b.app.steers
    await b.on_frame(frame)
    assert len(b.queue) == 1 and not b.app.steers
    assert not b.outbox[cid].steer_allowed
    await b.on_frame({**frame, "expected_turn": "other"})
    assert b.relay.sent[-1]["type"] == "error"
    b.app.state = "idle"
    await b._drain()
    await b.on_frame(frame)
    assert b.app.calls == [("current", "Задача")] and not b.app.steers


@pytest.mark.parametrize("idle_first", [True, False])
@pytest.mark.parametrize("status", ["completed", "interrupted", "failed"])
async def test_next_turn_never_overtakes_native_completion(tmp_path, idle_first, status):
    b = bridge(tmp_path)
    b.app.active_turn_id = "first"
    turn = {"threadId": "current", "turn": {"id": "first"}}
    await b.on_event({"method": "turn/started", "params": turn})
    cid = str(uuid4())
    await b.on_frame(
        dict(type="run", rid=cid, client_id=cid, text="Далее", intent="next", expected_turn="first")
    )
    idle = {"method": "thread/status/changed", "params": {"threadId": "current", "status": {"type": "idle"}}}
    if idle_first:
        b.app.state = "idle"
        await b.on_event(idle)
        # Повторный запуск очереди, например при переподключении релея, тоже не должен обогнать done.
        await b._drain()
        await b.on_event(
            {"method": "turn/completed", "params": {**turn, "turn": {"id": "other", "status": "completed"}}}
        )
    assert not b.app.calls and b.turn_id == "first"
    await b.on_event(
        {"method": "turn/completed", "params": {**turn, "turn": {"id": "first", "status": status}}}
    )
    if not idle_first:
        b.app.state = "idle"
        await b.on_event(idle)
    assert b.app.calls == [("current", "Далее")] and not b.app.steers and not b.queue
    assert b.turn_id == "turn"
    results = [
        f
        for f in b.relay.sent
        if f["type"] == "done" or (f.get("rid") == cid and f.get("delivery") == "accepted")
    ]
    assert [(f["type"], f.get("turn_id"), f.get("status"), f.get("rid")) for f in results] == [
        ("done", "first", status, None),
        ("error.resolved", None, None, cid),
    ]


async def test_idle_while_checking_account_cannot_replace_the_pending_turn(tmp_path):
    b = bridge(tmp_path)
    b.app.active_turn_id = "first"
    await b.on_event({"method": "turn/started", "params": {"threadId": "current", "turn": {"id": "first"}}})
    cid = str(uuid4())
    await b.accept_run(
        dict(type="run", rid=cid, client_id=cid, text="Далее", intent="next", expected_turn="first")
    )
    checking, resume = asyncio.Event(), asyncio.Event()
    account = b.app.account_scope

    async def blocked():
        checking.set()
        await resume.wait()
        return await account()

    send = b.relay.send

    async def notify(kind, **fields):
        if kind == "status" and fields["state"] == "ready":
            resume.set()
        return await send(kind, **fields)

    b.relay.send = notify
    b.app.account_scope = blocked
    async with asyncio.timeout(5):
        issuing = asyncio.create_task(b._drain())
        await checking.wait()
        b.app.state = "idle"
        idle = {
            "method": "thread/status/changed",
            "params": {"threadId": "current", "status": {"type": "idle"}},
        }
        await asyncio.gather(b.on_event(idle), issuing)
    assert b.turn_id == "first" and not b.app.calls and len(b.queue) == 1
    await b.on_event(
        {
            "method": "turn/completed",
            "params": {"threadId": "current", "turn": {"id": "first", "status": "completed"}},
        }
    )
    assert len(b.app.calls) == 1 and not b.queue and b.turn_id == "turn"


async def test_missing_active_turn_id_queues_then_delivers_backlog_in_one_turn(tmp_path):
    b = bridge(tmp_path)
    await b.on_frame({"client_id": str(uuid4()), "type": "run", "text": "первое"})
    await b.on_frame({"client_id": str(uuid4()), "type": "run", "text": "второе"})
    assert not b.app.calls
    assert len(b.queue) == 2
    b.app.state = "idle"
    await asyncio.gather(b._drain(), b._drain())
    assert b.app.calls == [("current", "первое")]
    assert b.app.steers[0][:3] == ("current", "turn", "второе")
    assert not b.queue


async def test_queued_question_survives_reopening_phone_history(tmp_path):
    b = bridge(tmp_path)
    question = "Какую модель ты используешь для тестов?"
    await b.on_frame({"client_id": str(uuid4()), "type": "run", "text": question})
    echo = next(frame for frame in b.relay.sent if frame["type"] == "message")
    b.relay.sent.clear()

    await b.on_frame({"type": "subscribe"})

    rows = [frame for frame in b.relay.sent if frame["type"] == "message"]
    assert rows == [echo]
    assert b.status()["queued"] == 1
    assert not b.app.calls


async def test_uncertain_delivery_never_auto_retries(tmp_path):
    b = bridge(tmp_path)
    b.app.state = "idle"
    b.app.fail = True
    await b.on_frame({"client_id": str(uuid4()), "type": "run", "text": "задача"})
    await b._drain()
    assert len(b.app.calls) == 1
    assert not b.queue
    assert any(f.get("code") == "delivery_uncertain" for f in b.relay.sent)

    b.relay.sent.clear()
    await b.on_frame({"type": "subscribe"})
    rows = [frame for frame in b.relay.sent if frame["type"] == "message"]
    assert any(row["kind"] == "user" and row["text"] == "задача" for row in rows)
    assert any(row["kind"] == "error" and "не подтверждена" in row["text"] for row in rows)
    assert len(b.app.calls) == 1


async def test_explicit_rejection_keeps_text_and_reason_without_retry(tmp_path):
    b = bridge(tmp_path)
    b.app.state = "idle"

    async def rejected(thread_id, text, client_id):
        b.app.calls.append((thread_id, text))
        raise RPCRejected("Сессия не принимает прямые задачи")

    b.app.start_turn = rejected
    await b.on_frame({"client_id": str(uuid4()), "type": "run", "text": "мой вопрос"})
    await b.on_frame({"type": "subscribe"})
    await b._drain()

    assert b.app.calls == [("current", "мой вопрос")]
    assert b.status()["delivery_errors"] == 1
    assert any(frame.get("code") == "delivery_rejected" for frame in b.relay.sent)
    assert any(frame.get("kind") == "error" and "не принимает" in frame["text"] for frame in b.relay.sent)
    assert b.state == "ready"


async def test_rejected_message_does_not_block_next_queued_message(tmp_path):
    b = bridge(tmp_path)
    await b.on_frame({"client_id": str(uuid4()), "type": "run", "text": "отклонённое"})
    await b.on_frame({"client_id": str(uuid4()), "type": "run", "text": "следующее"})
    original = b.app.start_turn

    async def reject_first(thread_id, text, client_id):
        if text == "отклонённое":
            b.app.calls.append((thread_id, text))
            raise RPCRejected("Запрос отклонён")
        return await original(thread_id, text, client_id)

    b.app.start_turn = reject_first
    b.app.state = "idle"
    await b._drain()
    assert b.app.calls == [("current", "отклонённое"), ("current", "следующее")]
    assert not b.queue


async def test_late_native_confirmation_removes_uncertainty_without_retry(tmp_path):
    b = bridge(tmp_path)
    b.app.state = "idle"
    b.app.fail = True
    await b.on_frame({"client_id": str(uuid4()), "type": "run", "text": "мой вопрос"})
    client_id = next(iter(b.outbox))
    echo = next(frame for frame in b.relay.sent if frame["type"] == "message")
    native = entry("native", "userMessage", "мой вопрос")
    native["item"]["clientId"] = client_id

    await b.on_event(
        {
            "method": "item/completed",
            "params": {"threadId": "current", "turnId": "turn", "item": native["item"]},
        }
    )
    confirmation = [frame for frame in b.relay.sent if frame["type"] == "message"][-1]
    assert confirmation["id"] == echo["id"]
    assert any(f["type"] == "error.resolved" and f.get("delivery") == "accepted" for f in b.relay.sent)
    b.app.history_items = [native]
    b.relay.sent.clear()
    await b.on_frame({"type": "subscribe"})

    rows = [frame for frame in b.relay.sent if frame["type"] == "message"]
    assert len(rows) == 1
    assert rows[0]["text"] == "мой вопрос"
    assert not b.outbox
    assert b.status()["delivery_errors"] == 0
    assert len(b.app.calls) == 1


async def test_queued_echo_does_not_break_history_after_active_answer(tmp_path):
    b = bridge(tmp_path)
    b.app.history_items = [entry("old")]
    await b.send_history()
    await b.on_frame({"client_id": str(uuid4()), "type": "run", "text": "вопрос в очереди"})
    client_id = b.queue[0][0]
    answer = entry("active-answer")
    await b.on_event(
        {
            "method": "item/completed",
            "params": {"threadId": "current", "turnId": "turn", "item": answer["item"]},
        }
    )
    b.app.state = "idle"
    await b._drain()
    native = entry("native-question", "userMessage", "вопрос в очереди")
    native["item"]["clientId"] = client_id
    # Шаг пришёл при обрыве связи; в файле Codex вопрос идёт после активного ответа.
    b.app.history_items = [native, entry("missed-step", "commandExecution"), answer, entry("old")]
    b.relay.sent.clear()

    await b.on_frame({"type": "subscribe"})

    assert not any(frame["type"] == "error" for frame in b.relay.sent)
    rows = [frame for frame in b.relay.sent if frame["type"] == "message"]
    assert rows[-1]["text"] == "вопрос в очереди"
    assert len([row for row in rows if row["kind"] == "user"]) == 1
    assert not b.outbox


def approval(thread_id="current", request_id=123, method="item/commandExecution/requestApproval"):
    return {
        "id": request_id,
        "method": method,
        "params": {
            "threadId": thread_id,
            "turnId": "turn",
            "itemId": "item",
            "startedAtMs": 1,
            "command": "npm test",
            "cwd": "/tmp/project",
            "reason": "Нужен доступ",
        },
    }


async def test_unrelated_events_and_requests_are_ignored(tmp_path):
    b = bridge(tmp_path)
    await b.on_event(approval("other"))
    await b.on_event(
        {
            "method": "item/agentMessage/delta",
            "params": {
                "threadId": "other",
                "itemId": "foreign",
                "delta": "private",
            },
        }
    )
    assert not b.questions
    assert not b.relay.sent
    assert not b.app.responses


@pytest.mark.parametrize("verdict,decision", [("allow", "accept"), ("deny", "decline")])
async def test_one_time_answer_never_auto_grants_or_remembers(tmp_path, verdict, decision):
    b = bridge(tmp_path)
    await b.on_event(approval())
    assert not b.app.responses
    question_id = next(iter(b.questions))
    await b.answer({"question_id": question_id, "verdict": verdict, "remember": False})
    assert b.app.responses == [(123, {"decision": decision})]
    with pytest.raises(ValueError):
        await b.answer({"question_id": question_id, "verdict": "allow", "remember": False})


async def test_terminal_resolution_invalidates_phone_question(tmp_path):
    b = bridge(tmp_path)
    await b.on_event(approval())
    question_id = next(iter(b.questions))
    await b.on_event(
        {
            "method": "serverRequest/resolved",
            "params": {
                "threadId": "current",
                "requestId": 123,
            },
        }
    )
    with pytest.raises(ValueError):
        await b.answer({"question_id": question_id, "verdict": "allow", "remember": False})
    assert not b.app.responses


async def test_new_question_then_subscribe_reuses_the_card_without_a_new_notice(tmp_path):
    b = bridge(tmp_path)
    await b.on_event(approval())
    new = next(frame for frame in b.relay.sent if frame["type"] == "question")
    assert "replay" not in new

    b.relay.sent.clear()
    for _ in range(4):
        await b.on_frame({"type": "subscribe", "rid": str(uuid4()), "view_protocol": 1})
    restored = [frame for frame in b.relay.sent if frame["type"] == "question"]
    assert restored == [{**new, "replay": True}] * 4


async def test_multiple_questions_are_displayed_one_at_a_time(tmp_path):
    b = bridge(tmp_path)
    await b.on_event(
        {
            "id": 42,
            "method": "item/tool/requestUserInput",
            "params": {
                "threadId": "current",
                "turnId": "turn",
                "itemId": "item",
                "isBlocking": True,
                "questions": [
                    {"id": "q1", "question": "Первый?", "options": [{"label": "Да"}]},
                    {"id": "q2", "question": "Второй?", "options": [{"label": "Нет"}]},
                ],
            },
        }
    )
    sent_questions = [f for f in b.relay.sent if f["type"] == "question"]
    assert len(sent_questions) == 1
    first, second = list(b.questions)
    await b.answer({"question_id": first, "verdict": "choice", "option": "Да", "remember": False})
    assert not b.app.responses
    assert b.relay.sent[-1]["text"] == "Второй?"
    await b.answer({"question_id": second, "verdict": "choice", "option": "Нет", "remember": False})
    assert b.app.responses == [(42, {"answers": {"q1": {"answers": ["Да"]}, "q2": {"answers": ["Нет"]}}})]


async def test_secret_questions_stay_local(tmp_path):
    b = bridge(tmp_path)
    event = approval(method="item/tool/requestUserInput")
    event["params"]["questions"] = [{"id": "secret", "question": "Пароль?", "isSecret": True}]
    await b.on_event(event)
    assert not b.questions
    assert not b.app.responses
    assert not b.relay.sent


async def test_stream_does_not_emit_empty_duplicate_row(tmp_path):
    b = bridge(tmp_path)
    await b.on_event(
        {
            "method": "item/agentMessage/delta",
            "params": {
                "threadId": "current",
                "turnId": "turn",
                "itemId": "answer",
                "delta": "При",
            },
        }
    )
    await b.on_event(
        {
            "method": "item/agentMessage/delta",
            "params": {
                "threadId": "current",
                "turnId": "turn",
                "itemId": "answer",
                "delta": "вет",
            },
        }
    )
    await b.on_event(
        {
            "method": "item/completed",
            "params": {
                "threadId": "current",
                "item": {"type": "agentMessage", "id": "answer", "text": "Привет"},
                "turnId": "turn",
            },
        }
    )
    assert [f["type"] for f in b.relay.sent] == ["delta", "delta", "message"]
    assert len({f["id"] for f in b.relay.sent}) == 1


async def test_binding_cannot_switch_thread(tmp_path):
    b = bridge(tmp_path)
    with pytest.raises(ValueError, match="другому разговору"):
        await b.bind("other")


async def test_voice_job_has_stable_id_and_ack_after_turn_start(tmp_path):
    from uuid import uuid4

    b = bridge(tmp_path)
    cid, job = str(uuid4()), str(uuid4())
    frame = {"type": "run", "text": "голосовая задача", "client_id": cid, "voice_job_id": job, "rid": job}
    await b.on_frame(frame)
    await b.on_frame(frame)
    assert len(b.queue) == 1
    assert not any(item["type"] == "voice.accepted" for item in b.relay.sent)
    # The job is the command address, not the native user message's clientId.
    echo = next(row for row in b.relay.sent if row["type"] == "message" and row["kind"] == "user")
    assert echo["rid"] == cid != job
    await b.send_history()
    previews = [row for row in b.relay.sent if row["type"] == "message" and row["kind"] == "user"]
    assert len(previews) == 2 and all(row["rid"] == cid for row in previews)
    assert b.outbox[cid].steer_allowed is True
    b.app.state = "idle"
    await b._drain()
    assert b.app.calls == [("current", "голосовая задача")]
    ack = next(item for item in b.relay.sent if item["type"] == "voice.accepted")
    assert ack["rid"] == job and ack["turn_id"] == "turn"
    await b.on_frame(frame)
    assert len(b.queue) == 0


async def test_client_uuid_deduplicates_queued_and_completed_task(tmp_path):
    from uuid import uuid4

    b = bridge(tmp_path)
    cid = str(uuid4())
    frame = {"type": "run", "rid": cid, "client_id": cid, "text": "Один запуск"}
    await b.on_frame(frame)
    await b.on_frame(frame)
    assert list(b.queue) == [(cid, "Один запуск")]
    b.app.state = "idle"
    await b._drain()
    assert b.app.calls == [("current", "Один запуск")]
    await b.on_frame(frame)
    assert len(b.app.calls) == 1
    assert b.relay.sent[-1]["delivery"] == "accepted"
    await b.on_frame({**frame, "text": "Другая команда"})
    assert b.relay.sent[-1]["type"] == "error"
    assert len(b.app.calls) == 1


async def test_unknown_native_rpc_is_reconciled_by_client_id_without_resending(tmp_path):
    from uuid import uuid4

    b = bridge(tmp_path)
    b.app.state = "idle"
    b.app.fail = True
    cid = str(uuid4())
    frame = {"type": "run", "rid": cid, "client_id": cid, "text": "Один запуск"}
    await b.on_frame(frame)
    await b.on_frame(frame)
    assert len(b.app.calls) == 1
    assert b.relay.sent[-1]["delivery"] == "unknown"
    native = entry("native", "userMessage", "Один запуск")
    native["item"]["clientId"] = cid
    b.app.history_items = [native]
    await b.on_frame(frame)
    assert len(b.app.calls) == 1
    assert b.relay.sent[-1]["delivery"] == "accepted"


@pytest.mark.parametrize("key", [None, "old-client", 42])
async def test_run_requires_explicit_stable_client_uuid(tmp_path, key):
    b = bridge(tmp_path)
    b.app.state = "idle"
    frame = {"type": "run", "text": "do not execute", "rid": str(uuid4())}
    if key is not None:
        frame["client_id"] = key
    await b.on_frame(frame)
    assert not b.app.calls and not b.queue and not b.outbox
    failure = b.relay.sent[-1]
    assert failure["type"] == "error" and failure["delivery"] == "rejected"
    assert failure["rid"] == frame["rid"]


async def test_live_user_date_preserves_native_correlation_and_images_metadata(tmp_path):
    b = bridge(tmp_path)

    async def metadata(thread, entries):
        return {("turn", "user-id"): {"created_at": 1791115200, "model": "not-user"}}

    b.app.response_metadata = metadata
    await b.on_event(
        {
            "method": "item/completed",
            "params": {
                "threadId": "current",
                "turnId": "turn",
                "item": {
                    "type": "userMessage",
                    "id": "user-id",
                    "clientId": "client-id",
                    "content": [{"type": "text", "text": "Вопрос"}],
                },
            },
        }
    )
    row = next(row for row in b.relay.sent if row["type"] == "message")
    assert row["created_at"] == 1791115200 and row["rid"] == "client-id"
    assert "model" not in row


async def test_completed_reply_gets_own_metadata_after_delayed_rollout_flush(tmp_path):
    b = bridge(tmp_path)
    ready = asyncio.Event()

    async def metadata(thread, entries):
        if not ready.is_set():
            return {}
        value = entries[0]
        return {
            (value["turnId"], value["item"]["id"]): {
                "model": "original-model",
                "effort": "high",
                "created_at": 1792958208.913,
            }
        }

    b.app.response_metadata = metadata
    b.metadata_retry_delays = (0.01, 0.02, 0.02)
    await b.on_event(
        {
            "method": "item/completed",
            "params": {
                "threadId": "current",
                "turnId": "own-turn",
                "item": {
                    "type": "agentMessage",
                    "id": "answer",
                    "phase": "final_answer",
                    "text": "Готовый ответ",
                },
            },
        }
    )
    original = next(row for row in b.relay.sent if row["type"] == "message")
    assert "created_at" not in original
    ready.set()
    for _ in range(40):
        frames = [row for row in b.relay.sent if row["type"] == "message" and row.get("created_at")]
        if frames:
            break
        await asyncio.sleep(0.01)
    assert len(frames) == 1
    assert frames[0]["id"] == original["id"] and frames[0]["text"] == original["text"]
    assert frames[0]["model"] == "original-model" and frames[0]["effort"] == "high"
    assert frames[0]["created_at"] == 1792958208.913
    assert not b.app.calls  # Never execute/restart the model just to get a caption.


async def test_late_reply_metadata_cannot_cross_reconnected_source(tmp_path):
    b = bridge(tmp_path)
    entered, ready = asyncio.Event(), asyncio.Event()
    calls = 0

    async def metadata(thread, entries):
        nonlocal calls
        calls += 1
        if calls == 1:
            return {}
        entered.set()
        await ready.wait()
        return {("turn", "answer"): {"model": "old-source", "created_at": 1792958208.913}}

    b.app.response_metadata = metadata
    b.metadata_retry_delays = (0.001,)
    await b.on_event(
        {
            "method": "item/completed",
            "params": {
                "threadId": "current",
                "turnId": "turn",
                "item": {"type": "agentMessage", "id": "answer", "text": "Готовый ответ"},
            },
        }
    )
    try:
        await asyncio.wait_for(entered.wait(), 0.25)
        b.history = History(b.app, "replacement")
    finally:
        ready.set()
    await asyncio.sleep(0.02)
    assert not any(row.get("model") == "old-source" for row in b.relay.sent)
