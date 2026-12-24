"""Единая страница: сообщения и шаги, затем после history.done — наборы оригиналов."""

from uuid import uuid4


def history_error(frame):
    if frame.get("type") not in {"subscribe", "history"}:
        return None
    rid = frame.get("rid")
    addressed = isinstance(rid, str) and rid.strip()
    if addressed and frame.get("history_format") == "fast.v1":
        return None
    return {
        "operation": frame["type"],
        "code": "invalid_frame",
        "message": "Для загрузки истории обновите Бакс и повторите чтение.",
        **({"rid": rid} if addressed else {}),
        **({"session": frame["session"]} if isinstance(frame.get("session"), str) else {}),
    }


class HistoryPage:
    def __init__(self):
        self.media: list[dict] = []

    def frames(self, rows):
        steps = []
        for row in rows:
            if row["kind"] in {"tool", "thinking"}:
                if not row.get("message_id") or row.keys() - {
                    "message_id",
                    "id",
                    "kind",
                    "text",
                    "turn_id",
                    "created_at",
                }:
                    raise ValueError("Неверный адрес или поля шага истории")
                steps.append(row)
                if len(steps) == 64:
                    yield "history.tools", {"items": steps}
                    steps = []
                continue
            if steps:
                yield "history.tools", {"items": steps}
                steps = []
            images = row.get("images")
            if images and any("data" in image for image in images):
                if not row.get("message_id") or row["kind"] not in {"user", "assistant"}:
                    raise ValueError("Нет адреса сообщения для фотографий")
                ticket = str(uuid4())
                self.media.append(
                    {
                        "media_id": ticket,
                        "message_id": row["message_id"],
                        "kind": row["kind"],
                        "images": images,
                    }
                )
                previews = []
                for image in images:
                    preview = image.copy()
                    if "data" in preview:
                        del preview["data"]
                        preview["error"] = "Фото ещё не получено. Если загрузка прервалась, обновите историю."
                    previews.append(preview)
                row = {**row, "media_id": ticket, "images": previews}
            yield "message", row
        if steps:
            yield "history.tools", {"items": steps}
