import asyncio
import json
import time

import pytest

from kick_live_chat import ChatLogger, ChatMessage, ChatStats, EventEmitter, KicksGiftedEvent, TimerManager, UserRef
from kick_live_chat.testing import chat_payload
from kick_live_chat.types import LiveEvent, OfflineEvent


class StubClient(EventEmitter):
    def __init__(self):
        super().__init__()
        self.said = []
        self.errors = []

    async def say(self, channel, text, **kw):
        self.said.append((channel, text))

    def _report(self, e):
        self.errors.append(e)


def msg(text, *, user_id=1, username="viewer", mid=None, type_="message", channel="xqc"):
    return ChatMessage(
        chat_payload(
            text,
            user_id=user_id,
            username=username,
            message_id=mid or f"{username}-{text}-{time.time_ns()}",
            type=type_,
        ),
        channel,
        1,
    )


# ---------------------------------------------------------------- timers
async def test_timer_needs_chat_activity_and_rotates():
    c = StubClient()
    tm = TimerManager(c)
    tm.add("follow", "XQC", ["uno", "dos"], every=0.05, min_lines=2)
    tm.start()
    await asyncio.sleep(0.15)
    assert c.said == []  # silent chat: nothing sent
    for i in range(2):
        c.emit("message", msg(f"hola {i}"))
    await asyncio.sleep(0.08)
    assert c.said == [("xqc", "uno")]
    await asyncio.sleep(0.15)
    assert len(c.said) == 1  # counter was reset, no new lines
    c.emit("message", msg("a"))
    c.emit("message", msg("b", channel="otro"))  # other channels don't count
    c.emit("message", msg("c", type_="bot"))  # bots don't count
    await asyncio.sleep(0.08)
    assert len(c.said) == 1
    c.emit("message", msg("d"))
    await asyncio.sleep(0.08)
    assert c.said[-1] == ("xqc", "dos")
    await tm.stop()


async def test_timer_callable_live_only_disable_remove_and_errors():
    c = StubClient()
    tm = TimerManager(c)
    n = []

    async def dynamic():
        n.append(1)
        return None if len(n) == 1 else f"vez {len(n)}"

    tm.add("dyn", "xqc", dynamic, every=0.04)
    tm.add("live", "xqc", "estamos en vivo", every=0.04, only_when_live=True)
    tm.start()
    await asyncio.sleep(0.1)
    assert all(t != "estamos en vivo" for _, t in c.said)
    c.emit("live", LiveEvent(channel="xqc", chatroom_id=1))
    await asyncio.sleep(0.1)
    assert ("xqc", "estamos en vivo") in c.said
    c.emit("offline", OfflineEvent(channel="xqc", chatroom_id=1))
    c.said.clear()
    await asyncio.sleep(0.1)
    assert all(t != "estamos en vivo" for _, t in c.said)
    tm.set_enabled("dyn", False)
    c.said.clear()
    await asyncio.sleep(0.1)
    assert c.said == []
    assert tm.remove("dyn") and not tm.remove("dyn")

    async def failing(channel, text, **kw):
        raise RuntimeError("rate limited")

    c.say = failing
    tm.add("boom", "xqc", "x", every=0.03)
    await asyncio.sleep(0.12)
    assert c.errors and tm.timers["boom"]._task and not tm.timers["boom"]._task.done()  # survived the failure
    with pytest.raises(ValueError):
        tm.add("boom", "xqc", "x", every=1)
    with pytest.raises(ValueError):
        tm.add("neg", "xqc", "x", every=0)
    await tm.stop()


# ---------------------------------------------------------------- storage
async def test_chat_logger_stores_and_queries(tmp_path):
    c = StubClient()
    log = ChatLogger(tmp_path / "db" / "chat.db", flush_interval=0.05).attach(c)
    await log.start()
    for u, n in (("Ann", 3), ("Bob", 2), ("Cy", 1)):
        for i in range(n):
            c.emit(
                "message",
                msg(f"hola 100% real_{i}" if u == "Ann" else f"msg {i}", user_id=ord(u[0]), username=u, mid=f"{u}{i}"),
            )
    c.emit("message", msg("otro canal", channel="other", mid="o1"))
    c.emit(
        "kicks_gifted",
        KicksGiftedEvent(channel="xqc", chatroom_id=1, sender=UserRef(id=1, username="Rich"), amount=300, message="gg"),
    )
    c.emit(
        "kicks_gifted",
        KicksGiftedEvent(channel="xqc", chatroom_id=1, sender=UserRef(id=1, username="rich"), amount=200),
    )
    c.emit(
        "kicks_gifted", KicksGiftedEvent(channel="xqc", chatroom_id=1, sender=UserRef(id=2, username="Small"), amount=5)
    )
    assert await log.message_count("xqc") == 6
    assert await log.message_count("other") == 1
    assert await log.top_chatters("xqc", limit=2) == [("Ann", 3), ("Bob", 2)]
    assert [r["username"] for r in await log.user_messages("xqc", "ann")] == ["Ann"] * 3
    found = await log.search("xqc", "100%")  # LIKE wildcards are escaped
    assert len(found) == 3
    assert await log.search("xqc", "real_1") and not await log.search("xqc", "real_9")
    assert await log.top_gifters("xqc") == [("Rich", 500), ("Small", 5)]
    ev = await log.events("xqc", "kicks_gifted")
    assert len(ev) == 3 and ev[0]["data"]["amount"] in (300, 200, 5) and ev[0]["data"]["sender"]["username"]
    assert sum(n for _, n in await log.activity_per_minute("xqc")) == 6
    out = tmp_path / "out.jsonl"
    assert await log.export_jsonl(out, "xqc") == 6
    lines = [json.loads(x) for x in out.read_text().splitlines()]
    assert len(lines) == 6 and lines[0]["channel"] == "xqc"
    await log.close()
    # Data survives and re-opening works.
    log2 = ChatLogger(tmp_path / "db" / "chat.db")
    await log2.start()
    assert await log2.message_count("xqc") == 6
    await log2.close()


async def test_chat_logger_channel_filter_and_requires_start(tmp_path):
    c = StubClient()
    log = ChatLogger(tmp_path / "c.db", channels=["xqc"]).attach(c)
    with pytest.raises(RuntimeError, match="not started"):
        await log.message_count("xqc")
    await log.start()
    c.emit("message", msg("si", mid="a"))
    c.emit("message", msg("no", channel="other", mid="b"))
    assert await log.message_count("xqc") == 1 and await log.message_count("other") == 0
    await log.close()
    c.emit("message", msg("after close", mid="c"))  # detached: ignored, no crash


async def test_chat_logger_batches_without_waiting_for_interval(tmp_path):
    c = StubClient()
    log = ChatLogger(tmp_path / "b.db", batch_size=3, flush_interval=60).attach(c)
    await log.start()
    for i in range(3):
        c.emit("message", msg(f"m{i}", mid=f"id{i}"))
    await asyncio.sleep(0.2)
    assert len(log._msg_rows) == 0  # flushed by batch size, not by the 60 s timer
    await log.close()


async def test_chat_stats():
    c = StubClient()
    st = ChatStats(c, window=60)
    for i in range(6):
        c.emit(
            "message",
            ChatMessage(
                chat_payload("hola [emote:1:KEKW] [emote:1:KEKW] jajaja", user_id=i % 3, message_id=f"s{i}"), "xqc", 1
            ),
        )
    c.emit("message", ChatMessage(chat_payload("[emote:2:Pog]", user_id=9, message_id="p"), "xqc", 1))
    assert st.unique_chatters("xqc") == 4
    assert st.messages_per_minute("xqc") == pytest.approx(7.0)
    assert st.top_emotes("xqc", 1) == [("KEKW", 12)]
    assert st.top_words("xqc", 2)[0] == ("hola", 6) or st.top_words("xqc", 2)[0][1] == 6
    snap = st.snapshot("XQC")
    assert snap["total_messages"] == 7 and snap["unique_chatters"] == 4
    assert st.messages_per_minute("empty") == 0
