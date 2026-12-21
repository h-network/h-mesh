import base64
import json
import os
import sys
import tempfile
import unittest
from collections import defaultdict, deque
from pathlib import Path
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
import redis

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.channels import send
from core.envelope import parse
from core.keys import incarnation_key, prefix
from modules.tmux import (
    attachment_opener,
    command_opener,
    deliver_tmux,
    mark_delivery_pending,
    message_opener,
    messages_opener,
)
from modules.tmux.port import message_stamp


POD = "testpod"
TENANT = "testtenant"


class FakeRedis:
    def __init__(self):
        self.lists = defaultdict(deque)
        self.hashes = defaultdict(dict)
        self.kv = {}
        self.streams = defaultdict(list)

    def rpush(self, key, *values):
        self.lists[key].extend(values)
        return len(self.lists[key])

    def lpop(self, key):
        return self.lists[key].popleft() if self.lists[key] else None

    def lindex(self, key, index):
        try:
            return self.lists[key][index]
        except IndexError:
            return None

    def lmove(self, source, destination, src="LEFT", dest="RIGHT"):
        if not self.lists[source]:
            return None
        value = self.lists[source].popleft()
        self.lists[destination].append(value)
        return value

    def blmove(self, source, destination, timeout, src="LEFT", dest="RIGHT"):
        return self.lmove(source, destination, src=src, dest=dest)

    def lrem(self, key, count, value):
        try:
            self.lists[key].remove(value)
        except ValueError:
            return 0
        return 1

    def llen(self, key):
        return len(self.lists[key])

    def blpop(self, keys, timeout=0):
        if isinstance(keys, str):
            keys = [keys]
        for key in keys:
            if self.lists[key]:
                return key, self.lists[key].popleft()
        return None

    def hset(self, key, field=None, value=None, mapping=None):
        if mapping:
            self.hashes[key].update(mapping)
            return len(mapping)
        self.hashes[key][field] = value
        return 1

    def hsetnx(self, key, field, value):
        if field in self.hashes[key]:
            return 0
        self.hashes[key][field] = value
        return 1

    def hget(self, key, field):
        return self.hashes[key].get(field)

    def hdel(self, key, *fields):
        count = 0
        for field in fields:
            if self.hashes[key].pop(field, None) is not None:
                count += 1
        return count

    def get(self, key):
        return self.kv.get(key)

    def set(self, key, value, nx=False, px=None, ex=None):
        if nx and key in self.kv:
            return False
        self.kv[key] = value
        return True

    def xadd(self, key, fields, maxlen=None, approximate=False):
        self.streams[key].append(fields)
        return f"{len(self.streams[key])}-0"

    def eval(self, script, key_count, *args):
        keys = args[:key_count]
        argv = args[key_count:]
        if "core delivery lock release" in script:
            key, token = keys[0], argv[0]
            if self.kv.get(key) != token:
                return 0
            self.kv.pop(key, None)
            return 1
        if "core receive processing-to-dead" in script:
            processing, dead = keys
            raw = argv[0]
            if self.lrem(processing, 1, raw) != 1:
                return 0
            self.rpush(dead, raw)
            return 1
        if "core receive custody transfer" in script:
            source, destination = keys
            old, new = argv[0], argv[1]
            if self.lrem(source, 1, old) != 1:
                return 0
            self.rpush(destination, new)
            cap = int(argv[2])
            while cap > 0 and len(self.lists[destination]) > cap:
                self.lists[destination].popleft()
            return 1
        if "core delivery lock renew" in script:
            key, token = keys[0], argv[0]
            return int(self.kv.get(key) == token)
        if "core unreplied increment" in script:
            key, client, since = keys[0], argv[0], argv[1]
            existing = self.hget(key, client)
            data = json.loads(existing) if existing else None
            if (
                isinstance(data, dict)
                and isinstance(data.get("count"), (int, float))
                and isinstance(data.get("since"), str)
                and data["since"]
            ):
                value = {"count": data["count"] + 1, "since": min(data["since"], since)}
            else:
                value = {"count": 1, "since": since}
            self.hset(key, client, json.dumps(value, separators=(",", ":")))
            return value["count"]
        if "reply_correlation verify delivery" in script:
            incarnation_key, claim_key = keys
            expected = argv[0]
            current = self.get(incarnation_key)
            if current is None or current != expected:
                return None
            return self.get(claim_key)
        raise AssertionError(f"unexpected Lua script: {script}")


class TmuxPortTests(unittest.TestCase):
    def setUp(self):
        self.redis = FakeRedis()
        self.registry = prefix(POD, TENANT, resource="registry")
        self.recipient_observations = patch("core.channels._emit_for_recipient")
        self.emit_for_recipient = self.recipient_observations.start()
        self.addCleanup(self.recipient_observations.stop)

    def register(self, **agents):
        for agent, port_type in agents.items():
            self.redis.hset(self.registry, agent, port_type)

    @patch("modules.tmux.port.submit_text")
    @patch("modules.tmux.port.list_windows", return_value={"alice", "bob"})
    def test_deliver_tmux_message(self, mock_list, mock_submit):
        self.register(alice="tmux", bob="tmux")
        stream_id = send(
            self.redis, pod=POD, tenant=TENANT, source="alice",
            destination="bob", payload={"text": "hello bob"},
        )
        # Move from alice egress to bob ingress
        raw = self.redis.lpop(prefix(POD, TENANT, "alice", "egress"))
        self.redis.rpush(prefix(POD, TENANT, "bob", "ingress"), raw)

        deliver_tmux(self.redis, pod=POD, tenant=TENANT, agent="bob", session_name="testtenant")

        mock_submit.assert_called_once_with(
            "testtenant", "bob", f"{message_stamp(parse(raw))}[message from alice] hello bob\n",
            stream_id=stream_id, socket=None,
        )

    @patch("modules.tmux.port.submit_text")
    @patch("modules.tmux.port.list_windows", return_value={"alice", "bob"})
    def test_a_failed_paste_never_counts_as_delivered(self, mock_list, mock_submit):
        # record_delivered runs after submit_text, not before: if the paste
        # itself fails, neither the message nor any reply hint reached the
        # pane, so a later --reply-to naming this id must not validate.
        from lib.reply_correlation import was_delivered

        # An established incarnation for bob, so the eventual False below is
        # proven by the failed-paste protection this test names, not merely
        # by the absence of an incarnation (a different, unrelated reason
        # was_delivered would also return False for).
        self.redis.set(incarnation_key(POD, TENANT, "bob"), "test-incarnation")
        self.register(alice="tmux", bob="tmux")
        stream_id = send(
            self.redis, pod=POD, tenant=TENANT, source="alice",
            destination="bob", payload={"text": "hello bob"},
        )
        raw = self.redis.lpop(prefix(POD, TENANT, "alice", "egress"))
        self.redis.rpush(prefix(POD, TENANT, "bob", "ingress"), raw)
        mock_submit.side_effect = RuntimeError("tmux paste failed")

        # A generic opener exception cannot prove whether an external paste
        # happened, so receive preserves it as unresolved rather than falsely
        # dead-lettering or replaying it.
        deliver_tmux(self.redis, pod=POD, tenant=TENANT, agent="bob", session_name="testtenant")
        unresolved = self.redis.lists[prefix(POD, TENANT, resource="unresolved")]
        self.assertEqual(
            [parse(json.loads(record)["envelope"])["stream_id"] for record in unresolved],
            [stream_id],
        )

        self.assertFalse(
            was_delivered(self.redis, pod=POD, tenant=TENANT, agent="bob", stream_id=stream_id, source="alice")
        )

    @patch("modules.tmux.port.submit_text")
    @patch("modules.tmux.port.list_windows", return_value={"alice", "bob"})
    def test_deliver_tmux_message_from_api_adds_reply_notice(self, mock_list, mock_submit):
        self.register(telegram="api", bob="tmux")
        stream_id = send(
            self.redis, pod=POD, tenant=TENANT, source="telegram",
            destination="bob", payload={"text": "ping"},
        )
        raw = self.redis.lpop(prefix(POD, TENANT, "telegram", "egress"))
        self.redis.rpush(prefix(POD, TENANT, "bob", "ingress"), raw)

        deliver_tmux(self.redis, pod=POD, tenant=TENANT, agent="bob", session_name="testtenant")

        expected_msg = (
            f"{message_stamp(parse(raw))}[message from telegram] ping\n"
            f'[reply to telegram: h-mesh-office send -a telegram --reply-to {stream_id} "..."]\n'
        )
        mock_submit.assert_called_once_with(
            "testtenant", "bob", expected_msg,
            stream_id=stream_id, socket=None,
        )

    @patch("modules.tmux.port.submit_text")
    @patch("modules.tmux.port.list_windows", return_value={"bob"})
    def test_deliver_tmux_command(self, mock_list, mock_submit):
        self.register(alice="tmux", bob="tmux")
        stream_id = send(
            self.redis, pod=POD, tenant=TENANT, source="alice",
            destination="bob", payload={"text": "echo hi"}, kind="Command",
        )
        raw = self.redis.lpop(prefix(POD, TENANT, "alice", "egress"))
        self.redis.rpush(prefix(POD, TENANT, "bob", "ingress"), raw)

        deliver_tmux(self.redis, pod=POD, tenant=TENANT, agent="bob", session_name="testtenant")

        mock_submit.assert_called_once_with(
            "testtenant", "bob", "echo hi\n",
            stream_id=stream_id, socket=None,
        )

    def test_deliver_tmux_add_ticket(self):
        self.register(alice="tmux", bob="tmux")
        stream_id = send(
            self.redis, pod=POD, tenant=TENANT, source="alice",
            destination="bob", payload={"id": "t1", "title": "Fix bug", "description": "urgent"},
            kind="AddTicket",
        )
        raw = self.redis.lpop(prefix(POD, TENANT, "alice", "egress"))
        self.redis.rpush(prefix(POD, TENANT, "bob", "ingress"), raw)

        deliver_tmux(self.redis, pod=POD, tenant=TENANT, agent="bob", session_name="testtenant")

        todo_key = prefix(POD, TENANT, agent="bob", resource="tasks.todo")
        ticket_raw = self.redis.lpop(todo_key)
        self.assertIsNotNone(ticket_raw)
        ticket = json.loads(ticket_raw)
        self.assertEqual(ticket["id"], "t1")
        self.assertEqual(ticket["title"], "Fix bug")

    def test_add_ticket_nonpositive_write_result_routes_unresolved(self):
        """An impossible RPUSH response is uncertainty, not proven rejection."""
        self.register(alice="tmux", bob="tmux")
        stream_id = send(
            self.redis,
            pod=POD,
            tenant=TENANT,
            source="alice",
            destination="bob",
            payload={"id": "t1", "title": "outcome unknown"},
            kind="AddTicket",
        )
        raw = self.redis.lpop(prefix(POD, TENANT, "alice", "egress"))
        self.redis.rpush(prefix(POD, TENANT, "bob", "ingress"), raw)
        todo = prefix(POD, TENANT, agent="bob", resource="tasks.todo")

        class NonpositiveBoardWrite:
            def __getattr__(_, name):
                return getattr(self.redis, name)

            def rpush(_, key, *values):
                if key == todo:
                    return 0
                return self.redis.rpush(key, *values)

        deliver_tmux(
            NonpositiveBoardWrite(),
            pod=POD,
            tenant=TENANT,
            agent="bob",
            session_name=TENANT,
        )

        self.assertEqual(list(self.redis.lists[todo]), [])
        self.assertEqual(list(self.redis.lists[prefix(POD, TENANT, "bob", "dead")]), [])
        records = self.redis.lists[prefix(POD, TENANT, resource="unresolved")]
        self.assertEqual(
            [parse(json.loads(record)["envelope"])["stream_id"] for record in records],
            [stream_id],
        )

    def _assert_add_ticket_observer_failure_keeps_confirmed_custody(self, observer):
        self.register(alice="tmux", bob="tmux")
        stream_id = send(
            self.redis,
            pod=POD,
            tenant=TENANT,
            source="alice",
            destination="bob",
            payload={"id": "t1", "title": "confirmed board write"},
            kind="AddTicket",
        )
        raw = self.redis.lpop(prefix(POD, TENANT, "alice", "egress"))
        self.redis.rpush(prefix(POD, TENANT, "bob", "ingress"), raw)

        with patch(observer, side_effect=OSError("observer unavailable")):
            deliver_tmux(
                self.redis,
                pod=POD,
                tenant=TENANT,
                agent="bob",
                session_name=TENANT,
            )

        todo = self.redis.lists[prefix(POD, TENANT, agent="bob", resource="tasks.todo")]
        self.assertEqual([json.loads(value)["id"] for value in todo], ["t1"])
        self.assertEqual(list(self.redis.lists[prefix(POD, TENANT, "bob", "dead")]), [])
        self.assertEqual(list(self.redis.lists[prefix(POD, TENANT, resource="unresolved")]), [])
        opened = self.redis.lists[prefix(POD, TENANT, "bob", "opened")]
        self.assertEqual([parse(value)["stream_id"] for value in opened], [stream_id])

    def test_add_ticket_success_log_failure_keeps_confirmed_custody(self):
        """A broken success logger must not downgrade created work to unknown."""
        self._assert_add_ticket_observer_failure_keeps_confirmed_custody(
            "lib.board_interaction.log_record"
        )

    def test_add_ticket_task_event_failure_keeps_confirmed_custody(self):
        """A broken audit writer must not downgrade created work to unknown."""
        self._assert_add_ticket_observer_failure_keeps_confirmed_custody(
            "lib.board_interaction.record_task_event"
        )

    def test_add_ticket_success_log_failure_still_attempts_task_audit(self):
        """One broken observer must not silently suppress the sibling audit."""
        self.register(alice="tmux", bob="tmux")
        created_ts = "2026-09-02T08:00:00.000Z"
        stream_id = send(
            self.redis,
            pod=POD,
            tenant=TENANT,
            source="alice",
            destination="bob",
            payload={
                "v": 1,
                "id": "t1",
                "title": "confirmed board write",
                "created_ts": created_ts,
            },
            kind="AddTicket",
        )
        raw = self.redis.lpop(prefix(POD, TENANT, "alice", "egress"))
        self.redis.rpush(prefix(POD, TENANT, "bob", "ingress"), raw)

        with (
            patch("lib.board_interaction.log_record", side_effect=OSError("stdout broken")),
            patch("lib.board_interaction.record_task_event") as task_event,
        ):
            deliver_tmux(
                self.redis,
                pod=POD,
                tenant=TENANT,
                agent="bob",
                session_name=TENANT,
            )

        task_event.assert_called_once_with(
            "add",
            id="t1",
            title="confirmed board write",
            agent="bob",
            actor="alice",
            timestamp=created_ts,
        )
        opened = self.redis.lists[prefix(POD, TENANT, "bob", "opened")]
        self.assertEqual([parse(value)["stream_id"] for value in opened], [stream_id])

    @patch("modules.tmux.port.submit_text")
    @patch("modules.tmux.port.list_windows", return_value={"bob"})
    def test_deliver_tmux_attachment(self, mock_list, mock_submit):
        self.register(alice="tmux", bob="tmux")
        content = b"sample content"
        b64 = base64.b64encode(content).decode("ascii")
        with tempfile.TemporaryDirectory() as tmpdir:
            stream_id = send(
                self.redis, pod=POD, tenant=TENANT, source="alice",
                destination="bob",
                payload={
                    "filename": "sample.txt",
                    "mime_type": "text/plain",
                    "content_base64": b64,
                    "caption": "look at this",
                },
                kind="Attachment",
            )
            raw = self.redis.lpop(prefix(POD, TENANT, "alice", "egress"))
            self.redis.rpush(prefix(POD, TENANT, "bob", "ingress"), raw)

            # We pass attachment_opener kwargs or patch workdir_root
            with patch("modules.tmux.port.attachment_opener", side_effect=lambda **kw: attachment_opener(workdir_root=tmpdir, **kw)):
                deliver_tmux(self.redis, pod=POD, tenant=TENANT, agent="bob", session_name="testtenant")

            saved_file = Path(tmpdir) / "bob" / "attachments" / stream_id / "sample.txt"
            self.assertTrue(saved_file.is_file())
            self.assertEqual(saved_file.read_bytes(), content)

            expected_notice = (
                f"[attachment from alice] saved to {saved_file} (text/plain, {len(content)} bytes)\n"
                "[attachment caption] look at this\n"
            )
            mock_submit.assert_called_once_with(
                "testtenant", "bob", expected_notice,
                stream_id=stream_id, socket=None,
            )

    @patch("modules.tmux.port.list_windows", return_value=set())
    def test_deliver_tmux_missing_window_dead_letters(self, mock_list):
        self.register(alice="tmux", bob="tmux")
        stream_id = send(
            self.redis, pod=POD, tenant=TENANT, source="alice",
            destination="bob", payload={"text": "hello"},
        )
        raw = self.redis.lpop(prefix(POD, TENANT, "alice", "egress"))
        self.redis.rpush(prefix(POD, TENANT, "bob", "ingress"), raw)

        deliver_tmux(self.redis, pod=POD, tenant=TENANT, agent="bob", session_name="testtenant")

        dead_key = prefix(POD, TENANT, "bob", "dead")
        dead_raw = self.redis.lpop(dead_key)
        self.assertIsNotNone(dead_raw)
        self.assertEqual(parse(dead_raw)["stream_id"], stream_id)

    @patch("modules.tmux.port.submit_text")
    @patch("modules.tmux.port.list_windows", return_value={"bob"})
    def test_deliver_tmux_drains_queued_envelopes_in_one_call(self, mock_list, mock_submit):
        self.register(alice="tmux", bob="tmux")
        id1 = send(self.redis, pod=POD, tenant=TENANT, source="alice", destination="bob", payload={"text": "msg 1"})
        raw1 = self.redis.lpop(prefix(POD, TENANT, "alice", "egress"))
        id2 = send(self.redis, pod=POD, tenant=TENANT, source="alice", destination="bob", payload={"text": "msg 2"})
        raw2 = self.redis.lpop(prefix(POD, TENANT, "alice", "egress"))

        self.redis.rpush(prefix(POD, TENANT, "bob", "ingress"), raw1, raw2)

        deliver_tmux(self.redis, pod=POD, tenant=TENANT, agent="bob", session_name="testtenant")
        self.assertEqual(mock_submit.call_count, 2)
        self.assertEqual(
            [(call.args[2], call.kwargs["stream_id"]) for call in mock_submit.call_args_list],
            [
                (f"{message_stamp(parse(raw1))}[message from alice] msg 1\n", id1),
                (f"{message_stamp(parse(raw2))}[message from alice] msg 2\n", id2),
            ],
        )
        self.assertIsNone(self.redis.lpop(prefix(POD, TENANT, "bob", "ingress")))

    def test_mark_delivery_pending(self):
        # When CLI is not set or bash, no markers are written
        mark_delivery_pending(self.redis, POD, TENANT, "bob", "sid-1")
        self.assertEqual(len(self.redis.streams[prefix(POD, TENANT, agent="bob", resource="pending.verify")]), 0)

        # When CLI is claude, markers are written
        self.redis.set(prefix(POD, TENANT, agent="bob", resource="launch"), "claude")
        mark_delivery_pending(self.redis, POD, TENANT, "bob", "sid-2", correlation_id="corr-1")
        verify_entries = self.redis.streams[prefix(POD, TENANT, agent="bob", resource="pending.verify")]
        markers_entries = self.redis.streams[prefix(POD, TENANT, agent="bob", resource="delivery.markers")]
        self.assertEqual(len(verify_entries), 1)
        self.assertEqual(verify_entries[0]["stream_id"], "sid-2")
        self.assertEqual(verify_entries[0]["correlation_id"], "corr-1")
        self.assertEqual(len(markers_entries), 1)
        self.assertEqual(markers_entries[0]["stream_id"], "sid-2")

        # When CLI is agy, markers are written
        self.redis.set(prefix(POD, TENANT, agent="bob", resource="launch"), "agy")
        mark_delivery_pending(self.redis, POD, TENANT, "bob", "sid-3")
        self.assertEqual(len(self.redis.streams[prefix(POD, TENANT, agent="bob", resource="pending.verify")]), 2)

    @patch("modules.tmux.port.deliver_tmux")
    @patch("redis.Redis.from_url")
    @patch("signal.signal")
    def test_main_entrypoint(self, mock_signal, mock_redis_from_url, mock_deliver):
        import signal
        from modules.tmux.port import main

        mock_redis_from_url.return_value = self.redis
        env = {"POD": POD, "TENANT": TENANT, "REDIS_URL": "redis://127.0.0.1:6379/0"}
        with patch.dict(os.environ, env):
            main(["bob"])

        mock_signal.assert_called_once_with(signal.SIGCHLD, signal.SIG_DFL)
        mock_deliver.assert_called_once_with(self.redis, pod=POD, tenant=TENANT, agent="bob")

    @patch("modules.tmux.port.deliver_tmux")
    @patch("redis.Redis.from_url")
    @patch("signal.signal")
    def test_main_entrypoint_skips_when_paused(self, mock_signal, mock_redis_from_url, mock_deliver):
        from modules.tmux.port import main

        mock_redis_from_url.return_value = self.redis
        self.redis.set(prefix(POD, TENANT, agent="bob", resource="paused"), "1")
        env = {"POD": POD, "TENANT": TENANT, "REDIS_URL": "redis://127.0.0.1:6379/0"}
        with patch.dict(os.environ, env):
            main(["bob"])

        mock_deliver.assert_not_called()

    @patch("signal.signal")
    def test_main_entrypoint_missing_arg_exits(self, mock_signal):
        from modules.tmux.port import main

        with self.assertRaises(SystemExit) as cm:
            main([])
        self.assertEqual(cm.exception.code, 1)


if __name__ == "__main__":
    unittest.main()


def test_add_ticket_response_loss_routes_identity_unresolved_on_real_redis():
    """A ticket that genuinely landed must not make its envelope look rejected."""
    r = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"))
    try:
        r.ping()
    except redis.RedisError:
        pytest.skip("real Redis server not available at REDIS_URL")

    tenant = f"board-write-unknown-{uuid4().hex[:12]}"
    agent = "recipient"
    todo = prefix(POD, tenant, agent=agent, resource="tasks.todo")
    dead = prefix(POD, tenant, agent=agent, resource="dead")
    unresolved = prefix(POD, tenant, resource="unresolved")
    registry = prefix(POD, tenant, resource="registry")
    r.hset(registry, mapping={"sender": "tmux", agent: "tmux"})

    class RpushLandsThenFails:
        def __init__(self, client, target):
            self.client = client
            self.target = target

        def __getattr__(self, name):
            return getattr(self.client, name)

        def rpush(self, key, *values):
            result = self.client.rpush(key, *values)
            if key == self.target:
                raise ConnectionError("response lost after board write")
            return result

    try:
        stream_id = send(
            r,
            pod=POD,
            tenant=tenant,
            source="sender",
            destination=agent,
            payload={"id": "landed-ticket", "title": "must remain traceable"},
            kind="AddTicket",
        )
        raw = r.lpop(prefix(POD, tenant, "sender", "egress"))
        r.rpush(prefix(POD, tenant, agent, "ingress"), raw)

        deliver_tmux(
            RpushLandsThenFails(r, todo),
            pod=POD,
            tenant=tenant,
            agent=agent,
            session_name=tenant,
        )

        tickets = [json.loads(value) for value in r.lrange(todo, 0, -1)]
        assert [ticket["id"] for ticket in tickets] == ["landed-ticket"]
        dead_ids = [parse(value)["stream_id"] for value in r.lrange(dead, 0, -1)]
        unresolved_ids = [
            parse(json.loads(value)["envelope"])["stream_id"]
            for value in r.lrange(unresolved, 0, -1)
        ]
        assert stream_id not in dead_ids
        assert unresolved_ids == [stream_id]
    finally:
        keys = r.keys(prefix(POD, tenant) + ":*")
        if keys:
            r.delete(*keys)
