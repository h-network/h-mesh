import sys
import threading
import time
import unittest
from collections import defaultdict, deque
from pathlib import Path
from unittest.mock import patch


H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.dispatch import (
    delivery_lock,
    dispatch_ingress,
    get_handler,
    register_type,
    reset_registry,
    run_delivery_kick,
    unregister_type,
)
from core.keys import prefix


POD = "mesh"
TENANT = "office"
AGENT = "worker"


class DispatchRedis:
    def __init__(self):
        self.hashes = defaultdict(dict)
        self.lists = defaultdict(deque)
        self.values = {}
        self.expiries = {}
        self.lock = threading.Lock()
        self.setnx_contention = threading.Event()
        self.after_drain = None
        self.eval_calls = 0

    def get(self, key):
        with self.lock:
            self._expire(key)
            return self.values.get(key)

    def set(self, key, value, nx=False, px=None):
        with self.lock:
            self._expire(key)
            if nx and key in self.values:
                self.setnx_contention.set()
                return False
            self.values[key] = value
            if px is not None:
                self.expiries[key] = time.monotonic() + px / 1000
            else:
                self.expiries.pop(key, None)
            return True

    def _expire(self, key):
        expiry = self.expiries.get(key)
        if expiry is not None and time.monotonic() >= expiry:
            self.values.pop(key, None)
            self.expiries.pop(key, None)

    def hget(self, key, field):
        with self.lock:
            return self.hashes[key].get(field)

    def hset(self, key, field, value):
        with self.lock:
            self.hashes[key][field] = value

    def hsetnx(self, key, field, value):
        with self.lock:
            if field in self.hashes[key]:
                self.hsetnx_contention.set()
                return 0
            self.hashes[key][field] = value
            return 1

    def hdel(self, key, field):
        with self.lock:
            return int(self.hashes[key].pop(field, None) is not None)

    def lrange(self, key, start, stop):
        with self.lock:
            values = list(self.lists[key])
        return values[start:] if stop == -1 else values[start : stop + 1]

    def delete(self, key):
        with self.lock:
            existed = key in self.lists or key in self.values or key in self.hashes
            self.lists.pop(key, None)
            self.values.pop(key, None)
            self.expiries.pop(key, None)
            self.hashes.pop(key, None)
            return int(existed)

    def rpush(self, key, *values):
        with self.lock:
            self.lists[key].extend(values)
            return len(self.lists[key])

    def eval(self, script, key_count, *args):
        if "core delivery lock renew" in script:
            key, token, lease_ms = args
            with self.lock:
                self._expire(key)
                if self.values.get(key) != token:
                    return 0
                self.expiries[key] = time.monotonic() + int(lease_ms) / 1000
                return 1
        if "core delivery lock release" in script:
            key, token = args
            with self.lock:
                self._expire(key)
                if self.values.get(key) != token:
                    return 0
                self.values.pop(key, None)
                self.expiries.pop(key, None)
                return 1
        self.assert_drain_script(script, key_count)
        key = args[0]
        with self.lock:
            self.eval_calls += 1
            items = list(self.lists.pop(key, ()))
        if self.after_drain is not None:
            self.after_drain()
        return items

    @staticmethod
    def assert_drain_script(script, key_count):
        if "core unroutable ingress drain" not in script or key_count != 1:
            raise AssertionError("unexpected Redis script")


class DispatchTests(unittest.TestCase):
    def setUp(self):
        reset_registry()
        self.addCleanup(reset_registry)
        self.redis = DispatchRedis()
        self.registry = prefix(POD, TENANT, resource="registry")

    def test_dispatch_calls_registered_handler_with_destination_context(self):
        calls = []

        def handler(**kwargs):
            calls.append(kwargs)

        register_type("example", handler)
        self.redis.hset(self.registry, AGENT, b"example")
        dispatch_ingress(self.redis, pod=POD, tenant=TENANT, agent=AGENT)
        self.assertEqual(
            calls,
            [{"r": self.redis, "pod": POD, "tenant": TENANT, "agent": AGENT}],
        )

    def test_missing_handler_moves_all_current_ingress_to_dead_letter(self):
        self.redis.hset(self.registry, AGENT, "unknown")
        ingress = prefix(POD, TENANT, AGENT, "ingress")
        dead = prefix(POD, TENANT, AGENT, "dead")
        self.redis.rpush(ingress, b"first", b"second")
        dispatch_ingress(self.redis, pod=POD, tenant=TENANT, agent=AGENT)
        self.assertEqual(self.redis.eval_calls, 1)
        self.assertEqual(list(self.redis.lists[ingress]), [])
        self.assertEqual(list(self.redis.lists[dead]), [b"first", b"second"])

    def test_unroutable_drain_preserves_ingress_appended_after_atomic_snapshot(self):
        self.redis.hset(self.registry, AGENT, "unknown")
        ingress = prefix(POD, TENANT, AGENT, "ingress")
        dead = prefix(POD, TENANT, AGENT, "dead")
        self.redis.rpush(ingress, b"snapshot")
        self.redis.after_drain = lambda: self.redis.rpush(ingress, b"concurrent")
        dispatch_ingress(self.redis, pod=POD, tenant=TENANT, agent=AGENT)
        self.assertEqual(list(self.redis.lists[dead]), [b"snapshot"])
        self.assertEqual(list(self.redis.lists[ingress]), [b"concurrent"])

    def test_paused_destination_is_not_dispatched_or_dead_lettered(self):
        calls = []
        register_type("example", lambda **kwargs: calls.append(kwargs))
        self.redis.hset(self.registry, AGENT, "example")
        self.redis.set(prefix(POD, TENANT, AGENT, "paused"), "1")
        ingress = prefix(POD, TENANT, AGENT, "ingress")
        self.redis.rpush(ingress, "waiting")
        dispatch_ingress(self.redis, pod=POD, tenant=TENANT, agent=AGENT)
        self.assertEqual(calls, [])
        self.assertEqual(list(self.redis.lists[ingress]), ["waiting"])

    def test_register_override_unregister_and_reset_registry(self):
        first = lambda **kwargs: None
        second = lambda **kwargs: None
        register_type("example", first)
        self.assertIs(get_handler("example"), first)
        register_type("example", second)
        self.assertIs(get_handler("example"), second)
        unregister_type("example")
        self.assertIsNone(get_handler("example"))
        unregister_type("example")
        register_type("temporary", first)
        reset_registry()
        self.assertIsNone(get_handler("temporary"))

    def test_register_resolves_lazy_handler_and_rejects_invalid_handlers(self):
        register_type("lazy", (__name__, "sample_lazy_handler"))
        self.assertIs(get_handler("lazy"), sample_lazy_handler)
        for handler in (None, "not-callable", ("missing.dispatch.module", "handler")):
            with self.subTest(handler=handler):
                with self.assertRaisesRegex(ValueError, "invalid delivery handler"):
                    register_type("invalid", handler)

    def test_a_spec_that_stops_resolving_is_logged_at_error(self):
        """Registration validates the spec once; lookup resolves it again, so
        a handler can pass registration and still be gone (or no longer
        callable) at delivery time. Both branches return None to a caller that
        cannot tell why -- the log line IS the explanation, and it stays at
        ERROR so the process's own threshold never decides whether an
        undeliverable port_type is explained or not."""
        module = sys.modules[__name__]
        handler = sample_lazy_handler
        self.addCleanup(setattr, module, "sample_lazy_handler", handler)
        register_type("lazy", (__name__, "sample_lazy_handler"))

        delattr(module, "sample_lazy_handler")
        with self.assertLogs("core.dispatch", level="ERROR") as captured:
            self.assertIsNone(get_handler("lazy"))
        self.assertIn("failed to import delivery handler", captured.output[0])

        setattr(module, "sample_lazy_handler", "no longer callable")
        with self.assertLogs("core.dispatch", level="ERROR") as captured:
            self.assertIsNone(get_handler("lazy"))
        self.assertIn("is not callable", captured.output[0])

    def test_register_rejects_falsy_port_type_names(self):
        for name in ("", None, 0):
            with self.subTest(name=name):
                with self.assertRaisesRegex(ValueError, "port_type name must be non-empty"):
                    register_type(name, sample_lazy_handler)

    def test_delivery_kick_serializes_concurrent_dispatches_and_releases_tag(self):
        entered_first = threading.Event()
        release_first = threading.Event()
        state_lock = threading.Lock()
        calls = 0
        active = 0
        max_active = 0
        errors = []

        def handler(**kwargs):
            nonlocal calls, active, max_active
            with state_lock:
                calls += 1
                active += 1
                max_active = max(max_active, active)
                call_number = calls
            if call_number == 1:
                entered_first.set()
                if not release_first.wait(timeout=2):
                    raise AssertionError("test did not release first dispatch")
            with state_lock:
                active -= 1

        def kick():
            try:
                run_delivery_kick(AGENT, pod=POD, tenant=TENANT, r=self.redis)
            except BaseException as exc:
                errors.append(exc)

        register_type("example", handler)
        self.redis.hset(self.registry, AGENT, "example")
        first = threading.Thread(target=kick)
        second = threading.Thread(target=kick)
        first.start()
        self.assertTrue(entered_first.wait(timeout=1))
        second.start()
        try:
            self.assertTrue(self.redis.setnx_contention.wait(timeout=1))
            self.assertEqual(calls, 1, "second dispatch entered while busy tag was held")
        finally:
            release_first.set()
            first.join(timeout=2)
            second.join(timeout=2)

        self.assertFalse(first.is_alive())
        self.assertFalse(second.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(calls, 2)
        self.assertEqual(max_active, 1)
        delivering = prefix(POD, TENANT, agent=AGENT, resource="delivering")
        self.assertIsNone(self.redis.get(delivering))

    def test_delivery_lock_recovers_after_dead_holders_lease_expires(self):
        key = prefix(POD, TENANT, agent=AGENT, resource="delivering")
        self.redis.set(key, "dead-holder", nx=True, px=20)

        with delivery_lock(
            self.redis, pod=POD, tenant=TENANT, agent=AGENT,
            lease_ms=100, acquire_timeout=0.5, poll_interval=0.005,
        ):
            self.assertNotEqual(self.redis.get(key), "dead-holder")

        self.assertIsNone(self.redis.get(key))

    def test_delivery_lock_release_does_not_delete_successors_lease(self):
        key = prefix(POD, TENANT, agent=AGENT, resource="delivering")
        with delivery_lock(
            self.redis, pod=POD, tenant=TENANT, agent=AGENT,
            lease_ms=1000, acquire_timeout=0.1, poll_interval=0.005,
        ):
            self.redis.set(key, "successor", px=1000)

        self.assertEqual(self.redis.get(key), "successor")

    def test_delivery_lock_renews_while_live_holder_is_running(self):
        first_entered = threading.Event()
        release_first = threading.Event()
        second_entered = threading.Event()

        def hold_first():
            with delivery_lock(
                self.redis, pod=POD, tenant=TENANT, agent=AGENT,
                lease_ms=30, acquire_timeout=0.5, poll_interval=0.002,
            ):
                first_entered.set()
                release_first.wait(timeout=1)

        def enter_second():
            with delivery_lock(
                self.redis, pod=POD, tenant=TENANT, agent=AGENT,
                lease_ms=30, acquire_timeout=0.5, poll_interval=0.002,
            ):
                second_entered.set()

        first = threading.Thread(target=hold_first)
        second = threading.Thread(target=enter_second)
        first.start()
        self.assertTrue(first_entered.wait(timeout=1))
        second.start()
        time.sleep(0.08)  # More than two unrenewed lease periods.
        self.assertFalse(second_entered.is_set())
        release_first.set()
        first.join(timeout=1)
        second.join(timeout=1)
        self.assertTrue(second_entered.is_set())

    def test_delivery_lock_acquire_is_bounded_and_diagnostic(self):
        key = prefix(POD, TENANT, agent=AGENT, resource="delivering")
        self.redis.set(key, "live-holder", nx=True, px=1000)

        with patch("core.dispatch.log_record") as record:
            with self.assertRaisesRegex(TimeoutError, "acquisition timed out"):
                with delivery_lock(
                    self.redis, pod=POD, tenant=TENANT, agent=AGENT,
                    lease_ms=100, acquire_timeout=0.02, poll_interval=0.005,
                ):
                    pass

        record.assert_called_once()
        self.assertEqual(record.call_args.args[:2], ("dispatch", "delivery_lock_timeout"))


def sample_lazy_handler(**kwargs):
    return None


if __name__ == "__main__":
    unittest.main()
