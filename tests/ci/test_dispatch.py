import os
import sys
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import redis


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


class _RedisProxy:
    """Delegates to a real Redis; subclasses add one narrow observation or race seam."""

    def __init__(self, real):
        self._real = real

    def __getattr__(self, name):
        return getattr(self._real, name)


class AfterDrainRedis(_RedisProxy):
    """Runs a hook right after the real drain script, i.e. a writer racing the snapshot."""

    def __init__(self, real, after_drain):
        super().__init__(real)
        self.after_drain = after_drain

    def eval(self, script, key_count, *args):
        result = self._real.eval(script, key_count, *args)
        if "core unroutable ingress drain" in script:
            self.after_drain()
        return result


class ContentionRedis(_RedisProxy):
    """Signals when a SET NX is refused, i.e. a second dispatch met the held lease."""

    def __init__(self, real):
        super().__init__(real)
        self.setnx_contention = threading.Event()

    def set(self, key, value, *args, **kwargs):
        result = self._real.set(key, value, *args, **kwargs)
        if kwargs.get("nx") and not result:
            self.setnx_contention.set()
        return result


class DispatchTests(unittest.TestCase):
    def setUp(self):
        reset_registry()
        self.addCleanup(reset_registry)
        self.redis = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"))
        try:
            self.redis.ping()
        except Exception:
            self.skipTest("real Redis server not available at REDIS_URL")
        self.tenant = f"dispatch-{uuid4().hex[:12]}"
        self.addCleanup(self._drop_tenant_keys)
        self.registry = prefix(POD, self.tenant, resource="registry")

    def _drop_tenant_keys(self):
        keys = self.redis.keys(prefix(POD, self.tenant) + ":*")
        if keys:
            self.redis.delete(*keys)
        self.redis.close()

    def test_dispatch_calls_registered_handler_with_destination_context(self):
        calls = []

        def handler(**kwargs):
            calls.append(kwargs)

        register_type("example", handler)
        self.redis.hset(self.registry, AGENT, b"example")
        dispatch_ingress(self.redis, pod=POD, tenant=self.tenant, agent=AGENT)
        self.assertEqual(
            calls,
            [{"r": self.redis, "pod": POD, "tenant": self.tenant, "agent": AGENT}],
        )

    def test_missing_handler_moves_all_current_ingress_to_dead_letter(self):
        self.redis.hset(self.registry, AGENT, "unknown")
        ingress = prefix(POD, self.tenant, AGENT, "ingress")
        dead = prefix(POD, self.tenant, AGENT, "dead")
        self.redis.rpush(ingress, b"first", b"second")
        dispatch_ingress(self.redis, pod=POD, tenant=self.tenant, agent=AGENT)
        self.assertEqual(self.redis.lrange(ingress, 0, -1), [])
        self.assertEqual(self.redis.lrange(dead, 0, -1), [b"first", b"second"])

    def test_unroutable_drain_preserves_ingress_appended_after_atomic_snapshot(self):
        self.redis.hset(self.registry, AGENT, "unknown")
        ingress = prefix(POD, self.tenant, AGENT, "ingress")
        dead = prefix(POD, self.tenant, AGENT, "dead")
        self.redis.rpush(ingress, b"snapshot")
        racing = AfterDrainRedis(self.redis, lambda: self.redis.rpush(ingress, b"concurrent"))
        dispatch_ingress(racing, pod=POD, tenant=self.tenant, agent=AGENT)
        self.assertEqual(self.redis.lrange(dead, 0, -1), [b"snapshot"])
        self.assertEqual(self.redis.lrange(ingress, 0, -1), [b"concurrent"])

    def test_paused_destination_is_not_dispatched_or_dead_lettered(self):
        calls = []
        register_type("example", lambda **kwargs: calls.append(kwargs))
        self.redis.hset(self.registry, AGENT, "example")
        self.redis.set(prefix(POD, self.tenant, AGENT, "paused"), "1")
        ingress = prefix(POD, self.tenant, AGENT, "ingress")
        self.redis.rpush(ingress, "waiting")
        dispatch_ingress(self.redis, pod=POD, tenant=self.tenant, agent=AGENT)
        self.assertEqual(calls, [])
        self.assertEqual(self.redis.lrange(ingress, 0, -1), [b"waiting"])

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
                run_delivery_kick(AGENT, pod=POD, tenant=self.tenant, r=contended)
            except BaseException as exc:
                errors.append(exc)

        register_type("example", handler)
        self.redis.hset(self.registry, AGENT, "example")
        contended = ContentionRedis(self.redis)
        first = threading.Thread(target=kick)
        second = threading.Thread(target=kick)
        first.start()
        self.assertTrue(entered_first.wait(timeout=1))
        second.start()
        try:
            self.assertTrue(contended.setnx_contention.wait(timeout=1))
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
        delivering = prefix(POD, self.tenant, agent=AGENT, resource="delivering")
        self.assertIsNone(self.redis.get(delivering))

    def test_delivery_lock_recovers_after_dead_holders_lease_expires(self):
        key = prefix(POD, self.tenant, agent=AGENT, resource="delivering")
        self.redis.set(key, "dead-holder", nx=True, px=20)

        with delivery_lock(
            self.redis, pod=POD, tenant=self.tenant, agent=AGENT,
            lease_ms=100, acquire_timeout=0.5, poll_interval=0.005,
        ):
            held = self.redis.get(key)
            # a live replacement token, not the dead holder's and not an absent key
            self.assertIsInstance(held, bytes)
            self.assertTrue(held)
            self.assertNotEqual(held, b"dead-holder")

        self.assertIsNone(self.redis.get(key))

    def test_delivery_lock_release_does_not_delete_successors_lease(self):
        key = prefix(POD, self.tenant, agent=AGENT, resource="delivering")
        with delivery_lock(
            self.redis, pod=POD, tenant=self.tenant, agent=AGENT,
            lease_ms=1000, acquire_timeout=0.1, poll_interval=0.005,
        ):
            self.redis.set(key, "successor", px=1000)

        self.assertEqual(self.redis.get(key), b"successor")

    def test_delivery_lock_renews_while_live_holder_is_running(self):
        key = prefix(POD, self.tenant, agent=AGENT, resource="delivering")
        lease_ms = 300  # the holder renews every lease/3 = 100 ms
        bound = 10  # every wait, acquire and join below is bounded by this many seconds
        contended = ContentionRedis(self.redis)
        first_entered = threading.Event()
        release_first = threading.Event()
        second_entered = threading.Event()
        errors = []

        def hold_first():
            try:
                with delivery_lock(
                    self.redis, pod=POD, tenant=self.tenant, agent=AGENT,
                    lease_ms=lease_ms, acquire_timeout=bound, poll_interval=0.005,
                ):
                    first_entered.set()
                    release_first.wait(timeout=bound)
            except BaseException as exc:
                errors.append(exc)

        def enter_second():
            try:
                with delivery_lock(
                    contended, pod=POD, tenant=self.tenant, agent=AGENT,
                    lease_ms=lease_ms, acquire_timeout=bound, poll_interval=0.005,
                ):
                    second_entered.set()
            except BaseException as exc:
                errors.append(exc)

        first = threading.Thread(target=hold_first)
        second = threading.Thread(target=enter_second)
        try:
            first.start()
            self.assertTrue(first_entered.wait(timeout=bound))
            token = self.redis.get(key)
            self.assertTrue(token)
            started = time.monotonic()
            second.start()
            # the second contender really met the held lease
            self.assertTrue(contended.setnx_contention.wait(timeout=bound))
            # The same token must stay in place with a positive TTL for longer
            # than two original leases: only the holder's renewals can do that.
            while time.monotonic() - started < 2 * lease_ms / 1000:
                self.assertEqual(self.redis.get(key), token)
                self.assertGreater(self.redis.pttl(key), 0)
                self.assertFalse(second_entered.is_set())
                time.sleep(0.005)
            self.assertEqual(self.redis.get(key), token)
        finally:
            release_first.set()
            first.join(timeout=bound)
            if second.is_alive() or second.ident is not None:
                second.join(timeout=bound)
        self.assertFalse(first.is_alive())
        self.assertFalse(second.is_alive())
        self.assertEqual(errors, [])
        self.assertTrue(second_entered.is_set())

    def test_delivery_lock_acquire_is_bounded_and_diagnostic(self):
        key = prefix(POD, self.tenant, agent=AGENT, resource="delivering")
        self.redis.set(key, "live-holder", nx=True, px=1000)

        with patch("core.dispatch.log_record") as record:
            with self.assertRaisesRegex(TimeoutError, "acquisition timed out"):
                with delivery_lock(
                    self.redis, pod=POD, tenant=self.tenant, agent=AGENT,
                    lease_ms=100, acquire_timeout=0.02, poll_interval=0.005,
                ):
                    pass

        record.assert_called_once()
        self.assertEqual(record.call_args.args[:2], ("dispatch", "delivery_lock_timeout"))


def sample_lazy_handler(**kwargs):
    return None


if __name__ == "__main__":
    unittest.main()
