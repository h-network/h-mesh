"""QR device pairing: lib/device_pairing.py, POST /api/v1/pair, the paired-device scope of the API and tools/pair_mock.py.

The pure parts (certificate hash, QR payload, codes, names, the invitation state machine on a fake clock, the
control socket, the mock's request logic) need no Redis. The device store and the API run on real Redis
(REDIS_URL) with the real FastAPI app driven through ASGI.
"""
import asyncio
import dataclasses
import hashlib
import importlib.util
import json
import os
import shutil
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import redis

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))
TESTS = Path(__file__).resolve().parent
for extra in (TESTS, TESTS.parent):
    if str(extra) not in sys.path:
        sys.path.insert(0, str(extra))

from _office_redis_helper import isolated_office_redis
from core.keys import prefix
from lib import device_pairing as dp
from lib.device_pairing import (
    DeviceLimitReached,
    DeviceStore,
    PairingControlClient,
    PairingControlError,
    PairingControlServer,
    PairingError,
    PairingManager,
)
from modules.api import capabilities, server as server_module
from modules.api.server import ApiSettings, create_app
from services.api import pairing_url

PAIR = "/api/v1/pair"
SHA = "ab" * 32


def load_pair_mock():
    spec = importlib.util.spec_from_file_location("pair_mock", H_APP / "tools" / "pair_mock.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def openssl(cwd, *args):
    subprocess.run(["openssl", *args], cwd=cwd, check=True, capture_output=True)


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class MemoryStore:
    """A DeviceStore stand-in for the pure state-machine tests."""

    def __init__(self, limit=dp.MAX_DEVICES):
        self.devices = {}
        self.limit = limit

    def add(self, name):
        if len(self.devices) >= self.limit:
            raise DeviceLimitReached
        device_id = f"{len(self.devices):016x}"
        device = dp.PairedDevice(device_id, dp.unique_name(name, [d.name for d in self.devices.values()]), "2026-12-23T00:00:00Z")
        self.devices[device_id] = device
        return device, f"token-{device_id}"

    def list_devices(self):
        return list(self.devices.values())

    def revoke(self, device_id):
        return self.devices.pop(device_id, None) is not None

    def authenticate(self, token):
        return next((d for d in self.devices.values() if f"token-{d.device_id}" == token), None)


class CertCase(unittest.TestCase):
    """A real throwaway certificate (the openssl CLI, as test_office_tls does)."""

    @classmethod
    def setUpClass(cls):
        cls.dir = Path(tempfile.mkdtemp(prefix="pair-cert-"))
        cls.cert, cls.key = cls.dir / "cert.pem", cls.dir / "key.pem"
        ec = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-days", "2"]
        openssl(cls.dir, "req", "-x509", *ec, "-keyout", "key.pem", "-out", "cert.pem", "-subj", "/CN=pair-test")
        openssl(cls.dir, "req", "-x509", *ec, "-keyout", "key2.pem", "-out", "cert2.pem", "-subj", "/CN=other")
        pem = cls.cert.read_text()
        cls.der_sha = hashlib.sha256(ssl.PEM_cert_to_DER_cert(pem)).hexdigest()

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.dir, True)


class CertificateTests(CertCase):
    def test_the_hash_is_the_sha256_of_the_der_of_the_leaf(self):
        got = dp.leaf_cert_sha256(self.cert)
        self.assertEqual(got, self.der_sha)
        self.assertRegex(got, r"^[0-9a-f]{64}$")
        fingerprint = subprocess.run(
            ["openssl", "x509", "-in", str(self.cert), "-noout", "-fingerprint", "-sha256"], capture_output=True, text=True, check=True,
        ).stdout.split("=", 1)[1].strip().replace(":", "").lower()
        self.assertEqual(got, fingerprint)  # what any other tool reports for that certificate

    def test_only_the_first_certificate_of_a_chain_counts_and_text_around_it_is_ignored(self):
        chain = self.dir / "chain.pem"
        chain.write_text("# leaf first\n" + self.cert.read_text() + (self.dir / "cert2.pem").read_text())
        self.assertEqual(dp.leaf_cert_sha256(chain), self.der_sha)
        swapped = self.dir / "swapped.pem"
        swapped.write_text((self.dir / "cert2.pem").read_text() + self.cert.read_text())
        self.assertNotEqual(dp.leaf_cert_sha256(swapped), self.der_sha)

    def test_unusable_files_fail_closed(self):
        junk = self.dir / "junk.pem"
        junk.write_text("not a certificate\n")
        key_only = self.key
        truncated = self.dir / "truncated.pem"
        truncated.write_text("-----BEGIN CERTIFICATE-----\nMIIB\n")
        garbage = self.dir / "garbage.pem"
        garbage.write_text("-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n")
        not_der = self.dir / "notder.pem"
        not_der.write_text("-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n")
        huge = self.dir / "huge.pem"
        huge.write_text(self.cert.read_text() + "#" * dp.MAX_CERT_BYTES)
        binary = self.dir / "binary.pem"
        binary.write_bytes(b"\xff\xfe" + self.cert.read_bytes())
        for path in (self.dir / "missing.pem", self.dir, junk, key_only, truncated, garbage, not_der, huge, binary):
            with self.subTest(path=path.name), self.assertRaises(ValueError):
                dp.leaf_cert_sha256(path)


    def test_a_symlinked_certificate_is_followed_like_lets_encrypt_live_links(self):
        archive = self.dir / "archive"
        archive.mkdir(exist_ok=True)
        (archive / "cert1.pem").write_text(self.cert.read_text())
        live = self.dir / "live"
        live.mkdir(exist_ok=True)
        (live / "cert.pem").unlink(missing_ok=True)
        (live / "cert.pem").symlink_to("../archive/cert1.pem")
        self.assertEqual(dp.leaf_cert_sha256(live / "cert.pem"), self.der_sha)
        behind = self.dir / "dirlink"
        behind.unlink(missing_ok=True)
        behind.symlink_to(self.dir)
        self.assertEqual(dp.leaf_cert_sha256(behind / "cert.pem"), self.der_sha)

    def test_a_fifo_is_refused_without_blocking(self):
        fifo = self.dir / "fifo.pem"
        fifo.unlink(missing_ok=True)
        os.mkfifo(fifo)
        outcome = []

        def attempt():
            try:
                dp.leaf_cert_sha256(fifo)
            except ValueError as exc:
                outcome.append(str(exc))

        thread = threading.Thread(target=attempt, daemon=True)
        thread.start()
        thread.join(5)
        self.assertFalse(thread.is_alive(), "opening a FIFO blocked")
        self.assertEqual(outcome, ["certificate is not a regular file"])
        with self.assertRaises(ValueError):
            dp.snapshot_certificate(fifo)

    def test_the_snapshot_is_a_private_copy_of_the_bytes_that_were_hashed(self):
        live = self.dir / "live2.pem"
        live.unlink(missing_ok=True)
        live.write_text(self.cert.read_text())
        snapshot = dp.snapshot_certificate(live)
        self.addCleanup(snapshot.cleanup)
        self.assertEqual(snapshot.sha256, self.der_sha)
        self.assertEqual(oct(os.stat(snapshot.path).st_mode & 0o777), "0o600")
        self.assertEqual(oct(os.stat(snapshot.path.parent).st_mode & 0o777), "0o700")
        # certbot rotates the original after the hash was taken: the pin and the served copy still agree
        live.write_text((self.dir / "cert2.pem").read_text())
        self.assertNotEqual(dp.leaf_cert_sha256(live), self.der_sha)
        self.assertEqual(dp.leaf_cert_sha256(snapshot.path), snapshot.sha256)
        self.assertEqual(snapshot.path.read_bytes(), self.cert.read_bytes())
        snapshot.cleanup()
        self.assertFalse(snapshot.path.parent.exists())

    def test_a_rotation_through_a_live_symlink_does_not_move_the_snapshot(self):
        first = self.dir / "first.pem"
        first.write_text(self.cert.read_text())
        link = self.dir / "current.pem"
        link.unlink(missing_ok=True)
        link.symlink_to(first)
        snapshot = dp.snapshot_certificate(link)
        self.addCleanup(snapshot.cleanup)
        link.unlink()
        link.symlink_to(self.dir / "cert2.pem")
        self.assertNotEqual(dp.leaf_cert_sha256(link), snapshot.sha256)
        self.assertEqual(snapshot.sha256, self.der_sha)
        self.assertEqual(dp.leaf_cert_sha256(snapshot.path), self.der_sha)

    def test_an_unusable_file_makes_no_snapshot_and_leaves_no_directory(self):
        before = set(Path(tempfile.gettempdir()).glob("h-mesh-cert-*"))
        junk = self.dir / "junk2.pem"
        junk.write_text("nope")
        with self.assertRaises(ValueError):
            dp.snapshot_certificate(junk)
        self.assertEqual(set(Path(tempfile.gettempdir()).glob("h-mesh-cert-*")), before)


class QrPayloadTests(unittest.TestCase):
    def test_exactly_the_four_keys_in_order_and_no_backend(self):
        text = dp.build_qr_payload("https://office.example.com:8443", SHA, "ABCD2345EF")
        self.assertEqual(text, '{"v":1,"url":"https://office.example.com:8443","cert_sha256":"' + SHA + '","code":"ABCD2345EF"}')
        data = json.loads(text)
        self.assertEqual(list(data), ["v", "url", "cert_sha256", "code"])
        self.assertNotIn("backend", data)

    def test_the_url_must_be_an_https_origin(self):
        for good in ("https://example.com", "https://example.com:1", "https://10.0.0.1:65535", "https://a-b.c1.example.org", "https://localhost:8080",
                     "https://127.0.0.1:8443", "https://192.168.1.20", "https://8.8.8.8:443"):
            self.assertEqual(dp.validate_origin(good), good)
        self.assertEqual(dp.validate_origin("https://Office.Example.COM:8443"), "https://office.example.com:8443")  # canonical: lowercase host
        self.assertEqual(dp.build_qr_payload("https://Office.Example.COM", SHA, "ABCD2345EF"), dp.build_qr_payload("https://office.example.com", SHA, "ABCD2345EF"))
        for bad in ("http://example.com", "example.com", "https://", "https://user@example.com", "https://user:pw@example.com",
                    "https://example.com/", "https://example.com/path", "https://example.com?x=1", "https://example.com#f",
                    "https://example.com:0", "https://example.com:08443", "https://example.com:00", "https://example.com:65536",
                    "https://0.0.0.0", "https://0.0.0.0:8443", "https://224.0.0.1", "https://239.255.255.250:8443", "https://240.0.0.1",
                    "https://255.255.255.255", "https://01.2.3.4", "https://example.com:port", "https://999.1.1.1",
                    "https://1.2.3", "https://[::1]:8080", "https://-bad.example.com", "https://bad-.example.com",
                    "https://exa mple.com", "https://example.com\n", "https://" + "a" * 64 + ".com", "https://" + ("a." * 130) + "com", None, 5):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                dp.validate_origin(bad)

    def test_the_hash_and_the_code_must_be_well_formed(self):
        for bad_hash in ("", "AB" * 32, "ab" * 31, "ab" * 33, "g" * 64, None):
            with self.subTest(hash=bad_hash), self.assertRaises(ValueError):
                dp.build_qr_payload("https://example.com", bad_hash, "ABCD2345EF")
        for bad_code in ("abcd2345ef", "ABCD-2345EF", "ABCD2345E", "ABCD2345EFG", "ABCDEFGHIJ", "", None):
            with self.subTest(code=bad_code), self.assertRaises(ValueError):
                dp.build_qr_payload("https://example.com", SHA, bad_code)


class CodeAndNameTests(unittest.TestCase):
    def test_new_codes_use_the_alphabet_and_are_ten_characters(self):
        codes = {dp.new_code() for _ in range(200)}
        self.assertGreater(len(codes), 195)
        for code in codes:
            self.assertEqual(len(code), 10)
            self.assertTrue(set(code) <= set("ABCDEFGHJKLMNPQRSTUVWXYZ23456789"), code)
        self.assertEqual(set(dp.CODE_ALPHABET) & set("IO01"), set())  # no I, O, 0 or 1
        self.assertEqual(dp.group_code("ABCD2345EF"), "ABCD2-345EF")

    def test_a_code_may_be_upper_or_lower_case_with_or_without_one_middle_hyphen(self):
        for given in ("ABCD2345EF", "abcd2345ef", "ABCD2-345EF", "abcd2-345ef", "AbCd2-345eF"):
            self.assertEqual(dp.normalize_code(given), "ABCD2345EF", given)
        for bad in ("ABCD-2345EF", "ABCD2345-EF", "ABCD2--345EF", "-ABCD2345EF", "ABCD2345EF-", "ABCD2 345EF", "ABCD2345E", "ABCD2345EFG",
                    "ABCDI12345", "abcdo12345", "ABCD2345E0", "ABCD2345E1", "ＡＢＣＤ２３４５ＥＦ", "ABCD2345Éf", "", None, 5, b"ABCD2345EF"):
            with self.subTest(bad=bad):
                self.assertIsNone(dp.normalize_code(bad))

    def test_a_device_name_is_one_to_sixty_four_printable_ascii_characters_without_edge_spaces(self):
        for good in ("a", "Alice's iPhone", "x" * 64, "a  b", "~!@#$%^&*()_+{}|:\"<>?"):
            self.assertEqual(dp.validate_device_name(good), good)
        for bad in ("", " ", " lead", "trail ", "x" * 65, "tab\tname", "new\nline", "café", " ", "del\x7f", "nul\x00", "emoji \U0001F600", None, 5):
            with self.subTest(bad=repr(bad)), self.assertRaises(PairingError) as raised:
                dp.validate_device_name(bad)
            self.assertEqual((raised.exception.status, raised.exception.code), (400, "invalid_request"))

    def test_a_taken_name_gets_a_numbered_suffix_case_insensitively_within_64_characters(self):
        self.assertEqual(dp.unique_name("Phone", []), "Phone")
        self.assertEqual(dp.unique_name("Phone", ["Tablet"]), "Phone")
        self.assertEqual(dp.unique_name("Phone", ["phone"]), "Phone (2)")
        self.assertEqual(dp.unique_name("Phone", ["PHONE", "phone (2)"]), "Phone (3)")
        long = "x" * 64
        got = dp.unique_name(long, [long])
        self.assertEqual(got, "x" * 60 + " (2)")
        self.assertEqual(len(got), 64)
        spaced = "x" * 59 + " " + "y" * 4  # the cut falls on a space: the base is trimmed, not left dangling
        self.assertEqual(dp.unique_name(spaced, [spaced]), "x" * 59 + " (2)")
        names = [long]
        for _ in range(9):
            names.append(dp.unique_name(long, names))
        self.assertEqual(len({n.lower() for n in names}), 10)
        self.assertTrue(all(len(n) <= 64 for n in names))

    def test_the_request_body_is_exactly_json_with_code_and_name(self):
        ok = json.dumps({"code": "ABCD2345EF", "name": "Phone"}).encode()
        self.assertEqual(dp.parse_pair_request("application/json", ok), ("ABCD2345EF", "Phone"))
        self.assertEqual(dp.parse_pair_request("Application/JSON; charset=utf-8", ok), ("ABCD2345EF", "Phone"))
        cases = [
            (None, ok), ("text/plain", ok), ("application/jsonx", ok), ("application/x-www-form-urlencoded", ok),
            ("application/json", b""), ("application/json", b"not json"), ("application/json", b"[]"), ("application/json", b"null"),
            ("application/json", b'{"code": "ABCD2345EF"}'), ("application/json", b'{"name": "Phone"}'),
            ("application/json", json.dumps({"code": "ABCD2345EF", "name": "Phone", "extra": 1}).encode()),
            ("application/json", json.dumps({"code": 5, "name": "Phone"}).encode()),
            ("application/json", json.dumps({"code": "ABCD2345EF", "name": None}).encode()),
            ("application/json", b"\xff\xfe"), ("application/json", b"[" * 100000),
            ("application/json", json.dumps({"code": "ABCD2345EF", "name": "x" * 1100}).encode()),
        ]
        for content_type, body in cases:
            with self.subTest(content_type=content_type, body=body[:30]), self.assertRaises(PairingError) as raised:
                dp.parse_pair_request(content_type, body)
            self.assertEqual((raised.exception.status, raised.exception.code), (400, "invalid_request"))
        edge = json.dumps({"code": "ABCD2345EF", "name": "x" * 40}).encode()
        self.assertLessEqual(len(edge), 1024)
        padded = edge[:-1] + b" " * (1025 - len(edge)) + b"}"
        self.assertEqual(len(padded), 1025)
        with self.assertRaises(PairingError):
            dp.parse_pair_request("application/json", padded)


class InvitationTests(unittest.TestCase):
    """The PairingManager's state machine on a fake clock and an in-memory store."""

    def setUp(self):
        self.clock = Clock()
        self.store = MemoryStore()
        self.manager = PairingManager(self.store, cert_sha256=SHA, clock=self.clock)
        self.url = "https://office.example.com:8443"

    def refused(self, code, name="Phone"):
        with self.assertRaises(PairingError) as raised:
            self.manager.claim(code, name)
        return raised.exception.status, raised.exception.code

    def test_an_invitation_is_bound_to_the_certificate_and_lives_120_seconds(self):
        invite = self.manager.issue(self.url)
        self.assertEqual(set(invite), {"url", "cert_sha256", "code", "grouped_code", "expires_in", "qr_json"})
        self.assertEqual((invite["url"], invite["cert_sha256"], invite["expires_in"]), (self.url, SHA, 120))
        self.assertEqual(invite["grouped_code"], f"{invite['code'][:5]}-{invite['code'][5:]}")
        self.assertEqual(json.loads(invite["qr_json"]), {"v": 1, "url": self.url, "cert_sha256": SHA, "code": invite["code"]})
        self.clock.now += 119
        self.assertEqual(self.manager.claim(invite["code"], "Phone")["name"], "Phone")

    def test_a_good_code_pairs_once_in_any_accepted_spelling(self):
        for spelling in (lambda c: c, lambda c: c.lower(), lambda c: f"{c[:5]}-{c[5:]}", lambda c: f"{c[:5]}-{c[5:]}".lower()):
            invite = self.manager.issue(self.url)
            device = self.manager.claim(spelling(invite["code"]), "Phone")
            self.assertEqual(set(device), {"device_id", "name", "token"})
            self.assertEqual(self.store.authenticate(device["token"]).device_id, device["device_id"])
        self.assertEqual(sorted(d.name for d in self.store.list_devices()), ["Phone", "Phone (2)", "Phone (3)", "Phone (4)"])

    def test_a_used_code_is_spent_for_one_invitation_lifetime_then_unknown(self):
        invite = self.manager.issue(self.url)
        self.manager.claim(invite["code"], "Phone")
        self.assertEqual(self.refused(invite["code"]), (410, "code_spent"))
        self.assertEqual(len(self.store.devices), 1)
        self.clock.now += 119
        self.assertEqual(self.refused(invite["code"]), (410, "code_spent"))
        self.clock.now += 1  # 120 s after it was spent
        self.assertEqual(self.refused(invite["code"]), (401, "invalid_code"))

    def test_a_replaced_code_is_spent_and_only_the_newest_pairs(self):
        old = self.manager.issue(self.url)["code"]
        new = self.manager.issue(self.url)["code"]
        self.assertEqual(self.refused(old), (410, "code_spent"))
        self.assertEqual(self.manager.claim(new, "Phone")["name"], "Phone")

    def test_an_expired_code_is_spent_then_unknown(self):
        code = self.manager.issue(self.url)["code"]
        self.clock.now += 120
        self.assertEqual(self.refused(code), (410, "code_spent"))
        self.assertEqual(self.store.devices, {})
        self.clock.now += 120  # a further invitation lifetime after it expired
        self.assertEqual(self.refused(code), (401, "invalid_code"))

    def test_an_expired_code_first_claimed_late_stays_spent_for_a_full_lifetime_from_that_claim(self):
        code = self.manager.issue(self.url)["code"]
        self.clock.now += 241  # it expired long ago and nobody tried it until now
        self.assertEqual(self.refused(code), (410, "code_spent"))
        self.assertEqual(self.refused(code), (410, "code_spent"))  # a second claim at the same instant: still 410, not 401
        self.clock.now += 119
        self.assertEqual(self.refused(code), (410, "code_spent"))
        self.clock.now += 1  # 120 s after that first claim
        self.assertEqual(self.refused(code), (401, "invalid_code"))

    def test_a_wrong_code_is_the_same_401_with_or_without_an_invitation(self):
        without = self.refused("ABCD2345EF")
        self.manager.issue(self.url)
        with_one = self.refused("ABCD2345EF")
        self.assertEqual(without, with_one)
        self.assertEqual(without, (401, "invalid_code"))

    def test_the_fifth_wrong_code_is_429_retires_the_invitation_and_starts_a_cooldown(self):
        invite = self.manager.issue(self.url)
        for _ in range(4):
            self.assertEqual(self.refused("ZZZZZZZZZZ"), (401, "invalid_code"))
        self.assertEqual(self.refused("ZZZZZZZZZZ"), (429, "pairing_throttled"))  # miss #5 itself
        self.assertEqual(self.refused(invite["code"]), (429, "pairing_throttled"))  # even the live code is refused
        self.clock.now += 59
        self.assertEqual(self.refused(invite["code"]), (429, "pairing_throttled"))
        self.clock.now += 1
        self.assertEqual(self.refused(invite["code"]), (410, "code_spent"))  # retired by the fifth miss: it can never pair
        self.assertEqual(self.store.devices, {})
        fresh = self.manager.issue(self.url)
        self.assertEqual(self.manager.claim(fresh["code"], "Phone")["name"], "Phone")  # a new invitation works again

    def test_no_invitation_can_be_issued_during_the_cooldown(self):
        for _ in range(5):
            with self.assertRaises(PairingError):
                self.manager.claim("ZZZZZZZZZZ", "Phone")
        with self.assertRaises(PairingError) as raised:
            self.manager.issue(self.url)
        self.assertEqual((raised.exception.status, raised.exception.code), (429, "pairing_throttled"))
        self.clock.now += 59.9
        with self.assertRaises(PairingError):
            self.manager.issue(self.url)
        self.clock.now += 0.1
        self.assertTrue(self.manager.issue(self.url)["code"])

    def test_a_miss_ages_out_at_exactly_sixty_seconds(self):
        for _ in range(4):
            self.refused("ZZZZZZZZZZ")
        self.clock.now += 59.9
        self.assertEqual(self.refused("ZZZZZZZZZZ"), (429, "pairing_throttled"))  # still inside the minute: the fifth
        self.setUp()
        for _ in range(4):
            self.refused("ZZZZZZZZZZ")
        self.clock.now += 60.0
        self.assertEqual(self.refused("ZZZZZZZZZZ"), (401, "invalid_code"))  # the four are 60 s old: aged out, this is the first

    def test_misses_spread_over_more_than_a_minute_never_throttle(self):
        invite = self.manager.issue(self.url)
        for _ in range(12):
            self.assertEqual(self.refused("ZZZZZZZZZZ"), (401, "invalid_code"))
            self.clock.now += 20
        live = self.manager.issue(self.url)
        self.assertEqual(self.manager.claim(live["code"], "Phone")["name"], "Phone")
        self.assertEqual(self.refused(invite["code"]), (401, "invalid_code"))  # replaced 240 s ago: no longer remembered as spent

    def test_malformed_requests_and_spent_codes_are_not_guesses(self):
        invite = self.manager.issue(self.url)
        for _ in range(20):
            self.assertEqual(self.refused("short")[0], 400)
            self.assertEqual(self.refused(invite["code"], name="")[0], 400)
        self.manager.claim(invite["code"], "Phone")
        for _ in range(20):
            self.assertEqual(self.refused(invite["code"]), (410, "code_spent"))

    def test_pairing_is_unavailable_without_a_certificate(self):
        manager = PairingManager(self.store, clock=self.clock)
        self.assertFalse(manager.enabled)
        with self.assertRaises(PairingError) as raised:
            manager.claim("ABCD2345EF", "Phone")
        self.assertEqual((raised.exception.status, raised.exception.code), (503, "pairing_unavailable"))
        with self.assertRaises(PairingError):
            manager.issue(self.url)
        with self.assertRaises(ValueError):
            PairingManager(self.store, cert_sha256="not-a-hash")

    def test_a_full_store_burns_the_code_but_never_lets_it_pair_twice(self):
        manager = PairingManager(MemoryStore(limit=1), cert_sha256=SHA, clock=self.clock)
        first = manager.issue(self.url)
        manager.claim(first["code"], "One")
        second = manager.issue(self.url)
        with self.assertRaises(PairingError) as raised:
            manager.claim(second["code"], "Two")
        self.assertEqual((raised.exception.status, raised.exception.code), (503, "pairing_unavailable"))
        manager.store.devices.clear()  # room again: the code is spent all the same, a new invitation is needed
        with self.assertRaises(PairingError) as raised:
            manager.claim(second["code"], "Two")
        self.assertEqual((raised.exception.status, raised.exception.code), (410, "code_spent"))
        self.assertEqual(manager.claim(manager.issue(self.url)["code"], "Two")["name"], "Two")

    def test_a_storage_error_or_a_lost_commit_burns_the_code_so_it_cannot_pair_twice(self):
        store = MemoryStore()
        manager = PairingManager(store, cert_sha256=SHA, clock=self.clock)
        real_add = store.add

        def committed_then_failed(name):
            real_add(name)  # the device WAS stored, but the reply is lost
            raise redis.TimeoutError("lost reply")

        invite = manager.issue(self.url)
        with patch.object(store, "add", committed_then_failed), self.assertRaises(PairingError) as raised:
            manager.claim(invite["code"], "Phone")
        self.assertEqual((raised.exception.status, raised.exception.code), (503, "pairing_unavailable"))
        with self.assertRaises(PairingError) as again:
            manager.claim(invite["code"], "Phone")
        self.assertEqual((again.exception.status, again.exception.code), (410, "code_spent"))
        self.assertEqual(len(store.devices), 1)  # never two devices from one code

    def test_a_slow_store_write_blocks_neither_the_revocation_check_nor_an_invitation(self):
        store = MemoryStore()
        manager = PairingManager(store, cert_sha256=SHA, clock=self.clock)
        entered, release = threading.Event(), threading.Event()
        real_add = store.add

        def slow_add(name):
            entered.set()
            release.wait(10)
            return real_add(name)

        invite = manager.issue(self.url)
        outcome = []
        thread = threading.Thread(target=lambda: outcome.append(manager.claim(invite["code"], "Phone")), daemon=True)
        with patch.object(store, "add", slow_add):
            thread.start()
            self.assertTrue(entered.wait(5))
            began = time.monotonic()
            self.assertFalse(manager.is_revoked("0123456789abcdef"))  # what a stream's guard asks on the event loop
            self.assertTrue(manager.issue(self.url)["code"])  # and the invitation lock is free
            self.assertLess(time.monotonic() - began, 1.0)
            release.set()
            thread.join(10)
        self.assertEqual(outcome[0]["name"], "Phone")

    def test_exactly_one_of_many_simultaneous_claims_wins(self):
        invite = self.manager.issue(self.url)
        outcomes, barrier = [], threading.Barrier(16)

        def attempt(n):
            barrier.wait()
            try:
                outcomes.append(("ok", self.manager.claim(invite["code"], f"Phone {n}")["device_id"]))
            except PairingError as exc:
                outcomes.append((exc.status, exc.code))

        threads = [threading.Thread(target=attempt, args=(n,)) for n in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        self.assertEqual([o for o in outcomes if o[0] == "ok"].__len__(), 1)
        self.assertEqual([o for o in outcomes if o[0] != "ok"], [(410, "code_spent")] * 15)
        self.assertEqual(len(self.store.devices), 1)

    def test_a_revocation_is_signalled_for_that_device_only(self):
        a = self.manager.claim(self.manager.issue(self.url)["code"], "A")
        b = self.manager.claim(self.manager.issue(self.url)["code"], "B")
        self.assertFalse(self.manager.is_revoked(a["device_id"]))
        self.assertTrue(self.manager.revoke(a["device_id"]))
        self.assertTrue(self.manager.is_revoked(a["device_id"]))
        self.assertFalse(self.manager.is_revoked(b["device_id"]))
        self.assertFalse(self.manager.revoke(a["device_id"]))  # already gone
        self.assertFalse(self.manager.revoke("not-an-id"))


class ControlSocketTests(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp(prefix="pair-", dir="/tmp"))
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.path = self.dir / dp.SOCKET_NAME
        self.store = MemoryStore()
        self.manager = PairingManager(self.store, cert_sha256=SHA)
        self.server = PairingControlServer(self.manager, self.path, default_url="https://127.0.0.1:8443")
        self.client = PairingControlClient(self.path, timeout=3)

    def start(self, server=None):
        server = server or self.server
        server.start()
        self.addCleanup(server.shutdown)

    def test_the_socket_is_0600_and_serves_issue_devices_and_revoke(self):
        self.start()
        self.assertEqual(oct(os.stat(self.path).st_mode & 0o777), "0o600")
        invite = self.client.issue()
        self.assertEqual(invite["url"], "https://127.0.0.1:8443")
        self.assertEqual(json.loads(invite["qr_json"])["code"], invite["code"])
        self.assertEqual(self.client.devices(), [])
        device = self.manager.claim(invite["code"], "Phone")
        listed = self.client.devices()
        self.assertEqual([(d["device_id"], d["name"]) for d in listed], [(device["device_id"], "Phone")])
        self.assertEqual(set(listed[0]), {"device_id", "name", "created_at"})  # never a token or a digest
        self.assertNotIn(device["token"], json.dumps(listed))
        self.assertTrue(self.client.revoke(device["device_id"]))
        self.assertFalse(self.client.revoke(device["device_id"]))
        self.assertTrue(self.manager.is_revoked(device["device_id"]))

    def test_issue_takes_an_explicit_url_and_needs_one_when_the_bind_names_none(self):
        self.start()
        self.assertEqual(self.client.issue("https://office.example.com")["url"], "https://office.example.com")
        for bad in ("http://office.example.com", "https://x/path", "office"):
            with self.subTest(bad=bad), self.assertRaises(PairingControlError) as raised:
                self.client.issue(bad)
            self.assertEqual(raised.exception.code, "invalid_request")
        other = self.dir / "other.sock"
        wildcard = PairingControlServer(self.manager, other)
        self.start(wildcard)
        with self.assertRaises(PairingControlError) as raised:
            PairingControlClient(other).issue()
        self.assertEqual(raised.exception.code, "url_required")

    def test_pairing_disabled_is_reported_not_crashed(self):
        manager = PairingManager(self.store)
        server = PairingControlServer(manager, self.path, default_url="https://127.0.0.1:8443")
        self.start(server)
        with self.assertRaises(PairingControlError) as raised:
            self.client.issue()
        self.assertEqual(raised.exception.code, "pairing_unavailable")
        self.assertEqual(self.client.devices(), [])

    def test_bad_requests_get_an_error_and_never_kill_the_server(self):
        self.start()
        for line in (b"", b"not json\n", b"[]\n", b'{"method": 5}\n', b'{"method": "nope"}\n', b'{"method": "revoke", "params": "x"}\n', b"x" * 5000 + b"\n"):
            with self.subTest(line=line[:20]), socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
                conn.settimeout(3)
                conn.connect(str(self.path))
                conn.sendall(line)
                conn.shutdown(socket.SHUT_WR)
                reply = json.loads(conn.recv(65536).decode() or "{}") if line else {}
                self.assertFalse(reply.get("ok", False))
        self.assertEqual(self.client.devices(), [])  # still serving

    def test_a_peer_of_another_user_is_refused(self):
        self.start()
        with patch.object(PairingControlServer, "_same_user", staticmethod(lambda conn: False)):
            with self.assertRaises(PairingControlError):
                self.client.devices()
        self.assertEqual(self.client.devices(), [])

    def test_the_peer_check_compares_the_uid_and_fails_closed(self):
        conn = MagicMock()
        conn.getsockopt.return_value = struct.pack("3i", 1, os.geteuid(), 1)
        self.assertTrue(PairingControlServer._same_user(conn))
        conn.getsockopt.return_value = struct.pack("3i", 1, os.geteuid() + 1, 1)
        self.assertFalse(PairingControlServer._same_user(conn))
        conn.getsockopt.return_value = b"short"
        self.assertFalse(PairingControlServer._same_user(conn))
        conn.getsockopt.side_effect = OSError
        self.assertFalse(PairingControlServer._same_user(conn))

    def test_without_peer_credentials_the_peer_is_refused(self):
        with patch.object(dp, "socket", types.SimpleNamespace()):  # a platform with no SO_PEERCRED
            self.assertFalse(PairingControlServer._same_user(MagicMock()))

    def test_an_unsafe_path_is_refused(self):
        real = self.dir / "real"
        real.mkdir()
        link = self.dir / "link"
        link.symlink_to(real)
        with self.assertRaises(dp.ControlSocketError):
            PairingControlServer(self.manager, link / dp.SOCKET_NAME).start()
        target = self.dir / "elsewhere.sock"
        (self.dir / "sock-link").symlink_to(target)
        with self.assertRaises(dp.ControlSocketError):
            PairingControlServer(self.manager, self.dir / "sock-link").start()
        self.assertFalse(target.exists())
        regular = self.dir / "regular"
        regular.write_text("data")
        with self.assertRaises(dp.ControlSocketError):
            PairingControlServer(self.manager, regular).start()
        self.assertEqual(regular.read_text(), "data")

    def test_a_live_socket_is_not_replaced_a_stale_one_is_and_shutdown_removes_only_its_own(self):
        self.start()
        second = PairingControlServer(self.manager, self.path)
        with self.assertRaises(dp.ControlSocketError):
            second.start()
        self.assertEqual(self.client.devices(), [])  # the first is untouched
        self.server.shutdown()
        self.assertFalse(self.path.exists())
        stale = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        stale.bind(str(self.path))
        stale.close()  # the file stays, nobody listens
        self.assertTrue(self.path.exists())
        replacement = PairingControlServer(self.manager, self.path)
        self.start(replacement)
        self.assertEqual(self.client.devices(), [])
        replacement.shutdown()
        intruder = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.addCleanup(intruder.close)
        intruder.bind(str(self.path))  # something else took the path after us
        replacement.shutdown()
        self.assertTrue(self.path.exists())  # not ours: left alone

    def test_the_client_reports_a_missing_socket(self):
        with self.assertRaises(PairingControlError) as raised:
            PairingControlClient(self.dir / "none.sock", timeout=1).devices()
        self.assertEqual(raised.exception.code, "unavailable")


class ServiceTests(CertCase):
    def test_the_pairing_url_comes_from_a_specific_bind_only(self):
        def settings(bind, port=8443):
            return ApiSettings(pod="p", tenant="t", api_token="x", api_bind=bind, api_port=port)

        self.assertEqual(pairing_url(settings("127.0.0.1")), "https://127.0.0.1:8443")
        self.assertEqual(pairing_url(settings("office.example.com", 9000)), "https://office.example.com:9000")
        for wildcard in ("0.0.0.0", "::", "[::]", ""):
            self.assertIsNone(pairing_url(settings(wildcard)))
        self.assertIsNone(pairing_url(settings("::1")))  # an IPv6 literal is not a pairable origin

    def test_the_listener_hash_is_the_leaf_hash_and_a_bad_certificate_only_disables_pairing(self):
        settings = ApiSettings(pod="p", tenant="t", api_token="x", api_tls_cert=str(self.cert), api_tls_key=str(self.key))
        self.assertEqual(server_module._listener_cert_sha256(settings), self.der_sha)
        broken = self.dir / "broken.pem"
        broken.write_text("junk")
        with self.assertLogs("api", "ERROR"):
            self.assertIsNone(server_module._listener_cert_sha256(ApiSettings(
                pod="p", tenant="t", api_token="x", api_tls_cert=str(broken), api_tls_key=str(self.key))))
        self.assertIsNone(server_module._listener_cert_sha256(ApiSettings(pod="p", tenant="t", api_token="x")))


class PairMockTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.mock = load_pair_mock()

    def call(self, state, body, content_type="application/json"):
        raw = body if isinstance(body, bytes) else json.dumps(body).encode()
        status, headers, payload = self.mock.handle_request(state, "POST", PAIR, {"content-type": content_type}, raw)
        return status, headers, json.loads(payload)

    def test_ok_pairs_once_then_the_code_is_spent_and_the_token_opens_capabilities(self):
        state = self.mock.MockState("ok", code="ABCD2345EF")
        status, headers, body = self.call(state, {"code": "abcd2-345ef", "name": "Phone"})
        self.assertEqual((status, headers["Cache-Control"]), (201, "no-store"))
        self.assertEqual(set(body), {"device_id", "name", "token"})
        self.assertEqual(self.call(state, {"code": "ABCD2345EF", "name": "Phone"})[0::2], (410, {"error": {"code": "code_spent", "message": "that code has already been used, replaced or has expired"}}))
        status, _, raw = self.mock.handle_request(state, "GET", "/capabilities", {"authorization": f"Bearer {body['token']}"}, b"")
        caps = json.loads(raw)
        self.assertEqual((status, caps["backend"], caps["api_version"], caps["session_scope"]), (200, "mesh", "2.0", "target"))
        self.assertEqual(caps["grants"]["office_grants"], list(capabilities.DEVICE_OFFICE_GRANTS))
        self.assertEqual(caps["caller"], {"role": "device", "participant": None, "kinds": list(capabilities.DEVICE_KINDS)})
        expected = capabilities.capabilities_response(
            pod="mock", tenant="office", coop=None, participant=None, kinds=list(capabilities.DEVICE_KINDS), device=True,
            prompt_bytes=server_module.AGUI_MAX_PROMPT_BYTES, envelope_bytes=server_module.DEFAULT_ENVELOPE_MAX_BYTES,
            attachment_bytes=server_module.ATTACHMENT_MAX_BYTES, document_bytes=server_module.ATTACHMENT_MAX_BYTES,
        )
        self.assertEqual(caps, expected)  # exactly what a mesh office answers a paired device
        self.assertEqual((caps["office"], caps["instance_id"]), ("mock/office", "mock/office"))
        self.assertNotIn("accounts", caps)
        for headers in ({}, {"authorization": "Bearer nope"}, {"authorization": "Basic x"}):
            self.assertEqual(self.mock.handle_request(state, "GET", "/capabilities", headers, b"")[0], 401)

    def test_the_other_scenarios_and_errors(self):
        good = {"code": "ABCD2345EF", "name": "Phone"}
        self.assertEqual(self.call(self.mock.MockState("expired", code="ABCD2345EF"), good)[0], 410)
        self.assertEqual(self.call(self.mock.MockState("used", code="ABCD2345EF"), good)[0], 410)
        self.assertEqual(self.call(self.mock.MockState("throttled", code="ABCD2345EF"), good)[0], 429)
        ok = self.mock.MockState("ok", code="ABCD2345EF")
        self.assertEqual(self.call(ok, {"code": "ZZZZZZZZZZ", "name": "Phone"})[2]["error"]["code"], "invalid_code")
        for bad in ({"code": "ABCD2345EF"}, {"code": "short", "name": "Phone"}, {"code": "ABCD2345EF", "name": ""}, b"nope"):
            self.assertEqual(self.call(ok, bad)[0], 400)
        self.assertEqual(self.call(ok, good, content_type="text/plain")[0], 400)
        with self.assertRaises(ValueError):
            self.mock.MockState("nope")
        self.assertEqual(self.mock.handle_request(ok, "GET", "/health", {}, b"")[0], 200)
        self.assertEqual(self.mock.handle_request(ok, "GET", "/nope", {}, b"")[0], 404)

    def test_the_fixture_serves_real_https_a_client_can_pin(self):
        directory = Path(tempfile.mkdtemp(prefix="pair-mock-"))
        self.addCleanup(shutil.rmtree, directory, True)
        cert, key = self.mock.make_certificate(directory)
        state = self.mock.MockState("ok")
        server = self.mock.make_server(state, cert, key)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(lambda: (server.shutdown(), server.server_close()))
        port = server.server_address[1]
        qr = json.loads(dp.build_qr_payload(f"https://127.0.0.1:{port}", dp.leaf_cert_sha256(cert), state.code))
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.check_hostname, context.verify_mode = False, ssl.CERT_NONE
        with socket.create_connection(("127.0.0.1", port), timeout=5) as raw, context.wrap_socket(raw) as tls:
            self.assertEqual(hashlib.sha256(tls.getpeercert(binary_form=True)).hexdigest(), qr["cert_sha256"])  # the pin holds
            body = json.dumps({"code": qr["code"], "name": "Phone"}).encode()
            tls.sendall(b"POST /api/v1/pair HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nConnection: close\r\n"
                        + f"Content-Length: {len(body)}\r\n\r\n".encode() + body)
            data = b""
            while chunk := tls.recv(65536):
                data += chunk
        self.assertTrue(data.startswith(b"HTTP/1.0 201") or data.startswith(b"HTTP/1.1 201"), data[:40])
        self.assertIn(b"Cache-Control: no-store", data)


# -- real Redis ---------------------------------------------------------------------------------------------


class RealRedisCase(unittest.TestCase):
    def setUp(self):
        if not os.environ.get("REDIS_URL"):
            self.skipTest("REDIS_URL not set")
        self.office = self.enterContext(isolated_office_redis(tenant_prefix="pair"))
        self.r, self.pod, self.tenant = self.office.r, self.office.pod, self.office.tenant
        self.store = DeviceStore(self.r, self.pod, self.tenant)


class DeviceStoreTests(RealRedisCase):
    def test_only_a_digest_is_stored_and_the_token_never_appears_in_redis(self):
        device, token = self.store.add("Alice's iPhone")
        self.assertRegex(device.device_id, r"^[0-9a-f]{16}$")
        self.assertGreaterEqual(len(token), 43)
        key = prefix(self.pod, self.tenant, "api", "devices")
        record = json.loads(self.r.hget(key, device.device_id))
        self.assertEqual(set(record), {"device_id", "name", "token_sha256", "created_at"})
        self.assertEqual(record["token_sha256"], hashlib.sha256(token.encode()).hexdigest())
        self.assertEqual(record["name"], "Alice's iPhone")
        for found in self.r.scan_iter(match=f"{prefix(self.pod, self.tenant)}:*"):  # nothing, anywhere, holds the token
            kind = self.r.type(found)
            blob = b"".join(k + v for k, v in self.r.hgetall(found).items()) if kind == b"hash" else self.r.get(found) if kind == b"string" else b""
            self.assertNotIn(token.encode(), blob)

    def test_authenticate_accepts_only_the_exact_token(self):
        a, token_a = self.store.add("A")
        b, token_b = self.store.add("B")
        self.assertEqual(self.store.authenticate(token_a), a)
        self.assertEqual(self.store.authenticate(token_b), b)
        for bad in (token_a[:-1], token_a + "x", token_a.upper(), "", " " + token_a, None, 5, b"x", "x" * 513, hashlib.sha256(token_a.encode()).hexdigest()):
            with self.subTest(bad=repr(bad)[:30]):
                self.assertIsNone(self.store.authenticate(bad))

    def test_list_is_oldest_first_and_never_shows_a_digest_or_token(self):
        added = []
        for name in ("First", "Second", "Third"):
            added.append(self.store.add(name)[0])
            time.sleep(0.01)
        listed = self.store.list_devices()
        self.assertEqual([d.name for d in listed], ["First", "Second", "Third"])
        self.assertEqual({f.name for f in dataclasses.fields(listed[0])}, {"device_id", "name", "created_at"})
        self.assertNotIn("sha256", repr(listed))

    def test_a_duplicate_name_is_suffixed_case_insensitively(self):
        names = [self.store.add(n)[0].name for n in ("Phone", "phone", "PHONE", "Phone")]
        self.assertEqual(names, ["Phone", "phone (2)", "PHONE (3)", "Phone (4)"])

    def test_revoke_deletes_one_device_and_its_token_stops_working(self):
        a, token_a = self.store.add("A")
        b, token_b = self.store.add("B")
        self.assertTrue(self.store.revoke(a.device_id))
        self.assertFalse(self.store.revoke(a.device_id))
        self.assertIsNone(self.store.authenticate(token_a))
        self.assertEqual(self.store.authenticate(token_b), b)
        for bad in ("", "x", a.device_id.upper(), None, 5, "../" + b.device_id):
            self.assertFalse(self.store.revoke(bad))
        self.assertEqual([d.device_id for d in self.store.list_devices()], [b.device_id])

    def test_at_most_128_devices(self):
        for n in range(dp.MAX_DEVICES):
            self.store.add(f"Device {n}")
        with self.assertRaises(DeviceLimitReached):
            self.store.add("One too many")
        self.assertEqual(len(self.store.list_devices()), 128)
        victim = self.store.list_devices()[0]
        self.store.revoke(victim.device_id)
        self.store.add("Fits again")  # a freed slot is usable
        with self.assertRaises(DeviceLimitReached):
            self.store.add("And full again")

    def test_simultaneous_adds_get_distinct_ids_and_names_and_never_pass_the_cap(self):
        results, errors = [], []

        def add(n):
            try:
                results.append(self.store.add("Same name")[0])
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=add, args=(n,)) for n in range(24)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
        self.assertEqual(errors, [])
        self.assertEqual(len({d.device_id for d in results}), 24)
        self.assertEqual(len({d.name.lower() for d in results}), 24)
        self.assertEqual(len(self.store.list_devices()), 24)

    def test_a_corrupt_row_never_breaks_its_valid_siblings(self):
        first, token_first = self.store.add("First")
        key = prefix(self.pod, self.tenant, "api", "devices")
        good_digest = hashlib.sha256(b"x").hexdigest()
        corrupt = {
            b"0123456789abcdef": b"not json",
            b"fedcba9876543210": json.dumps({"device_id": "other", "name": "x", "token_sha256": good_digest, "created_at": "z"}).encode(),
            b"aaaaaaaaaaaaaaaa": json.dumps({"device_id": "aaaaaaaaaaaaaaaa", "name": "Ünïcode", "token_sha256": "é" * 64, "created_at": "2026"}).encode(),
            b"bbbbbbbbbbbbbbbb": json.dumps({"device_id": "bbbbbbbbbbbbbbbb", "name": "ok", "token_sha256": "é" + "a" * 63, "created_at": "2026"}).encode(),
            b"cccccccccccccccc": json.dumps({"device_id": "cccccccccccccccc", "name": "ok", "token_sha256": "A" * 64, "created_at": "2026"}).encode(),
            b"dddddddddddddddd": json.dumps({"device_id": "dddddddddddddddd", "name": "", "token_sha256": good_digest, "created_at": "2026"}).encode(),
            b"eeeeeeeeeeeeeeee": json.dumps({"device_id": "eeeeeeeeeeeeeeee", "name": "x" * 65, "token_sha256": good_digest, "created_at": "2026"}).encode(),
            b"ffffffffffffffff": b"\xff\xfe\x00",
            b"1111111111111111": b"[1, 2]",
            b"2222222222222222": b'{"device_id": 5}',
            b"\xff\xfe-not-an-id": json.dumps({"device_id": "x", "name": "x", "token_sha256": good_digest, "created_at": "z"}).encode(),
            b"SHORT": b"{}",
        }
        for field, value in corrupt.items():
            self.r.hset(key, field, value)
        self.assertEqual(self.store.authenticate(token_first), first)
        self.assertIsNone(self.store.authenticate("x"))  # the digest of a corrupt row does not authenticate either
        self.assertIsNone(self.store.authenticate("é" * 64))
        self.assertEqual([d.device_id for d in self.store.list_devices()], [first.device_id])
        second, token_second = self.store.add("First")  # the name check ignores corrupt rows, the adds still work
        self.assertEqual(second.name, "First (2)")
        self.assertEqual(self.store.authenticate(token_second), second)
        self.assertTrue(self.store.revoke(second.device_id))
        self.assertEqual(len(self.r.hgetall(key)), len(corrupt) + 1)  # corrupt rows are left for an operator, not deleted

    def test_a_name_that_validate_device_name_rejects_is_corrupt_even_with_a_valid_digest(self):
        key = prefix(self.pod, self.tenant, "api", "devices")
        bad = {}
        for n, name in enumerate((" padded", "padded ", "   ", " ", "tab\there", "x" * 65, "new\nline")):
            device_id, token = f"{n + 1:016x}", f"token-for-{n}"
            bad[token] = name
            record = {"device_id": device_id, "name": name, "token_sha256": hashlib.sha256(token.encode()).hexdigest(), "created_at": "2026"}
            self.r.hset(key, device_id, json.dumps(record))
        good, good_token = self.store.add("Good")
        for token, name in bad.items():
            self.assertIsNone(self.store.authenticate(token), repr(name))
        self.assertEqual([d.device_id for d in self.store.list_devices()], [good.device_id])
        self.assertEqual(self.store.authenticate(good_token), good)

    def test_corrupt_rows_still_count_towards_the_cap_and_never_collide_with_a_new_id(self):
        key = prefix(self.pod, self.tenant, "api", "devices")
        for n in range(dp.MAX_DEVICES):
            self.r.hset(key, f"{n:016x}".encode(), b"garbage")
        with self.assertRaises(DeviceLimitReached):
            self.store.add("Phone")
        self.r.hdel(key, f"{0:016x}".encode())
        device, token = self.store.add("Phone")
        self.assertEqual(self.store.authenticate(token), device)

    def test_a_lost_exec_reply_never_leaves_two_devices_for_one_token(self):
        real = redis.client.Pipeline.execute
        calls = []

        def committed_then_lost(pipe, *args, **kwargs):
            result = real(pipe, *args, **kwargs)  # the write LANDED...
            if not calls:
                calls.append(1)
                raise redis.WatchError("the reply was lost")  # ...but the caller is told to retry
            return result

        with patch.object(redis.client.Pipeline, "execute", committed_then_lost):
            device, token = self.store.add("Phone")
        self.assertEqual(calls, [1])
        self.assertEqual(len(self.store.list_devices()), 1)
        self.assertEqual(len(self.r.hgetall(prefix(self.pod, self.tenant, "api", "devices"))), 1)
        self.assertEqual(self.store.authenticate(token), device)
        self.assertTrue(self.store.revoke(device.device_id))
        self.assertIsNone(self.store.authenticate(token))  # revoking the returned id ends the token for good

    def test_a_revocation_between_a_landed_write_and_its_lost_reply_is_never_undone(self):
        real = redis.client.Pipeline.execute
        calls = []
        key = prefix(self.pod, self.tenant, "api", "devices")

        def landed_revoked_then_lost(pipe, *args, **kwargs):
            result = real(pipe, *args, **kwargs)  # the write LANDED...
            if not calls:
                calls.append(1)
                (device_id,) = [f.decode() for f in self.r.hkeys(key)]
                self.assertTrue(self.store.revoke(device_id))  # ...the operator revokes that very device...
                raise redis.ConnectionError("the reply was lost")  # ...and only then does add() learn its reply is gone
            return result

        with patch.object(redis.client.Pipeline, "execute", landed_revoked_then_lost), self.assertRaises(redis.RedisError):
            self.store.add("Phone")
        self.assertEqual(calls, [1])
        self.assertEqual(self.store.list_devices(), [])  # the token did NOT come back
        self.assertEqual(self.r.hlen(key), 0)

    def test_the_same_race_through_a_watch_error_reply_is_never_undone_either(self):
        real = redis.client.Pipeline.execute
        calls = []
        key = prefix(self.pod, self.tenant, "api", "devices")

        def landed_revoked_then_lost(pipe, *args, **kwargs):
            result = real(pipe, *args, **kwargs)
            if not calls:
                calls.append(1)
                (device_id,) = [f.decode() for f in self.r.hkeys(key)]
                self.store.revoke(device_id)
                raise redis.WatchError("the reply was lost")
            return result

        with patch.object(redis.client.Pipeline, "execute", landed_revoked_then_lost), self.assertRaises(redis.RedisError):
            self.store.add("Phone")
        self.assertEqual(self.store.list_devices(), [])

    def test_a_retry_that_outlives_its_budget_never_writes_again(self):
        real = redis.client.Pipeline.execute
        calls, now = [], [1000.0]
        key = prefix(self.pod, self.tenant, "api", "devices")

        def landed_revoked_tombstone_gone_then_lost(pipe, *args, **kwargs):
            result = real(pipe, *args, **kwargs)  # the write LANDED...
            if not calls:
                calls.append(1)
                (device_id,) = [f.decode() for f in self.r.hkeys(key)]
                self.assertTrue(self.store.revoke(device_id))
                self.r.delete(self.store._tombstone_key(device_id))  # ...it was revoked and the tombstone has since expired...
                now[0] += dp.ADD_RETRY_BUDGET_SECONDS + 1  # ...after a stall longer than the retry budget...
                raise redis.ConnectionError("the reply was lost")  # ...and only now is the lost reply reported
            return result

        with patch.object(dp, "_monotonic", lambda: now[0]), \
                patch.object(redis.client.Pipeline, "execute", landed_revoked_tombstone_gone_then_lost), \
                self.assertRaises(redis.RedisError):
            self.store.add("Phone")
        self.assertEqual(self.store.list_devices(), [])  # without the budget the retry would have written it back
        self.assertEqual(self.r.hlen(key), 0)

    def test_a_retry_inside_its_budget_still_succeeds(self):
        real = redis.client.Pipeline.execute
        calls, now = [], [1000.0]

        def lost_once(pipe, *args, **kwargs):
            result = real(pipe, *args, **kwargs)
            if not calls:
                calls.append(1)
                now[0] += dp.ADD_RETRY_BUDGET_SECONDS - 1
                raise redis.ConnectionError("the reply was lost")
            return result

        with patch.object(dp, "_monotonic", lambda: now[0]), patch.object(redis.client.Pipeline, "execute", lost_once):
            device, token = self.store.add("Phone")
        self.assertEqual(self.store.authenticate(token), device)

    def test_a_revocation_leaves_a_short_lived_tombstone_and_blocks_no_other_registration(self):
        a, token_a = self.store.add("A")
        self.assertTrue(self.store.revoke(a.device_id))
        ttl = self.r.ttl(self.store._tombstone_key(a.device_id))
        self.assertTrue(0 < ttl <= dp.REVOCATION_TOMBSTONE_SECONDS, ttl)
        self.assertFalse(self.store.revoke(a.device_id))
        b, token_b = self.store.add("B")
        self.assertEqual(self.store.authenticate(token_b), b)
        self.assertIsNone(self.store.authenticate(token_a))

    def test_a_real_watch_conflict_retries_with_the_same_id(self):
        key = prefix(self.pod, self.tenant, "api", "devices")
        real = redis.client.Pipeline.execute
        calls = []

        def interleaved(pipe, *args, **kwargs):
            if not calls:
                calls.append(1)
                self.store._r.hset(key, "0123456789abcdef", "garbage")  # another writer touches the hash first
            return real(pipe, *args, **kwargs)

        with patch.object(redis.client.Pipeline, "execute", interleaved):
            device, token = self.store.add("Phone")
        self.assertEqual(calls, [1])
        self.assertEqual(self.store.authenticate(token), device)
        self.assertEqual([d.device_id for d in self.store.list_devices()], [device.device_id])

    def test_one_claim_among_threads_over_real_redis_wins(self):
        manager = PairingManager(self.store, cert_sha256=SHA)
        invite = manager.issue("https://office.example.com")
        outcomes, barrier = [], threading.Barrier(12)

        def attempt(n):
            barrier.wait()
            try:
                outcomes.append(manager.claim(invite["code"], f"Phone {n}")["device_id"])
            except PairingError as exc:
                outcomes.append(exc.code)

        threads = [threading.Thread(target=attempt, args=(n,)) for n in range(12)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
        self.assertEqual(sorted(o for o in outcomes if o == "code_spent"), ["code_spent"] * 11)
        self.assertEqual(len(self.store.list_devices()), 1)


# -- the API -------------------------------------------------------------------------------------------------


def asgi(app, method, path, *, token=None, body=None, headers=None):
    """One request through the real ASGI app: (status, response headers, parsed body)."""
    sent, received = [], False
    raw = body if isinstance(body, bytes) else json.dumps(body).encode() if body is not None else b""
    request_headers = [(b"content-type", b"application/json")] if headers is None else []
    for name, value in (headers or {}).items():
        request_headers.append((name.lower().encode(), value.encode()))
    if token is not None:
        request_headers.append((b"authorization", f"Bearer {token}".encode()))

    async def receive():
        nonlocal received
        if received:
            return {"type": "http.disconnect"}
        received = True
        return {"type": "http.request", "body": raw, "more_body": False}

    async def send(message):
        sent.append(message)

    scope = {
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": method, "scheme": "https",
        "path": path.partition("?")[0], "raw_path": path.partition("?")[0].encode(), "query_string": path.partition("?")[2].encode(),
        "headers": request_headers, "client": ("127.0.0.1", 1234), "server": ("127.0.0.1", 8443), "root_path": "",
    }
    asyncio.run(app(scope, receive, send))
    start = next(m for m in sent if m["type"] == "http.response.start")
    payload = b"".join(m.get("body", b"") for m in sent if m["type"] == "http.response.body")
    try:
        parsed = json.loads(payload) if payload else None
    except ValueError:
        parsed = payload
    return start["status"], {k.decode().lower(): v.decode() for k, v in start["headers"]}, parsed


class MainFailClosedTests(CertCase):
    """`services.api.main()` never serves a certificate it did not validate, and never pairs without one."""

    def run_main(self, cert, key, *, run_dir=None):
        from services import api as service

        run_dir = run_dir or self.dir / "run"
        run_dir.mkdir(exist_ok=True)
        settings = ApiSettings(pod="p", tenant="t", api_token="operator-secret", api_bind="127.0.0.1", api_port=8443,
                               api_tls_cert=str(cert), api_tls_key=str(key))
        served = {}

        def fake_run(app, **kwargs):
            served["kwargs"] = kwargs
            served["cert_mode"] = os.stat(kwargs["ssl_certfile"]).st_mode & 0o777
            served["socket_exists"] = (run_dir / "api-pair.sock").exists()
            served["pairing"] = getattr(app.state, "pairing", None)

        with patch.dict(os.environ, {"H_MESH_RUN_DIR": str(run_dir)}), \
                patch.object(service.ApiSettings, "from_env", return_value=settings), \
                patch.object(service.uvicorn, "run", side_effect=fake_run) as run, \
                patch.object(redis.Redis, "from_url", return_value=MagicMock()):
            try:
                service.main()
                code = None
            except SystemExit as exc:
                code = exc.code
        return code, served, run, run_dir

    def leaked(self):
        return sorted(p.name for p in Path(tempfile.gettempdir()).glob("h-mesh-cert-*"))

    def test_an_unusable_certificate_exits_without_serving_or_leaking(self):
        junk = self.dir / "junk.pem"
        junk.write_text("not a certificate")
        before = self.leaked()
        with self.assertLogs("api", "ERROR"):
            code, served, run, _ = self.run_main(junk, self.key)
        self.assertEqual(code, 1)
        run.assert_not_called()
        self.assertEqual(served, {})
        self.assertEqual(self.leaked(), before)

    def test_a_fifo_certificate_exits_without_blocking(self):
        fifo = self.dir / "cert.fifo"
        os.mkfifo(fifo)
        before = self.leaked()
        with self.assertLogs("api", "ERROR"):
            code, _, run, _ = self.run_main(fifo, self.key)
        self.assertEqual(code, 1)
        run.assert_not_called()
        self.assertEqual(self.leaked(), before)

    def test_a_valid_certificate_is_served_from_its_private_snapshot_with_the_control_socket_up(self):
        before = self.leaked()
        code, served, run, run_dir = self.run_main(self.cert, self.key)
        run.assert_called_once()
        self.assertIsNone(code)
        ssl_cert = served["kwargs"]["ssl_certfile"]
        self.assertNotEqual(ssl_cert, str(self.cert))  # the listener serves the snapshot the hash was taken from
        self.assertEqual(served["kwargs"]["ssl_keyfile"], str(self.key))
        self.assertEqual(served["cert_mode"], 0o600)
        self.assertTrue(served["socket_exists"])
        self.assertEqual(served["pairing"].cert_sha256, self.der_sha)
        self.assertEqual(self.leaked(), before)  # snapshot removed on exit
        self.assertFalse((run_dir / "api-pair.sock").exists())  # and so is the control socket


class ApiCase(RealRedisCase):
    def setUp(self):
        super().setUp()
        self.clock = Clock()
        self.manager = PairingManager(self.store, cert_sha256=SHA, clock=self.clock)
        self.settings = ApiSettings(pod=self.pod, tenant=self.tenant, api_token="operator-secret")
        self.app = create_app(settings=self.settings, redis_client=self.r, pairing=self.manager, memory_socket="/nonexistent/memory.sock")
        self.office.seed_registry({"api": "api", "alice": "tmux", "bob": "headless", "host": "office"})

    def pair(self, name="Phone", code=None, body=None, **kwargs):
        invite = None
        if code is None and body is None:
            invite = self.manager.issue("https://office.example.com")
            code = invite["code"]
        return asgi(self.app, "POST", PAIR, body=body if body is not None else {"code": code, "name": name}, **kwargs)

    def device(self, name="Phone"):
        status, _, body = self.pair(name)
        self.assertEqual(status, 201, body)
        return body


class PairEndpointTests(ApiCase):
    def test_a_good_code_returns_201_no_store_and_the_device(self):
        status, headers, body = self.pair("Alice's iPhone")
        self.assertEqual(status, 201)
        self.assertEqual(headers["cache-control"], "no-store")
        self.assertEqual(set(body), {"device_id", "name", "token"})
        self.assertEqual(body["name"], "Alice's iPhone")
        self.assertRegex(body["device_id"], r"^[0-9a-f]{16}$")

    def test_it_needs_no_authorization_and_ignores_a_bad_one(self):
        invite = self.manager.issue("https://office.example.com")
        status, _, _ = asgi(self.app, "POST", PAIR, body={"code": invite["code"], "name": "A"}, token="wrong-token")
        self.assertEqual(status, 201)

    def test_the_token_is_stored_as_a_digest_only(self):
        device = self.device()
        key = prefix(self.pod, self.tenant, "api", "devices")
        stored = self.r.hgetall(key)
        self.assertEqual(len(stored), 1)
        self.assertNotIn(device["token"].encode(), b"".join(stored.values()))
        self.assertIn(hashlib.sha256(device["token"].encode()).hexdigest().encode(), b"".join(stored.values()))

    def test_replay_replaced_and_expired_codes_are_410_code_spent(self):
        invite = self.manager.issue("https://office.example.com")
        self.assertEqual(self.pair(code=invite["code"])[0], 201)
        status, headers, body = self.pair(code=invite["code"])
        self.assertEqual((status, body["error"]["code"], headers["cache-control"]), (410, "code_spent", "no-store"))
        old = self.manager.issue("https://office.example.com")["code"]
        self.manager.issue("https://office.example.com")
        status, _, body = self.pair(code=old)
        self.assertEqual((status, body["error"]["code"]), (410, "code_spent"))
        live = self.manager.issue("https://office.example.com")["code"]
        self.clock.now += 121
        self.assertEqual(self.pair(code=live)[0], 410)

    def test_a_wrong_code_is_the_same_401_with_or_without_an_invitation(self):
        without = self.pair(code="ZZZZZZZZZZ")
        self.manager.issue("https://office.example.com")
        with_one = self.pair(code="ZZZZZZZZZZ")
        self.assertEqual(without[0], 401)
        self.assertEqual((without[0], without[2]), (with_one[0], with_one[2]))
        self.assertEqual(without[2], {"error": {"code": "invalid_code", "message": "that code is not valid"}})

    def test_five_misses_retire_the_invitation_and_throttle_for_a_minute(self):
        invite = self.manager.issue("https://office.example.com")
        for _ in range(4):
            self.assertEqual(self.pair(code="ZZZZZZZZZZ")[0], 401)
        status, headers, body = self.pair(code="ZZZZZZZZZZ")  # the fifth miss is the 429
        self.assertEqual((status, body["error"]["code"], headers["cache-control"]), (429, "pairing_throttled", "no-store"))
        status, headers, body = self.pair(code=invite["code"])
        self.assertEqual((status, body["error"]["code"], headers["cache-control"]), (429, "pairing_throttled", "no-store"))
        self.clock.now += 60
        self.assertEqual(self.pair(code=invite["code"])[0], 410)
        self.assertEqual(self.store.list_devices(), [])

    def test_malformed_requests_are_400_invalid_request(self):
        invite = self.manager.issue("https://office.example.com")
        good = {"code": invite["code"], "name": "Phone"}
        cases = {
            "bad json": dict(body=b"{nope"),
            "not an object": dict(body=b"[1]"),
            "missing name": dict(body={"code": invite["code"]}),
            "extra key": dict(body={**good, "extra": 1}),
            "bad code": dict(body={"code": "nope", "name": "Phone"}),
            "bad name": dict(body={"code": invite["code"], "name": " padded "}),
            "empty name": dict(body={"code": invite["code"], "name": ""}),
            "non-ascii name": dict(body={"code": invite["code"], "name": "café"}),
            "too big": dict(body=json.dumps({**good, "name": "x" * 1100}).encode()),
            "wrong content type": dict(body=json.dumps(good).encode(), headers={"Content-Type": "text/plain"}),
            "no content type": dict(body=json.dumps(good).encode(), headers={"X-Other": "1"}),
        }
        for label, case in cases.items():
            with self.subTest(label):
                status, headers, body = asgi(self.app, "POST", PAIR, **case)
                self.assertEqual((status, body["error"]["code"], headers["cache-control"]), (400, "invalid_request", "no-store"))
        self.assertEqual(self.pair(code=invite["code"])[0], 201)  # none of that spent or counted against the code

    def test_a_declared_oversize_body_is_refused_without_reading_it(self):
        status, _, body = asgi(self.app, "POST", PAIR, body=b"{}", headers={"Content-Type": "application/json", "Content-Length": "999999"})
        self.assertEqual((status, body["error"]["code"]), (400, "invalid_request"))

    def test_without_tls_pairing_is_503_pairing_unavailable(self):
        app = create_app(settings=self.settings, redis_client=self.r, memory_socket="/nonexistent/memory.sock")  # no certificate configured
        status, headers, body = asgi(app, "POST", PAIR, body={"code": "ABCD2345EF", "name": "Phone"})
        self.assertEqual((status, body["error"]["code"], headers["cache-control"]), (503, "pairing_unavailable", "no-store"))
        unreadable = ApiSettings(pod=self.pod, tenant=self.tenant, api_token="s", api_tls_cert="/nonexistent/c.pem", api_tls_key="/nonexistent/k.pem")
        with self.assertLogs("api", "ERROR"):
            app = create_app(settings=unreadable, redis_client=self.r, memory_socket="/nonexistent/memory.sock")
        self.assertEqual(asgi(app, "POST", PAIR, body={"code": "ABCD2345EF", "name": "Phone"})[0], 503)

    def test_a_full_device_list_is_503_and_a_storage_error_is_503(self):
        for n in range(dp.MAX_DEVICES):
            self.store.add(f"Device {n}")
        status, _, body = self.pair()
        self.assertEqual((status, body["error"]["code"]), (503, "pairing_unavailable"))
        self.store.revoke(self.store.list_devices()[0].device_id)
        invite = self.manager.issue("https://office.example.com")
        with patch.object(self.store, "add", side_effect=redis.ConnectionError("down")):
            status, _, body = self.pair(code=invite["code"])
        self.assertEqual((status, body["error"]["code"]), (503, "pairing_unavailable"))
        self.assertEqual(self.pair(code=invite["code"])[0], 410)  # the code was consumed first: it cannot pair later

    def test_restdoc_documents_the_pair_route_and_its_one_exception_to_bearer_auth(self):
        status, _, html = asgi(self.app, "GET", "/restdoc", token="operator-secret")
        self.assertEqual(status, 200)
        page = html.decode()
        self.assertIn("POST</span>", page)
        self.assertIn(PAIR, page)
        for needle in ("no Bearer token", "Content-Type: application/json", "https://office.example.com:8443/api/v1/pair",
                       "1024 bytes", "only exception", "paired-device token", "PauseAgent", "never 'all'"):
            self.assertIn(needle, page, needle)
        self.assertIn("Cache-Control: no-store", page)

    def test_only_post_is_the_pair_method(self):
        for token in (None, "operator-secret"):
            self.assertEqual(asgi(self.app, "GET", PAIR, token=token)[0], 405)


class DeviceAuthTests(ApiCase):
    def test_a_device_token_reaches_whoami_with_its_identity_and_operator_and_coop_shapes_are_unchanged(self):
        device = self.device("Alice's iPhone")
        status, _, body = asgi(self.app, "GET", "/whoami", token=device["token"])
        self.assertEqual(status, 200)
        self.assertEqual(body, {
            "office": f"{self.pod}/{self.tenant}", "participant": None, "kinds": list(capabilities.DEVICE_KINDS), "api": 1,
            "kind": "device", "device_id": device["device_id"], "device_name": "Alice's iPhone",
        })
        status, _, operator = asgi(self.app, "GET", "/whoami", token="operator-secret")
        self.assertEqual(operator, {"office": f"{self.pod}/{self.tenant}", "participant": None, "kinds": ["*"], "api": 1})

    def test_a_device_sees_the_same_office_lead_as_the_operator(self):
        device = self.device()
        self.r.set(prefix(self.pod, self.tenant, resource="lead"), "alice")
        for token in (device["token"], "operator-secret"):
            status, _, roster = asgi(self.app, "GET", "/agents", token=token)
            self.assertEqual(status, 200)
            self.assertEqual(roster["lead"], "alice")
            self.assertEqual({d["agent"] for d in roster["agent_details"] if d["lead"]}, {"alice"})
            self.assertIs(asgi(self.app, "GET", "/agents/alice", token=token)[2]["lead"], True)
            self.assertIs(asgi(self.app, "GET", "/agents/bob", token=token)[2]["lead"], False)

    def test_capabilities_for_a_device_has_the_device_grants_and_no_accounts_or_memory(self):
        device = self.device()
        status, _, body = asgi(self.app, "GET", "/capabilities", token=device["token"])
        self.assertEqual(status, 200)
        self.assertEqual((body["backend"], body["api_version"], body["session_scope"]), ("mesh", "2.0", "target"))
        self.assertEqual(body["caller"], {"role": "device", "participant": None, "kinds": list(capabilities.DEVICE_KINDS)})
        self.assertEqual(body["grants"]["office_grants"], list(capabilities.DEVICE_OFFICE_GRANTS))
        for withheld in ("agents_admin", "providers", "broadcast", "offices", "coops", "memory", "agents_switch_port", "clusters"):
            self.assertNotIn(withheld, body["grants"]["office_grants"])
        self.assertNotIn("accounts", body)
        self.assertNotIn("memory", body)
        self.assertEqual(body["grants"]["target_grants_by_port_type"]["headless"], ["submit", "cancel", "contexts", "attachments"])
        _, _, operator = asgi(self.app, "GET", "/capabilities", token="operator-secret")
        self.assertIn("accounts", operator)
        self.assertEqual(operator["caller"]["role"], "operator")

    def test_an_unknown_or_revoked_token_is_401_and_the_operator_token_is_unaffected(self):
        a, b = self.device("A"), self.device("B")
        self.assertEqual(asgi(self.app, "GET", "/health", token="not-a-token")[0], 401)
        self.assertEqual(asgi(self.app, "GET", "/health", token=a["token"][:-1])[0], 401)
        self.assertEqual(asgi(self.app, "GET", "/health")[0], 401)
        self.assertTrue(self.manager.revoke(a["device_id"]))
        status, _, body = asgi(self.app, "GET", "/whoami", token=a["token"])
        self.assertEqual((status, body["reason"]), (401, "unknown_token"))
        self.assertEqual(asgi(self.app, "GET", "/health", token=b["token"])[0], 200)
        self.assertEqual(asgi(self.app, "GET", "/health", token="operator-secret")[0], 200)

    def test_rotating_the_operator_token_does_not_unpair_devices_and_a_device_token_is_not_the_operator_token(self):
        device = self.device()
        rotated = create_app(
            settings=ApiSettings(pod=self.pod, tenant=self.tenant, api_token="a-new-secret"), redis_client=self.r,
            pairing=PairingManager(DeviceStore(self.r, self.pod, self.tenant)), memory_socket="/nonexistent/memory.sock",
        )
        self.assertEqual(asgi(rotated, "GET", "/whoami", token=device["token"])[2]["kind"], "device")
        self.assertEqual(asgi(rotated, "GET", "/health", token="operator-secret")[0], 401)
        self.assertEqual(asgi(rotated, "GET", "/health", token="a-new-secret")[0], 200)

    def test_a_restart_discards_the_invitation_but_not_the_devices(self):
        device = self.device()
        invite = self.manager.issue("https://office.example.com")
        restarted = create_app(
            settings=self.settings, redis_client=self.r, pairing=PairingManager(DeviceStore(self.r, self.pod, self.tenant), cert_sha256=SHA),
            memory_socket="/nonexistent/memory.sock",
        )
        self.assertEqual(asgi(restarted, "GET", "/whoami", token=device["token"])[0], 200)
        self.assertEqual(asgi(restarted, "POST", PAIR, body={"code": invite["code"], "name": "Late"})[0], 401)  # not even remembered as spent

    def test_the_control_socket_issues_a_code_that_pairs_and_revokes_it(self):
        directory = Path(tempfile.mkdtemp(prefix="pair-", dir="/tmp"))
        self.addCleanup(shutil.rmtree, directory, True)
        server = PairingControlServer(self.manager, directory / dp.SOCKET_NAME, default_url="https://office.example.com")
        server.start()
        self.addCleanup(server.shutdown)
        client = PairingControlClient(directory / dp.SOCKET_NAME)
        invite = client.issue()
        status, _, device = asgi(self.app, "POST", PAIR, body={"code": invite["grouped_code"].lower(), "name": "Phone"})
        self.assertEqual(status, 201)
        self.assertEqual([d["name"] for d in client.devices()], ["Phone"])
        self.assertEqual(asgi(self.app, "GET", "/health", token=device["token"])[0], 200)
        self.assertTrue(client.revoke(device["device_id"]))
        self.assertEqual(asgi(self.app, "GET", "/health", token=device["token"])[0], 401)


ALLOWED = [
    ("GET", "/health", None, 200), ("GET", "/whoami", None, 200), ("GET", "/capabilities", None, 200), ("GET", "/agents", None, 200),
    ("GET", "/agents/bob", None, 200), ("GET", "/messages", None, 200), ("GET", "/agents/api/messages", None, 200),
    ("GET", "/board", None, None), ("GET", "/agents/bob/board", None, None), ("GET", "/alerts", None, 200), ("GET", "/usage", None, None),
    ("GET", "/agents/bob/usage", None, None), ("GET", "/agents/bob/activity", None, 200), ("GET", "/agents/bob/contexts", None, 200),
    ("GET", "/documents", None, 200), ("GET", "/agents/bob/memory/search?q=plan", None, None), ("GET", "/memory/search?q=plan", None, None),
    ("GET", "/deliveries/" + "a" * 32, None, None), ("GET", "/agents/bob/contexts/ctx", None, None), ("DELETE", "/agents/bob/contexts/ctx", None, None),
    ("GET", "/documents/" + "b" * 64, None, None), ("GET", "/documents/" + "b" * 64 + "/raw", None, None),
    ("POST", "/agents/bob/board", {"title": "t"}, None), ("PATCH", "/agents/bob/board/abc", {"state": "done"}, None),
    ("DELETE", "/agents/bob/board/abc", None, None), ("POST", "/agents/bob/runs/some-run/cancel", None, None),
    ("POST", "/agents/bob/ag-ui", {"threadId": "t"}, None),
]
DENIED = [
    ("POST", "/agents", {"name": "x", "cli": "claude"}), ("DELETE", "/agents/bob", None), ("GET", "/providers", None),
    ("POST", "/agents/bob/port", {"port_type": "tmux"}),
    ("GET", "/clusters", None), ("POST", "/clusters", {"name": "x", "endpoint": "127.0.0.1:1"}), ("DELETE", "/clusters/x", None),
    ("POST", "/providers", {"name": "x"}), ("DELETE", "/providers/x", None), ("GET", "/coops", None), ("POST", "/coops", {"participant": "api"}),
    ("DELETE", "/coops/abc", None), ("GET", "/offices", None), ("POST", "/offices", {"name": "x"}), ("DELETE", "/offices/x", None),
    ("GET", "/agents/bob/audit", None), ("POST", "/agents/bob/audit", {}), ("POST", "/memory", {"text": "x", "source_id": "y"}),
    ("DELETE", "/memory", None), ("DELETE", "/agents/bob/memory", None), ("DELETE", "/agents/bob/memory?context=ctx", None),
    ("GET", "/agents/bob/dead", None), ("POST", "/documents", {"name": "x"}), ("GET", "/openapi.json", None), ("GET", "/docs", None),
    ("GET", "/restdoc", None), ("GET", "/redoc", None),
]
# Requests no route matches (an unknown path, a method no route has, a trailing slash) are answered by the router
# itself -- 404, 405 or a 307 -- before any dependency or handler, so they say nothing a device may not learn.


class DeviceScopeTests(ApiCase):
    def setUp(self):
        super().setUp()
        self.token = self.device()["token"]

    def test_every_allowed_route_is_reachable(self):
        for method, path, body, expected in ALLOWED:
            with self.subTest(route=f"{method} {path}"):
                status, _, _ = asgi(self.app, method, path, token=self.token, body=body)
                self.assertNotIn(status, (401, 403), (method, path))
                if expected is not None:
                    self.assertEqual(status, expected, (method, path))

    def test_every_denied_route_is_403_before_any_handler_runs(self):
        for method, path, body in DENIED:
            with self.subTest(route=f"{method} {path}"):
                status, _, _ = asgi(self.app, method, path, token=self.token, body=body)
                self.assertEqual(status, 403, (method, path))
                operator, _, _ = asgi(self.app, method, path, token="operator-secret", body=body)
                self.assertNotEqual(operator, 401)  # and the operator is not locked out by the table
        self.assertEqual(self.store.list_devices()[0].name, "Phone")  # nothing above retired or changed anything
        self.assertEqual(self.r.hget(prefix(self.pod, self.tenant, resource="registry"), "bob"), b"headless")

    def test_a_trailing_slash_is_the_routers_redirect_to_the_allowed_route_not_a_403(self):
        # Starlette answers the redirect before any dependency runs; the target is still checked on its own.
        status, headers, _ = asgi(self.app, "POST", "/agents/bob/runs/some-run/cancel/", token=self.token)
        self.assertEqual(status, 307)
        self.assertTrue(headers["location"].endswith("/agents/bob/runs/some-run/cancel"), headers["location"])
        self.assertNotEqual(asgi(self.app, "POST", "/agents/bob/runs/some-run/cancel", token=self.token)[0], 403)
        self.assertEqual(asgi(self.app, "DELETE", "/agents/bob/memory", token=self.token)[0], 403)  # the denied route itself

    def test_a_device_never_sees_the_hosts_account_names_on_agents(self):
        self.r.set(prefix(self.pod, self.tenant, agent="bob", resource="launch"), "claude")
        found = {"claude": ["default", "work"], "codex": ["default"], "grok": ["default"], "agy": ["default"]}

        def accounts_of(response):
            (bob,) = [d for d in response["agent_details"] if d["agent"] == "bob"]
            return bob["capabilities"]["tuning"]["accounts"]

        with patch.object(server_module, "_discover_accounts", side_effect=lambda clis: {c: found[c] for c in clis}) as discover:
            status, _, operator = asgi(self.app, "GET", "/agents", token="operator-secret")
            self.assertEqual((status, accounts_of(operator)), (200, ["default", "work"]))
            self.assertTrue(discover.called)
            discover.reset_mock()
            status, _, device = asgi(self.app, "GET", "/agents", token=self.token)
            self.assertEqual((status, accounts_of(device)), (200, []))
            discover.assert_not_called()  # the host's account directories are not even listed for a device
        self.assertNotIn("work", json.dumps(device))
        self.assertEqual(asgi(self.app, "GET", "/agents/bob", token=self.token)[0], 200)

    def envelope(self, agent, envelope, token=None):
        return asgi(self.app, "POST", f"/agents/{agent}/envelopes", token=token or self.token, body=envelope)

    def queued(self):
        """Entries in every list of the office (the egress and ingress queues an envelope lands in)."""
        return sum(self.r.llen(k) for k in self.r.scan_iter(match=f"{prefix(self.pod, self.tenant)}:*") if self.r.type(k) == b"list")

    def test_a_device_may_message_an_agent_and_the_envelope_is_sent_from_the_api(self):
        before = self.queued()
        status, _, body = self.envelope("bob", {"text": "hello from my phone"})
        self.assertEqual(status, 202, body)
        self.assertRegex(body["stream_id"], r"^[0-9a-f]{32}$")
        self.assertGreater(self.queued(), before)
        self.assertEqual(self.envelope("bob", {"kind": "Message", "payload": {"text": "again"}})[0], 202)

    def test_pause_and_resume_go_to_host_and_only_to_host(self):
        for kind in ("PauseAgent", "ResumeAgent"):
            status, _, _ = self.envelope("host", {"kind": kind, "payload": {"agent": "bob"}})
            self.assertNotEqual(status, 403, kind)
            self.assertEqual(self.envelope("bob", {"kind": kind, "payload": {"agent": "bob"}})[0], 403, kind)

    def test_a_device_cannot_hire_retire_start_stop_broadcast_or_impersonate(self):
        denied = [
            ("host", {"kind": "StartAgent", "payload": {"agent": "mallory", "port_type": "headless"}}),
            ("host", {"kind": "StopAgent", "payload": {"agent": "bob"}}),
            ("host", {"kind": "Message", "payload": {"text": "x"}}), ("host", {"text": "x"}),
            ("all", {"text": "broadcast"}), ("all", {"kind": "Message", "payload": {"text": "broadcast"}}),
            ("api", {"text": "x"}), ("relay", {"text": "x"}), ("bob", {"kind": "StartAgent", "payload": {"agent": "m"}}),
            ("bob", {"kind": "Command", "payload": {"text": "rm -rf"}}), ("bob", {"kind": "HireAgent", "payload": {}}),
            ("bob", {"text": "x", "as": "api"}), ("bob", {"text": "x", "kid": "k", "sig": "s"}),
            ("bob", {"kind": "Message", "payload": {"text": "x"}, "as": "telegram"}), ("bob", {"payload": {}}), ("bob", {"kind": 5}),
        ]
        before = self.queued()
        for agent, envelope in denied:
            with self.subTest(agent=agent, envelope=envelope):
                self.assertEqual(self.envelope(agent, envelope)[0], 403)
        self.assertEqual(self.queued(), before)  # nothing was written
        self.assertEqual(self.r.hget(prefix(self.pod, self.tenant, resource="registry"), "mallory"), None)

    def test_the_operator_keeps_every_envelope_a_device_is_refused(self):
        self.assertEqual(self.envelope("all", {"text": "to everyone"}, token="operator-secret")[0], 202)
        self.assertNotEqual(self.envelope("host", {"kind": "StopAgent", "payload": {"agent": "bob"}}, token="operator-secret")[0], 403)

    def test_a_device_idempotency_key_is_its_own_principal(self):
        key = {"Content-Type": "application/json", "Idempotency-Key": "same-key-1"}
        first = asgi(self.app, "POST", "/agents/bob/envelopes", token=self.token, body={"text": "once"}, headers=key)
        again = asgi(self.app, "POST", "/agents/bob/envelopes", token=self.token, body={"text": "once"}, headers=key)
        self.assertEqual((first[0], again[0], again[2]), (202, 202, first[2]))
        operator = asgi(self.app, "POST", "/agents/bob/envelopes", token="operator-secret", body={"text": "once"}, headers=key)
        self.assertEqual(operator[0], 202)
        self.assertNotEqual(operator[2]["stream_id"], first[2]["stream_id"])  # another principal: not a replay of the device's


class StreamGuardTests(unittest.TestCase):
    def test_a_local_revocation_during_the_redis_recheck_is_not_outvoted_by_a_valid_answer(self):
        revoked = []

        def recheck():
            revoked.append(True)  # the device is revoked locally while Redis is being asked...
            return True  # ...and Redis (read just before) still says valid

        guard = server_module._StreamGuard(lambda: bool(revoked), recheck, interval=0.0)
        self.assertFalse(asyncio.run(guard.still_valid()))
        self.assertTrue(guard.dead())

    def test_a_valid_recheck_without_a_local_revocation_stays_valid(self):
        guard = server_module._StreamGuard(lambda: False, lambda: True, interval=0.0)
        self.assertTrue(asyncio.run(guard.still_valid()))
        self.assertFalse(guard.dead())

    def test_a_failed_or_negative_recheck_closes_the_guard(self):
        for recheck in (lambda: False, MagicMock(side_effect=RuntimeError("redis is down"))):
            guard = server_module._StreamGuard(lambda: False, recheck, interval=0.0)
            self.assertFalse(asyncio.run(guard.still_valid()))
            self.assertTrue(guard.dead())


class StreamRevocationTests(ApiCase):
    """Revoking a device closes ITS streams at once; other devices' and the operator's keep running."""

    def open_stream(self, path, token, chunks, method="GET", body=None, on_body=None):
        payload = json.dumps(body).encode() if body is not None else b""

        async def receive():
            if not chunks.setdefault("sent", False):
                chunks["sent"] = True
                return {"type": "http.request", "body": payload, "more_body": False}
            while not chunks.get("disconnect"):
                await asyncio.sleep(0.02)
            return {"type": "http.disconnect"}

        async def send(message):
            if message["type"] == "http.response.body":
                chunks.setdefault("body", []).append(message.get("body", b""))
                if on_body is not None:
                    on_body(message.get("body", b""))
            elif message["type"] == "http.response.start":
                chunks["status"] = message["status"]
                chunks["headers"] = {k.decode().lower(): v.decode() for k, v in message["headers"]}

        scope = {
            "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": method, "scheme": "https", "path": path,
            "raw_path": path.encode(), "query_string": b"",
            "headers": [(b"authorization", f"Bearer {token}".encode()), (b"content-type", b"application/json")],
            "client": ("127.0.0.1", 1234), "server": ("127.0.0.1", 8443), "root_path": "",
        }
        return asyncio.ensure_future(self.app(scope, receive, send))

    def run_scenario(self, revoke, path="/events/stream", recheck=None):
        a, b = self.device("A"), self.device("B")
        result = {}

        async def scenario():
            streams = {name: {} for name in ("a", "b", "operator")}
            tasks = {
                "a": self.open_stream(path, a["token"], streams["a"]),
                "b": self.open_stream(path, b["token"], streams["b"]),
                "operator": self.open_stream(path, "operator-secret", streams["operator"]),
            }
            await asyncio.sleep(0.4)
            self.assertFalse(any(t.done() for t in tasks.values()))
            await asyncio.to_thread(revoke, a)
            deadline = time.monotonic() + 4
            while not tasks["a"].done() and time.monotonic() < deadline:
                await asyncio.sleep(0.05)
            await asyncio.sleep(0.5)
            result["done"] = {name: task.done() for name, task in tasks.items()}
            result["a_body"] = b"".join(streams["a"].get("body", []))
            result["status"] = {name: streams[name].get("status") for name in streams}
            for task in tasks.values():
                task.cancel()
            await asyncio.gather(*tasks.values(), return_exceptions=True)

        with patch.object(server_module, "COOP_STREAM_RECHECK_INTERVAL_S", 0.2), patch.object(server_module, "SSE_POLL_INTERVAL_S", 0.05):
            asyncio.run(scenario())
        return result

    def check(self, result):
        self.assertEqual(result["done"], {"a": True, "b": False, "operator": False})
        self.assertIn(b'event: error\ndata: {"error": "token revoked"}', result["a_body"])
        self.assertEqual(set(result["status"].values()), {200})

    def test_revoking_through_the_control_path_closes_only_that_devices_stream_at_once(self):
        self.check(self.run_scenario(lambda device: self.manager.revoke(device["device_id"])))

    def test_revoking_in_redis_from_another_process_closes_it_on_the_next_recheck(self):
        self.check(self.run_scenario(lambda device: self.store.revoke(device["device_id"])))

    def test_the_other_stream_routes_are_closed_the_same_way(self):
        for path in ("/messages/stream", "/alerts/stream", "/agents/api/messages/stream", "/agents/bob/activity/stream"):
            with self.subTest(path=path):
                self.check(self.run_scenario(lambda device: self.manager.revoke(device["device_id"]), path=path))

    def run_until_closed(self, path, token, on_started, *, method="GET", body=None, wait=3.0, on_body=None, chunks=None, recheck=0.2):
        """Open one stream, call `on_started()` once it is flowing, return (chunks, closed_in_time)."""
        chunks = {} if chunks is None else chunks
        result = {}

        async def scenario():
            task = self.open_stream(path, token, chunks, method, body, on_body)
            await asyncio.sleep(0.5)
            await asyncio.to_thread(on_started)
            deadline = time.monotonic() + wait
            while not task.done() and time.monotonic() < deadline:
                await asyncio.sleep(0.05)
            result["closed"] = task.done()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        with patch.object(server_module, "COOP_STREAM_RECHECK_INTERVAL_S", recheck), patch.object(server_module, "SSE_POLL_INTERVAL_S", 0.05):
            asyncio.run(scenario())
        return chunks, result["closed"]

    def test_revoking_a_device_ends_its_ag_ui_stream_without_cancelling_the_running_job(self):
        from lib.run_control import cancel_key

        device = self.device()
        body = {"threadId": "t1", "runId": "r1", "messages": [{"id": "m1", "role": "user", "content": "hello"}]}
        chunks, closed = self.run_until_closed(
            "/agents/bob/ag-ui", device["token"], lambda: self.manager.revoke(device["device_id"]), method="POST", body=body,
        )
        self.assertEqual(chunks["status"], 200)
        self.assertTrue(closed, "the AG-UI stream did not end")
        frames = b"".join(chunks["body"]).decode()
        self.assertIn("RUN_STARTED", frames)
        self.assertIn("token_revoked", frames)  # one closing RUN_ERROR says why
        self.assertEqual(frames.count("RUN_ERROR"), 1)
        stream_id = chunks["headers"]["x-h-mesh-stream-id"]
        self.assertEqual(self.r.exists(cancel_key(self.pod, self.tenant, "bob", stream_id)), 0)  # the job was not cancelled

    # -- AG-UI: terminal delivery, the correlated-reply wait, interval-gated rechecks, no cancel on revocation

    AGUI_BODY = {"threadId": "t1", "runId": "r1", "messages": [{"id": "m1", "role": "user", "content": "hello"}]}

    def push_run_event(self, stream_id, event):
        from lib.h_agent_contract import live_event

        record = {"ts": "2026-12-18T10:00:00.000Z", "agent": "bob", "stream_id": stream_id, **live_event({"run_id": "be-1", "provider": "claude", **event})}
        self.r.xadd(prefix(self.pod, self.tenant, agent="bob", resource="runs.stream"), {"event": json.dumps(record, separators=(",", ":"))})

    def push_reply(self, stream_id, text):
        envelope = {"kind": "Message", "in_reply_to": stream_id, "l2": {"source": "bob", "destination": "api"}, "payload": {"text": text}}
        self.r.xadd(prefix(self.pod, self.tenant, agent="api", resource="inbox"), {"envelope": json.dumps(envelope)})

    def run_ag_ui(self, token, *, on_body=None, on_started=lambda: None, chunks=None, **kwargs):
        chunks = {} if chunks is None else chunks
        chunks, closed = self.run_until_closed(
            "/agents/bob/ag-ui", token, on_started, method="POST", body=self.AGUI_BODY, chunks=chunks, on_body=on_body, **kwargs)
        frames = b"".join(chunks.get("body", [])).decode()
        types_ = [json.loads(line[6:])["type"] for line in frames.splitlines() if line.startswith("data: ")]
        return chunks, closed, frames, types_

    def cancelled(self, chunks):
        from lib.run_control import cancel_key

        return self.r.exists(cancel_key(self.pod, self.tenant, "bob", chunks["headers"]["x-h-mesh-stream-id"])) == 1

    def test_ag_ui_revoked_before_the_terminal_frame_is_delivered_gets_exactly_one_token_revoked_error(self):
        device, chunks = self.device(), {}
        state = {}

        def produce(chunk):
            if b"RUN_STARTED" in chunk and not state:
                state["go"] = True
                sid = chunks["headers"]["x-h-mesh-stream-id"]
                self.push_run_event(sid, {"type": "run.started", "sequence": 1})
                self.push_run_event(sid, {"type": "assistant.message", "text": "Hello", "sequence": 2})
                self.push_run_event(sid, {"type": "run.completed", "status": "completed", "sequence": 3})
                self.push_reply(sid, "Hello")
            elif b"TEXT_MESSAGE_END" in chunk:  # the translator has already produced RUN_FINISHED (finished); it is withheld
                self.manager.revoke(device["device_id"])

        chunks, closed, frames, types_ = self.run_ag_ui(device["token"], on_body=produce, chunks=chunks)
        self.assertTrue(closed)
        self.assertNotIn("RUN_FINISHED", types_)
        self.assertEqual(types_.count("RUN_ERROR"), 1)
        self.assertEqual(types_[-1], "RUN_ERROR")
        self.assertIn("token_revoked", frames)
        self.assertFalse(self.cancelled(chunks))
        self.assertEqual(frames.count("token_revoked"), 1)

    def test_ag_ui_revoked_after_the_terminal_frame_was_delivered_adds_nothing(self):
        device, chunks = self.device(), {}
        started = []

        def produce(chunk):
            if b"RUN_STARTED" in chunk and not started:
                started.append(1)
                sid = chunks["headers"]["x-h-mesh-stream-id"]
                self.push_run_event(sid, {"type": "run.started", "sequence": 1})
                self.push_run_event(sid, {"type": "assistant.message", "text": "Hello", "sequence": 2})
                self.push_run_event(sid, {"type": "run.completed", "status": "completed", "sequence": 3})
                self.push_reply(sid, "Hello")
            elif b"RUN_FINISHED" in chunk:
                self.manager.revoke(device["device_id"])  # the client already has its terminal frame

        chunks, closed, frames, types_ = self.run_ag_ui(device["token"], on_body=produce, chunks=chunks)
        self.assertTrue(closed)
        self.assertEqual(types_[-1], "RUN_FINISHED")
        self.assertNotIn("RUN_ERROR", types_)
        self.assertNotIn("token_revoked", frames)

    def test_ag_ui_revoked_during_the_correlated_reply_wait_ends_the_stream_at_once(self):
        device, chunks = self.device(), {}
        real = server_module._read_stream_page
        inbox = prefix(self.pod, self.tenant, agent="api", resource="inbox")
        waiting = []

        def produce(chunk):
            if b"RUN_STARTED" in chunk and not waiting:
                waiting.append(1)
                sid = chunks["headers"]["x-h-mesh-stream-id"]
                self.push_run_event(sid, {"type": "run.started", "sequence": 1})
                self.push_run_event(sid, {"type": "run.completed", "status": "completed", "sequence": 2})  # the reply never comes

        def revoke_on_the_first_inbox_read(client, key, *args, **kwargs):
            result = real(client, key, *args, **kwargs)
            if key == inbox:
                self.manager.revoke(device["device_id"])  # revoked while the wait is reading
            return result

        started = time.monotonic()
        with patch.object(server_module, "_read_stream_page", revoke_on_the_first_inbox_read), patch.object(server_module, "AGUI_REPLY_WAIT_S", 30.0):
            chunks, closed, frames, types_ = self.run_ag_ui(device["token"], on_body=produce, chunks=chunks, wait=6.0)
        self.assertTrue(closed)
        self.assertLess(time.monotonic() - started, 6.0)  # it did not sit out the 30 s reply wait
        self.assertEqual(types_.count("RUN_ERROR"), 1)
        self.assertIn("token_revoked", frames)
        self.assertNotIn("reply_unavailable", frames)
        self.assertNotIn("RUN_FINISHED", types_)
        self.assertFalse(self.cancelled(chunks))

    def test_ag_ui_a_redis_only_revocation_ends_the_correlated_reply_wait(self):
        device, chunks = self.device(), {}
        waiting = []

        def produce(chunk):
            if b"RUN_STARTED" in chunk and not waiting:
                waiting.append(1)
                sid = chunks["headers"]["x-h-mesh-stream-id"]
                self.push_run_event(sid, {"type": "run.started", "sequence": 1})
                self.push_run_event(sid, {"type": "run.completed", "status": "completed", "sequence": 2})

        with patch.object(server_module, "AGUI_REPLY_WAIT_S", 30.0):
            chunks, closed, frames, types_ = self.run_ag_ui(
                device["token"], on_body=produce, chunks=chunks, on_started=lambda: self.store.revoke(device["device_id"]), wait=6.0)
        self.assertTrue(closed)
        self.assertIn("token_revoked", frames)
        self.assertEqual(types_.count("RUN_ERROR"), 1)
        self.assertFalse(self.cancelled(chunks))

    def test_ag_ui_revoked_while_a_read_fails_does_not_cancel_the_job(self):
        device = self.device()
        runs = prefix(self.pod, self.tenant, agent="bob", resource="runs.stream")
        real = server_module._read_stream_page

        def revoke_then_fail(client, key, *args, **kwargs):
            if key == runs:
                self.store.revoke(device["device_id"])  # Redis-only: no in-memory flag, only a forced recheck sees it
                raise RuntimeError("the read failed")
            return real(client, key, *args, **kwargs)

        with patch.object(server_module, "_read_stream_page", revoke_then_fail):
            chunks, closed, frames, types_ = self.run_ag_ui(device["token"], recheck=60.0)
        self.assertTrue(closed)
        self.assertIn("token_revoked", frames)
        self.assertNotIn("stream_read_error", frames)
        self.assertEqual(types_.count("RUN_ERROR"), 1)
        self.assertFalse(self.cancelled(chunks))

    def test_ag_ui_a_failed_read_with_a_valid_device_still_cancels(self):
        device = self.device()
        runs = prefix(self.pod, self.tenant, agent="bob", resource="runs.stream")
        real = server_module._read_stream_page

        def fail(client, key, *args, **kwargs):
            if key == runs:
                raise RuntimeError("the read failed")
            return real(client, key, *args, **kwargs)

        with patch.object(server_module, "_read_stream_page", fail):
            chunks, closed, frames, _ = self.run_ag_ui(device["token"])
        self.assertTrue(closed)
        self.assertIn("stream_read_error", frames)
        self.assertTrue(self.cancelled(chunks))

    def test_ag_ui_revoked_at_the_run_timeout_does_not_cancel_the_job(self):
        device = self.device()
        with patch.object(server_module, "AGUI_RUN_TIMEOUT_S", 1.0):
            chunks, closed, frames, types_ = self.run_ag_ui(
                device["token"], recheck=60.0, on_started=lambda: self.store.revoke(device["device_id"]), wait=6.0)
        self.assertTrue(closed)
        self.assertIn("token_revoked", frames)  # only the forced check before the cancel can have seen a Redis-only revocation
        self.assertNotIn("run_timeout", frames)
        self.assertFalse(self.cancelled(chunks))

    def test_ag_ui_a_valid_device_that_times_out_still_cancels(self):
        device = self.device()
        with patch.object(server_module, "AGUI_RUN_TIMEOUT_S", 1.0):
            chunks, closed, frames, _ = self.run_ag_ui(device["token"], wait=6.0)
        self.assertTrue(closed)
        self.assertIn("run_timeout", frames)
        self.assertTrue(self.cancelled(chunks))

    def test_a_redis_only_revocation_cuts_a_long_batch_at_the_next_interval(self):
        device = self.device()
        self.fill_alerts(60)
        seen = []

        def slow(chunk):
            if b"event: alert" in chunk:
                seen.append(1)
                if len(seen) == 1:
                    self.store.revoke(device["device_id"])  # from "another process": no in-memory flag
                time.sleep(0.05)  # a slow client: the batch outlasts several recheck intervals

        chunks, closed = self.run_until_closed("/alerts/stream", device["token"], lambda: None, on_body=slow, wait=6.0)
        frames = b"".join(chunks["body"]).decode()
        self.assertTrue(closed)
        self.assertLess(frames.count("event: alert"), 30)  # 60 were buffered; the recheck (0.2 s) stopped it early
        self.assertTrue(frames.rstrip().endswith('{"error": "token revoked"}'))

    def test_a_client_that_disconnects_still_cancels_its_run(self):
        from lib.run_control import cancel_key

        device = self.device()
        body = {"threadId": "t1", "runId": "r1", "messages": [{"id": "m1", "role": "user", "content": "hello"}]}
        chunks = {}

        async def scenario():
            task = self.open_stream("/agents/bob/ag-ui", device["token"], chunks, "POST", body)
            await asyncio.sleep(0.5)
            chunks["disconnect"] = True  # the client goes away
            await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), 5)

        asyncio.run(scenario())
        self.assertEqual(self.r.exists(cancel_key(self.pod, self.tenant, "bob", chunks["headers"]["x-h-mesh-stream-id"])), 1)

    def fill_alerts(self, count):
        key = prefix(self.pod, self.tenant, resource="alerts")
        for n in range(count):
            self.r.xadd(key, {"alert": json.dumps({"n": n})})

    def test_a_batch_already_read_when_the_device_is_revoked_is_not_sent(self):
        device = self.device()
        self.fill_alerts(40)
        real = server_module._read_stream_page

        def read_then_revoke(*args, **kwargs):
            result = real(*args, **kwargs)
            if result[0]:
                self.manager.revoke(device["device_id"])  # revoked while that read was in flight
            return result

        with patch.object(server_module, "_read_stream_page", read_then_revoke):
            chunks, closed = self.run_until_closed("/alerts/stream", device["token"], lambda: None)
        frames = b"".join(chunks.get("body", [])).decode()
        self.assertTrue(closed)
        self.assertNotIn("event: alert", frames)  # none of the 40 buffered entries went out
        self.assertIn('{"error": "token revoked"}', frames)

    def test_a_multi_item_batch_stops_at_the_first_frame_after_revocation(self):
        device = self.device()
        self.fill_alerts(40)
        seen = []

        def revoke_after_first(chunk):
            if b"event: alert" in chunk:
                seen.append(chunk)
                if len(seen) == 1:
                    self.manager.revoke(device["device_id"])  # revoked while the batch is being delivered

        chunks, closed = self.run_until_closed("/alerts/stream", device["token"], lambda: None, on_body=revoke_after_first)
        frames = b"".join(chunks["body"]).decode()
        self.assertTrue(closed)
        self.assertEqual(frames.count("event: alert"), 1)  # the frame in flight, and not one more of the other 39
        self.assertTrue(frames.rstrip().endswith('{"error": "token revoked"}'))

    def test_the_operator_stream_is_not_cut_by_a_device_revocation_in_a_batch(self):
        device = self.device()
        self.fill_alerts(5)
        chunks, closed = self.run_until_closed("/alerts/stream", "operator-secret", lambda: self.manager.revoke(device["device_id"]))
        self.assertFalse(closed)
        self.assertEqual(b"".join(chunks["body"]).decode().count("event: alert"), 5)

    def test_a_revoked_device_that_reconnects_is_refused(self):
        device = self.device()
        self.manager.revoke(device["device_id"])
        self.assertEqual(asgi(self.app, "GET", "/events/stream", token=device["token"])[0], 401)


if __name__ == "__main__":
    unittest.main()
