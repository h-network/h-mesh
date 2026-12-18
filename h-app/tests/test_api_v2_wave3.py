"""Tests for Issue #84 Step 3B (Wave 3 REST API routes):
/documents, /coops, /offices, and /agents/{agent}/board writes.
"""
import asyncio
import base64
import json
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import redis

H_APP = Path(__file__).resolve().parents[1]
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.envelope import parse
from core.keys import (
    coop_tokens_key,
    interoffice_participants_key,
    office_tokens_key,
    offices_key,
    prefix,
)
from lib import doc_store
from lib.board_interaction import add_ticket
from lib.coop_tokens import grant as grant_coop_token
from modules.api.server import ApiSettings, create_app

TOKEN = "operator-secret-token"
SECRET_COOP = "coop.0123456789abcdef.ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789abcdefg"
SECRET_PW = "hunter2-secret-url-password"


def raw_request(app, method: str, path: str, *, token: str | None = TOKEN, body=None, headers: dict | None = None):
    """Drive the ASGI app directly and return (status_code, response_headers_dict, raw_bytes)."""
    req_headers: list[tuple[bytes, bytes]] = []
    if token is not None:
        req_headers.append((b"authorization", f"Bearer {token}".encode("ascii")))
    if headers:
        for k, v in headers.items():
            req_headers.append((k.lower().encode("ascii"), v.encode("utf-8")))
    payload = b""
    if body is not None:
        if isinstance(body, (bytes, bytearray)):
            payload = bytes(body)
        elif isinstance(body, str):
            payload = body.encode("utf-8")
        else:
            payload = json.dumps(body, ensure_ascii=True).encode("ascii")
        req_headers.append((b"content-type", b"application/json"))

    sent = False
    status_code = 0
    resp_headers: dict[str, str] = {}
    chunks: list[bytes] = []

    async def receive():
        nonlocal sent
        if not sent:
            sent = True
            return {"type": "http.request", "body": payload, "more_body": False}
        return {"type": "http.disconnect"}

    async def send_msg(message):
        nonlocal status_code
        if message["type"] == "http.response.start":
            status_code = message["status"]
            for k, v in message.get("headers", []):
                resp_headers[k.decode("latin1").lower()] = v.decode("latin1")
        elif message["type"] == "http.response.body":
            chunks.append(message.get("body", b""))

    path_only, _, query = path.partition("?")
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path_only,
        "raw_path": path_only.encode("ascii"),
        "query_string": query.encode("ascii"),
        "headers": req_headers,
        "client": ("127.0.0.1", 12345),
        "server": ("127.0.0.1", 8080),
    }
    asyncio.run(app(scope, receive, send_msg))
    return status_code, resp_headers, b"".join(chunks)


def json_request(app, method: str, path: str, *, token: str | None = TOKEN, body=None):
    code, headers, raw = raw_request(app, method, path, token=token, body=body)
    parsed = json.loads(raw.decode("utf-8")) if raw else None
    return code, parsed


class Wave3RealRedisCase(unittest.TestCase):
    def setUp(self):
        self.r = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"))
        try:
            self.r.ping()
        except Exception:
            self.skipTest("real Redis server not available at REDIS_URL")
        self.pod = "test"
        self.tenant = f"wave3-{uuid4().hex[:10]}"
        self.addCleanup(self._cleanup)
        reg = prefix(self.pod, self.tenant, resource="registry")
        self.r.hset(reg, mapping={
            "api": "api",
            "host": "office",
            "alice": "tmux",
            "bob": "headless",
            "sbx": "openshell",
            "partner": "api",
        })
        self.app = create_app(
            settings=ApiSettings(pod=self.pod, tenant=self.tenant, api_token=TOKEN),
            redis_client=self.r,
        )

    def _cleanup(self):
        keys = self.r.keys(prefix(self.pod, self.tenant) + ":*")
        if keys:
            self.r.delete(*keys)

    def call(self, method: str, path: str, body=None, *, token: str | None = TOKEN):
        return json_request(self.app, method, path, token=token, body=body)


class Wave3DocumentsTests(Wave3RealRedisCase):
    def test_upload_text_and_base64_list_get_raw_and_swagger_docs_preserved(self):
        # /docs stays Swagger UI, separate from /documents
        code, headers, raw = raw_request(self.app, "GET", "/docs")
        self.assertEqual(code, 200)
        self.assertIn("text/html", headers.get("content-type", ""))
        self.assertIn(b"Swagger", raw)

        # Upload UTF-8 text
        code, doc1 = self.call("POST", "/documents", {"name": "spec.md", "text": "# Spec\nhello\n"})
        self.assertEqual(code, 201)
        self.assertEqual(set(doc1), {"hash", "short", "ref", "name", "size", "by", "ts"})
        self.assertEqual(doc1["ref"], f"doc:{doc1['hash']}")
        self.assertEqual(doc1["short"], doc1["hash"][:12])
        self.assertEqual(doc1["name"], "spec.md")
        self.assertEqual(doc1["size"], len(b"# Spec\nhello\n"))
        self.assertEqual(doc1["by"], "api")

        # Upload binary via base64
        blob = b"\x00\x01\xffbinary-payload"
        code, doc2 = self.call(
            "POST", "/documents",
            {"name": "blob.bin", "content_base64": base64.b64encode(blob).decode("ascii")},
        )
        self.assertEqual(code, 201)
        self.assertEqual(doc2["size"], len(blob))

        # Listing returns both without bodies, and tolerates a malformed docs.meta entry
        _, metas_key, _ = doc_store._keys(self.pod, self.tenant)
        self.r.hset(metas_key, "deadbeef" * 8, b"{not-json")
        self.r.hset(metas_key, "badbytes" * 8, b"\xff\xfe")
        code, listed = self.call("GET", "/documents")
        self.assertEqual(code, 200)
        hashes = {item["hash"] for item in listed["documents"]}
        self.assertEqual(hashes, {doc1["hash"], doc2["hash"]})
        self.assertTrue(all("content_base64" not in item for item in listed["documents"]))

        # Resolve by full hash, short prefix, doc:<hash>, and name
        for ref in (doc1["hash"], doc1["short"], doc1["ref"], "spec.md"):
            code, detail = self.call("GET", f"/documents/{ref}")
            self.assertEqual(code, 200, ref)
            self.assertEqual(detail["hash"], doc1["hash"])
            self.assertEqual(base64.b64decode(detail["content_base64"]), b"# Spec\nhello\n")

        # Raw download returns exact bytes + safe headers
        code, headers, raw_body = raw_request(self.app, "GET", f"/documents/{doc2['ref']}/raw")
        self.assertEqual(code, 200)
        self.assertEqual(raw_body, blob)
        self.assertEqual(headers.get("content-type"), "application/octet-stream")
        self.assertEqual(headers.get("x-content-type-options"), "nosniff")
        self.assertEqual(headers.get("content-disposition"), 'attachment; filename="blob.bin"')

        # Malicious stored filename metadata is sanitized in Content-Disposition
        self.r.hset(metas_key, doc2["hash"], json.dumps({"filename": 'bad"\r\nX-Evil: 1.bin', "size": len(blob)}))
        _, _, names_key = doc_store._keys(self.pod, self.tenant)
        self.r.hdel(names_key, "blob.bin")
        code, headers, _ = raw_request(self.app, "GET", f"/documents/{doc2['hash']}/raw")
        self.assertEqual(code, 200)
        cd = headers.get("content-disposition", "")
        self.assertNotIn("\r", cd)
        self.assertNotIn("\n", cd)
        self.assertNotIn("X-Evil", headers)
        self.assertTrue(cd.startswith('attachment; filename="') and cd.endswith('"'))

    def test_document_validation_size_cap_surrogates_and_ref_errors(self):
        # Bad uploads
        bad_bodies = [
            {"name": "a.txt"},  # neither text nor content_base64
            {"name": "a.txt", "text": "x", "content_base64": "eA=="},  # both
            {"name": "a.txt", "text": "x", "extra": 1},  # unknown field
            {"name": "../evil.txt", "text": "x"},  # bad name
            {"name": "01234567", "text": "x"},  # looks like hash prefix
            {"name": "a.txt", "content_base64": "abc"},  # unpadded base64
            {"name": "a.txt", "content_base64": "not!b64="},  # invalid alphabet
            {"name": "a.txt", "text": "bad \ud800 surrogate"},  # lone surrogate
        ]
        for body in bad_bodies:
            code, _ = self.call("POST", "/documents", body)
            self.assertEqual(code, 400, body)

        # Size cap > ATTACHMENT_MAX_BYTES
        oversize = base64.b64encode(b"a" * (doc_store.ATTACHMENT_MAX_BYTES + 1)).decode("ascii")
        code, _ = self.call("POST", "/documents", {"name": "huge.bin", "content_base64": oversize})
        self.assertEqual(code, 400)

        # Not found (404) vs invalid (400) vs ambiguous (400)
        self.assertEqual(self.call("GET", "/documents/" + "a" * 64)[0], 404)
        self.assertEqual(self.call("GET", "/documents/missing-doc.md")[0], 404)
        self.assertEqual(self.call("GET", "/documents/doc:1234")[0], 400)
        self.assertEqual(self.call("GET", "/documents/bad!name")[0], 400)

        # Ambiguous prefix
        docs_key, metas_key, _ = doc_store._keys(self.pod, self.tenant)
        h1 = "abcdef01" + "1" * 56
        h2 = "abcdef01" + "2" * 56
        self.r.hset(docs_key, h1, b"one")
        self.r.hset(docs_key, h2, b"two")
        self.r.hset(metas_key, h1, json.dumps({"filename": "one.txt", "size": 3}))
        self.r.hset(metas_key, h2, json.dumps({"filename": "two.txt", "size": 3}))
        self.assertEqual(self.call("GET", "/documents/abcdef01")[0], 400)
        self.assertEqual(self.call("GET", "/documents/abcdef01/raw")[0], 400)

    def test_document_invalid_name_redacts_sensitive_input(self):
        for bad_name in (f"../{SECRET_PW}", f"bad!{SECRET_COOP}", "0123456789abcdef"):
            code, err = self.call("POST", "/documents", {"name": bad_name, "text": "hello"})
            self.assertEqual(code, 400, bad_name)
            err_text = json.dumps(err)
            self.assertNotIn(bad_name, err_text)
            self.assertNotIn(SECRET_PW, err_text)
            self.assertNotIn(SECRET_COOP, err_text)

    def test_stored_surrogates_malformed_author_duplicate_preflight_and_non_utf8_sibling_prefix(self):
        code, ok_doc = self.call("POST", "/documents", {"name": "ok.txt", "text": "clean content"})
        self.assertEqual(code, 201)

        docs_key, metas_key, names_key = doc_store._keys(self.pod, self.tenant)
        # Non-UTF8 sibling key in docs must not break valid prefix resolution
        self.r.hset(docs_key, b"\xff\xfe", b"garbage")
        code, detail = self.call("GET", f"/documents/{ok_doc['short']}")
        self.assertEqual(code, 200)
        self.assertEqual(detail["hash"], ok_doc["hash"])
        code, _, raw_body = raw_request(self.app, "GET", f"/documents/{ok_doc['short']}/raw")
        self.assertEqual(code, 200)
        self.assertEqual(raw_body, b"clean content")

        # JSON-escaped lone surrogate in stored filename is isolated in GET /documents
        bad_fn_hash = "aa" * 32
        self.r.hset(docs_key, bad_fn_hash, b"surr-fn")
        self.r.hset(
            metas_key,
            bad_fn_hash,
            b'{"filename":"bad\\ud800.txt","size":7,"author":"api","created":"2026-12-18T00:00:00Z"}',
        )
        code, listed = self.call("GET", "/documents")
        self.assertEqual(code, 200)
        self.assertEqual([d["hash"] for d in listed["documents"]], [ok_doc["hash"]])
        self.assertEqual(self.call("GET", f"/documents/{bad_fn_hash}")[0], 409)

        # Invalid stored author (wrong type or lone surrogate) fails detail & duplicate upload
        # cleanly with 409 WITHOUT writing any alias to docs.names
        for idx, (payload, raw_meta) in enumerate((
            (b"dup-bad-author-type", b'{"filename":"a.txt","size":19,"author":123,"created":"2026-12-18T00:00:00Z"}'),
            (b"dup-bad-author-surr", b'{"filename":"b.txt","size":19,"author":"bad\\ud800","created":"2026-12-18T00:00:00Z"}'),
        )):
            import hashlib
            h = hashlib.sha256(payload).hexdigest()
            self.r.hset(docs_key, h, payload)
            self.r.hset(metas_key, h, raw_meta)
            self.assertEqual(self.call("GET", f"/documents/{h}")[0], 409)
            alias = f"no-partial-alias-{idx}.txt"
            code, _ = self.call("POST", "/documents", {"name": alias, "text": payload.decode("ascii")})
            self.assertEqual(code, 409)
            self.assertIsNone(self.r.hget(names_key, alias))

    def test_prefix_lookup_ignores_printable_non_sha256_sibling_keys(self):
        code, ok_doc = self.call("POST", "/documents", {"name": "canon.txt", "text": "canonical body"})
        self.assertEqual(code, 201)
        docs_key, _, _ = doc_store._keys(self.pod, self.tenant)
        self.r.hset(docs_key, f"{ok_doc['short']}-invalid", b"polluter-1")
        self.r.hset(docs_key, f"{ok_doc['short']}xyz", b"polluter-2")
        self.r.hset(docs_key, ok_doc["hash"].upper(), b"polluter-upper")

        code, detail = self.call("GET", f"/documents/{ok_doc['short']}")
        self.assertEqual(code, 200)
        self.assertEqual(detail["hash"], ok_doc["hash"])
        code, _, raw_body = raw_request(self.app, "GET", f"/documents/{ok_doc['short']}/raw")
        self.assertEqual(code, 200)
        self.assertEqual(raw_body, b"canonical body")


class Wave3FederationTests(Wave3RealRedisCase):
    def test_coops_grant_list_revoke_enrollment_and_redaction(self):
        # Grant for a new participant marks interoffice + queues StartAgent(port_type=api)
        code, granted = self.call("POST", "/coops", {"participant": "office-b"})
        self.assertEqual(code, 201)
        self.assertEqual(granted["participant"], "office-b")
        self.assertEqual(granted["kinds"], ["Message"])
        self.assertTrue(granted["token"].startswith(f"coop.{granted['id']}."))
        self.assertEqual(self.r.hget(interoffice_participants_key(self.pod, self.tenant), "office-b"), b"coop")
        egress = [parse(raw) for raw in self.r.lrange(prefix(self.pod, self.tenant, "api", "egress"), 0, -1)]
        self.assertTrue(any(e["kind"] == "StartAgent" and e["payload"] == {"agent": "office-b", "port_type": "api"} for e in egress))

        # Already enrolled api participant does not queue duplicate StartAgent
        self.r.delete(prefix(self.pod, self.tenant, "api", "egress"))
        code, granted2 = self.call("POST", "/coops", {"participant": "partner", "kinds": ["Message"]})
        self.assertEqual(code, 201)
        self.assertEqual(self.r.llen(prefix(self.pod, self.tenant, "api", "egress")), 0)

        # Already enrolled non-api agent -> 409
        code, _ = self.call("POST", "/coops", {"participant": "alice"})
        self.assertEqual(code, 409)

        # Malformed entries in coop-tokens (bad JSON and bad field types) are tolerated on GET /coops
        self.r.hset(coop_tokens_key(self.pod, self.tenant), "badid00000000000", b"{corrupt")
        self.r.hset(
            coop_tokens_key(self.pod, self.tenant),
            "badid00000000001",
            json.dumps({"participant": "weird", "kinds": 123, "created_ts": "not-a-float", "revoked": False}),
        )
        code, listed = self.call("GET", "/coops")
        self.assertEqual(code, 200)
        dumped = json.dumps(listed)
        self.assertNotIn(granted["token"], dumped)
        self.assertNotIn("sha256", dumped)
        by_id = {row["id"]: row for row in listed["coops"]}
        self.assertTrue({granted["id"], granted2["id"]}.issubset(by_id.keys()))
        self.assertEqual(by_id["badid00000000001"]["kinds"], [])
        self.assertIsNone(by_id["badid00000000001"]["created_at"])
        for tid in (granted["id"], granted2["id"]):
            row = by_id[tid]
            self.assertEqual(set(row), {"id", "participant", "kinds", "created_at", "created_ts"})
            self.assertTrue(row["created_at"].endswith("Z"))

        # Revoke hides from GET /coops; second revoke -> 404; invalid id -> 400 (never echoes full token)
        code, rev = self.call("DELETE", f"/coops/{granted['id']}")
        self.assertEqual(code, 200)
        self.assertEqual(rev, {"id": granted["id"], "revoked": True})
        code, listed_after = self.call("GET", "/coops")
        ids_after = {r["id"] for r in listed_after["coops"]}
        self.assertNotIn(granted["id"], ids_after)
        self.assertIn(granted2["id"], ids_after)
        self.assertEqual(self.call("DELETE", f"/coops/{granted['id']}")[0], 404)
        code, bad_rev = self.call("DELETE", f"/coops/{SECRET_COOP}")
        self.assertEqual(code, 400)
        self.assertNotIn(SECRET_COOP, json.dumps(bad_rev))

        # Bad POST /coops inputs never echo sensitive values
        for bad in (
            {"participant": "api"},
            {"participant": "host"},
            {"participant": "relay"},
            {"participant": f"Bad_{SECRET_PW}"},
            {"participant": "office-c", "kinds": ["Command"]},
            {"participant": "office-c", "kinds": []},
            {"participant": "office-c", SECRET_COOP: 1},
            {"participant": "office-\ud800"},
        ):
            code, err = self.call("POST", "/coops", bad)
            self.assertEqual(code, 400, bad)
            err_text = json.dumps(err)
            self.assertNotIn(SECRET_COOP, err_text)
            self.assertNotIn(SECRET_PW, err_text)

    def test_offices_add_list_delete_no_outbound_and_secret_redaction(self):
        # Refuse any outbound socket/urllib attempt if anything ever tried to probe
        with patch("urllib.request.urlopen", side_effect=AssertionError("no outbound calls allowed")):
            code, created = self.call("POST", "/offices", {
                "name": "office-b",
                "url": "https://office-b.example:8443/",
                "participant": "office-a",
                "token": SECRET_COOP,
            })
        self.assertEqual(code, 201)
        self.assertEqual(created["name"], "office-b")
        self.assertEqual(created["url"], "https://office-b.example:8443")
        self.assertEqual(created["participant"], "office-a")
        self.assertEqual(created["added_by"], "api")
        self.assertFalse(created["has_ca_cert"])
        self.assertNotIn(SECRET_COOP, json.dumps(created))

        # Verify Redis hashes match office CLI contract (offices.tokens + offices + relay StartAgent)
        self.assertEqual(self.r.hget(office_tokens_key(self.pod, self.tenant), "office-b"), SECRET_COOP.encode())
        stored_meta = json.loads(self.r.hget(offices_key(self.pod, self.tenant), "office-b"))
        self.assertNotIn(SECRET_COOP, json.dumps(stored_meta))
        self.assertEqual(self.r.hget(interoffice_participants_key(self.pod, self.tenant), "relay"), b"relay")
        egress = [parse(raw) for raw in self.r.lrange(prefix(self.pod, self.tenant, "api", "egress"), 0, -1)]
        self.assertTrue(any(e["kind"] == "StartAgent" and e["payload"] == {"agent": "relay", "port_type": "api"} for e in egress))

        # Loopback http allowed without allow_http; non-loopback http requires allow_http=true
        code, _ = self.call("POST", "/offices", {
            "name": "lab-local", "url": "http://127.0.0.1:8080", "participant": "p1", "token": SECRET_COOP,
        })
        self.assertEqual(code, 201)
        code, _ = self.call("POST", "/offices", {
            "name": "lab-net", "url": "http://10.0.0.2:8080", "participant": "p1", "token": SECRET_COOP,
        })
        self.assertEqual(code, 400)
        code, _ = self.call("POST", "/offices", {
            "name": "lab-net", "url": "http://10.0.0.2:8080", "participant": "p1", "token": SECRET_COOP, "allow_http": True,
        })
        self.assertEqual(code, 201)

        # Existing CLI record with ca_cert surfaces has_ca_cert=True without leaking path; malformed entry skipped
        self.r.hset(offices_key(self.pod, self.tenant), "cli-ca", json.dumps({
            "url": "https://ca.example:8080", "participant": "p2", "ca_cert": "/etc/secret-ca/ca.pem",
            "added_by": "pm", "added_ts": "2026-12-18T00:00:00Z",
        }))
        self.r.hset(offices_key(self.pod, self.tenant), "broken", b"{not-json")
        code, listed = self.call("GET", "/offices")
        self.assertEqual(code, 200)
        dumped = json.dumps(listed)
        self.assertNotIn(SECRET_COOP, dumped)
        self.assertNotIn("/etc/secret-ca/ca.pem", dumped)
        by_name = {item["name"]: item for item in listed["offices"]}
        self.assertTrue(by_name["cli-ca"]["has_ca_cert"])
        self.assertFalse(by_name["office-b"]["has_ca_cert"])
        self.assertNotIn("broken", by_name)

        # Redacted 400s: ca_cert rejected, credentials/query/bad tokens/surrogates/unknown keys never echoed
        for bad in (
            {"name": "x", "url": f"https://u:{SECRET_PW}@host:8080", "participant": "p", "token": SECRET_COOP},
            {"name": "x", "url": f"https://host:8080/?k={SECRET_PW}", "participant": "p", "token": SECRET_COOP},
            {"name": "x", "url": "https://host:8080", "participant": "p", "token": f"{SECRET_COOP}\nline2"},
            {"name": "x", "url": "https://host:8080", "participant": "p", "token": SECRET_COOP, "ca_cert": "/etc/passwd"},
            {"name": "x", "url": "https://host:8080", "participant": "p", "token": SECRET_COOP, f"{SECRET_PW}": 1},
            {"name": "x", "url": "https://host:8080", "participant": "p", "token": "ok\ud800"},
            {"name": "x", "url": "https://host:8080", "participant": "p", "token": SECRET_COOP, "allow_http": "yes"},
        ):
            code, err = self.call("POST", "/offices", bad)
            self.assertEqual(code, 400, {k: type(v).__name__ for k, v in bad.items()})
            err_text = json.dumps(err)
            self.assertNotIn(SECRET_COOP, err_text)
            self.assertNotIn(SECRET_PW, err_text)
            self.assertNotIn("/etc/passwd", err_text)

        # DELETE removes from both offices and offices.tokens
        code, removed = self.call("DELETE", "/offices/office-b")
        self.assertEqual(code, 200)
        self.assertEqual(removed, {"removed": "office-b"})
        self.assertIsNone(self.r.hget(offices_key(self.pod, self.tenant), "office-b"))
        self.assertIsNone(self.r.hget(office_tokens_key(self.pod, self.tenant), "office-b"))
        self.assertEqual(self.call("DELETE", "/offices/office-b")[0], 404)
        self.assertEqual(self.call("DELETE", "/offices/Bad_Name")[0], 400)

    def test_offices_rejects_malformed_coop_token_without_overwriting_existing(self):
        with patch("urllib.request.urlopen", side_effect=AssertionError("no outbound calls allowed")):
            code, _ = self.call("POST", "/offices", {
                "name": "office-keep",
                "url": "https://keep.example:8443",
                "participant": "office-a",
                "token": SECRET_COOP,
            })
            self.assertEqual(code, 201)
            orig_meta = self.r.hget(offices_key(self.pod, self.tenant), "office-keep")
            orig_tok = self.r.hget(office_tokens_key(self.pod, self.tenant), "office-keep")
            self.assertIsNotNone(orig_meta)
            self.assertEqual(orig_tok, SECRET_COOP.encode("ascii"))

            bad_tokens = (
                f"not-a-coop-token-{SECRET_PW}",
                "coop.0123456789abcdef.too-short",
                "coop.ZZZZZZZZZZZZZZZZ." + "A" * 43,
                "coop.0123456789abcdef." + "A" * 44,
                f"{SECRET_COOP}\n",
            )
            for bad_tok in bad_tokens:
                code, err = self.call("POST", "/offices", {
                    "name": "office-keep",
                    "url": "https://evil.example:8443",
                    "participant": "office-evil",
                    "token": bad_tok,
                })
                self.assertEqual(code, 400, bad_tok)
                err_text = json.dumps(err)
                self.assertNotIn(bad_tok, err_text)
                self.assertNotIn(SECRET_PW, err_text)
                self.assertEqual(self.r.hget(offices_key(self.pod, self.tenant), "office-keep"), orig_meta)
                self.assertEqual(self.r.hget(office_tokens_key(self.pod, self.tenant), "office-keep"), orig_tok)

    def test_stored_surrogates_and_huge_numbers_isolated_in_coops_and_offices(self):
        code, good_coop = self.call("POST", "/coops", {"participant": "good-peer"})
        self.assertEqual(code, 201)
        ct_key = coop_tokens_key(self.pod, self.tenant)
        self.r.hset(ct_key, b"\xff\xfe", b'{"participant":"x","kinds":["Message"],"revoked":false}')
        self.r.hset(
            ct_key,
            "1111111111111111",
            b'{"participant":"bad\\ud800","kinds":["Message"],"created_ts":1700000000,"revoked":false}',
        )
        self.r.hset(
            ct_key,
            "2222222222222222",
            b'{"participant":"ok-kinds","kinds":["bad\\ud800"],"created_ts":1700000000,"revoked":false}',
        )
        # 400-digit int triggers OverflowError in float() / math.isfinite()
        self.r.hset(
            ct_key,
            "3333333333333333",
            b'{"participant":"huge-ts","kinds":["Message"],"created_ts":' + (b"9" * 400) + b',"revoked":false}',
        )
        # 5000-digit int triggers Python int_max_str_digits ValueError in json.loads()
        self.r.hset(
            ct_key,
            "4444444444444444",
            b'{"participant":"giant-ts","kinds":["Message"],"created_ts":' + (b"9" * 5000) + b',"revoked":false}',
        )
        code, listed_coops = self.call("GET", "/coops")
        self.assertEqual(code, 200)
        by_id = {row["id"]: row for row in listed_coops["coops"]}
        self.assertIn(good_coop["id"], by_id)
        self.assertIn("3333333333333333", by_id)
        self.assertIsNone(by_id["3333333333333333"]["created_ts"])
        self.assertIsNone(by_id["3333333333333333"]["created_at"])
        for bad_id in ("1111111111111111", "2222222222222222", "4444444444444444"):
            self.assertNotIn(bad_id, by_id)

        code, _ = self.call("POST", "/offices", {
            "name": "good-office", "url": "https://good.example:8443", "participant": "p1", "token": SECRET_COOP,
        })
        self.assertEqual(code, 201)
        off_key = offices_key(self.pod, self.tenant)
        self.r.hset(off_key, b"\xff\xfe", b'{"url":"https://x.example","participant":"p"}')
        self.r.hset(
            off_key,
            "bad-added-by",
            b'{"url":"https://s.example:8443","participant":"p","added_by":"bad\\ud800","added_ts":"2026-12-18T00:00:00Z"}',
        )
        self.r.hset(
            off_key,
            "bad-participant",
            b'{"url":"https://s.example:8443","participant":"bad\\ud800","added_by":"pm"}',
        )
        code, listed_offices = self.call("GET", "/offices")
        self.assertEqual(code, 200)
        self.assertEqual([o["name"] for o in listed_offices["offices"]], ["good-office"])

    def test_delete_coop_handles_4500_digit_stored_created_ts_without_500(self):
        ct_key = coop_tokens_key(self.pod, self.tenant)
        tid = "5555555555555555"
        self.r.hset(
            ct_key,
            tid,
            b'{"participant":"huge","kinds":["Message"],"created_ts":' + (b"9" * 4500) + b',"revoked":false}',
        )
        code, _ = self.call("DELETE", f"/coops/{tid}")
        self.assertEqual(code, 404)


class Wave3BoardWritesTests(Wave3RealRedisCase):
    def _deliver_queued_add_ticket(self, agent: str):
        raw = self.r.lpop(prefix(self.pod, self.tenant, "api", "egress"))
        self.assertIsNotNone(raw)
        env = parse(raw)
        self.assertEqual(env["kind"], "AddTicket")
        self.assertEqual(env["l2"]["destination"], agent)
        add_ticket(self.r, pod=self.pod, tenant=self.tenant, agent=agent, envelope=env)
        return env

    def test_post_board_enqueues_add_ticket_for_all_colleague_port_types_and_validates(self):
        custom_id = "ab" * 16
        for agent, extra in (
            ("bob", {"id": custom_id, "priority": "high", "related": ["cd" * 16], "authority": "Ship Wave 3"}),
            ("alice", {}),
            ("sbx", {}),
        ):
            code, resp = self.call("POST", f"/agents/{agent}/board", {
                "title": f"Task for {agent}",
                "description": "Details here",
                **extra,
            })
            self.assertEqual(code, 202, (agent, resp))
            self.assertEqual(resp["agent"], agent)
            self.assertEqual(resp["status"], "queued")
            self.assertEqual(len(resp["id"]), 32)
            env = self._deliver_queued_add_ticket(agent)
            self.assertEqual(env["payload"]["id"], resp["id"])

        # Duplicate id on bob's board -> 409
        code, _ = self.call("POST", "/agents/bob/board", {
            "id": custom_id, "title": "Dup", "description": "Dup desc",
        })
        self.assertEqual(code, 409)

        # Non-colleague -> 400; unknown agent -> 404
        self.assertEqual(self.call("POST", "/agents/api/board", {"title": "t", "description": "d"})[0], 400)
        self.assertEqual(self.call("POST", "/agents/host/board", {"title": "t", "description": "d"})[0], 400)
        self.assertEqual(self.call("POST", "/agents/nobody/board", {"title": "t", "description": "d"})[0], 404)

        # Invalid payloads & lone surrogates -> 400
        for bad in (
            {"title": "   ", "description": "d"},
            {"title": "t", "description": ""},
            {"title": "t", "description": "d", "id": "not-32-hex"},
            {"title": "t", "description": "d", "authority": "x" * 2001},
            {"title": "t\ud800", "description": "d"},
            {"title": "t", "description": "d", "unknown": 1},
        ):
            self.assertEqual(self.call("POST", "/agents/bob/board", bad)[0], 400, bad)

    def test_patch_and_delete_board_lifecycle_and_invalid_transitions(self):
        # Seed a ticket with an extra unknown field to verify preservation on retitle/note
        tid = "11" * 16
        ticket_obj = {
            "v": 1, "id": tid, "title": "Initial", "description": "Desc",
            "created_by": "api", "status": "todo", "created_ts": "2026-12-18T16:00:00Z",
            "started_ts": None, "done_ts": None, "held_ts": None, "custom_ext": "keep-me",
        }
        self.r.rpush(prefix(self.pod, self.tenant, "bob", "tasks.todo"), json.dumps(ticket_obj, separators=(",", ":")))

        # 1. retitle
        code, res = self.call("PATCH", f"/agents/bob/board/{tid[:8]}", {"action": "retitle", "title": "Renamed"})
        self.assertEqual(code, 200)
        self.assertEqual((res["state"], res["ticket"]["title"]), ("todo", "Renamed"))
        raw_stored = json.loads(self.r.lindex(prefix(self.pod, self.tenant, "bob", "tasks.todo"), 0))
        self.assertEqual(raw_stored["custom_ext"], "keep-me")

        # 2. note
        code, res = self.call("PATCH", f"/agents/bob/board/{tid}", {"action": "note", "text": "progress 1"})
        self.assertEqual(code, 200)
        self.assertEqual([n["text"] for n in res["ticket"]["notes"]], ["progress 1"])
        raw_stored = json.loads(self.r.lindex(prefix(self.pod, self.tenant, "bob", "tasks.todo"), 0))
        self.assertEqual(raw_stored["custom_ext"], "keep-me")

        # 3. hold (and holding again -> 409)
        code, res = self.call("PATCH", f"/agents/bob/board/{tid}", {"action": "hold", "reason": "waiting on QA"})
        self.assertEqual(code, 200)
        self.assertEqual((res["state"], res["ticket"]["hold_reason"]), ("hold", "waiting on QA"))
        self.assertEqual(self.call("PATCH", f"/agents/bob/board/{tid}", {"action": "hold"})[0], 409)

        # Cannot reopen an active/held ticket -> 409
        self.assertEqual(self.call("PATCH", f"/agents/bob/board/{tid}", {"action": "reopen"})[0], 409)

        # 4. cancel (from hold -> done)
        code, res = self.call("PATCH", f"/agents/bob/board/{tid}", {"action": "cancel", "reason": "superseded"})
        self.assertEqual(code, 200)
        self.assertEqual((res["state"], res["ticket"]["status"]), ("done", "cancelled"))
        self.assertIn("cancelled: superseded", [n["text"] for n in res["ticket"]["notes"]])

        # Finished ticket refuses retitle, note, hold, cancel -> 409
        for invalid in (
            {"action": "retitle", "title": "Nope"},
            {"action": "note", "text": "Nope"},
            {"action": "hold", "reason": "Nope"},
            {"action": "cancel"},
        ):
            self.assertEqual(self.call("PATCH", f"/agents/bob/board/{tid}", invalid)[0], 409, invalid)

        # 5. reopen into doing when doing is already occupied -> 409; reopen with todo=True -> 200
        other_tid = "22" * 16
        self.r.rpush(prefix(self.pod, self.tenant, "bob", "tasks.doing"), json.dumps({
            "v": 1, "id": other_tid, "title": "Busy", "description": "d",
            "created_by": "api", "status": "doing", "created_ts": "2026-12-18T16:00:00Z",
        }))
        self.assertEqual(self.call("PATCH", f"/agents/bob/board/{tid}", {"action": "reopen"})[0], 409)
        code, res = self.call("PATCH", f"/agents/bob/board/{tid}", {"action": "reopen", "todo": True})
        self.assertEqual(code, 200)
        self.assertEqual((res["state"], res["ticket"]["status"]), ("todo", "todo"))
        self.assertTrue(any("reopened; was cancelled" in n["text"] for n in res["ticket"]["notes"]))

        # Clear doing, cancel tid again, then reopen into doing (default todo=False)
        self.assertEqual(self.call("DELETE", f"/agents/bob/board/{other_tid}")[0], 200)
        self.assertEqual(self.call("PATCH", f"/agents/bob/board/{tid}", {"action": "cancel"})[0], 200)
        code, res = self.call("PATCH", f"/agents/bob/board/{tid}", {"action": "reopen"})
        self.assertEqual(code, 200)
        self.assertEqual((res["state"], res["ticket"]["status"]), ("doing", "doing"))

        # 6. DELETE removes ticket; second delete -> 404; non-colleague / bad id -> 400
        code, deleted = self.call("DELETE", f"/agents/bob/board/{tid}")
        self.assertEqual(code, 200)
        self.assertEqual(deleted, {"agent": "bob", "id": tid, "state": "doing", "deleted": True})
        self.assertEqual(self.call("DELETE", f"/agents/bob/board/{tid}")[0], 404)
        self.assertEqual(self.call("DELETE", "/agents/api/board/" + tid)[0], 400)
        self.assertEqual(self.call("DELETE", "/agents/bob/board/bad!id")[0], 400)
        self.assertEqual(self.call("PATCH", f"/agents/bob/board/{tid}", {"action": "bogus"})[0], 400)
        self.assertEqual(self.call("PATCH", f"/agents/bob/board/{tid}", {"action": "note", "text": "x\ud800"})[0], 400)

    def test_patch_pre_mutation_surrogate_rejection_and_malformed_sibling_safety(self):
        todo_key = prefix(self.pod, self.tenant, "bob", "tasks.todo")
        hold_key = prefix(self.pod, self.tenant, "bob", "tasks.hold")
        done_key = prefix(self.pod, self.tenant, "bob", "tasks.done")
        doing_key = prefix(self.pod, self.tenant, "bob", "tasks.doing")

        # Malformed siblings (4500-digit integer + non-UTF8) must not break POST duplicate-id,
        # PATCH, or DELETE scans on valid tickets
        good_tid = "44" * 16
        good_raw = json.dumps({
            "v": 1, "id": good_tid, "title": "Valid", "description": "OK",
            "created_by": "api", "status": "todo", "created_ts": "2026-12-18T16:00:00Z",
        }, separators=(",", ":")).encode("utf-8")
        huge_sibling = b'{"v":1,"id":"9999","title":"Huge","ext":' + (b"9" * 4500) + b"}"
        self.r.rpush(todo_key, huge_sibling, b"\xff\xfe", good_raw)

        # POST duplicate-id scan must survive the 4500-digit sibling and still detect good_tid (409)
        self.assertEqual(
            self.call("POST", "/agents/bob/board", {"id": good_tid, "title": "Dup", "description": "D"})[0],
            409,
        )
        code, queued = self.call("POST", "/agents/bob/board", {"id": "55" * 16, "title": "New", "description": "D"})
        self.assertEqual(code, 202)
        self.assertEqual(queued["id"], "55" * 16)
        code, patched = self.call("PATCH", f"/agents/bob/board/{good_tid}", {"action": "retitle", "title": "Still OK"})
        self.assertEqual(code, 200)
        self.assertEqual(patched["ticket"]["title"], "Still OK")
        self.assertEqual(self.call("DELETE", f"/agents/bob/board/{good_tid}")[0], 200)

        # Stored lone surrogate in description: every PATCH action must 409 BEFORE mutating Redis
        bad_tid = "66" * 16
        bad_todo_raw = (
            b'{"v":1,"id":"' + bad_tid.encode("ascii")
            + b'","title":"Bad","description":"bad \\ud800","created_by":"api",'
            + b'"status":"todo","created_ts":"2026-12-18T16:00:00Z"}'
        )
        self.r.delete(todo_key, hold_key, done_key, doing_key)
        self.r.rpush(todo_key, bad_todo_raw)
        for body in (
            {"action": "retitle", "title": "Fixed"},
            {"action": "note", "text": "a note"},
            {"action": "hold", "reason": "blocked"},
            {"action": "cancel", "reason": "nope"},
        ):
            code, _ = self.call("PATCH", f"/agents/bob/board/{bad_tid}", body)
            self.assertEqual(code, 409, body)
            self.assertEqual(self.r.lrange(todo_key, 0, -1), [bad_todo_raw], body)
            self.assertEqual(self.r.llen(hold_key), 0, body)
            self.assertEqual(self.r.llen(done_key), 0, body)

        bad_done_raw = (
            b'{"v":1,"id":"' + bad_tid.encode("ascii")
            + b'","title":"Bad","description":"bad \\ud800","created_by":"api",'
            + b'"status":"cancelled","created_ts":"2026-12-18T16:00:00Z","done_ts":"2026-12-18T16:01:00Z"}'
        )
        self.r.delete(todo_key)
        self.r.rpush(done_key, bad_done_raw)
        code, _ = self.call("PATCH", f"/agents/bob/board/{bad_tid}", {"action": "reopen", "todo": True})
        self.assertEqual(code, 409)
        self.assertEqual(self.r.lrange(done_key, 0, -1), [bad_done_raw])
        self.assertEqual(self.r.llen(todo_key), 0)
        self.assertEqual(self.r.llen(doing_key), 0)

    def test_patch_retitle_and_note_cli_preservation_and_duplicate_key_parity(self):
        todo_key = prefix(self.pod, self.tenant, "bob", "tasks.todo")

        # 1. retitle uses title-token rewrite, preserving unrelated high-precision numeric extensions byte-for-byte
        prec_tid = "77" * 16
        precise_num = b"12345678901234567890.12345678901234567890"
        prec_raw = (
            b'{"v":1,"id":"' + prec_tid.encode("ascii")
            + b'","title":"Before","description":"D","created_by":"api","status":"todo",'
            + b'"created_ts":"2026-12-18T16:00:00Z","metric":' + precise_num + b"}"
        )
        self.r.rpush(todo_key, prec_raw)
        code, res = self.call("PATCH", f"/agents/bob/board/{prec_tid}", {"action": "retitle", "title": "After"})
        self.assertEqual(code, 200)
        self.assertEqual(res["ticket"]["title"], "After")
        updated_raw = self.r.lindex(todo_key, 0)
        self.assertIn(b'"metric":' + precise_num, updated_raw)
        self.assertIn(b'"title":"After"', updated_raw)

        # 2. retitle and note both refuse duplicate top-level titles without mutating Redis
        dup_title_tid = "88" * 16
        dup_title_raw = (
            b'{"v":1,"id":"' + dup_title_tid.encode("ascii")
            + b'","title":"First","title":"Second","description":"D","status":"todo"}'
        )
        self.r.delete(todo_key)
        self.r.rpush(todo_key, dup_title_raw)
        self.assertEqual(self.call("PATCH", f"/agents/bob/board/{dup_title_tid}", {"action": "retitle", "title": "New"})[0], 409)
        self.assertEqual(self.r.lrange(todo_key, 0, -1), [dup_title_raw])
        self.assertEqual(self.call("PATCH", f"/agents/bob/board/{dup_title_tid}", {"action": "note", "text": "n"})[0], 409)
        self.assertEqual(self.r.lrange(todo_key, 0, -1), [dup_title_raw])

        # 3. note refuses duplicate non-title fields (matching office note) without mutating Redis
        dup_field_tid = "99" * 16
        dup_field_raw = (
            b'{"v":1,"id":"' + dup_field_tid.encode("ascii")
            + b'","title":"One","description":"D","status":"todo","ext":1,"ext":2}'
        )
        self.r.delete(todo_key)
        self.r.rpush(todo_key, dup_field_raw)
        self.assertEqual(self.call("PATCH", f"/agents/bob/board/{dup_field_tid}", {"action": "note", "text": "n"})[0], 409)
        self.assertEqual(self.r.lrange(todo_key, 0, -1), [dup_field_raw])

    def test_patch_deeply_nested_stored_ticket_and_request_body_never_500_or_mutate(self):
        todo_key = prefix(self.pod, self.tenant, "bob", "tasks.todo")
        hold_key = prefix(self.pod, self.tenant, "bob", "tasks.hold")
        done_key = prefix(self.pod, self.tenant, "bob", "tasks.done")
        doing_key = prefix(self.pod, self.tenant, "bob", "tasks.doing")

        # 275-level exceeds Pydantic serialization depth; 550-level would RecursionError recursive traversal
        for idx, depth in enumerate((275, 550)):
            tid = f"{idx + 1:02x}" * 16
            nested = (b"[" * depth) + b"1" + (b"]" * depth)
            raw_todo = (
                b'{"v":1,"id":"' + tid.encode("ascii")
                + b'","title":"Deep","description":' + nested
                + b',"created_by":"api","status":"todo","created_ts":"2026-12-18T16:00:00Z"}'
            )
            self.r.delete(todo_key, hold_key, done_key, doing_key)
            self.r.rpush(todo_key, raw_todo)
            for body in (
                {"action": "retitle", "title": "Renamed"},
                {"action": "note", "text": "progress"},
                {"action": "hold", "reason": "waiting"},
                {"action": "cancel", "reason": "drop"},
            ):
                code, _ = self.call("PATCH", f"/agents/bob/board/{tid}", body)
                self.assertEqual(code, 409, (depth, body))
                self.assertEqual(self.r.lrange(todo_key, 0, -1), [raw_todo], (depth, body))
                self.assertEqual(self.r.llen(hold_key), 0, (depth, body))
                self.assertEqual(self.r.llen(done_key), 0, (depth, body))

            raw_done = (
                b'{"v":1,"id":"' + tid.encode("ascii")
                + b'","title":"Deep","description":' + nested
                + b',"created_by":"api","status":"cancelled","created_ts":"2026-12-18T16:00:00Z","done_ts":"2026-12-18T16:01:00Z"}'
            )
            self.r.delete(todo_key, hold_key, done_key, doing_key)
            self.r.rpush(done_key, raw_done)
            code, _ = self.call("PATCH", f"/agents/bob/board/{tid}", {"action": "reopen", "todo": True})
            self.assertEqual(code, 409, depth)
            self.assertEqual(self.r.lrange(done_key, 0, -1), [raw_done], depth)
            self.assertEqual(self.r.llen(todo_key), 0, depth)
            self.assertEqual(self.r.llen(doing_key), 0, depth)

        # Deep 550-level nested request body must return 400 (never 500 RecursionError in has_lone_surrogate)
        deep_body = b'{"title":' + (b"[" * 550) + b'"x"' + (b"]" * 550) + b',"description":"d"}'
        code, _, _ = raw_request(self.app, "POST", "/agents/bob/board", body=deep_body)
        self.assertEqual(code, 400)


class Wave3AuthAndOpenApiTests(Wave3RealRedisCase):
    def test_coop_token_gets_403_on_every_wave3_route(self):
        _, coop_tok = grant_coop_token(self.r, self.pod, self.tenant, "partner", kinds=("Message",))
        tid = "33" * 16
        routes = [
            ("POST", "/documents", {"name": "a.txt", "text": "hi"}),
            ("GET", "/documents", None),
            ("GET", "/documents/a.txt", None),
            ("GET", "/documents/a.txt/raw", None),
            ("GET", "/coops", None),
            ("POST", "/coops", {"participant": "office-z"}),
            ("DELETE", "/coops/0123456789abcdef", None),
            ("GET", "/offices", None),
            ("POST", "/offices", {"name": "x", "url": "https://x.example:8080", "participant": "p", "token": "t"}),
            ("DELETE", "/offices/x", None),
            ("POST", "/agents/bob/board", {"title": "t", "description": "d"}),
            ("PATCH", f"/agents/bob/board/{tid}", {"action": "retitle", "title": "x"}),
            ("DELETE", f"/agents/bob/board/{tid}", None),
        ]
        for method, path, body in routes:
            code, _, _ = raw_request(self.app, method, path, token=coop_tok, body=body)
            self.assertEqual(code, 403, (method, path))

    def test_openapi_and_restdoc_advertise_all_wave3_routes_and_schemas(self):
        code, spec = self.call("GET", "/openapi.json")
        self.assertEqual(code, 200)
        paths = spec["paths"]
        for path, methods in (
            ("/documents", {"get", "post"}),
            ("/documents/{ref}", {"get"}),
            ("/documents/{ref}/raw", {"get"}),
            ("/coops", {"get", "post"}),
            ("/coops/{token_id}", {"delete"}),
            ("/offices", {"get", "post"}),
            ("/offices/{name}", {"delete"}),
            ("/agents/{agent}/board", {"get", "post"}),
            ("/agents/{agent}/board/{ticket_id}", {"patch", "delete"}),
        ):
            self.assertIn(path, paths, path)
            self.assertTrue(methods.issubset(paths[path].keys()), (path, paths[path].keys()))

        comp = spec["components"]["schemas"]
        for model_name in (
            "DocumentCreateRequest", "DocumentCreateResponse", "DocumentsListResponse", "DocumentDetailResponse",
            "CoopGrantRequest", "CoopsListResponse", "CoopGrantResponse", "CoopRevokeResponse",
            "OfficeWriteRequest", "OfficesListResponse", "OfficeInfo", "OfficeRemoveResponse",
            "BoardTicketCreateRequest", "BoardTicketQueuedResponse", "BoardTicketPatchRequest",
            "BoardTicketMutationResponse", "BoardTicketDeleteResponse",
        ):
            self.assertIn(model_name, comp, model_name)

        code, _, html = raw_request(self.app, "GET", "/restdoc")
        self.assertEqual(code, 200)
        text = html.decode("utf-8")
        for needle in ("/documents", "/coops", "/offices", "/agents/{agent}/board/{ticket_id}"):
            self.assertIn(needle, text)

    def test_openapi_document_raw_advertises_octet_stream_only(self):
        code, spec = self.call("GET", "/openapi.json")
        self.assertEqual(code, 200)
        raw_200 = spec["paths"]["/documents/{ref}/raw"]["get"]["responses"]["200"]
        self.assertEqual(set(raw_200["content"].keys()), {"application/octet-stream"})


if __name__ == "__main__":
    unittest.main()
