"""Sprint 4A: Redis 8.2 Vector Sets feature detection, MiniLM model resolution,
and container/CI/packaging contract tests."""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
import re
import sys
import threading
import tomllib

import redis

REPO_ROOT = Path(__file__).resolve().parents[2]
H_APP = REPO_ROOT / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

import lib.redis_features as redis_features
from lib.redis_features import (
    DEFAULT_MEMORY_MODEL_DIR,
    MEMORY_MODEL_SHA256,
    _command_supported,
    redis_server_version,
    resolve_memory_model_dir,
    supports_vector_sets,
)


def test_real_redis_supports_vector_sets_version_8_and_vadd_vsim_vcard_roundtrip():
    from _office_redis_helper import isolated_office_redis

    with isolated_office_redis(tenant_prefix="vecfeat") as office:
        assert supports_vector_sets(office.r) is True
        # Exercise real Redis + real redis-py parsing for an absent command ([None])
        assert _command_supported(office.r, "H_MESH_NONEXISTENT_CMD_XYZ") is False
        version = redis_server_version(office.r)
        assert isinstance(version, str) and version.startswith("8.2."), f"expected Redis 8.2.x, got {version!r}"

        vec_key = office.key("vec-smoke")
        added_a = office.r.execute_command("VADD", vec_key, "VALUES", 3, 1.0, 0.0, 0.0, "elem_a")
        added_b = office.r.execute_command("VADD", vec_key, "VALUES", 3, 0.0, 1.0, 0.0, "elem_b")
        assert int(added_a) == 1
        assert int(added_b) == 1
        assert int(office.r.execute_command("VCARD", vec_key)) == 2

        nearest = office.r.execute_command("VSIM", vec_key, "VALUES", 3, 0.99, 0.01, 0.0, "COUNT", 1)
        decoded = [item.decode("utf-8") if isinstance(item, bytes) else item for item in nearest]
        assert decoded == ["elem_a"]


def test_supports_vector_sets_and_version_unit():
    class _FakeRedis:
        def __init__(self, *, cmd_res=None, cmd_exc=None, info_res=None, info_exc=None):
            self.cmd_res = cmd_res
            self.cmd_exc = cmd_exc
            self.info_res = info_res
            self.info_exc = info_exc
            self.commands: list[tuple] = []

        def execute_command(self, *args):
            self.commands.append(args)
            if self.cmd_exc is not None:
                raise self.cmd_exc
            return self.cmd_res

        def info(self, section=None):
            if self.info_exc is not None:
                raise self.info_exc
            return self.info_res

    # Present (bytes, str, RESP3 dict) -> True and strictly read-only COMMAND INFO VADD
    c_bytes = _FakeRedis(cmd_res=[[b"vadd", -5, [b"write"], 1, 1, 1]])
    assert supports_vector_sets(c_bytes) is True
    assert c_bytes.commands == [("COMMAND INFO", "VADD")]

    assert supports_vector_sets(_FakeRedis(cmd_res=[["VADD", -5, ["write"], 1, 1, 1]])) is True
    assert supports_vector_sets(_FakeRedis(cmd_res={"vadd": ["vadd", -5]})) is True
    assert supports_vector_sets(_FakeRedis(cmd_res={b"VADD": [b"vadd", -5]})) is True

    # Absent / Redis 7 / unexpected / RedisError -> False
    for absent in ([None], [], None, {"vadd": None}, [[b"get", 2]], [123]):
        assert supports_vector_sets(_FakeRedis(cmd_res=absent)) is False
    assert supports_vector_sets(_FakeRedis(cmd_exc=redis.ResponseError("NOPERM"))) is False
    assert supports_vector_sets(_FakeRedis(cmd_exc=redis.ConnectionError("down"))) is False

    # Real redis-py client + mocked connection (both RESP2 and RESP3):
    # verify [None] (Redis 7 missing VADD) does NOT crash redis-py's COMMAND callback
    # and sends the exact 3-token RESP frame `COMMAND INFO VADD`.
    for proto in (2, 3):
        sent_frames: list[bytes] = []

        class _MockConn(redis.Connection):
            def __init__(self, response, **kw):
                super().__init__(**kw)
                self._resp = response
                self._connected = True

            def connect(self):
                self._connected = True

            def send_command(self, *args, **kw):
                sent_frames.extend(self.pack_command(*args))

            def read_response(self, **kw):
                return self._resp

        class _MockPool(redis.ConnectionPool):
            def __init__(self, response):
                self._response = response
                self.connection_kwargs = {"protocol": proto}
                self._conn = _MockConn(response, protocol=proto)

            def get_connection(self, *args, **kw):
                return self._conn

            def release(self, connection):
                pass

        r_absent = redis.Redis(connection_pool=_MockPool([None]), protocol=proto)
        assert supports_vector_sets(r_absent) is False
        assert sent_frames[-1] == b"*3\r\n$7\r\nCOMMAND\r\n$4\r\nINFO\r\n$4\r\nVADD\r\n"

        r_present = redis.Redis(connection_pool=_MockPool([[b"vadd", -5, [b"write"], 1, 1, 1]]), protocol=proto)
        assert supports_vector_sets(r_present) is True

    # redis_server_version
    assert redis_server_version(_FakeRedis(info_res={"redis_version": "8.2.0"})) == "8.2.0"
    assert redis_server_version(_FakeRedis(info_res={b"redis_version": b"7.2.4\n"})) == "7.2.4"
    assert redis_server_version(_FakeRedis(info_res={})) is None
    assert redis_server_version(_FakeRedis(info_res={"redis_version": "   "})) is None
    assert redis_server_version(_FakeRedis(info_exc=redis.ConnectionError("down"))) is None


def test_resolve_memory_model_dir_precedence_symlinks_and_checksums(tmp_path, monkeypatch):
    def _seed_model(directory: Path, model_bytes: bytes = b"onnx-bytes", tok_bytes: bytes = b"tok-bytes") -> Path:
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "model.onnx").write_bytes(model_bytes)
        (directory / "tokenizer.json").write_bytes(tok_bytes)
        return directory

    default_dir = _seed_model(tmp_path / "default-model", b"def-onnx", b"def-tok")
    env_dir = _seed_model(tmp_path / "env-model", b"env-onnx", b"env-tok")
    explicit_dir = _seed_model(tmp_path / "explicit-model", b"exp-onnx", b"exp-tok")

    monkeypatch.setattr(redis_features, "DEFAULT_MEMORY_MODEL_DIR", default_dir)

    # 1. Precedence: explicit > H_MESH_MEMORY_MODEL_DIR > DEFAULT_MEMORY_MODEL_DIR
    assert resolve_memory_model_dir(explicit_dir, environ={"H_MESH_MEMORY_MODEL_DIR": str(env_dir)}) == explicit_dir
    assert resolve_memory_model_dir(None, environ={"H_MESH_MEMORY_MODEL_DIR": str(env_dir)}) == env_dir
    assert resolve_memory_model_dir(None, environ={}) == default_dir

    # 2. Invalid explicit or env override fails closed (no silent fallback to default)
    missing = tmp_path / "does-not-exist"
    assert resolve_memory_model_dir(missing, environ={"H_MESH_MEMORY_MODEL_DIR": str(env_dir)}) is None
    assert resolve_memory_model_dir(None, environ={"H_MESH_MEMORY_MODEL_DIR": str(missing)}) is None

    # Control characters, lone surrogates, and non-string env values fail closed (never fall back to default)
    assert resolve_memory_model_dir(f"{explicit_dir}\n", environ={}) is None
    assert resolve_memory_model_dir(None, environ={"H_MESH_MEMORY_MODEL_DIR": f"{env_dir}\x00"}) is None
    assert resolve_memory_model_dir(f"{explicit_dir}/\ud800", environ={}) is None
    assert resolve_memory_model_dir(None, environ={"H_MESH_MEMORY_MODEL_DIR": f"{env_dir}/\ud800"}) is None
    for bad_env_val in (123, b"/tmp/bytes-path", ["/tmp/list-path"], None):
        assert resolve_memory_model_dir(None, environ={"H_MESH_MEMORY_MODEL_DIR": bad_env_val}) is None

    # 3. Missing required file -> None
    incomplete = tmp_path / "incomplete"
    incomplete.mkdir()
    (incomplete / "model.onnx").write_bytes(b"only-onnx")
    assert resolve_memory_model_dir(incomplete, environ={}) is None

    # 4. Symlinked directory, parent directory, or model file -> rejected
    sym_dir = tmp_path / "sym-model-dir"
    sym_dir.symlink_to(explicit_dir)
    assert resolve_memory_model_dir(sym_dir, environ={}) is None

    parent_sym = tmp_path / "sym-parent"
    parent_sym.symlink_to(tmp_path)
    assert resolve_memory_model_dir(parent_sym / "explicit-model", environ={}) is None

    sym_file_dir = tmp_path / "sym-file-dir"
    sym_file_dir.mkdir()
    (sym_file_dir / "model.onnx").symlink_to(explicit_dir / "model.onnx")
    (sym_file_dir / "tokenizer.json").write_bytes(b"tok")
    assert resolve_memory_model_dir(sym_file_dir, environ={}) is None

    sym_tok_dir = tmp_path / "sym-tok-dir"
    sym_tok_dir.mkdir()
    (sym_tok_dir / "model.onnx").write_bytes(b"onnx")
    (sym_tok_dir / "tokenizer.json").symlink_to(explicit_dir / "tokenizer.json")
    assert resolve_memory_model_dir(sym_tok_dir, environ={}) is None

    # 5. Non-regular file (FIFO) rejected promptly without blocking
    fifo_dir = tmp_path / "fifo-model"
    fifo_dir.mkdir()
    os.mkfifo(fifo_dir / "model.onnx")
    (fifo_dir / "tokenizer.json").write_bytes(b"tok")
    result_box: list[object] = []

    def _probe_fifo():
        result_box.append(resolve_memory_model_dir(fifo_dir, environ={}))

    t = threading.Thread(target=_probe_fifo, daemon=True)
    t.start()
    t.join(timeout=3.0)
    assert not t.is_alive(), "resolve_memory_model_dir blocked on FIFO"
    assert result_box == [None]

    # 6. Checksum verification: passes on match, fails on tamper
    expected = {
        "model.onnx": hashlib.sha256(b"exp-onnx").hexdigest(),
        "tokenizer.json": hashlib.sha256(b"exp-tok").hexdigest(),
    }
    monkeypatch.setattr(redis_features, "MEMORY_MODEL_SHA256", expected)
    assert resolve_memory_model_dir(explicit_dir, environ={}, verify_checksums=True) == explicit_dir

    (explicit_dir / "model.onnx").write_bytes(b"tampered-onnx")
    assert resolve_memory_model_dir(explicit_dir, environ={}, verify_checksums=False) == explicit_dir
    assert resolve_memory_model_dir(explicit_dir, environ={}, verify_checksums=True) is None


def test_sprint4a_packaging_container_and_ci_contracts():
    # 1. pyproject.toml: core dependencies stay lean; [memory] extra added; [test] unchanged
    pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    core_deps = pyproject["project"]["dependencies"]
    for heavy in ("numpy", "onnxruntime", "tokenizers"):
        assert not any(dep.startswith(heavy) for dep in core_deps), f"{heavy} must not be in core deps"
    opt_deps = pyproject["project"]["optional-dependencies"]
    assert opt_deps["memory"] == ["numpy>=2,<3", "onnxruntime>=1.20,<2", "tokenizers>=0.20,<1"]
    assert opt_deps["test"] == ["pytest>=8,<9"]

    # 2. container/Dockerfile: multi-stage Redis 8.2, .[memory], baked SHA256-verified MiniLM
    dockerfile = (REPO_ROOT / "container" / "Dockerfile").read_text(encoding="utf-8")
    assert "FROM redis:8.2-bookworm AS redis-bin" in dockerfile
    assert "FROM python:3.12-slim-bookworm" in dockerfile
    assert "COPY --from=redis-bin /usr/local/bin/redis-server /usr/local/bin/redis-cli /usr/local/bin/" in dockerfile
    assert "redis-server --version | grep -Eq 'v=8\\.'" in dockerfile
    assert "! ldd /usr/local/bin/redis-server /usr/local/bin/redis-cli | grep -q 'not found'" in dockerfile
    # Old Debian apt redis-server must not be installed
    apt_block = re.search(r"apt-get install -y --no-install-recommends(.*?)&& rm -rf", dockerfile, re.S)
    assert apt_block is not None and "redis-server" not in apt_block.group(1)
    assert "ARG H_AGENT_VERSION=main" in dockerfile
    assert "pip\" install --no-cache-dir -e '.[memory]'" in dockerfile
    assert f"ENV H_MESH_MEMORY_MODEL_DIR={DEFAULT_MEMORY_MODEL_DIR}" in dockerfile
    assert "https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/resolve/1110a243fdf4706b3f48f1d95db1a4f5529b4d41" in dockerfile
    assert "$base/onnx/model.onnx" in dockerfile
    assert "$base/tokenizer.json" in dockerfile
    for expected_sha in MEMORY_MODEL_SHA256.values():
        assert expected_sha in dockerfile
    assert "sha256sum -c -" in dockerfile

    # 3. container/entrypoint.sh: volatile-lru maxmemory policy
    entrypoint = (REPO_ROOT / "container" / "entrypoint.sh").read_text(encoding="utf-8")
    assert "--maxmemory-policy volatile-lru" in entrypoint

    # 4. .github/workflows/ci.yml: Redis 8.2-bookworm service + docker-extracted Redis 8.2 for isolated tests
    ci_yml = (REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "image: redis:8.2-bookworm" in ci_yml
    assert "image: redis:7" not in ci_yml
    assert "docker create redis:8.2-bookworm" in ci_yml
    assert "redis-server --version | grep -Eq 'v=8\\.2\\.'" in ci_yml
    assert "! ldd /usr/local/bin/redis-server /usr/local/bin/redis-cli | grep -q 'not found'" in ci_yml
    assert "pip install --editable '.[test]'" in ci_yml

    # 5. Docs updated
    container_md = (REPO_ROOT / "docs" / "container.md").read_text(encoding="utf-8")
    assert "Redis 8.2" in container_md
    assert "[memory]" in container_md
    assert "all-MiniLM-L6-v2" in container_md
    assert "H_MESH_MEMORY_MODEL_DIR" in container_md
    assert "volatile-lru" in container_md

    lib_readme = (REPO_ROOT / "h-app" / "lib" / "README.md").read_text(encoding="utf-8")
    assert "`redis_features.py`" in lib_readme

    ci_md = (REPO_ROOT / "docs" / "ci.md").read_text(encoding="utf-8")
    assert "redis:8.2-bookworm" in ci_md
    assert "redis:7" not in ci_md
