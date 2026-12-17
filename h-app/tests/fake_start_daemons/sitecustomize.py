"""Test shim: when FAKE_DAEMONS_OUT is set, services.daemons.start_daemons records
the environment setup.sh would hand the daemons instead of starting any."""

import json
import os
import sys

_out = os.environ.get("FAKE_DAEMONS_OUT")
if _out:
    sys.path.insert(0, os.path.join(os.getcwd(), "h-app"))
    import services.daemons as _daemons

    def _record(*, python, run_dir, env, daemon_modules, **kwargs):
        keys = ("API_BIND", "API_PORT", "API_TLS_CERT", "API_TLS_KEY", "H_MESH_ALLOW_PLAINTEXT")
        with open(_out, "w") as handle:
            json.dump({key: env.get(key) for key in keys}, handle)

    _daemons.start_daemons = _record
