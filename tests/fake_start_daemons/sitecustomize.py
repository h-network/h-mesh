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
        mods_out = os.environ.get("FAKE_DAEMONS_MODULES_OUT")
        if mods_out:
            with open(mods_out, "w") as handle:
                json.dump({
                    "modules": sorted(daemon_modules),
                    "TELEGRAM_MODE": env.get("TELEGRAM_MODE"),
                    "TELEGRAM_VOICE": env.get("TELEGRAM_VOICE"),
                    "telegram_env_keys": sorted(k for k in env if k.startswith("TELEGRAM_")),
                }, handle)

    _daemons.start_daemons = _record
