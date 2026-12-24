"""Thin launcher for the OpenShell sandbox reconciler daemon.

The reconciliation logic lives in `modules.openshell.reconciler` -- this file
only wires environment configuration into `OpenShellReconciler` and calls
`run_forever()`.
"""

from __future__ import annotations

import os

from core.logging import configure_logging
from modules.openshell.reconciler import OpenShellReconciler, parse_policy_json
from services.daemon_identity import require_daemon_identity


def main() -> None:
    pod, tenant = require_daemon_identity()
    configure_logging()
    redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
    poll_seconds = float(
        os.environ.get(
            "OPENSHELL_POLL_SECONDS",
            os.environ.get("REGISTRY_POLL_SECONDS", "5"),
        )
    )
    image = os.environ.get("OPENSHELL_SANDBOX_IMAGE") or None
    policy = parse_policy_json(os.environ.get("OPENSHELL_SANDBOX_POLICY_JSON"))

    reconciler = OpenShellReconciler(
        pod=pod,
        tenant=tenant,
        redis_url=redis_url,
        poll_seconds=poll_seconds,
        image=image,
        policy=policy,
    )
    # Every configured cluster each pass: the env-backed default gateway (when OPENSHELL_GATEWAY_ENDPOINT is set)
    # and each cluster registered in Redis (lib/openshell_clusters.py, managed with `POST /clusters`).
    reconciler.run_forever()


if __name__ == "__main__":
    main()
