"""Shared fixture: one real 3-controller + 3-broker cluster (separate ports, data-test/) per session."""
import asyncio
import time
from pathlib import Path

import pytest

from eventlog.client.admin import AdminClient
from eventlog.common.config import ClusterConfig
from eventlog.devcluster import LocalProcessChaos

CONFIG = Path(__file__).resolve().parents[2] / "deploy" / "cluster.test.json"


async def wait_ready(cluster: ClusterConfig, timeout: float = 40) -> None:
    admin = AdminClient(cluster.controller_targets)
    try:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            st = await admin.controller_status(0.5)
            if any(s.get("is_leader") for s in st):
                info = await admin.describe_cluster()
                if sum(b["alive"] for b in info["brokers"]) == len(cluster.brokers):
                    return
            await asyncio.sleep(0.3)
        raise RuntimeError("cluster did not become ready")
    finally:
        await admin.close()


@pytest.fixture(scope="session")
def cluster():
    sup = LocalProcessChaos(CONFIG)
    sup.up(clean=True)
    asyncio.run(wait_ready(sup.cluster))
    yield sup
    sup.down()
