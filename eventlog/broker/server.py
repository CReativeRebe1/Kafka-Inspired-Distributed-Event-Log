"""Process entry point for one broker."""
from __future__ import annotations

import asyncio
import logging
import signal
from pathlib import Path

from eventlog.broker.replica_manager import ReplicaManager
from eventlog.broker.service import BrokerServicer
from eventlog.broker.session import ControllerSession
from eventlog.common.config import ClusterConfig
from eventlog.common.rpc import ChannelPool, new_server
from eventlog.common.util import cancel_and_wait, spawn
from eventlog.proto import eventlog_pb2_grpc as pbg

log = logging.getLogger("broker.server")


class BrokerServer:
    """Composition root of a broker: ReplicaManager + ControllerSession + gRPC server."""

    def __init__(self, broker_id: int, cluster: ClusterConfig, bind_host: str = "0.0.0.0") -> None:
        self.node = cluster.broker(broker_id)
        self.cluster = cluster
        self.bind_host = bind_host
        self.pool = ChannelPool()
        data_dir = Path(cluster.data_dir) / f"broker-{broker_id}"
        self.session: ControllerSession | None = None
        self.replicas = ReplicaManager(broker_id, cluster, data_dir, self.pool, self._lease_valid)
        self.session = session = ControllerSession(self.node, cluster, self.pool, self.replicas)
        self._session = session
        self.server = new_server()
        pbg.add_BrokerServiceServicer_to_server(
            BrokerServicer(broker_id, self.replicas, self._lease_valid), self.server)
        self.server.add_insecure_port(f"{bind_host}:{self.node.port}")
        self._session_task: asyncio.Task | None = None

    def _lease_valid(self) -> bool:
        return self.session is not None and self.session.lease_valid()

    async def start(self) -> None:
        await self.replicas.start()
        await self.server.start()
        self._session_task = spawn(self._session.run(), "controller-session", log)
        log.info("broker %d serving on %s:%d", self.node.id, self.bind_host, self.node.port)

    async def stop(self) -> None:
        await cancel_and_wait(self._session_task)
        await self.server.stop(0.5)
        await self.replicas.stop()
        await self.pool.close()


async def run_broker(broker_id: int, cluster: ClusterConfig, bind_host: str = "0.0.0.0") -> None:
    broker = BrokerServer(broker_id, cluster, bind_host)
    await broker.start()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):   # Windows
            signal.signal(sig, lambda *_: loop.call_soon_threadsafe(stop.set))
    await stop.wait()
    log.info("broker %d shutting down", broker_id)
    await broker.stop()
