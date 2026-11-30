"""Process entry point for one ownership-service (controller) node."""
from __future__ import annotations

import asyncio
import logging
import signal
from pathlib import Path

from eventlog.common.config import ClusterConfig
from eventlog.common.rpc import new_server
from eventlog.controller.consensus import PySyncObjConsensusLog
from eventlog.controller.controller import Controller
from eventlog.controller.service import ControllerServicer
from eventlog.proto import eventlog_pb2_grpc as pbg

log = logging.getLogger("controller.server")


async def run_controller(node_id: int, cluster: ClusterConfig, bind_host: str = "0.0.0.0") -> None:
    node = cluster.controller(node_id)
    peers = [c.raft_address for c in cluster.controllers if c.id != node_id]
    # pysyncobj identifies nodes by address string, so we bind on the advertised address.
    raft_self = node.raft_address
    consensus = PySyncObjConsensusLog(raft_self, peers, Path(cluster.data_dir) / f"controller-{node_id}")
    controller = Controller(node, cluster, consensus)

    server = new_server()
    pbg.add_ControllerServiceServicer_to_server(ControllerServicer(controller), server)
    server.add_insecure_port(f"{bind_host}:{node.grpc_port}")
    await server.start()
    await consensus.start()
    log.info("controller %d serving gRPC on %s:%d, raft on %s, peers %s",
             node_id, bind_host, node.grpc_port, raft_self, peers)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):   # Windows
            signal.signal(sig, lambda *_: loop.call_soon_threadsafe(stop.set))
    await stop.wait()
    log.info("controller %d shutting down", node_id)
    await server.stop(0.5)
    await controller.stop()
