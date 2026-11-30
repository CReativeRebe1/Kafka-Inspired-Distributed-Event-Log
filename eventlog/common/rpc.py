"""gRPC plumbing shared by brokers, controllers and clients."""
from __future__ import annotations

from typing import Any

import grpc

from eventlog.proto import eventlog_pb2_grpc as pbg

GRPC_OPTIONS = [
    ("grpc.max_send_message_length", 32 * 1024 * 1024),
    ("grpc.max_receive_message_length", 32 * 1024 * 1024),
    ("grpc.keepalive_time_ms", 10_000),
    # Fail fast and reconnect quickly after a peer restarts (demos kill processes).
    ("grpc.initial_reconnect_backoff_ms", 100),
    ("grpc.max_reconnect_backoff_ms", 1000),
    ("grpc.min_reconnect_backoff_ms", 100),
]

TRANSPORT_ERRORS = (grpc.aio.AioRpcError, ConnectionError, TimeoutError, OSError)


class ChannelPool:
    """One long-lived channel per target, with cached stubs."""

    def __init__(self) -> None:
        self._channels: dict[str, grpc.aio.Channel] = {}
        self._brokers: dict[str, pbg.BrokerServiceStub] = {}
        self._controllers: dict[str, pbg.ControllerServiceStub] = {}

    def _channel(self, target: str) -> grpc.aio.Channel:
        ch = self._channels.get(target)
        if ch is None:
            ch = grpc.aio.insecure_channel(target, options=GRPC_OPTIONS)
            self._channels[target] = ch
        return ch

    def broker(self, target: str) -> pbg.BrokerServiceStub:
        stub = self._brokers.get(target)
        if stub is None:
            stub = self._brokers[target] = pbg.BrokerServiceStub(self._channel(target))
        return stub

    def controller(self, target: str) -> pbg.ControllerServiceStub:
        stub = self._controllers.get(target)
        if stub is None:
            stub = self._controllers[target] = pbg.ControllerServiceStub(self._channel(target))
        return stub

    async def close(self) -> None:
        for ch in self._channels.values():
            await ch.close()
        self._channels.clear()
        self._brokers.clear()
        self._controllers.clear()


def wire(code: int) -> Any:
    """Our ``ErrorCode`` (IntEnum) -> protobuf enum field value (identical numbering)."""
    return int(code)


def new_server() -> grpc.aio.Server:
    return grpc.aio.server(options=GRPC_OPTIONS)
