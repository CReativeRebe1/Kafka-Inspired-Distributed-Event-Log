"""Cluster topology and timing configuration.

A single JSON file describes the whole cluster (controllers, brokers, timings) so that every
process -- broker, controller, CLI, gateway -- agrees on addresses. ``ClusterConfig.load``
reads it; environment variable ``EVENTLOG_CLUSTER`` can point at a different file (Docker).
"""
from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass, field
from pathlib import Path

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[2] / "deploy" / "cluster.local.json"


@dataclass(frozen=True)
class ControllerNodeConfig:
    id: int
    host: str
    grpc_port: int
    raft_port: int

    @property
    def grpc_target(self) -> str:
        return f"{self.host}:{self.grpc_port}"

    @property
    def raft_address(self) -> str:
        return f"{self.host}:{self.raft_port}"


@dataclass(frozen=True)
class BrokerNodeConfig:
    id: int
    host: str
    port: int

    @property
    def target(self) -> str:
        return f"{self.host}:{self.port}"


@dataclass(frozen=True)
class TimingConfig:
    """All timeouts in milliseconds. Invariant: lease_ms < broker_session_timeout_ms."""

    broker_heartbeat_ms: int = 500
    broker_session_timeout_ms: int = 3000
    broker_lease_ms: int = 2000
    replica_fetch_wait_ms: int = 500     # idle long-poll; leader answers at once when data arrives
    group_heartbeat_ms: int = 1000
    group_session_timeout_ms: int = 6000
    rebalance_delay_ms: int = 1000
    election_rpc_timeout_ms: int = 1000

    def __post_init__(self) -> None:
        if self.broker_lease_ms >= self.broker_session_timeout_ms:
            raise ValueError("broker_lease_ms must be < broker_session_timeout_ms, otherwise an "
                             "old leader could still act while the controller elects a new one")


@dataclass(frozen=True)
class StorageConfig:
    segment_bytes: int = 16 * 1024 * 1024
    index_interval_bytes: int = 4096
    fsync: str = "always"           # always | never


@dataclass(frozen=True)
class ReplicationConfig:
    # How a rejoining follower cuts a divergent tail: "leader-epoch" (KIP-101, default) or
    # "high-watermark" (the Phase 1 write-up rule, kept for comparison; unsafe on double failure).
    truncation: str = "leader-epoch"

    def __post_init__(self) -> None:
        if self.truncation not in ("leader-epoch", "high-watermark"):
            raise ValueError(f"unknown truncation strategy {self.truncation!r}")


@dataclass(frozen=True)
class ClusterConfig:
    controllers: tuple[ControllerNodeConfig, ...]
    brokers: tuple[BrokerNodeConfig, ...]
    data_dir: str = "data"
    timing: TimingConfig = field(default_factory=TimingConfig)
    storage: StorageConfig = field(default_factory=StorageConfig)
    replication: ReplicationConfig = field(default_factory=ReplicationConfig)

    # ---------------------------------------------------------------- lookup helpers
    def controller(self, node_id: int) -> ControllerNodeConfig:
        return next(c for c in self.controllers if c.id == node_id)

    def broker(self, broker_id: int) -> BrokerNodeConfig:
        return next(b for b in self.brokers if b.id == broker_id)

    @property
    def controller_targets(self) -> list[str]:
        return [c.grpc_target for c in self.controllers]

    def grpc_target_for_raft(self, raft_address: str) -> str:
        """Map a Raft peer address (what pysyncobj reports as leader) to its gRPC address."""
        for c in self.controllers:
            if c.raft_address == raft_address:
                return c.grpc_target
        return ""

    # ---------------------------------------------------------------- (de)serialisation
    @classmethod
    def from_dict(cls, d: dict) -> ClusterConfig:
        return cls(
            controllers=tuple(ControllerNodeConfig(**c) for c in d["controllers"]),
            brokers=tuple(BrokerNodeConfig(**b) for b in d["brokers"]),
            data_dir=d.get("data_dir", "data"),
            timing=TimingConfig(**d.get("timing", {})),
            storage=StorageConfig(**d.get("storage", {})),
            replication=ReplicationConfig(**d.get("replication", {})),
        )

    @classmethod
    def load(cls, path: str | os.PathLike | None = None) -> ClusterConfig:
        path = Path(path or os.environ.get("EVENTLOG_CLUSTER") or DEFAULT_CONFIG_PATH)
        return cls.from_dict(json.loads(path.read_text()))

    def to_dict(self) -> dict:
        return asdict(self)
