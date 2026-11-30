"""Docker implementation of the ChaosController interface (containers instead of processes)."""
from __future__ import annotations

from eventlog.devcluster import ChaosController


class DockerChaos(ChaosController):
    """Kill/start compose services ``controller-N`` / ``broker-N``.
    ``kill`` sends SIGKILL (a crash, not a graceful stop)."""

    def __init__(self, node_names: list[str], project: str = "eventlog") -> None:
        import docker  # optional dependency (pip install docker)
        self.client = docker.from_env()
        self.project = project
        self._nodes = node_names

    def _container(self, node: str):
        matches = self.client.containers.list(all=True, filters={
            "label": [f"com.docker.compose.project={self.project}", f"com.docker.compose.service={node}"]})
        if not matches:
            raise ValueError(f"no container for {node}")
        return matches[0]

    def nodes(self) -> list[str]:
        return list(self._nodes)

    def status(self) -> dict[str, bool]:
        out = {}
        for n in self._nodes:
            try:
                out[n] = self._container(n).status == "running"
            except ValueError:
                out[n] = False
        return out

    def kill(self, node: str) -> None:
        c = self._container(node)
        if c.status == "running":
            c.kill()

    def start(self, node: str) -> None:
        self._container(node).start()
