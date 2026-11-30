import { useEffect, useRef, useState } from "react";
import type {
  ClusterEvent, LoadInfo, ManagedConsumer, MetricPoint, ScenarioRun, Snapshot,
} from "./types";

async function call<T = unknown>(method: string, path: string, body?: unknown): Promise<T> {
  const res = await fetch(`/api${path}`, {
    method,
    headers: body ? { "content-type": "application/json" } : undefined,
    body: body ? JSON.stringify(body) : undefined,
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error((data as { detail?: string }).detail ?? res.statusText);
  return data as T;
}

export const api = {
  createTopic: (name: string, partitions: number, replication_factor: number) =>
    call("POST", "/topics", { name, partitions, replication_factor }),
  produce: (topic: string, value: string, key: string | null, count: number) =>
    call<{ committed: number; failed: number; ms: number; results: { partition: number; offset: number; attempts: number }[]; errors: string[] }>(
      "POST", "/produce", { topic, value, key, count }),
  startLoad: (topic: string, rate: number, keys: number) => call("POST", "/load", { topic, rate, keys }),
  stopLoad: () => call("DELETE", "/load"),
  addConsumer: (group: string, topic: string) => call("POST", "/consumers", { group, topic }),
  crashConsumer: (id: number) => call("POST", `/consumers/${id}/crash`),
  stopConsumer: (id: number) => call("DELETE", `/consumers/${id}`),
  kill: (node: string) => call("POST", "/chaos/kill", { node }),
  start: (node: string) => call("POST", "/chaos/start", { node }),
  killLeader: (topic: string, partition: number) => call("POST", "/chaos/kill-leader", { topic, partition }),
  killControllerLeader: () => call("POST", "/chaos/kill-controller-leader"),
  runScenario: (name: string) => call<ScenarioRun>("POST", `/scenarios/${name}`),
  runs: () => call<ScenarioRun[]>("GET", "/scenarios"),
};

export interface LiveState {
  snapshot: Snapshot | null;
  events: ClusterEvent[];
  metrics: MetricPoint[];
  consumers: ManagedConsumer[];
  load: LoadInfo | null;
  connected: boolean;
}

/** Initial REST snapshot, then live updates over the WebSocket (reconnects automatically). */
export function useLiveCluster(): LiveState {
  const [state, setState] = useState<LiveState>({
    snapshot: null, events: [], metrics: [], consumers: [], load: null, connected: false,
  });
  const retry = useRef<number>();

  useEffect(() => {
    let ws: WebSocket | null = null;
    let closed = false;

    call<{ snapshot: Snapshot; events: ClusterEvent[]; metrics: MetricPoint[]; consumers: ManagedConsumer[]; load: LoadInfo | null }>(
      "GET", "/snapshot",
    ).then((d) => setState((s) => ({ ...s, ...d }))).catch(() => undefined);

    const connect = () => {
      const proto = location.protocol === "https:" ? "wss" : "ws";
      ws = new WebSocket(`${proto}://${location.host}/ws`);
      ws.onopen = () => setState((s) => ({ ...s, connected: true }));
      ws.onclose = () => {
        setState((s) => ({ ...s, connected: false }));
        if (!closed) retry.current = window.setTimeout(connect, 1000);
      };
      ws.onmessage = (m) => {
        const msg = JSON.parse(m.data);
        if (msg.type === "snapshot") {
          setState((s) => ({
            ...s,
            snapshot: msg.snapshot,
            consumers: msg.consumers,
            load: msg.load,
            metrics: [...s.metrics.slice(-119), msg.metrics],
          }));
        } else if (msg.type === "event") {
          setState((s) => ({ ...s, events: [msg.event, ...s.events].slice(0, 200) }));
        }
      };
    };
    connect();
    return () => {
      closed = true;
      window.clearTimeout(retry.current);
      ws?.close();
    };
  }, []);

  return state;
}
