import { useCallback, useEffect, useState } from "react";
import { ThroughputChart, Timeline } from "./components/Activity";
import { ChaosPanel, ScenariosPanel } from "./components/ChaosPanel";
import { PartitionsPanel, TopologyPanel } from "./components/ClusterPanel";
import { ConsumersPanel } from "./components/ConsumersPanel";
import { ProducePanel } from "./components/ProducePanel";
import { api, useLiveCluster } from "./lib/api";
import type { ScenarioRun } from "./lib/types";

const TABS = ["Cluster", "Produce", "Consumers", "Chaos", "Scenarios"] as const;
type Tab = (typeof TABS)[number];

export default function App() {
  const live = useLiveCluster();
  // Tab lives in the URL hash (#chaos …) so views can be bookmarked and linked from docs.
  const fromHash = (): Tab =>
    TABS.find((t) => t.toLowerCase() === location.hash.slice(1).toLowerCase()) ?? "Cluster";
  const [tab, setTabState] = useState<Tab>(fromHash);
  const setTab = (t: Tab) => { location.hash = t.toLowerCase(); setTabState(t); };
  useEffect(() => {
    const onHash = () => setTabState(fromHash());
    window.addEventListener("hashchange", onHash);
    return () => window.removeEventListener("hashchange", onHash);
  }, []);
  const [filter, setFilter] = useState("");
  const [runs, setRuns] = useState<ScenarioRun[]>([]);

  const refreshRuns = useCallback(() => { api.runs().then(setRuns).catch(() => undefined); }, []);
  useEffect(() => {
    refreshRuns();
    const id = window.setInterval(refreshRuns, 1500);
    return () => window.clearInterval(id);
  }, [refreshRuns]);

  const snap = live.snapshot;
  return (
    <div className="min-h-screen text-slate-200">
      <header className="sticky top-0 z-10 border-b border-slate-800 bg-slate-950/90 backdrop-blur">
        <div className="mx-auto flex max-w-7xl items-center justify-between px-4 py-3">
          <div>
            <div className="text-lg font-semibold text-slate-50">Event Log Console</div>
            <div className="text-xs text-slate-500">partitioned · replicated (RF 3, majority commit) · Raft ownership service</div>
          </div>
          <nav className="flex gap-1">
            {TABS.map((t) => (
              <button key={t} onClick={() => setTab(t)}
                className={`btn ${tab === t ? "bg-slate-800 text-white" : "text-slate-400 hover:text-slate-200"}`}>{t}</button>
            ))}
          </nav>
          <span className={`pill ${live.connected ? "bg-emerald-500/15 text-emerald-300" : "bg-rose-500/20 text-rose-300"}`}>
            {live.connected ? "live" : "disconnected"}
          </span>
        </div>
      </header>

      <main className="mx-auto max-w-7xl space-y-4 px-4 py-4">
        {!snap && <div className="card text-sm text-slate-400">Connecting to the gateway on :8000 …</div>}
        {snap?.error && <div className="card border-rose-800 text-sm text-rose-300">⚠ {snap.error}</div>}
        {snap && (
          <>
            {tab === "Cluster" && (
              <>
                <TopologyPanel snap={snap} />
                <div className="grid gap-4 xl:grid-cols-3">
                  <div className="space-y-4 xl:col-span-2">
                    <input className="input w-64" placeholder="filter topics…" value={filter} onChange={(e) => setFilter(e.target.value)} />
                    <PartitionsPanel snap={snap} filter={filter} />
                  </div>
                  <div className="space-y-4">
                    <ThroughputChart metrics={live.metrics} />
                    <Timeline events={live.events} />
                  </div>
                </div>
              </>
            )}
            {tab === "Produce" && <ProducePanel snap={snap} load={live.load} />}
            {tab === "Consumers" && <ConsumersPanel snap={snap} consumers={live.consumers} />}
            {tab === "Chaos" && (
              <>
                <ChaosPanel snap={snap} />
                <div className="grid gap-4 lg:grid-cols-2">
                  <ThroughputChart metrics={live.metrics} />
                  <Timeline events={live.events} />
                </div>
              </>
            )}
            {tab === "Scenarios" && <ScenariosPanel runs={runs} refresh={refreshRuns} />}
          </>
        )}
      </main>
    </div>
  );
}
