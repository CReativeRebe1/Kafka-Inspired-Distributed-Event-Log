import { useState } from "react";
import { api } from "../lib/api";
import type { ScenarioRun, Snapshot } from "../lib/types";

export function ChaosPanel({ snap }: { snap: Snapshot }) {
  const topics = Object.keys(snap.topics);
  const [topic, setTopic] = useState(topics[0] ?? "");
  const [partition, setPartition] = useState(0);
  const [msg, setMsg] = useState("");
  const wrap = (p: Promise<unknown>, ok: string) =>
    p.then((r) => setMsg(`${ok} ${JSON.stringify(r)}`)).catch((e: Error) => setMsg(`error: ${e.message}`));

  return (
    <div className="grid gap-4 lg:grid-cols-2">
      <div className="card">
        <div className="card-title">Processes (hard kill = crash, no cleanup)</div>
        <div className="grid grid-cols-2 gap-2">
          {Object.entries(snap.processes).map(([node, up]) => (
            <div key={node} className="flex items-center justify-between rounded-md border border-slate-800 px-3 py-2 text-sm">
              <span className="font-mono text-slate-200">{node}</span>
              <div className="flex items-center gap-2">
                <span className={`pill ${up ? "bg-emerald-500/15 text-emerald-300" : "bg-rose-500/20 text-rose-300"}`}>{up ? "running" : "stopped"}</span>
                {up ? <button className="btn-danger px-2 py-1" onClick={() => wrap(api.kill(node), "killed")}>Kill</button>
                  : <button className="btn-ghost px-2 py-1" onClick={() => wrap(api.start(node), "started")}>Start</button>}
              </div>
            </div>
          ))}
        </div>
      </div>
      <div className="card space-y-3 text-sm">
        <div className="card-title">Targeted failures</div>
        <div className="flex flex-wrap items-end gap-2">
          <select className="input" value={topic} onChange={(e) => setTopic(e.target.value)}>
            {topics.map((t) => <option key={t}>{t}</option>)}
          </select>
          <input className="input w-20" type="number" value={partition} onChange={(e) => setPartition(+e.target.value)} />
          <button className="btn-danger" onClick={() => wrap(api.killLeader(topic, partition), "")}>Kill partition leader</button>
        </div>
        <button className="btn-danger" onClick={() => wrap(api.killControllerLeader(), "")}>Kill Raft leader (controller)</button>
        <p className="text-xs text-slate-500">
          Watch the Cluster tab: after the 3 s session timeout the controller reserves a new epoch, fences the
          surviving replicas, picks the most up-to-date one and installs it. The producer retries meanwhile.
        </p>
        {msg && <div className="font-mono text-xs text-slate-300">{msg}</div>}
      </div>
    </div>
  );
}

const SCENARIOS: { id: string; title: string; text: string }[] = [
  { id: "leader-failure", title: "1 · Leader failure during writes",
    text: "Kill the leader of partition 0 mid-load. Verify every acknowledged record survives at its offset, per-key order holds, replicas converge; report recovery time." },
  { id: "consumer-restart", title: "2 · Consumer restart",
    text: "Consumer A commits half the stream, processes more, then crashes. Consumer B must resume exactly at A's committed offsets; only uncommitted records repeat." },
  { id: "rebalance", title: "3 · Rebalancing",
    text: "Add C1, C2, C3, remove C2 while data flows. Every generation has exactly one owner per partition; a zombie commit is rejected." },
  { id: "double-failure", title: "4 · Double failure (Phase 2)",
    text: "Restart a follower under load, kill the leader the moment it rejoins. Leader-epoch truncation (KIP-101) keeps every acknowledged record." },
];

export function ScenariosPanel({ runs, refresh }: { runs: ScenarioRun[]; refresh: () => void }) {
  const [err, setErr] = useState("");
  const running = runs.some((r) => r.status === "running");
  return (
    <div className="space-y-4">
      <div className="grid gap-4 md:grid-cols-2 xl:grid-cols-4">
        {SCENARIOS.map((s) => (
          <div key={s.id} className="card flex flex-col">
            <div className="font-semibold text-slate-100">{s.title}</div>
            <p className="mt-1 flex-1 text-sm text-slate-400">{s.text}</p>
            <button className="btn-primary mt-3" disabled={running}
              onClick={() => api.runScenario(s.id).then(refresh).catch((e: Error) => setErr(e.message))}>
              Run
            </button>
          </div>
        ))}
      </div>
      {err && <div className="text-sm text-rose-400">{err}</div>}
      {[...runs].reverse().map((r) => (
        <div key={r.id} className="card">
          <div className="mb-2 flex items-center justify-between">
            <div className="font-semibold text-slate-100">#{r.id} {r.name}</div>
            <span className={`pill ${r.status === "passed" ? "bg-emerald-500/20 text-emerald-300"
              : r.status === "running" ? "bg-amber-500/20 text-amber-300" : "bg-rose-500/20 text-rose-300"}`}>
              {r.status.toUpperCase()}
            </span>
          </div>
          {r.report && (
            <div className="grid gap-3 lg:grid-cols-2">
              <div className="space-y-1">
                {r.report.checks.map((c) => (
                  <div key={c.name} className="text-sm">
                    <span className={c.passed ? "text-emerald-400" : "text-rose-400"}>{c.passed ? "✔" : "✘"}</span>{" "}
                    <span className="text-slate-200">{c.name}</span>
                    {c.detail && <span className="text-slate-500"> · {c.detail}</span>}
                  </div>
                ))}
                <div className="mt-2 flex flex-wrap gap-2">
                  {Object.entries(r.report.metrics).map(([k, v]) => (
                    <span key={k} className="pill bg-slate-800 font-mono text-slate-300">{k}: {v}</span>
                  ))}
                </div>
              </div>
              <pre className="max-h-64 overflow-auto rounded bg-slate-950 p-2 text-[11px] text-slate-400">{r.report.steps.join("\n")}</pre>
            </div>
          )}
        </div>
      ))}
    </div>
  );
}
