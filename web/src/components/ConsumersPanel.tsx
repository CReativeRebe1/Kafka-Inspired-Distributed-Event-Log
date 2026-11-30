import { useState } from "react";
import { api } from "../lib/api";
import type { ManagedConsumer, Snapshot } from "../lib/types";

export function ConsumersPanel({ snap, consumers }: { snap: Snapshot; consumers: ManagedConsumer[] }) {
  const topics = Object.keys(snap.topics);
  const [group, setGroup] = useState("billing");
  const [topic, setTopic] = useState(topics[0] ?? "");
  const [err, setErr] = useState("");
  const wrap = (p: Promise<unknown>) => p.then(() => setErr("")).catch((e: Error) => setErr(e.message));

  return (
    <div className="space-y-4">
      <div className="card flex flex-wrap items-end gap-3 text-sm">
        <label className="text-slate-400">group<input className="input mt-1 block" value={group} onChange={(e) => setGroup(e.target.value)} /></label>
        <label className="text-slate-400">topic
          <select className="input mt-1 block" value={topic} onChange={(e) => setTopic(e.target.value)}>
            {topics.map((t) => <option key={t}>{t}</option>)}
          </select>
        </label>
        <button className="btn-primary" onClick={() => wrap(api.addConsumer(group, topic))}>+ Add consumer</button>
        <p className="text-xs text-slate-500">Each poll is processed and then committed (at-least-once). <b>Crash</b> stops heartbeats without leaving, so the coordinator times the member out after 6 s and its partitions move.</p>
        {err && <span className="text-rose-400">{err}</span>}
      </div>

      <div className="grid gap-4 lg:grid-cols-3">
        {consumers.map((c) => (
          <div key={c.id} className="card">
            <div className="mb-2 flex items-center justify-between">
              <div>
                <div className="font-semibold text-slate-100">{c.name}</div>
                <div className="text-xs text-slate-500">{c.group} · gen {c.generation} · {c.state}</div>
              </div>
              <div className="flex gap-1">
                <button className="btn-ghost" onClick={() => wrap(api.stopConsumer(c.id))}>Leave</button>
                <button className="btn-danger" onClick={() => wrap(api.crashConsumer(c.id))}>Crash</button>
              </div>
            </div>
            <div className="mb-2 flex flex-wrap gap-1">
              {c.assignment.length ? c.assignment.map((a) => (
                <span key={a} className="pill bg-indigo-500/20 font-mono text-indigo-200">{a}</span>
              )) : <span className="text-xs text-slate-500">no partitions</span>}
            </div>
            <table className="mb-2 w-full font-mono text-xs text-slate-300">
              <thead className="text-slate-500"><tr><td>partition</td><td className="text-right">position</td><td className="text-right">committed</td></tr></thead>
              <tbody>
                {c.assignment.map((a) => (
                  <tr key={a}><td>{a}</td><td className="text-right">{c.positions[a] ?? "-"}</td><td className="text-right">{c.committed[a] ?? "-"}</td></tr>
                ))}
              </tbody>
            </table>
            <div className="text-xs text-slate-400">consumed {c.consumed}</div>
            <div className="mt-1 max-h-32 overflow-auto rounded bg-slate-950 p-2 font-mono text-[11px] text-slate-400">
              {c.recent.map((r, i) => <div key={i}>p{r.p}@{r.o} {r.k} {r.v}</div>)}
            </div>
          </div>
        ))}
      </div>

      <div className="card">
        <div className="card-title">Consumer groups (from the ownership service)</div>
        {snap.groups.length === 0 && <div className="text-sm text-slate-500">no groups</div>}
        {snap.groups.map((g) => (
          <div key={g.group_id} className="mb-3 text-sm">
            <div className="text-slate-200"><b>{g.group_id}</b> · {g.state} · generation {g.generation} · {g.assignor}</div>
            <div className="mt-1 grid gap-1 font-mono text-xs text-slate-400 md:grid-cols-2">
              {g.members.map((m) => <div key={m.member_id}>{m.client_id}: {m.assignment.join(", ") || "-"}</div>)}
            </div>
            <div className="mt-1 font-mono text-xs text-slate-500">
              committed: {Object.entries(g.offsets).map(([k, v]) => `${k}=${v}`).join("  ") || "none"}
            </div>
          </div>
        ))}
      </div>
    </div>
  );
}
