import { useState } from "react";
import { api } from "../lib/api";
import type { LoadInfo, Snapshot } from "../lib/types";

export function ProducePanel({ snap, load }: { snap: Snapshot; load: LoadInfo | null }) {
  const topics = Object.keys(snap.topics);
  const [name, setName] = useState("orders");
  const [parts, setParts] = useState(4);
  const [rf, setRf] = useState(3);
  const [topic, setTopic] = useState(topics[0] ?? "orders");
  const [key, setKey] = useState("user-42");
  const [value, setValue] = useState("hello");
  const [count, setCount] = useState(1);
  const [rate, setRate] = useState(300);
  const [out, setOut] = useState<string>("");
  const [busy, setBusy] = useState(false);

  const run = async (fn: () => Promise<unknown>, fmt?: (r: unknown) => string) => {
    setBusy(true);
    try {
      const r = await fn();
      setOut(fmt ? fmt(r) : "ok");
    } catch (e) {
      setOut(`error: ${(e as Error).message}`);
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="grid gap-4 lg:grid-cols-3">
      <div className="card">
        <div className="card-title">Create topic</div>
        <div className="space-y-2 text-sm">
          <input className="input w-full" value={name} onChange={(e) => setName(e.target.value)} placeholder="topic name" />
          <div className="flex gap-2">
            <label className="flex-1 text-slate-400">partitions<input className="input mt-1 w-full" type="number" value={parts} onChange={(e) => setParts(+e.target.value)} /></label>
            <label className="flex-1 text-slate-400">replication<input className="input mt-1 w-full" type="number" value={rf} onChange={(e) => setRf(+e.target.value)} /></label>
          </div>
          <button className="btn-primary w-full" disabled={busy} onClick={() => run(() => api.createTopic(name, parts, rf), () => `created ${name}`)}>Create</button>
        </div>
      </div>

      <div className="card">
        <div className="card-title">Produce (acks = majority)</div>
        <div className="space-y-2 text-sm">
          <select className="input w-full" value={topic} onChange={(e) => setTopic(e.target.value)}>
            {topics.map((t) => <option key={t}>{t}</option>)}
          </select>
          <input className="input w-full" value={key} onChange={(e) => setKey(e.target.value)} placeholder="key (empty = round-robin)" />
          <input className="input w-full" value={value} onChange={(e) => setValue(e.target.value)} placeholder="value" />
          <label className="block text-slate-400">count<input className="input mt-1 w-full" type="number" value={count} onChange={(e) => setCount(+e.target.value)} /></label>
          <button className="btn-primary w-full" disabled={busy}
            onClick={() => run(() => api.produce(topic, value, key || null, count), (r) => {
              const x = r as Awaited<ReturnType<typeof api.produce>>;
              const first = x.results.slice(0, 5).map((m) => `p${m.partition}@${m.offset}`).join(", ");
              return `${x.committed} committed, ${x.failed} failed in ${x.ms.toFixed(0)} ms → ${first}${x.results.length > 5 ? " …" : ""}${x.errors.length ? " | " + x.errors[0] : ""}`;
            })}>Send</button>
          <p className="text-xs text-slate-500">Same key → same partition → ordered. The ack returns only after 2 of 3 replicas stored the record.</p>
        </div>
      </div>

      <div className="card">
        <div className="card-title">Load generator</div>
        <div className="space-y-2 text-sm">
          <label className="block text-slate-400">records / second<input className="input mt-1 w-full" type="number" value={rate} onChange={(e) => setRate(+e.target.value)} /></label>
          <div className="flex gap-2">
            <button className="btn-primary flex-1" disabled={busy} onClick={() => run(() => api.startLoad(topic, rate, 8), () => `load started on ${topic}`)}>Start</button>
            <button className="btn-ghost flex-1" disabled={busy || !load} onClick={() => run(api.stopLoad, () => "load stopped")}>Stop</button>
          </div>
          {load && (
            <div className="rounded-md bg-slate-950 p-2 font-mono text-xs text-slate-300">
              {load.topic} @ {load.rate}/s<br />sent {load.sent} · acked {load.acked} · <span className={load.failed ? "text-rose-400" : ""}>failed {load.failed}</span>
              <br />in flight {load.sent - load.acked - load.failed}
            </div>
          )}
        </div>
      </div>
      {out && <div className="card col-span-full font-mono text-xs text-slate-300">{out}</div>}
    </div>
  );
}
