import { CartesianGrid, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import type { ClusterEvent, MetricPoint } from "../lib/types";

const kindColor: Record<string, string> = {
  good: "text-emerald-400", bad: "text-rose-400", warn: "text-amber-300", info: "text-slate-300",
};

export function Timeline({ events }: { events: ClusterEvent[] }) {
  return (
    <div className="card h-full">
      <div className="card-title">Event timeline</div>
      <div className="max-h-[420px] space-y-1 overflow-auto font-mono text-xs">
        {events.length === 0 && <div className="text-slate-500">nothing yet</div>}
        {events.map((e, i) => (
          <div key={i} className="flex gap-2">
            <span className="shrink-0 text-slate-500">{new Date(e.t * 1000).toLocaleTimeString()}</span>
            <span className={kindColor[e.kind] ?? "text-slate-300"}>{e.msg}</span>
          </div>
        ))}
      </div>
    </div>
  );
}

export function ThroughputChart({ metrics }: { metrics: MetricPoint[] }) {
  const data = metrics.map((m) => ({
    t: new Date(m.t * 1000).toLocaleTimeString(),
    produced: Math.round(m.produce_rate),
    consumed: Math.round(m.consume_rate),
  }));
  return (
    <div className="card">
      <div className="card-title">Throughput through the gateway (records / s)</div>
      <div className="h-56">
        <ResponsiveContainer width="100%" height="100%">
          <LineChart data={data} margin={{ left: 0, right: 8, top: 4, bottom: 0 }}>
            <CartesianGrid stroke="#1e293b" />
            <XAxis dataKey="t" tick={{ fill: "#64748b", fontSize: 10 }} minTickGap={40} />
            <YAxis tick={{ fill: "#64748b", fontSize: 10 }} width={40} />
            <Tooltip contentStyle={{ background: "#0f172a", border: "1px solid #334155", fontSize: 12 }} />
            <Legend wrapperStyle={{ fontSize: 12 }} />
            <Line type="monotone" dataKey="produced" stroke="#818cf8" dot={false} isAnimationActive={false} />
            <Line type="monotone" dataKey="consumed" stroke="#34d399" dot={false} isAnimationActive={false} />
          </LineChart>
        </ResponsiveContainer>
      </div>
      <p className="mt-1 text-xs text-slate-500">A dip to 0 after killing a leader is the recovery window (≈ session timeout + election).</p>
    </div>
  );
}
