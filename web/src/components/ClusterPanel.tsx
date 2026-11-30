import type { PartitionRow, Snapshot } from "../lib/types";

const dot = (ok: boolean) => (
  <span className={`inline-block h-2.5 w-2.5 rounded-full ${ok ? "bg-emerald-400" : "bg-rose-500"}`} />
);

/** Ownership service (Raft) + broker health. */
export function TopologyPanel({ snap }: { snap: Snapshot }) {
  return (
    <div className="grid gap-4 md:grid-cols-2">
      <div className="card">
        <div className="card-title">Ownership service · Raft (3 nodes)</div>
        <div className="grid grid-cols-3 gap-3">
          {snap.controllers.map((c) => (
            <div key={c.target}
              className={`rounded-lg border p-3 ${c.is_leader ? "border-amber-400/70 bg-amber-400/5"
                : c.up ? "border-slate-700" : "border-rose-700/60 bg-rose-900/10"}`}>
              <div className="flex items-center justify-between text-sm font-semibold text-slate-100">
                <span>controller-{c.node_id ?? c.target.split(":")[1]}</span>{dot(c.up)}
              </div>
              {c.up ? (
                <div className="mt-1 space-y-0.5 text-xs text-slate-400">
                  <div className={c.is_leader ? "font-semibold text-amber-300" : ""}>
                    {c.is_leader ? "★ leader (active)" : c.raft_state}
                  </div>
                  <div>term {c.term} · commit {c.commit_index}</div>
                  <div>metadata v{c.metadata_version}</div>
                </div>
              ) : <div className="mt-1 text-xs text-rose-400">down</div>}
            </div>
          ))}
        </div>
      </div>
      <div className="card">
        <div className="card-title">Brokers</div>
        <div className="grid grid-cols-3 gap-3">
          {snap.brokers.map((b) => (
            <div key={b.id} className={`rounded-lg border p-3 ${b.alive ? "border-slate-700" : "border-rose-700/60 bg-rose-900/10"}`}>
              <div className="flex items-center justify-between text-sm font-semibold text-slate-100">
                <span>broker-{b.id}</span>{dot(b.alive && b.up)}
              </div>
              <div className="mt-1 space-y-0.5 text-xs text-slate-400">
                <div>{b.host}:{b.port}</div>
                <div>{b.alive ? "alive (heartbeating)" : "declared dead"}</div>
                <div className={b.lease_valid ? "text-emerald-400" : "text-rose-400"}>
                  lease {b.lease_valid ? "valid" : "expired"}
                </div>
              </div>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}

const roleStyle: Record<string, string> = {
  leader: "bg-amber-400/20 text-amber-300",
  follower: "bg-sky-400/15 text-sky-300",
  offline: "bg-slate-700 text-slate-300",
};

/** One partition: per-replica log bars showing committed (HW) vs uncommitted (LEO) data. */
function PartitionCard({ topic, p }: { topic: string; p: PartitionRow }) {
  const maxLeo = Math.max(1, ...p.replica_states.map((r) => r.log_end_offset ?? 0));
  return (
    <div className="rounded-lg border border-slate-800 bg-slate-950/60 p-3">
      <div className="mb-2 flex items-center justify-between">
        <div className="font-mono text-sm text-slate-100">{topic}-{p.partition}</div>
        <div className="flex items-center gap-2 text-xs">
          <span className="text-slate-400">epoch <b className="text-slate-100">{p.leader_epoch}</b></span>
          <span className={`pill ${p.status === "ONLINE" ? "bg-emerald-500/15 text-emerald-300" : "bg-rose-500/20 text-rose-300"}`}>
            {p.status}
          </span>
        </div>
      </div>
      <div className="space-y-1.5">
        {p.replica_states.map((r) => {
          const leo = r.log_end_offset ?? 0;
          const hw = r.high_watermark ?? 0;
          return (
            <div key={r.broker} className="flex items-center gap-2 text-xs">
              <span className="w-8 font-mono text-slate-400">b{r.broker}</span>
              <span className={`pill w-16 justify-center ${r.up ? roleStyle[r.role ?? "offline"] : "bg-rose-900/40 text-rose-300"}`}>
                {r.up ? r.role : "down"}
              </span>
              <div className="relative h-3 flex-1 overflow-hidden rounded bg-slate-800">
                {r.up && (
                  <>
                    <div className="absolute inset-y-0 left-0 bg-emerald-500/80" style={{ width: `${(hw / maxLeo) * 100}%` }} />
                    <div className="absolute inset-y-0 bg-[repeating-linear-gradient(45deg,#f59e0b80_0,#f59e0b80_3px,transparent_3px,transparent_6px)]"
                      style={{ left: `${(hw / maxLeo) * 100}%`, width: `${((leo - hw) / maxLeo) * 100}%` }} />
                  </>
                )}
              </div>
              <span className="w-40 whitespace-nowrap text-right font-mono text-[11px] text-slate-400">
                {r.up ? <>HW {hw} · LEO {leo}</> : "—"}
              </span>
            </div>
          );
        })}
      </div>
    </div>
  );
}

export function PartitionsPanel({ snap, filter }: { snap: Snapshot; filter: string }) {
  const topics = Object.entries(snap.topics).filter(([t]) => !filter || t.includes(filter));
  if (!topics.length) return <div className="card text-sm text-slate-400">No topics yet: create one in the Produce tab.</div>;
  return (
    <div className="space-y-4">
      <div className="flex items-center gap-4 text-xs text-slate-400">
        <span className="flex items-center gap-1"><span className="inline-block h-2 w-4 rounded bg-emerald-500/80" /> committed (below HW, readable)</span>
        <span className="flex items-center gap-1"><span className="inline-block h-2 w-4 rounded bg-amber-500/60" /> uncommitted (HW..LEO, invisible to consumers)</span>
      </div>
      {topics.map(([t, parts]) => (
        <div key={t} className="card">
          <div className="card-title">topic {t} · {parts.length} partitions · RF {parts[0]?.replicas.length}</div>
          <div className="grid gap-3 lg:grid-cols-2">
            {parts.map((p) => <PartitionCard key={p.partition} topic={t} p={p} />)}
          </div>
        </div>
      ))}
    </div>
  );
}
