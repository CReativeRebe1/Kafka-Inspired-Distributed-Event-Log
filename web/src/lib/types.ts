// Shapes returned by the gateway (gateway/app.py). Kept in one place so components agree.

export interface ControllerStatus {
  target: string;
  up: boolean;
  node_id?: number;
  is_leader?: boolean;
  raft_state?: string;
  term?: number;
  commit_index?: number;
  metadata_version?: number;
}

export interface Broker {
  id: number;
  host: string;
  port: number;
  alive: boolean;
  lease_valid: boolean;
  up: boolean;
}

export interface ReplicaState {
  broker: number;
  up: boolean;
  role?: "leader" | "follower" | "offline";
  leader_epoch?: number;
  log_end_offset?: number;
  high_watermark?: number;
  last_epoch?: number;
  followers?: Record<string, number>;
}

export interface PartitionRow {
  partition: number;
  leader: number;
  leader_epoch: number;
  replicas: number[];
  status: "ONLINE" | "ELECTING" | "OFFLINE";
  replica_states: ReplicaState[];
}

export interface GroupMember {
  member_id: string;
  client_id: string;
  assignment: string[];
}

export interface Group {
  group_id: string;
  state: string;
  generation: number;
  assignor: string;
  members: GroupMember[];
  offsets: Record<string, number>;
}

export interface Snapshot {
  t: number;
  controllers: ControllerStatus[];
  brokers: Broker[];
  topics: Record<string, PartitionRow[]>;
  groups: Group[];
  processes: Record<string, boolean>;
  error: string | null;
}

export interface ClusterEvent {
  t: number;
  msg: string;
  kind: "info" | "good" | "bad" | "warn";
}

export interface MetricPoint {
  t: number;
  produce_rate: number;
  consume_rate: number;
}

export interface ManagedConsumer {
  id: number;
  name: string;
  group: string;
  topic: string;
  state: string;
  member_id: string;
  generation: number;
  assignment: string[];
  positions: Record<string, number>;
  committed: Record<string, number>;
  consumed: number;
  recent: { p: number; o: number; k: string; v: string }[];
}

export interface LoadInfo {
  topic: string;
  rate: number;
  keys: number;
  sent: number;
  acked: number;
  failed: number;
}

export interface Check {
  name: string;
  passed: boolean;
  detail: string;
}

export interface ScenarioRun {
  id: number;
  name: string;
  status: "running" | "passed" | "failed" | "error";
  started: number;
  report: {
    steps: string[];
    checks: Check[];
    metrics: Record<string, number>;
    passed?: boolean;
  } | null;
}
