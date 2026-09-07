export interface ClusterNode {
  node_id: string;
  state: 'Leader' | 'Follower' | 'Candidate' | 'DOWN';
  term: number;
  leader_id: string;
  commit_index: number;
  last_applied: number;
  log_length: number;
  replication_lag?: Record<string, number>;
  healthy: boolean;
  heartbeat: boolean;
}

export interface ClusterResponse {
  nodes: ClusterNode[];
  leader_id: string;
  updated_at: string;
}

export interface FeatureFlag {
  key: string;
  enabled: boolean;
  rollout_percentage: number;
  description?: string;
  revision?: number;
}

export interface AuditRecord {
  timestamp: string;
  key: string;
  old_value?: string;
  new_value?: string;
  operation: string;
  term: number;
  log_index: number;
  leader: string;
}

export interface OperationTimelineStep {
  step: number;
  stage: string;
  description: string;
  timestamp: string;
  node_id?: string;
  log_index?: number;
  term?: number;
  details?: string;
}

export interface OperationTrace {
  id: string;
  key?: string;
  op?: string;
  term: number;
  log_index: number;
  leader_id: string;
  start_time: string;
  end_time: string;
  duration_ms: number;
  steps: OperationTimelineStep[];
  success: boolean;
  error?: string;
}

export interface SimulatorStatus {
  node_id: string;
  paused: boolean;
  latency_ms: number;
  drop_rate: number;
  blocked_peers: string[];
}

export interface Product {
  id: string;
  name: string;
  category: string;
  price: number;
  rating: number;
  reviews: number;
  description: string;
  stock: number;
  badge?: string;
  features: string[];
}

export interface CartItem {
  product: Product;
  quantity: number;
}
