import { ClusterResponse, FeatureFlag, AuditRecord, OperationTrace, SimulatorStatus } from './types';

const API_BASE = '/api';

export async function fetchCluster(): Promise<ClusterResponse> {
  const res = await fetch(`${API_BASE}/cluster`);
  if (!res.ok) throw new Error(`HTTP ${res.status}: Failed to fetch cluster`);
  const data = await res.json();
  return {
    nodes: Array.isArray(data?.nodes) ? data.nodes : [],
    leader_id: data?.leader_id || '',
    updated_at: data?.updated_at || '',
  };
}

export async function fetchConfig(prefix = ''): Promise<Record<string, string>> {
  const res = await fetch(`${API_BASE}/config?prefix=${encodeURIComponent(prefix)}`);
  if (!res.ok) throw new Error(`HTTP ${res.status}: Failed to fetch config`);
  const data = await res.json();
  return (data && typeof data.values === 'object' && data.values !== null) ? data.values : {};
}

export async function putConfig(key: string, value: string, ttlSeconds?: number): Promise<any> {
  const body: any = { value };
  if (ttlSeconds && ttlSeconds > 0) body.ttl_seconds = ttlSeconds;
  const res = await fetch(`${API_BASE}/config/${encodeURIComponent(key)}`, {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  if (!res.ok) {
    const err = await res.json().catch(() => ({ error: res.statusText }));
    throw new Error(err.error || `HTTP ${res.status}`);
  }
  return res.json();
}

export async function deleteConfig(key: string): Promise<any> {
  const res = await fetch(`${API_BASE}/config/${encodeURIComponent(key)}`, {
    method: 'DELETE',
  });
  if (!res.ok) {
    const err = await res.json().catch(() => ({ error: res.statusText }));
    throw new Error(err.error || `HTTP ${res.status}`);
  }
  return res.json();
}

export async function fetchFlags(): Promise<FeatureFlag[]> {
  const res = await fetch(`${API_BASE}/features`);
  if (!res.ok) throw new Error(`HTTP ${res.status}: Failed to fetch flags`);
  const data = await res.json();
  return Array.isArray(data) ? data : [];
}

export async function putFlag(flag: { key: string; enabled: boolean; rollout_percentage?: number; description?: string }): Promise<FeatureFlag> {
  const res = await fetch(`${API_BASE}/features/${encodeURIComponent(flag.key)}`, {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      enabled: flag.enabled,
      rollout_percentage: flag.rollout_percentage ?? 100,
      description: flag.description ?? '',
    }),
  });
  if (!res.ok) {
    const err = await res.json().catch(() => ({ error: res.statusText }));
    throw new Error(err.error || `HTTP ${res.status}`);
  }
  return res.json();
}

export async function fetchAudit(): Promise<AuditRecord[]> {
  const res = await fetch(`${API_BASE}/audit`);
  if (!res.ok) throw new Error(`HTTP ${res.status}: Failed to fetch audit`);
  const data = await res.json();
  return Array.isArray(data) ? data : [];
}

export async function fetchOperations(): Promise<OperationTrace[]> {
  const res = await fetch(`${API_BASE}/raft/operations`);
  if (!res.ok) throw new Error(`HTTP ${res.status}: Failed to fetch operations`);
  const data = await res.json();
  return Array.isArray(data) ? data : [];
}

export async function fetchSimulatorStatus(): Promise<SimulatorStatus> {
  const res = await fetch(`${API_BASE}/simulator/status`);
  if (!res.ok) throw new Error(`HTTP ${res.status}: Failed to fetch simulator status`);
  return res.json();
}

export async function killNode(id?: string): Promise<any> {
  const url = id ? `${API_BASE}/simulator/node/kill?id=${encodeURIComponent(id)}` : `${API_BASE}/simulator/node/kill`;
  const res = await fetch(url, { method: 'POST' });
  return res.json();
}

export async function restartNode(id?: string): Promise<any> {
  const url = id ? `${API_BASE}/simulator/node/restart?id=${encodeURIComponent(id)}` : `${API_BASE}/simulator/node/restart`;
  const res = await fetch(url, { method: 'POST' });
  return res.json();
}

export async function partitionNode(id: string, blocked: string[]): Promise<any> {
  const res = await fetch(`${API_BASE}/simulator/partition?id=${encodeURIComponent(id)}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ blocked }),
  });
  return res.json();
}

export async function healNetwork(id?: string): Promise<any> {
  const url = id ? `${API_BASE}/simulator/heal?id=${encodeURIComponent(id)}` : `${API_BASE}/simulator/heal`;
  const res = await fetch(url, { method: 'POST' });
  return res.json();
}

export async function setLatency(ms: number, id?: string): Promise<any> {
  const url = id ? `${API_BASE}/simulator/latency?id=${encodeURIComponent(id)}` : `${API_BASE}/simulator/latency`;
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ latency_ms: ms }),
  });
  return res.json();
}

export async function setDropRate(rate: number, id?: string): Promise<any> {
  const url = id ? `${API_BASE}/simulator/drop?id=${encodeURIComponent(id)}` : `${API_BASE}/simulator/drop`;
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ drop_rate: rate }),
  });
  return res.json();
}

export function subscribeEvents(onMessage: (event: any) => void): () => void {
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  const wsUrl = `${protocol}//${window.location.host}/ws/events`;
  let ws: WebSocket | null = null;
  let timer: any = null;
  let active = true;

  function connect() {
    if (!active) return;
    try {
      ws = new WebSocket(wsUrl);
      ws.onmessage = (e) => {
        try {
          const data = JSON.parse(e.data);
          onMessage(data);
        } catch {}
      };
      ws.onclose = () => {
        if (active) timer = setTimeout(connect, 1500);
      };
      ws.onerror = () => {
        ws?.close();
      };
    } catch {
      if (active) timer = setTimeout(connect, 1500);
    }
  }

  connect();

  return () => {
    active = false;
    clearTimeout(timer);
    if (ws) ws.close();
  };
}
