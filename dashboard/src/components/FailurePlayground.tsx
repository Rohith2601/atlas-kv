import React, { useState } from 'react';
import { ClusterNode } from '../types';
import {
  killNode,
  restartNode,
  partitionNode,
  healNetwork,
  setLatency,
  setDropRate,
} from '../api';

interface FailurePlaygroundProps {
  nodes: ClusterNode[];
  leaderId: string;
  onRefresh: () => void;
}

export const FailurePlayground: React.FC<FailurePlaygroundProps> = ({
  nodes = [],
  leaderId = '',
  onRefresh,
}) => {
  const safeNodes = Array.isArray(nodes) ? nodes : [];
  const [selectedNode, setSelectedNode] = useState(safeNodes[0]?.node_id || 'node1');
  const [latencyInput, setLatencyInput] = useState(50);
  const [dropRateInput, setDropRateInput] = useState(0.2);
  const [loading, setLoading] = useState(false);
  const [logs, setLogs] = useState<string[]>([
    'Failure simulator initialized. Controls interact with real consensus transports.',
  ]);

  const addLog = (msg: string) => {
    setLogs((prev) => [`[${new Date().toLocaleTimeString()}] ${msg}`, ...prev.slice(0, 15)]);
  };

  const handleKillLeader = async () => {
    if (!leaderId) {
      alert('No active leader to terminate.');
      return;
    }
    setLoading(true);
    addLog(`Initiating kill command on current LEADER: ${leaderId}`);
    try {
      await killNode(leaderId);
      addLog(`Leader ${leaderId} successfully paused (simulated node crash).`);
      addLog('Consensus timeout active: followers should start election after 300-500ms...');
      setTimeout(onRefresh, 700);
      setTimeout(onRefresh, 1500);
    } catch (err: any) {
      addLog(`Kill leader failed: ${err.message}`);
    } finally {
      setLoading(false);
    }
  };

  const handleKillNode = async (nodeId: string) => {
    setLoading(true);
    addLog(`Killing node: ${nodeId}`);
    try {
      await killNode(nodeId);
      addLog(`Node ${nodeId} has been paused (crashed).`);
      setTimeout(onRefresh, 500);
    } catch (err: any) {
      addLog(`Kill node failed: ${err.message}`);
    } finally {
      setLoading(false);
    }
  };

  const handleRestartNode = async (nodeId: string) => {
    setLoading(true);
    addLog(`Restarting node: ${nodeId}`);
    try {
      await restartNode(nodeId);
      addLog(`Node ${nodeId} restarted! Replaying log from disk WAL...`);
      addLog(`Leader replicating missing log entries to catch up follower...`);
      setTimeout(onRefresh, 600);
      setTimeout(onRefresh, 1500);
    } catch (err: any) {
      addLog(`Restart node failed: ${err.message}`);
    } finally {
      setLoading(false);
    }
  };

  const handlePartitionNode = async (nodeId: string) => {
    setLoading(true);
    // Block all other nodes
    const otherNodes = nodes.filter((n) => n.node_id !== nodeId).map((n) => n.node_id);
    addLog(`Isolating node ${nodeId} from peers: ${otherNodes.join(', ')}`);
    try {
      await partitionNode(nodeId, otherNodes);
      addLog(`Network partition applied: ${nodeId} isolated.`);
      setTimeout(onRefresh, 600);
    } catch (err: any) {
      addLog(`Partition failed: ${err.message}`);
    } finally {
      setLoading(false);
    }
  };

  const handleHeal = async () => {
    setLoading(true);
    addLog('Healing all network partitions and resetting fault parameters...');
    try {
      await healNetwork();
      for (const n of nodes) {
        await healNetwork(n.node_id).catch(() => {});
      }
      addLog('All network partitions healed. Full mesh connectivity restored.');
      setTimeout(onRefresh, 600);
      setTimeout(onRefresh, 1500);
    } catch (err: any) {
      addLog(`Heal failed: ${err.message}`);
    } finally {
      setLoading(false);
    }
  };

  const handleInjectLatency = async () => {
    setLoading(true);
    addLog(`Injecting ${latencyInput}ms artificial network latency on ${selectedNode}...`);
    try {
      await setLatency(latencyInput, selectedNode);
      addLog(`Added ${latencyInput}ms network latency to ${selectedNode}.`);
    } catch (err: any) {
      addLog(`Latency injection failed: ${err.message}`);
    } finally {
      setLoading(false);
    }
  };

  const handleInjectDrop = async () => {
    setLoading(true);
    addLog(`Injecting ${(dropRateInput * 100).toFixed(0)}% packet drop rate on ${selectedNode}...`);
    try {
      await setDropRate(dropRateInput, selectedNode);
      addLog(`Drop rate set to ${(dropRateInput * 100).toFixed(0)}% on ${selectedNode}.`);
    } catch (err: any) {
      addLog(`Drop injection failed: ${err.message}`);
    } finally {
      setLoading(false);
    }
  };

  return (
    <div>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'flex-start', marginBottom: '24px' }}>
        <div>
          <h2 style={{ fontSize: '24px', fontWeight: 800, marginBottom: '6px' }}>Failure Injection & Chaos Playground</h2>
          <p style={{ color: 'var(--text-secondary)', fontSize: '14px' }}>
            Safely test Raft leader election, failover, network partitions, and follower recovery under chaos.
          </p>
        </div>
        <button className="btn btn-secondary" onClick={handleHeal} style={{ borderColor: 'var(--emerald)', color: 'var(--emerald)' }}>
          Heal All Partitions
        </button>
      </div>

      {/* Cluster State Quick View */}
      <div className="card" style={{ marginBottom: '24px' }}>
        <h3 style={{ fontSize: '15px', fontWeight: 700, marginBottom: '14px' }}>Cluster Node Controls</h3>
        <div style={{ display: 'grid', gridTemplateColumns: `repeat(${Math.max(safeNodes.length, 3)}, 1fr)`, gap: '16px' }}>
          {safeNodes.map((node) => {
            const isDown = node.state === 'DOWN' || !node.healthy;
            const isLeader = node.state === 'Leader';
            return (
              <div
                key={node.node_id}
                style={{
                  padding: '16px',
                  borderRadius: '8px',
                  background: 'rgba(8, 12, 20, 0.6)',
                  border: `1px solid ${isLeader ? 'var(--cyan)' : isDown ? 'var(--rose)' : 'var(--border-subtle)'}`,
                  display: 'flex',
                  flexDirection: 'column',
                  gap: '10px',
                }}
              >
                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                  <span className="mono" style={{ fontWeight: 800 }}>{node.node_id}</span>
                  <span className={`badge ${isLeader ? 'badge-leader' : isDown ? 'badge-down' : 'badge-follower'}`}>
                    {node.state}
                  </span>
                </div>

                <div style={{ fontSize: '12px', color: 'var(--text-muted)' }}>
                  Term: <b className="mono" style={{ color: '#fff' }}>{node.term}</b> • Commit: <b className="mono" style={{ color: '#fff' }}>{node.commit_index}</b>
                </div>

                <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: '6px', marginTop: '6px' }}>
                  {isDown ? (
                    <button
                      className="btn btn-primary"
                      style={{ padding: '6px 10px', fontSize: '11px', gridColumn: 'span 2' }}
                      disabled={loading}
                      onClick={() => handleRestartNode(node.node_id)}
                    >
                      Restart Node
                    </button>
                  ) : (
                    <>
                      <button
                        className="btn btn-danger"
                        style={{ padding: '6px 8px', fontSize: '11px' }}
                        disabled={loading}
                        onClick={() => handleKillNode(node.node_id)}
                      >
                        Kill
                      </button>
                      <button
                        className="btn btn-secondary"
                        style={{ padding: '6px 8px', fontSize: '11px' }}
                        disabled={loading}
                        onClick={() => handlePartitionNode(node.node_id)}
                      >
                        Partition
                      </button>
                    </>
                  )}
                </div>
              </div>
            );
          })}
        </div>
      </div>

      <div className="grid-2">
        {/* Chaos Action Buttons */}
        <div className="card">
          <h3 style={{ fontSize: '16px', fontWeight: 700, marginBottom: '14px' }}>Chaos Injection Actions</h3>

          <div style={{ display: 'flex', flexDirection: 'column', gap: '14px' }}>
            {/* Kill Leader Action */}
            <div style={{ padding: '14px', background: 'rgba(244, 63, 94, 0.08)', borderRadius: '8px', border: '1px solid rgba(244, 63, 94, 0.25)' }}>
              <div style={{ fontWeight: 700, fontSize: '14px', color: 'var(--rose)', marginBottom: '4px' }}>
                Leader Failover Demonstration
              </div>
              <p style={{ fontSize: '12.5px', color: 'var(--text-secondary)', marginBottom: '10px' }}>
                Terminates the active leader ({leaderId || 'None'}). Followers will detect heartbeat loss, trigger election timeouts, increment term, and elect a new leader.
              </p>
              <button
                className="btn btn-danger"
                disabled={loading || !leaderId}
                onClick={handleKillLeader}
              >
                Kill Current Leader ({leaderId || 'None'})
              </button>
            </div>

            {/* Network Degradations */}
            <div style={{ padding: '14px', background: 'rgba(8, 12, 20, 0.6)', borderRadius: '8px', border: '1px solid var(--border-subtle)' }}>
              <div style={{ fontWeight: 700, fontSize: '14px', marginBottom: '8px' }}>
                Network Fault Simulation
              </div>

              <div style={{ marginBottom: '12px' }}>
                <label style={{ fontSize: '12px', color: 'var(--text-muted)', display: 'block', marginBottom: '4px' }}>
                  Target Node:
                </label>
                <select
                  className="select mono"
                  value={selectedNode}
                  onChange={(e) => setSelectedNode(e.target.value)}
                >
                  {nodes.map((n) => (
                    <option key={n.node_id} value={n.node_id}>
                      {n.node_id} ({n.state})
                    </option>
                  ))}
                </select>
              </div>

              <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: '10px', marginBottom: '10px' }}>
                <div>
                  <label style={{ fontSize: '12px', color: 'var(--text-muted)', display: 'block', marginBottom: '4px' }}>
                    Latency (ms):
                  </label>
                  <input
                    type="number"
                    className="input mono"
                    value={latencyInput}
                    onChange={(e) => setLatencyInput(parseInt(e.target.value, 10) || 0)}
                  />
                </div>
                <div>
                  <label style={{ fontSize: '12px', color: 'var(--text-muted)', display: 'block', marginBottom: '4px' }}>
                    Drop Rate (0.0 - 1.0):
                  </label>
                  <input
                    type="number"
                    step="0.05"
                    min="0"
                    max="1"
                    className="input mono"
                    value={dropRateInput}
                    onChange={(e) => setDropRateInput(parseFloat(e.target.value) || 0)}
                  />
                </div>
              </div>

              <div style={{ display: 'flex', gap: '8px' }}>
                <button
                  className="btn btn-secondary"
                  disabled={loading}
                  onClick={handleInjectLatency}
                  style={{ flex: 1 }}
                >
                  Add Latency
                </button>
                <button
                  className="btn btn-secondary"
                  disabled={loading}
                  onClick={handleInjectDrop}
                  style={{ flex: 1 }}
                >
                  Drop Packets
                </button>
              </div>
            </div>
          </div>
        </div>

        {/* Live Simulator Console Output */}
        <div className="card" style={{ display: 'flex', flexDirection: 'column' }}>
          <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '12px' }}>
            <h3 style={{ fontSize: '16px', fontWeight: 700 }}>Simulator Event Console</h3>
            <button
              className="btn btn-secondary"
              onClick={() => setLogs(['Console cleared.'])}
              style={{ fontSize: '11px', padding: '4px 8px' }}
            >
              Clear
            </button>
          </div>

          <div
            className="mono"
            style={{
              flex: 1,
              background: '#04070d',
              borderRadius: '8px',
              border: '1px solid #141d2d',
              padding: '12px',
              fontSize: '12px',
              lineHeight: '1.6',
              maxHeight: '440px',
              overflowY: 'auto',
              color: '#86efac',
            }}
          >
            {logs.map((log, i) => (
              <div key={i} style={{ borderBottom: '1px solid rgba(255,255,255,0.03)', padding: '2px 0' }}>
                {log}
              </div>
            ))}
          </div>

          <div style={{ marginTop: '12px', fontSize: '12px', color: 'var(--text-muted)' }}>
            Tip: Open browser developer console or server terminal logs to watch consensus AppendEntries and RequestVote RPC exchanges.
          </div>
        </div>
      </div>
    </div>
  );
};
