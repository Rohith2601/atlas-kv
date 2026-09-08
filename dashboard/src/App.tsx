import React, { useState, useEffect, useCallback } from 'react';
import { Sidebar } from './components/Sidebar';
import { Overview } from './components/Overview';
import { ConfigManager } from './components/ConfigManager';
import { FeatureFlags } from './components/FeatureFlags';
import { RaftTimeline } from './components/RaftTimeline';
import { AuditLog } from './components/AuditLog';
import { FailurePlayground } from './components/FailurePlayground';
import { AtlasMart } from './components/AtlasMart';
import {
  fetchCluster,
  fetchConfig,
  fetchFlags,
  fetchAudit,
  fetchOperations,
  subscribeEvents,
} from './api';
import { ClusterNode, FeatureFlag, AuditRecord, OperationTrace } from './types';

export const App: React.FC = () => {
  const [activeTab, setActiveTab] = useState('overview');
  const [nodes, setNodes] = useState<ClusterNode[]>([]);
  const [leaderId, setLeaderId] = useState('');
  const [configs, setConfigs] = useState<Record<string, string>>({});
  const [flags, setFlags] = useState<FeatureFlag[]>([]);
  const [audit, setAudit] = useState<AuditRecord[]>([]);
  const [operations, setOperations] = useState<OperationTrace[]>([]);
  const [lastRevision, setLastRevision] = useState<number>(0);
  const [wsConnected, setWsConnected] = useState(false);

  const loadClusterData = useCallback(async () => {
    try {
      const cluster = await fetchCluster();
      setNodes(cluster.nodes || []);
      setLeaderId(cluster.leader_id || '');
    } catch {}
  }, []);

  const loadConfigData = useCallback(async () => {
    try {
      const [cfg, flg, aud, ops] = await Promise.all([
        fetchConfig(''),
        fetchFlags(),
        fetchAudit(),
        fetchOperations(),
      ]);
      setConfigs(cfg || {});
      setFlags(Array.isArray(flg) ? flg : []);
      setAudit(Array.isArray(aud) ? aud : []);
      const safeOps = Array.isArray(ops) ? ops : [];
      setOperations(safeOps);
      if (safeOps.length > 0 && safeOps[0]?.log_index) {
        setLastRevision(safeOps[0].log_index);
      }
    } catch {}
  }, []);

  const refreshAll = useCallback(() => {
    loadClusterData();
    loadConfigData();
  }, [loadClusterData, loadConfigData]);

  useEffect(() => {
    refreshAll();

    // Setup live WebSocket subscriptions
    const unsubscribe = subscribeEvents((msg) => {
      setWsConnected(true);
      if (msg.type === 'event' && msg.data) {
        if (msg.data.revision) {
          setLastRevision(msg.data.revision);
        }
        loadConfigData();
        loadClusterData();
      } else if (msg.type === 'connected') {
        if (msg.operations) {
          setOperations(msg.operations);
        }
      }
    });

    // Fallback heartbeat poll every 3 seconds
    const interval = setInterval(loadClusterData, 3000);

    return () => {
      unsubscribe();
      clearInterval(interval);
    };
  }, [refreshAll, loadClusterData, loadConfigData]);

  const healthyNodesCount = nodes.filter((n) => n.healthy && n.state !== 'DOWN').length;

  return (
    <div className="app-shell">
      <Sidebar
        activeTab={activeTab}
        setActiveTab={setActiveTab}
        healthyNodes={healthyNodesCount}
        totalNodes={nodes.length || 3}
        leaderId={leaderId}
      />

      <div className="main-content">
        {/* Header Topbar */}
        <header className="topbar">
          <div className="topbar-title">
            <span style={{ fontSize: '14px', color: 'var(--text-muted)', fontWeight: 600 }}>Atlas Control /</span>
            <h1>
              {activeTab === 'overview' && 'Cluster Overview'}
              {activeTab === 'config' && 'Configuration Management'}
              {activeTab === 'flags' && 'Feature Flags'}
              {activeTab === 'operations' && 'Raft Operation Timeline'}
              {activeTab === 'audit' && 'Consensus Audit Ledger'}
              {activeTab === 'playground' && 'Failure Injection Playground'}
              {activeTab === 'store' && 'AtlasMart E-Commerce Store'}
            </h1>
          </div>

          <div style={{ display: 'flex', alignItems: 'center', gap: '16px' }}>
            {/* Live WebSocket Status Indicator */}
            <div style={{ display: 'flex', alignItems: 'center', gap: '6px', fontSize: '12px' }}>
              <span
                style={{
                  width: '8px',
                  height: '8px',
                  borderRadius: '50%',
                  background: wsConnected ? 'var(--emerald)' : 'var(--amber)',
                  boxShadow: wsConnected ? '0 0 8px var(--emerald)' : 'none',
                }}
              />
              <span style={{ color: 'var(--text-secondary)', fontWeight: 500 }}>
                {wsConnected ? 'Live Raft Stream Connected' : 'Connecting to Stream...'}
              </span>
            </div>

            {/* Quick Demo Store Switcher */}
            <button
              className={`btn ${activeTab === 'store' ? 'btn-primary' : 'btn-secondary'}`}
              style={{ fontSize: '12.5px', padding: '6px 14px' }}
              onClick={() => setActiveTab(activeTab === 'store' ? 'overview' : 'store')}
            >
              {activeTab === 'store' ? '← Back to Control Plane' : 'View AtlasMart Store ↗'}
            </button>
          </div>
        </header>

        {/* Tab Content Router */}
        <main className="content-container">
          {activeTab === 'overview' && (
            <Overview
              nodes={nodes}
              leaderId={leaderId}
              keysCount={Object.keys(configs).length}
              audit={audit}
            />
          )}

          {activeTab === 'config' && (
            <ConfigManager
              configs={configs}
              onRefresh={loadConfigData}
              onWriteOccurred={loadClusterData}
            />
          )}

          {activeTab === 'flags' && (
            <FeatureFlags
              flags={flags}
              onRefresh={loadConfigData}
              onWriteOccurred={loadClusterData}
            />
          )}

          {activeTab === 'operations' && (
            <RaftTimeline
              operations={operations}
              onRefresh={loadConfigData}
            />
          )}

          {activeTab === 'audit' && (
            <AuditLog
              audit={audit}
              onRefresh={loadConfigData}
            />
          )}

          {activeTab === 'playground' && (
            <FailurePlayground
              nodes={nodes}
              leaderId={leaderId}
              onRefresh={loadClusterData}
            />
          )}

          {activeTab === 'store' && (
            <AtlasMart
              configs={configs}
              flags={flags}
              lastRevision={lastRevision}
            />
          )}
        </main>
      </div>
    </div>
  );
};
