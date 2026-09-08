import React, { useState } from 'react';
import { FeatureFlag } from '../types';
import { putFlag } from '../api';

interface FeatureFlagsProps {
  flags: FeatureFlag[];
  onRefresh: () => void;
  onWriteOccurred?: () => void;
}

const DEFAULT_DEMO_FLAGS = [
  { key: 'new_checkout', enabled: true, rollout_percentage: 100, description: 'Display modern multi-step checkout UI in AtlasMart' },
  { key: 'express_payment', enabled: false, rollout_percentage: 100, description: 'Show instant one-click Express Payment button' },
  { key: 'recommendations', enabled: true, rollout_percentage: 100, description: 'Show personalized product recommendations in AtlasMart' },
];

export const FeatureFlags: React.FC<FeatureFlagsProps> = ({
  flags = [],
  onRefresh,
  onWriteOccurred,
}) => {
  const [newKey, setNewKey] = useState('');
  const [newDesc, setNewDesc] = useState('');
  const [newEnabled, setNewEnabled] = useState(true);
  const [newRollout, setNewRollout] = useState(100);
  const [loadingKey, setLoadingKey] = useState<string | null>(null);
  const [notification, setNotification] = useState<string | null>(null);

  // Combine fetched flags with default demo flags if missing
  const safeFlags = Array.isArray(flags) ? flags : [];
  const mergedFlags: FeatureFlag[] = [...safeFlags];
  DEFAULT_DEMO_FLAGS.forEach((df) => {
    if (!mergedFlags.some((f) => f && f.key === df.key)) {
      mergedFlags.push({ ...df });
    }
  });
  mergedFlags.sort((a, b) => (a.key || '').localeCompare(b.key || ''));

  const handleToggle = async (flag: FeatureFlag) => {
    setLoadingKey(flag.key);
    try {
      const updated = await putFlag({
        key: flag.key,
        enabled: !flag.enabled,
        rollout_percentage: flag.rollout_percentage,
        description: flag.description,
      });
      setNotification(`Flag "${flag.key}" set to ${updated.enabled} (Committed log index #${updated.revision || 'committed'})`);
      onRefresh();
      onWriteOccurred?.();
    } catch (err: any) {
      alert(`Toggle failed: ${err.message}`);
    } finally {
      setLoadingKey(null);
    }
  };

  const handleCreate = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!newKey.trim()) return;

    setLoadingKey(newKey);
    try {
      const updated = await putFlag({
        key: newKey.trim(),
        enabled: newEnabled,
        rollout_percentage: newRollout,
        description: newDesc.trim(),
      });
      setNotification(`Flag "${newKey}" created (Revision #${updated.revision || 'committed'})`);
      setNewKey('');
      setNewDesc('');
      setNewRollout(100);
      onRefresh();
      onWriteOccurred?.();
    } catch (err: any) {
      alert(`Failed to create flag: ${err.message}`);
    } finally {
      setLoadingKey(null);
    }
  };

  return (
    <div>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'flex-start', marginBottom: '24px' }}>
        <div>
          <h2 style={{ fontSize: '24px', fontWeight: 800, marginBottom: '6px' }}>Feature Flags Platform</h2>
          <p style={{ color: 'var(--text-secondary)', fontSize: '14px' }}>
            Consensus-backed feature toggles stored in AtlasKV under the <code className="mono">flags/*</code> keyspace.
          </p>
        </div>
        <button className="btn btn-secondary" onClick={onRefresh} style={{ padding: '6px 12px' }}>
          Refresh
        </button>
      </div>

      {notification && (
        <div
          style={{
            padding: '12px 16px',
            borderRadius: '8px',
            marginBottom: '20px',
            fontSize: '13.5px',
            fontWeight: 600,
            background: 'rgba(0, 240, 255, 0.1)',
            border: '1px solid var(--cyan)',
            color: 'var(--cyan)',
          }}
        >
          {notification}
        </div>
      )}

      <div className="grid-2">
        {/* Replicated Flags List */}
        <div className="card">
          <h3 style={{ fontSize: '16px', fontWeight: 700, marginBottom: '16px' }}>
            Active Feature Flags ({mergedFlags.length})
          </h3>

          <div style={{ display: 'flex', flexDirection: 'column', gap: '14px' }}>
            {mergedFlags.map((flag) => {
              const isLoading = loadingKey === flag.key;
              return (
                <div
                  key={flag.key}
                  style={{
                    padding: '16px',
                    borderRadius: '10px',
                    background: 'rgba(8, 12, 20, 0.6)',
                    border: '1px solid var(--border-subtle)',
                    display: 'flex',
                    alignItems: 'center',
                    justifyContent: 'space-between',
                  }}
                >
                  <div>
                    <div style={{ display: 'flex', alignItems: 'center', gap: '10px' }}>
                      <span className="mono" style={{ fontSize: '15px', fontWeight: 800, color: flag.enabled ? 'var(--cyan)' : 'var(--text-muted)' }}>
                        {flag.key}
                      </span>
                      <span
                        className="badge"
                        style={{
                          background: flag.enabled ? 'rgba(16, 185, 129, 0.15)' : 'rgba(255, 255, 255, 0.06)',
                          color: flag.enabled ? 'var(--emerald)' : 'var(--text-muted)',
                          border: `1px solid ${flag.enabled ? 'var(--emerald)' : 'var(--border-subtle)'}`,
                        }}
                      >
                        {flag.enabled ? 'ENABLED' : 'DISABLED'}
                      </span>
                    </div>

                    <div style={{ fontSize: '12.5px', color: 'var(--text-secondary)', marginTop: '4px' }}>
                      {flag.description || 'No description provided.'}
                    </div>

                    <div style={{ display: 'flex', gap: '14px', marginTop: '8px', fontSize: '11px', color: 'var(--text-muted)' }}>
                      <span>Rollout: <b style={{ color: '#fff' }}>{flag.rollout_percentage}%</b></span>
                      {flag.revision && (
                        <span>Log Revision: <b className="mono" style={{ color: 'var(--purple)' }}>#{flag.revision}</b></span>
                      )}
                    </div>
                  </div>

                  {/* Toggle Button */}
                  <button
                    className={`btn ${flag.enabled ? 'btn-primary' : 'btn-secondary'}`}
                    disabled={isLoading}
                    onClick={() => handleToggle(flag)}
                    style={{
                      minWidth: '100px',
                      padding: '8px 14px',
                      fontSize: '12.5px',
                    }}
                  >
                    {isLoading ? 'Voting...' : flag.enabled ? 'Disable' : 'Enable'}
                  </button>
                </div>
              );
            })}
          </div>
        </div>

        {/* Create / Update Flag Form */}
        <div className="card">
          <h3 style={{ fontSize: '16px', fontWeight: 700, marginBottom: '6px' }}>Create New Feature Flag</h3>
          <p style={{ color: 'var(--text-muted)', fontSize: '12.5px', marginBottom: '16px' }}>
            Creates a JSON configuration record replicated via Raft to all cluster nodes.
          </p>

          <form onSubmit={handleCreate} style={{ display: 'flex', flexDirection: 'column', gap: '14px' }}>
            <div>
              <label style={{ display: 'block', fontSize: '12px', fontWeight: 600, color: 'var(--text-secondary)', marginBottom: '6px' }}>
                Flag Key Identifier
              </label>
              <input
                className="input mono"
                required
                placeholder="e.g. express_payment"
                value={newKey}
                onChange={(e) => setNewKey(e.target.value)}
              />
            </div>

            <div>
              <label style={{ display: 'block', fontSize: '12px', fontWeight: 600, color: 'var(--text-secondary)', marginBottom: '6px' }}>
                Description
              </label>
              <input
                className="input"
                placeholder="e.g. Show 1-click Express Payment button in AtlasMart"
                value={newDesc}
                onChange={(e) => setNewDesc(e.target.value)}
              />
            </div>

            <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: '12px' }}>
              <div>
                <label style={{ display: 'block', fontSize: '12px', fontWeight: 600, color: 'var(--text-secondary)', marginBottom: '6px' }}>
                  Initial State
                </label>
                <select
                  className="select"
                  value={newEnabled ? 'true' : 'false'}
                  onChange={(e) => setNewEnabled(e.target.value === 'true')}
                >
                  <option value="true">Enabled (Active)</option>
                  <option value="false">Disabled</option>
                </select>
              </div>

              <div>
                <label style={{ display: 'block', fontSize: '12px', fontWeight: 600, color: 'var(--text-secondary)', marginBottom: '6px' }}>
                  Rollout Percentage (0-100)
                </label>
                <input
                  type="number"
                  min="0"
                  max="100"
                  className="input mono"
                  value={newRollout}
                  onChange={(e) => setNewRollout(parseInt(e.target.value, 10) || 0)}
                />
              </div>
            </div>

            <button type="submit" className="btn btn-primary" disabled={loadingKey === newKey} style={{ marginTop: '8px' }}>
              {loadingKey === newKey ? 'Proposing...' : 'Commit Flag through Raft'}
            </button>
          </form>
        </div>
      </div>
    </div>
  );
};
