import React, { useState } from 'react';
import { putConfig, deleteConfig } from '../api';

interface ConfigManagerProps {
  configs: Record<string, string>;
  onRefresh: () => void;
  onWriteOccurred?: () => void;
}

const DEMO_PRESETS = [
  { key: 'payments/maintenance_mode', defaultValue: 'true', desc: 'Lock payment submission in store' },
  { key: 'payments/payment_timeout', defaultValue: '3', desc: 'Simulated payment gateway timeout (seconds)' },
  { key: 'payments/max_transaction_amount', defaultValue: '2500', desc: 'Maximum allowable checkout order' },
  { key: 'checkout/new_ui', defaultValue: 'true', desc: 'Switch to Modern Multi-step Checkout UI' },
  { key: 'checkout/free_shipping_threshold', defaultValue: '75', desc: 'Free shipping threshold in USD' },
  { key: 'inventory/low_stock_threshold', defaultValue: '5', desc: 'Low stock warning limit' },
  { key: 'recommendations/enabled', defaultValue: 'true', desc: 'Enable product recommendations' },
];

export const ConfigManager: React.FC<ConfigManagerProps> = ({
  configs = {},
  onRefresh,
  onWriteOccurred,
}) => {
  const [search, setSearch] = useState('');
  const [keyInput, setKeyInput] = useState('');
  const [valueInput, setValueInput] = useState('');
  const [ttlInput, setTtlInput] = useState<number | ''>('');
  const [loading, setLoading] = useState(false);
  const [statusMsg, setStatusMsg] = useState<{ type: 'success' | 'error'; text: string } | null>(null);

  // Filter out internal flag keys starting with flags/
  const safeConfigs = (configs && typeof configs === 'object') ? configs : {};
  const configEntries = Object.entries(safeConfigs)
    .filter(([k]) => !k.startsWith('flags/'))
    .filter(([k, v]) => k.toLowerCase().includes(search.toLowerCase()) || (v || '').toLowerCase().includes(search.toLowerCase()))
    .sort(([a], [b]) => a.localeCompare(b));

  const handleSave = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!keyInput.trim()) return;

    setLoading(true);
    setStatusMsg(null);
    try {
      const ttl = typeof ttlInput === 'number' && ttlInput > 0 ? ttlInput : undefined;
      const res = await putConfig(keyInput.trim(), valueInput, ttl);
      setStatusMsg({
        type: 'success',
        text: `Committed via Raft leader! Log Index #${res.revision || 'committed'}.`,
      });
      setKeyInput('');
      setValueInput('');
      setTtlInput('');
      onRefresh();
      onWriteOccurred?.();
    } catch (err: any) {
      setStatusMsg({ type: 'error', text: err.message || 'Write failed' });
    } finally {
      setLoading(false);
    }
  };

  const handleDelete = async (key: string) => {
    if (!window.confirm(`Delete configuration key "${key}" through Raft consensus?`)) return;

    setLoading(true);
    setStatusMsg(null);
    try {
      await deleteConfig(key);
      setStatusMsg({ type: 'success', text: `Key "${key}" deleted across cluster.` });
      onRefresh();
      onWriteOccurred?.();
    } catch (err: any) {
      setStatusMsg({ type: 'error', text: err.message || 'Delete failed' });
    } finally {
      setLoading(false);
    }
  };

  const loadPreset = (preset: typeof DEMO_PRESETS[0]) => {
    setKeyInput(preset.key);
    setValueInput(configs[preset.key] ?? preset.defaultValue);
  };

  return (
    <div>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'flex-start', marginBottom: '24px' }}>
        <div>
          <h2 style={{ fontSize: '24px', fontWeight: 800, marginBottom: '6px' }}>Distributed Configuration</h2>
          <p style={{ color: 'var(--text-secondary)', fontSize: '14px' }}>
            Linearizable configurations stored in AtlasKV and replicated across consensus quorums.
          </p>
        </div>
        <div style={{ display: 'flex', gap: '8px', alignItems: 'center' }}>
          <span className="badge badge-follower" style={{ border: '1px solid var(--border-accent)' }}>
            Linearizable ReadIndex Active
          </span>
          <button className="btn btn-secondary" onClick={onRefresh} style={{ padding: '6px 12px' }}>
            Refresh
          </button>
        </div>
      </div>

      {statusMsg && (
        <div
          style={{
            padding: '12px 16px',
            borderRadius: '8px',
            marginBottom: '20px',
            fontSize: '13.5px',
            fontWeight: 600,
            background: statusMsg.type === 'success' ? 'rgba(16, 185, 129, 0.12)' : 'rgba(244, 63, 94, 0.12)',
            border: `1px solid ${statusMsg.type === 'success' ? 'var(--emerald)' : 'var(--rose)'}`,
            color: statusMsg.type === 'success' ? 'var(--emerald)' : 'var(--rose)',
          }}
        >
          {statusMsg.text}
        </div>
      )}

      {/* Demo Presets Bar */}
      <div className="card" style={{ marginBottom: '20px', padding: '14px 18px' }}>
        <div style={{ fontSize: '12px', fontWeight: 700, textTransform: 'uppercase', color: 'var(--text-muted)', marginBottom: '10px' }}>
          AtlasMart Demo Quick Presets:
        </div>
        <div style={{ display: 'flex', flexWrap: 'wrap', gap: '8px' }}>
          {DEMO_PRESETS.map((p) => (
            <button
              key={p.key}
              onClick={() => loadPreset(p)}
              className="btn btn-secondary"
              style={{ fontSize: '12px', padding: '6px 10px', background: 'rgba(15, 23, 38, 0.9)' }}
              title={p.desc}
            >
              <span className="mono" style={{ color: 'var(--cyan)' }}>{p.key}</span>
            </button>
          ))}
        </div>
      </div>

      <div className="grid-2">
        {/* Replicated Keys Table */}
        <div className="card">
          <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '16px' }}>
            <h3 style={{ fontSize: '16px', fontWeight: 700 }}>Replicated Keys ({configEntries.length})</h3>
            <input
              type="text"
              placeholder="Filter keys..."
              className="input"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              style={{ width: '180px', padding: '6px 10px', fontSize: '12.5px' }}
            />
          </div>

          <div className="table-wrapper" style={{ maxHeight: '480px', overflowY: 'auto' }}>
            <table>
              <thead>
                <tr>
                  <th>Key</th>
                  <th>Value</th>
                  <th style={{ textAlign: 'right' }}>Action</th>
                </tr>
              </thead>
              <tbody>
                {configEntries.length === 0 ? (
                  <tr>
                    <td colSpan={3} style={{ textAlign: 'center', color: 'var(--text-muted)', padding: '24px' }}>
                      No matching configuration keys found.
                    </td>
                  </tr>
                ) : (
                  configEntries.map(([k, v]) => (
                    <tr key={k}>
                      <td className="mono" style={{ fontWeight: 700, color: 'var(--cyan)' }}>
                        {k}
                      </td>
                      <td className="mono" style={{ maxWidth: '240px', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                        {v}
                      </td>
                      <td style={{ textAlign: 'right' }}>
                        <div style={{ display: 'inline-flex', gap: '6px' }}>
                          <button
                            className="btn btn-secondary"
                            onClick={() => {
                              setKeyInput(k);
                              setValueInput(v);
                            }}
                            style={{ padding: '4px 8px', fontSize: '11px' }}
                          >
                            Edit
                          </button>
                          <button
                            className="btn btn-danger"
                            onClick={() => handleDelete(k)}
                            style={{ padding: '4px 8px', fontSize: '11px' }}
                          >
                            Delete
                          </button>
                        </div>
                      </td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        </div>

        {/* Write Configuration Form */}
        <div className="card">
          <h3 style={{ fontSize: '16px', fontWeight: 700, marginBottom: '6px' }}>Propose Configuration Write</h3>
          <p style={{ color: 'var(--text-muted)', fontSize: '12.5px', marginBottom: '16px' }}>
            Submitted to elected leader, replicated to peers, committed by quorum, and persisted to disk WAL.
          </p>

          <form onSubmit={handleSave} style={{ display: 'flex', flexDirection: 'column', gap: '14px' }}>
            <div>
              <label style={{ display: 'block', fontSize: '12px', fontWeight: 600, color: 'var(--text-secondary)', marginBottom: '6px' }}>
                Key Path (e.g. checkout/free_shipping_threshold)
              </label>
              <input
                className="input mono"
                required
                placeholder="payments/maintenance_mode"
                value={keyInput}
                onChange={(e) => setKeyInput(e.target.value)}
              />
            </div>

            <div>
              <label style={{ display: 'block', fontSize: '12px', fontWeight: 600, color: 'var(--text-secondary)', marginBottom: '6px' }}>
                Value (String / JSON / Primitive)
              </label>
              <textarea
                className="textarea mono"
                rows={5}
                required
                placeholder="true"
                value={valueInput}
                onChange={(e) => setValueInput(e.target.value)}
              />
            </div>

            <div>
              <label style={{ display: 'block', fontSize: '12px', fontWeight: 600, color: 'var(--text-secondary)', marginBottom: '6px' }}>
                TTL Lease Seconds (Optional — 0 for durable key)
              </label>
              <input
                type="number"
                min="0"
                className="input mono"
                placeholder="0 (Durable)"
                value={ttlInput}
                onChange={(e) => setTtlInput(e.target.value === '' ? '' : parseInt(e.target.value, 10))}
              />
            </div>

            <button type="submit" className="btn btn-primary" disabled={loading} style={{ marginTop: '8px' }}>
              {loading ? 'Replicating through Raft...' : 'Commit via Raft Consensus'}
            </button>
          </form>
        </div>
      </div>
    </div>
  );
};
