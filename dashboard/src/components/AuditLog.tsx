import React, { useState } from 'react';
import { AuditRecord } from '../types';

interface AuditLogProps {
  audit: AuditRecord[];
  onRefresh: () => void;
}

export const AuditLog: React.FC<AuditLogProps> = ({ audit = [], onRefresh }) => {
  const [filter, setFilter] = useState('');
  const safeAudit = Array.isArray(audit) ? audit : [];

  const filteredRecords = safeAudit.filter(
    (r) =>
      r &&
      ((r.key || '').toLowerCase().includes(filter.toLowerCase()) ||
      (r.operation || '').toLowerCase().includes(filter.toLowerCase()) ||
      (r.leader || '').toLowerCase().includes(filter.toLowerCase()))
  );

  return (
    <div>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'flex-start', marginBottom: '24px' }}>
        <div>
          <h2 style={{ fontSize: '24px', fontWeight: 800, marginBottom: '6px' }}>Consensus Audit Log</h2>
          <p style={{ color: 'var(--text-secondary)', fontSize: '14px' }}>
            Immutable chronological ledger of all committed state machine mutations derived from actual applied Raft entries.
          </p>
        </div>
        <div style={{ display: 'flex', gap: '8px' }}>
          <input
            type="text"
            placeholder="Search key, op, leader..."
            className="input"
            value={filter}
            onChange={(e) => setFilter(e.target.value)}
            style={{ width: '220px', padding: '6px 12px', fontSize: '13px' }}
          />
          <button className="btn btn-secondary" onClick={onRefresh} style={{ padding: '6px 14px' }}>
            Refresh
          </button>
        </div>
      </div>

      <div className="card">
        <div className="table-wrapper">
          <table>
            <thead>
              <tr>
                <th>Timestamp (UTC)</th>
                <th>Operation</th>
                <th>Configuration Key</th>
                <th>Prior Value</th>
                <th>New Value</th>
                <th>Log Index</th>
                <th>Term</th>
                <th>Leader Node</th>
                <th>Status</th>
              </tr>
            </thead>
            <tbody>
              {filteredRecords.length === 0 ? (
                <tr>
                  <td colSpan={9} style={{ textAlign: 'center', color: 'var(--text-muted)', padding: '32px' }}>
                    No audit records match your query.
                  </td>
                </tr>
              ) : (
                filteredRecords.map((rec, i) => (
                  <tr key={i}>
                    <td className="mono" style={{ fontSize: '12px', color: 'var(--text-muted)' }}>
                      {new Date(rec.timestamp).toISOString().replace('T', ' ').slice(0, 19)}
                    </td>
                    <td>
                      <span
                        className="badge"
                        style={{
                          background:
                            rec.operation === 'PUT' || rec.operation === 'UPDATE'
                              ? 'rgba(0, 240, 255, 0.12)'
                              : rec.operation === 'DELETE'
                              ? 'rgba(244, 63, 94, 0.12)'
                              : 'rgba(245, 158, 11, 0.12)',
                          color:
                            rec.operation === 'PUT' || rec.operation === 'UPDATE'
                              ? 'var(--cyan)'
                              : rec.operation === 'DELETE'
                              ? 'var(--rose)'
                              : 'var(--amber)',
                        }}
                      >
                        {rec.operation}
                      </span>
                    </td>
                    <td className="mono" style={{ fontWeight: 700, color: '#fff' }}>
                      {rec.key}
                    </td>
                    <td className="mono" style={{ maxWidth: '160px', overflow: 'hidden', textOverflow: 'ellipsis', color: 'var(--text-muted)' }}>
                      {rec.old_value || '—'}
                    </td>
                    <td className="mono" style={{ maxWidth: '200px', overflow: 'hidden', textOverflow: 'ellipsis', color: 'var(--emerald)', fontWeight: 600 }}>
                      {rec.new_value || '—'}
                    </td>
                    <td className="mono" style={{ color: 'var(--purple)', fontWeight: 700 }}>
                      #{rec.log_index}
                    </td>
                    <td className="mono">{rec.term}</td>
                    <td className="mono" style={{ color: 'var(--cyan)' }}>
                      {rec.leader || '—'}
                    </td>
                    <td>
                      <span className="badge badge-follower" style={{ fontSize: '10px', padding: '2px 6px' }}>
                        COMMITTED
                      </span>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
};
