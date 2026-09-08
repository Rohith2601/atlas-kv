import React, { useState } from 'react';
import { OperationTrace } from '../types';

interface RaftTimelineProps {
  operations: OperationTrace[];
  onRefresh: () => void;
}

export const RaftTimeline: React.FC<RaftTimelineProps> = ({ operations = [], onRefresh }) => {
  const safeOps = Array.isArray(operations) ? operations : [];
  const [selectedTraceId, setSelectedTraceId] = useState<string | null>(
    safeOps[0]?.id || null
  );

  const selectedTrace = safeOps.find((t) => t && t.id === selectedTraceId) || safeOps[0];

  return (
    <div>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'flex-start', marginBottom: '24px' }}>
        <div>
          <h2 style={{ fontSize: '24px', fontWeight: 800, marginBottom: '6px' }}>Raft Consensus Operation Timeline</h2>
          <p style={{ color: 'var(--text-secondary)', fontSize: '14px' }}>
            Live distributed consensus lifecycle: how client mutations are routed, appended, replicated, acknowledged, committed, and propagated.
          </p>
        </div>
        <button className="btn btn-secondary" onClick={onRefresh} style={{ padding: '6px 12px' }}>
          Refresh Operations
        </button>
      </div>

      {safeOps.length === 0 ? (
        <div className="card" style={{ textAlign: 'center', padding: '48px 24px' }}>
          <div style={{ fontSize: '18px', fontWeight: 700, color: 'var(--text-primary)', marginBottom: '8px' }}>
            No Replicated Writes Logged Yet
          </div>
          <p style={{ color: 'var(--text-muted)', fontSize: '14px', maxWidth: '480px', margin: '0 auto' }}>
            Submit a configuration key or toggle a feature flag. The Raft consensus engine will record each milestone in real time.
          </p>
        </div>
      ) : (
        <div className="grid-2">
          {/* Operations List */}
          <div className="card">
            <h3 style={{ fontSize: '16px', fontWeight: 700, marginBottom: '14px' }}>
              Recent Proposals ({safeOps.length})
            </h3>

            <div style={{ display: 'flex', flexDirection: 'column', gap: '10px', maxHeight: '560px', overflowY: 'auto' }}>
              {safeOps.map((trace) => {
                const isSelected = trace.id === (selectedTrace?.id);
                return (
                  <div
                    key={trace.id}
                    onClick={() => setSelectedTraceId(trace.id)}
                    style={{
                      padding: '14px',
                      borderRadius: '8px',
                      background: isSelected ? 'rgba(0, 240, 255, 0.08)' : 'rgba(8, 12, 20, 0.5)',
                      border: `1px solid ${isSelected ? 'var(--cyan)' : 'var(--border-subtle)'}`,
                      cursor: 'pointer',
                      transition: 'all 0.15s ease',
                    }}
                  >
                    <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                      <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
                        <span className="badge badge-follower" style={{ fontSize: '10.5px' }}>
                          {trace.op || 'WRITE'}
                        </span>
                        <span className="mono" style={{ fontWeight: 700, fontSize: '13.5px' }}>
                          {trace.key || `Log Entry #${trace.log_index}`}
                        </span>
                      </div>
                      <span className="mono" style={{ fontSize: '12px', color: 'var(--emerald)', fontWeight: 600 }}>
                        {trace.duration_ms.toFixed(1)}ms
                      </span>
                    </div>

                    <div style={{ display: 'flex', justifyContent: 'space-between', marginTop: '8px', fontSize: '11.5px', color: 'var(--text-muted)' }}>
                      <span>Log Index: <b className="mono" style={{ color: 'var(--purple)' }}>#{trace.log_index}</b></span>
                      <span>Term: <b className="mono" style={{ color: '#fff' }}>{trace.term}</b></span>
                      <span>Leader: <b className="mono" style={{ color: 'var(--cyan)' }}>{trace.leader_id}</b></span>
                      <span>Steps: <b style={{ color: '#fff' }}>{trace.steps?.length || 0}/10</b></span>
                    </div>
                  </div>
                );
              })}
            </div>
          </div>

          {/* Selected Operation Lifecycle Breakdown */}
          <div className="card">
            {selectedTrace ? (
              <div>
                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'flex-start', marginBottom: '20px' }}>
                  <div>
                    <h3 style={{ fontSize: '17px', fontWeight: 800 }}>
                      Proposal Lifecycle: <span className="mono" style={{ color: 'var(--cyan)' }}>{selectedTrace.key}</span>
                    </h3>
                    <div style={{ fontSize: '12px', color: 'var(--text-muted)', marginTop: '4px' }}>
                      Trace ID: <span className="mono">{selectedTrace.id}</span> • Started at {new Date(selectedTrace.start_time).toLocaleTimeString()}
                    </div>
                  </div>
                  <span className="badge badge-leader" style={{ fontSize: '11px' }}>
                    {selectedTrace.success ? 'QUORUM COMMITTED' : 'FAILED'}
                  </span>
                </div>

                {/* Step-by-Step Raft Stages */}
                <div style={{ maxHeight: '500px', overflowY: 'auto', paddingRight: '6px' }}>
                  {selectedTrace.steps?.map((step, idx) => (
                    <div className="timeline-item" key={idx}>
                      <div className="timeline-dot">{step.step}</div>
                      <div className="timeline-content">
                        <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                          <span className="mono" style={{ fontSize: '11px', fontWeight: 700, color: 'var(--cyan)', textTransform: 'uppercase' }}>
                            {step.stage.replace(/_/g, ' ')}
                          </span>
                          <span className="mono" style={{ fontSize: '10.5px', color: 'var(--text-muted)' }}>
                            {new Date(step.timestamp).toISOString().split('T')[1].slice(0, 12)}
                          </span>
                        </div>
                        <div style={{ fontSize: '13.5px', fontWeight: 600, marginTop: '4px', color: '#fff' }}>
                          {step.description}
                        </div>
                        {step.details && (
                          <div className="mono" style={{ fontSize: '11.5px', color: 'var(--text-secondary)', marginTop: '4px' }}>
                            {step.details}
                          </div>
                        )}
                      </div>
                    </div>
                  ))}
                </div>
              </div>
            ) : (
              <div style={{ color: 'var(--text-muted)', textAlign: 'center', padding: '40px' }}>
                Select an operation on the left to inspect its consensus steps.
              </div>
            )}
          </div>
        </div>
      )}
    </div>
  );
};
