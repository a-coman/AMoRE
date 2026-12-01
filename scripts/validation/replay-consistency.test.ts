import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  classifyReplayConsistency,
  type ReplayRunRecord,
} from './replay-consistency.js';

function run(overrides: Partial<ReplayRunRecord>): ReplayRunRecord {
  return {
    kind: 'replay',
    runId: 'run',
    status: 'completed',
    verdictStrict: 'pass',
    sourcePayloadHash: 'source',
    followUpPayloadHash: 'follow',
    ...overrides,
  };
}

describe('classifyReplayConsistency', () => {
  it('returns stable when all runs match', () => {
    const runs = [run({}), run({ runId: 'run-2' }), run({ runId: 'run-3' })];
    assert.equal(classifyReplayConsistency(runs), 'stable');
  });

  it('returns verdict_drift when hashes match but verdict differs', () => {
    const runs = [
      run({ verdictStrict: 'pass' }),
      run({ verdictStrict: 'fail' }),
      run({ verdictStrict: 'pass' }),
    ];
    assert.equal(classifyReplayConsistency(runs), 'verdict_drift');
  });

  it('returns observation_drift when verdict matches but hash differs', () => {
    const runs = [
      run({ sourcePayloadHash: 'a' }),
      run({ sourcePayloadHash: 'b' }),
      run({ sourcePayloadHash: 'a' }),
    ];
    assert.equal(classifyReplayConsistency(runs), 'observation_drift');
  });

  it('reports verdict drift even when observations also change', () => {
    assert.equal(classifyReplayConsistency([run({}), run({ verdictStrict: 'fail', sourcePayloadHash: 'different' })]), 'verdict_drift');
  });
  it('does not call missing evidence or a single execution stable', () => {
    assert.equal(classifyReplayConsistency([run({})]), 'insufficient_evidence');
    assert.equal(classifyReplayConsistency([run({ verdictStrict: null }), run({ sourcePayloadHash: null })]), 'insufficient_evidence');
  });
  it('returns execute_failure when any run is incomplete', () => {
    const runs = [run({}), run({ status: 'failed' })];
    assert.equal(classifyReplayConsistency(runs), 'execute_failure');
  });
});
