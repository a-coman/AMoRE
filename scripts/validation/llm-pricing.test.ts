import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { computeTokenCostUsd, formatUsd, sumLlmUsage } from './llm-pricing.js';

describe('llm-pricing', () => {
  it('computes token cost from per-million rates', () => {
    const cost = computeTokenCostUsd(1_000_000, 1_000_000);
    assert.equal(cost, 0.3 + 1.2);
  });

  it('sums llm usage and cost', () => {
    const usage = sumLlmUsage([
      { tokensIn: 1000, tokensOut: 500, latencyMs: 1200 },
      { tokensIn: 2000, tokensOut: 1000, latencyMs: 800 },
    ]);
    assert.equal(usage.callCount, 2);
    assert.equal(usage.tokensIn, 3000);
    assert.equal(usage.tokensOut, 1500);
    assert.equal(usage.latencyMs, 2000);
    assert.ok(usage.costUsd !== null && usage.costUsd > 0);
  });

  it('formats USD', () => {
    assert.equal(formatUsd(1.234), '$1.23');
    assert.equal(formatUsd(0.001), '$0.0010');
  });
});

it('keeps unknown model costs unavailable and excludes local compilation', () => {
  const usage = sumLlmUsage([
    { model: 'unknown/model', tokensIn: 10, tokensOut: 20, latencyMs: 10 },
    { purpose: 'compile_draft', tokensIn: null, tokensOut: null, latencyMs: 50 },
  ]);
  assert.equal(usage.costUsd, null);
  assert.equal(usage.callCount, 1);
  assert.equal(usage.unknownCostCalls, 1);
  assert.equal(formatUsd(null), 'N/A');
});
it('uses recorded costs for every HTTP attempt', () => {
  const usage = sumLlmUsage([{ model: 'other/model', tokensIn: 10, tokensOut: 2, latencyMs: 20,
    responseJson: { _llm_usage: { httpAttempts: [{costUsd: 0.1}, {costUsd: 0.2}] } } }]);
  assert.equal(usage.httpAttemptCount, 2);
  assert.ok(Math.abs(usage.costUsd! - 0.3) < 1e-10);
});
