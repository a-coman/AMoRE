/** Historical study estimate for minimax/minimax-m3; not a live tariff. */
export const TOKEN_PRICE_USD_PER_MILLION = { tokensIn: 0.3, tokensOut: 1.2 } as const;

export function computeTokenCostUsd(tokensIn: number, tokensOut: number, model = 'minimax/minimax-m3'): number | null {
  if (model !== 'minimax/minimax-m3') return null;
  return (tokensIn * TOKEN_PRICE_USD_PER_MILLION.tokensIn + tokensOut * TOKEN_PRICE_USD_PER_MILLION.tokensOut) / 1_000_000;
}

export function formatUsd(amount: number | null): string {
  if (amount === null) return 'N/A';
  return `$${amount.toFixed(amount < 0.01 ? 4 : 2)}`;
}

export type LlmUsageCall = {
  tokensIn: number | null;
  tokensOut: number | null;
  latencyMs: number | null;
  model?: string;
  purpose?: string;
  responseJson?: unknown;
};

export function sumLlmUsage(calls: LlmUsageCall[]) {
  const providerCalls = calls.filter(call => call.purpose !== 'compile_draft');
  let knownCostUsd = 0;
  let unknownCostCalls = 0;
  let httpAttemptCount = 0;
  let untrackedAttemptCalls = 0;
  for (const call of providerCalls) {
    const response = call.responseJson as { _llm_usage?: { httpAttempts?: Array<{ costUsd?: number | null }> } } | null;
    const attempts = response?._llm_usage?.httpAttempts;
    let cost: number | null;
    if (Array.isArray(attempts) && attempts.length) {
      httpAttemptCount += attempts.length;
      // Missing provider cost cannot be safely estimated using the requested model:
      // OpenRouter can route requests to a different provider/model.
      cost = attempts.every(attempt => typeof attempt.costUsd === 'number' && Number.isFinite(attempt.costUsd))
        ? attempts.reduce((sum, attempt) => sum + attempt.costUsd!, 0) : null;
    } else {
      untrackedAttemptCalls += 1;
      cost = call.tokensIn !== null && call.tokensOut !== null
        ? computeTokenCostUsd(call.tokensIn, call.tokensOut, call.model) : null;
    }
    if (cost === null) unknownCostCalls += 1;
    else knownCostUsd += cost;
  }
  return {
    callCount: providerCalls.length, httpAttemptCount, untrackedAttemptCalls,
    tokensIn: providerCalls.reduce((sum, call) => sum + (call.tokensIn ?? 0), 0),
    tokensOut: providerCalls.reduce((sum, call) => sum + (call.tokensOut ?? 0), 0),
    latencyMs: providerCalls.reduce((sum, call) => sum + (call.latencyMs ?? 0), 0),
    costUsd: unknownCostCalls ? null : knownCostUsd, knownCostUsd, unknownCostCalls,
  };
}
