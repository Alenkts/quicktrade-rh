import assert from 'node:assert/strict';
import test from 'node:test';

import {
  StrategyProfileError,
  matchStrategyProfile,
  normalizeStrategyProfile,
  profileAuditSnapshot,
  profileToSignalOverlay,
  serializeStrategyProfile,
} from '../../src/strategy/profiles.js';

function baseProfile(overrides = {}) {
  return {
    strategy_id: 'orb-breakout',
    name: 'Opening range breakout',
    enabled: true,
    symbol_scope: ['SPY'],
    right: 'BOTH',
    expiry_mode: 'ZERO_DTE',
    resolution_mode: 'TARGET_RANGE',
    target_metric: 'PREMIUM',
    target_range: { lo: '0.80', hi: '1.60' },
    window_size: 8,
    quote_max_age_seconds: '5',
    max_option_spread_dollars: '0.10',
    max_option_spread_percent: '8',
    capital_per_trade: '2000',
    max_contracts: 10,
    fallback_rule: 'NONE',
    ...overrides,
  };
}

function alert(overrides = {}) {
  return {
    strategy_id: 'orb-breakout',
    ticker: 'SPY',
    action: 'OPEN_LONG_CALL',
    ...overrides,
  };
}

test('a complete profile normalizes to canonical decimal strings', () => {
  const profile = normalizeStrategyProfile(baseProfile());
  assert.equal(profile.strategyId, 'orb-breakout');
  assert.equal(profile.resolutionMode, 'TARGET_RANGE');
  assert.deepEqual(profile.targetRange, { lo: '0.80', hi: '1.60' });
  assert.equal(profile.capitalPerTrade, '2000');
  assert.equal(profile.maxContractPremiumDollars, null);
  assert.ok(Object.isFrozen(profile));
});

test('unknown and missing fields are refused rather than defaulted', () => {
  assert.throws(
    () => normalizeStrategyProfile({ ...baseProfile(), atm_offset: 2 }),
    (error) => error instanceof StrategyProfileError && error.code === 'UNKNOWN_PROFILE_FIELD',
  );
  const incomplete = baseProfile();
  delete incomplete.fallback_rule;
  assert.throws(
    () => normalizeStrategyProfile(incomplete),
    (error) => error.code === 'MISSING_PROFILE_FIELD',
  );
});

test('target range must be ordered and delta stays bounded at one', () => {
  assert.throws(
    () => normalizeStrategyProfile(baseProfile({ target_range: { lo: '2', hi: '1' } })),
    (error) => error.code === 'INVALID_PROFILE_FIELD',
  );
  assert.throws(
    () => normalizeStrategyProfile(baseProfile({
      target_metric: 'DELTA',
      target_range: { lo: '0.30', hi: '1.40' },
    })),
    (error) => error.code === 'INVALID_PROFILE_FIELD',
  );
  const delta = normalizeStrategyProfile(baseProfile({
    target_metric: 'DELTA',
    target_range: { lo: '0.35', hi: '0.55' },
  }));
  assert.equal(delta.targetMetric, 'DELTA');
});

test('symbol scope requires explicit uppercase tickers with no duplicates', () => {
  for (const scope of [[], ['*'], ['spy'], ['SPY', 'SPY']]) {
    assert.throws(
      () => normalizeStrategyProfile(baseProfile({ symbol_scope: scope })),
      (error) => error.code === 'INVALID_PROFILE_FIELD',
      `expected ${JSON.stringify(scope)} to be refused`,
    );
  }
});

test('exact-DTE profiles require a target_dte and zero-DTE profiles reject one', () => {
  assert.throws(
    () => normalizeStrategyProfile(baseProfile({ expiry_mode: 'EXACT_DTE' })),
    (error) => error.code === 'MISSING_PROFILE_FIELD',
  );
  assert.throws(
    () => normalizeStrategyProfile(baseProfile({ target_dte: 3 })),
    (error) => error.code === 'INVALID_PROFILE_FIELD',
  );
  const exact = normalizeStrategyProfile(baseProfile({ expiry_mode: 'EXACT_DTE', target_dte: 2 }));
  assert.equal(exact.targetDte, 2);
});

test('an enabled in-scope profile authorizes the alert', () => {
  const profiles = [normalizeStrategyProfile(baseProfile())];
  const result = matchStrategyProfile(profiles, alert());
  assert.equal(result.blocked, undefined);
  assert.equal(result.matched.strategyId, 'orb-breakout');
});

test('every refusal reports the gate and reason that blocked it', () => {
  const enabled = normalizeStrategyProfile(baseProfile());
  const disabled = normalizeStrategyProfile(baseProfile({ enabled: false }));

  assert.deepEqual(
    matchStrategyProfile([disabled], alert()).blocked.gate,
    'GATE-001',
  );
  assert.equal(
    matchStrategyProfile([disabled], alert()).blocked.code,
    'STRATEGY_PROFILE_DISABLED',
  );
  assert.equal(
    matchStrategyProfile([], alert()).blocked.code,
    'STRATEGY_PROFILE_NOT_FOUND',
  );
  assert.equal(
    matchStrategyProfile([enabled], alert({ ticker: 'QQQ' })).blocked.code,
    'STRATEGY_SCOPE_MISMATCH',
  );
  assert.equal(
    matchStrategyProfile([enabled], alert({ action: 'CLOSE_LONG_CALL' })).blocked.code,
    'STRATEGY_ACTION_NOT_EXECUTABLE',
  );
});

test('a call-only profile does not authorize a put alert', () => {
  const calls = normalizeStrategyProfile(baseProfile({ right: 'C' }));
  assert.equal(
    matchStrategyProfile([calls], alert({ action: 'OPEN_LONG_PUT' })).blocked.code,
    'STRATEGY_SCOPE_MISMATCH',
  );
  assert.ok(matchStrategyProfile([calls], alert()).matched);
});

test('overlapping profiles refuse instead of resolving by row order', () => {
  const first = normalizeStrategyProfile(baseProfile({ name: 'First' }));
  const second = normalizeStrategyProfile(baseProfile({ name: 'Second' }));
  const result = matchStrategyProfile([first, second], alert());
  assert.equal(result.blocked.code, 'STRATEGY_PROFILE_AMBIGUOUS');
  assert.equal(result.matched, undefined);
});

test('a disabled profile blocks even when a second scope would otherwise match', () => {
  // Ambiguity is evaluated before the enabled check so that an operator cannot
  // hide a duplicate-scope mistake by disabling one of the two rows.
  const disabled = normalizeStrategyProfile(baseProfile({ enabled: false }));
  const other = normalizeStrategyProfile(baseProfile({ name: 'Other' }));
  assert.equal(
    matchStrategyProfile([disabled, other], alert()).blocked.code,
    'STRATEGY_PROFILE_AMBIGUOUS',
  );
});

test('the signal overlay carries app-owned policy and never an alert value', () => {
  const profile = normalizeStrategyProfile(baseProfile());
  const overlay = profileToSignalOverlay(profile);
  assert.deepEqual(overlay.strike_policy, {
    type: 'TARGET_RANGE',
    target_metric: 'PREMIUM',
    target_range: { lo: '0.80', hi: '1.60' },
    candidate_count: 8,
    fallback_rule: 'NONE',
    quote_max_age_seconds: '5',
    max_option_spread_dollars: '0.10',
    max_option_spread_percent: '0.080000',
  });
  assert.equal(overlay.target_dte, 0);
  assert.equal(overlay.capital_per_trade_dollars, '2000');
  assert.deepEqual(overlay.risk_hint, { max_contracts: 10 });
  assert.ok(Object.isFrozen(overlay));
  assert.ok(Object.isFrozen(overlay.strike_policy));

  const exact = normalizeStrategyProfile(baseProfile({ expiry_mode: 'EXACT_DTE', target_dte: 1 }));
  assert.equal(profileToSignalOverlay(exact).target_dte, 1);
});

test('the signal overlay omits max_contract_premium_dollars entirely when the profile has none', () => {
  const profile = normalizeStrategyProfile(baseProfile());
  assert.equal(profile.maxContractPremiumDollars, null);
  const overlay = profileToSignalOverlay(profile);
  assert.equal(Object.hasOwn(overlay.strike_policy, 'max_contract_premium_dollars'), false);
});

test('the signal overlay includes max_contract_premium_dollars unchanged when the profile sets one', () => {
  const profile = normalizeStrategyProfile(baseProfile({ max_contract_premium_dollars: '3.50' }));
  const overlay = profileToSignalOverlay(profile);
  assert.equal(overlay.strike_policy.max_contract_premium_dollars, '3.50');
});

// This is the single most important regression test in this file: the core's
// wire contract and internal config represent max_option_spread_percent as a
// 0-1 fraction, but the profile (matching the operator-facing form and the
// existing global STRIKE SELECTION tab) stores and validates it as a 0-100
// percent number. A future edit that silently reverts or skips this unit
// conversion turns the spread guard into a no-op ("block only when spread
// exceeds 800% of midpoint," which never fires), so this must fail loudly.
test('max_option_spread_percent is converted from a 0-100 percent to a 0-1 fraction in the overlay', () => {
  const profile = normalizeStrategyProfile(baseProfile({ max_option_spread_percent: '8' }));
  const overlay = profileToSignalOverlay(profile);
  assert.equal(overlay.strike_policy.max_option_spread_percent, '0.080000');
  assert.equal(Number(overlay.strike_policy.max_option_spread_percent), 0.08);
});

test('a NONE fallback_rule round-trips through serialize/normalize and into the overlay', () => {
  const profile = normalizeStrategyProfile(baseProfile({ fallback_rule: 'NONE' }));
  const serialized = serializeStrategyProfile(profile);
  assert.equal(serialized.fallback_rule, 'NONE');
  const reNormalized = normalizeStrategyProfile(serialized);
  assert.equal(reNormalized.fallbackRule, 'NONE');
  const overlay = profileToSignalOverlay(reNormalized);
  assert.equal(overlay.strike_policy.fallback_rule, 'NONE');
});

test('the audit snapshot records the thresholds in force at submission time', () => {
  const profile = normalizeStrategyProfile(baseProfile({ max_contract_premium_dollars: '3.50' }));
  const snapshot = profileAuditSnapshot(profile);
  assert.equal(snapshot.maxContractPremiumDollars, '3.50');
  assert.equal(snapshot.maxOptionSpreadPercent, '8');
  assert.equal(snapshot.fallbackRule, 'NONE');
  assert.equal(snapshot.windowSize, 8);
  assert.ok(Object.isFrozen(snapshot));
});
