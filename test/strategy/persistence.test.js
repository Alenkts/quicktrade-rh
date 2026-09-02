import assert from 'node:assert/strict';
import test from 'node:test';

import { OperatorStore } from '../../src/operator/store.js';
import { TradingViewStore } from '../../src/tradingview/store.js';
import { StrategyProfileError } from '../../src/strategy/profiles.js';

function profileInput(overrides = {}) {
  return {
    strategy_id: 'ema-breakout',
    name: 'EMA breakout 0DTE calls',
    enabled: true,
    symbol_scope: ['SPY'],
    right: 'C',
    expiry_mode: 'ZERO_DTE',
    resolution_mode: 'TARGET_RANGE',
    target_metric: 'DELTA',
    target_range: { lo: '0.35', hi: '0.45' },
    window_size: 12,
    quote_max_age_seconds: '5',
    max_option_spread_dollars: '0.25',
    max_option_spread_percent: '8',
    capital_per_trade: '2000',
    max_contracts: 5,
    fallback_rule: 'NEAREST_TO_RANGE',
    ...overrides,
  };
}

test('a fresh store authorizes no strategy at all', () => {
  const store = new OperatorStore(':memory:');
  try {
    // The fail-closed starting state. A seeded default profile would mean a
    // brand-new install silently executes alerts under policy nobody chose.
    assert.deepEqual(store.strategyProfiles(), []);
    assert.deepEqual(store.strategyProfileInputs(), []);
    assert.equal(store.strategyProfile('ema-breakout'), null);
  } finally {
    store.close();
  }
});

test('profiles survive a reopen and are returned normalized', () => {
  const path = `/tmp/qt-strategy-${process.pid}-${Date.now()}.sqlite3`;
  let store = new OperatorStore(path);
  try {
    store.upsertStrategyProfile(profileInput());
  } finally {
    store.close();
  }
  store = new OperatorStore(path);
  try {
    const [profile] = store.strategyProfiles();
    assert.equal(profile.strategyId, 'ema-breakout');
    assert.equal(profile.expiryMode, 'ZERO_DTE');
    assert.equal(profile.targetDte, 0);
    assert.deepEqual(profile.symbolScope, ['SPY']);
    assert.equal(profile.capitalPerTrade, '2000');
    // Optional keys stay omitted rather than being written back as null.
    assert.equal(profile.maxContractPremiumDollars, null);
    assert.equal(Object.hasOwn(store.strategyProfileInputs()[0], 'target_dte'), false);
  } finally {
    store.close();
  }
});

test('an upsert replaces the same strategy_id instead of duplicating it', () => {
  const store = new OperatorStore(':memory:');
  try {
    store.upsertStrategyProfile(profileInput());
    store.upsertStrategyProfile(profileInput({ name: 'Renamed', max_contracts: 2 }));
    const profiles = store.strategyProfiles();
    assert.equal(profiles.length, 1);
    assert.equal(profiles[0].name, 'Renamed');
    assert.equal(profiles[0].maxContracts, 2);

    store.upsertStrategyProfile(profileInput({ strategy_id: 'vwap-fade', symbol_scope: ['QQQ'] }));
    assert.equal(store.strategyProfiles().length, 2);
    assert.equal(store.strategyProfile('vwap-fade').symbolScope[0], 'QQQ');
  } finally {
    store.close();
  }
});

test('two profiles claiming one strategy_id are refused at write time', () => {
  const store = new OperatorStore(':memory:');
  try {
    assert.throws(
      () => store.replaceStrategyProfiles([profileInput(), profileInput({ name: 'Second' })]),
      (error) => error instanceof StrategyProfileError && error.code === 'DUPLICATE_PROFILE_ID',
    );
    // Rejected write leaves nothing behind.
    assert.deepEqual(store.strategyProfiles(), []);
  } finally {
    store.close();
  }
});

test('an invalid profile never reaches the stored set', () => {
  const store = new OperatorStore(':memory:');
  try {
    store.upsertStrategyProfile(profileInput());
    for (const bad of [
      profileInput({ symbol_scope: [] }),
      profileInput({ symbol_scope: ['*'] }),
      profileInput({ target_range: { lo: '0.6', hi: '0.4' } }),
      profileInput({ expiry_mode: 'ZERO_DTE', target_dte: 3 }),
      profileInput({ fallback_rule: 'WHATEVER' }),
      profileInput({ unexpected_field: true }),
    ]) {
      assert.throws(() => store.upsertStrategyProfile(bad), StrategyProfileError);
    }
    const profiles = store.strategyProfiles();
    assert.equal(profiles.length, 1);
    assert.equal(profiles[0].name, 'EMA breakout 0DTE calls');
  } finally {
    store.close();
  }
});

test('a stored profile edited outside the app is excluded on load, not thrown for the whole set', () => {
  const store = new OperatorStore(':memory:');
  try {
    store.upsertStrategyProfile(profileInput());
    store.upsertStrategyProfile(profileInput({ strategy_id: 'other-strategy', name: 'Other strategy' }));
    // Simulates a hand-edited database row or a row written by a build with a
    // different field set: re-validating on read is what keeps it from
    // executing on values the validator never approved. It must not, in
    // turn, take down every OTHER, unrelated, still-valid profile too --
    // one broken strategy_id refuses only its own alerts.
    store.setSetting('strategy_profiles', [
      { ...profileInput(), max_contracts: 0 },
      profileInput({ strategy_id: 'other-strategy', name: 'Other strategy' }),
    ]);
    const profiles = store.strategyProfiles();
    assert.equal(profiles.length, 1);
    assert.equal(profiles[0].strategyId, 'other-strategy');
  } finally {
    store.close();
  }
});

test('deleting an unknown strategy_id reports nothing was removed', () => {
  const store = new OperatorStore(':memory:');
  try {
    store.upsertStrategyProfile(profileInput());
    assert.equal(store.deleteStrategyProfile('not-configured'), null);
    assert.equal(store.strategyProfiles().length, 1);
    assert.equal(store.deleteStrategyProfile('ema-breakout').length, 0);
    assert.deepEqual(store.strategyProfiles(), []);
  } finally {
    store.close();
  }
});

test('the strategy decision is appended to the alert timeline', () => {
  const store = new TradingViewStore(':memory:');
  try {
    const received = store.receive({
      source: 'tradingview',
      alertId: 'audit-1',
      payloadHash: 'hash-1',
      payload: { action: 'OPEN_LONG_CALL', ticker: 'SPY' },
      executionEligible: true,
    });

    store.recordStrategyDecision(received.intentId, {
      applied: { strategyId: 'ema-breakout', maxContracts: 5 },
    });
    store.recordStrategyDecision(received.intentId, {
      blocked: {
        gate: 'GATE-002',
        code: 'STRATEGY_PROFILE_NOT_FOUND',
        message: 'No app-owned strategy profile is configured for strategy_id ema-breakout',
      },
    });

    const timeline = store.getAlertTimeline('tradingview', 'audit-1');
    const applied = timeline.find((event) => event.type === 'STRATEGY_PROFILE_APPLIED');
    const blocked = timeline.find((event) => event.type === 'STRATEGY_PROFILE_BLOCKED');
    assert.equal(applied.details.profile.strategyId, 'ema-breakout');
    assert.equal(blocked.details.gate, 'GATE-002');
    assert.equal(blocked.details.code, 'STRATEGY_PROFILE_NOT_FOUND');
    assert.match(blocked.details.message, /No app-owned strategy profile/);

    // A decision is one thing or the other; an ambiguous record would defeat
    // the point of having it.
    assert.throws(() => store.recordStrategyDecision(received.intentId, {}), TypeError);
    assert.throws(
      () => store.recordStrategyDecision(received.intentId, { applied: {}, blocked: {} }),
      TypeError,
    );
  } finally {
    store.close();
  }
});
