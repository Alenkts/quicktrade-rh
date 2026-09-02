// App-owned strategy profiles.
//
// The app -- not TradingView -- owns strike-selection policy. A TradingView
// alert carries setup context only (symbol, direction, setup identity, timing).
// Execution policy comes from an operator-configured profile stored here, which
// is why every field an alert used to be able to influence (expiry, strike
// policy, sizing, guard thresholds) lives on the profile instead.
//
// This module is deliberately pure: validation, matching, and the derivation of
// the core signal overlay. Persistence lives in the operator store and the
// submission choke point stays in `src/server.mjs`, so a profile can be
// validated and unit-tested without a database or a running core.

export const RESOLUTION_MODES = Object.freeze(['TARGET_RANGE']);
export const TARGET_METRICS = Object.freeze(['DELTA', 'PREMIUM']);
export const EXPIRY_MODES = Object.freeze(['ZERO_DTE', 'EXACT_DTE']);
// NONE is fail-closed: no candidate in range means no trade. NEAREST_TO_RANGE
// reproduces the retired odte-desk behaviour of taking the closest candidate
// overall. It is opt-in per profile precisely because it can execute a strike
// whose metric is outside the operator's stated range.
export const FALLBACK_RULES = Object.freeze(['NONE', 'NEAREST_TO_RANGE']);
export const RIGHTS = Object.freeze(['C', 'P', 'BOTH']);

const IDENTIFIER = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const TICKER = /^[A-Z][A-Z0-9./-]{0,14}$/;
// Plain positive decimal. Rejects exponent/sign/underscore forms so the string
// stays safe to hand to the core's Decimal parsing unchanged.
const DECIMAL = /^(?:0|[1-9][0-9]{0,11})(?:\.[0-9]{1,6})?$/;

const ACTION_RIGHT = Object.freeze({
  OPEN_LONG_CALL: 'C',
  OPEN_LONG_PUT: 'P',
});

const REQUIRED_KEYS = Object.freeze([
  'strategy_id',
  'name',
  'enabled',
  'symbol_scope',
  'right',
  'expiry_mode',
  'resolution_mode',
  'target_metric',
  'target_range',
  'window_size',
  'quote_max_age_seconds',
  'max_option_spread_dollars',
  'max_option_spread_percent',
  'capital_per_trade',
  'max_contracts',
  'fallback_rule',
]);
const OPTIONAL_KEYS = Object.freeze([
  // Absent means the premium ceiling guard (GATE-007) is not enabled for this
  // profile. It is optional rather than required so an operator can run purely
  // on spread + sizing limits without inventing a premium number.
  'max_contract_premium_dollars',
  // Required only when expiry_mode is EXACT_DTE.
  'target_dte',
]);
const ALLOWED_KEYS = new Set([...REQUIRED_KEYS, ...OPTIONAL_KEYS]);

export class StrategyProfileError extends Error {
  constructor(code, message) {
    super(message);
    this.name = 'StrategyProfileError';
    this.code = code;
  }
}

function fail(code, message) {
  throw new StrategyProfileError(code, message);
}

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function requireDecimalString(value, field, { min = null, max = null, exclusiveMin = true } = {}) {
  const text = typeof value === 'number' && Number.isFinite(value) ? String(value) : value;
  if (typeof text !== 'string' || !DECIMAL.test(text)) {
    fail('INVALID_PROFILE_FIELD', `${field} must be a plain positive decimal string`);
  }
  const numeric = Number(text);
  if (!Number.isFinite(numeric)) fail('INVALID_PROFILE_FIELD', `${field} is not a finite decimal`);
  if (exclusiveMin && numeric <= 0) fail('INVALID_PROFILE_FIELD', `${field} must be greater than zero`);
  if (min !== null && numeric < min) fail('INVALID_PROFILE_FIELD', `${field} must be at least ${min}`);
  if (max !== null && numeric > max) fail('INVALID_PROFILE_FIELD', `${field} must not exceed ${max}`);
  return { text, numeric };
}

function requireInteger(value, field, { min, max }) {
  if (typeof value === 'boolean' || !Number.isSafeInteger(value) || value < min || value > max) {
    fail('INVALID_PROFILE_FIELD', `${field} must be an integer from ${min} through ${max}`);
  }
  return value;
}

function requireEnum(value, field, allowed) {
  if (typeof value !== 'string' || !allowed.includes(value)) {
    fail('INVALID_PROFILE_FIELD', `${field} must be one of ${allowed.join(', ')}`);
  }
  return value;
}

/**
 * Validate and canonicalize one operator-supplied strategy profile.
 *
 * Fail-closed by design: unknown keys, missing keys, and out-of-range values all
 * throw rather than being coerced, so a half-configured profile can never reach
 * the submission path and silently execute with defaults nobody chose.
 */
export function normalizeStrategyProfile(input) {
  if (!isPlainObject(input)) fail('INVALID_PROFILE', 'A strategy profile must be an object');

  for (const key of Object.keys(input)) {
    if (!ALLOWED_KEYS.has(key)) fail('UNKNOWN_PROFILE_FIELD', `Unsupported strategy profile field: ${key}`);
  }
  for (const key of REQUIRED_KEYS) {
    if (!Object.hasOwn(input, key)) fail('MISSING_PROFILE_FIELD', `Strategy profile is missing ${key}`);
  }

  if (typeof input.strategy_id !== 'string' || !IDENTIFIER.test(input.strategy_id)) {
    fail('INVALID_PROFILE_FIELD', 'strategy_id must be a short identifier');
  }
  if (typeof input.name !== 'string' || input.name.trim().length === 0 || input.name.length > 80) {
    fail('INVALID_PROFILE_FIELD', 'name must be 1 through 80 characters');
  }
  if (typeof input.enabled !== 'boolean') {
    fail('INVALID_PROFILE_FIELD', 'enabled must be a boolean');
  }

  // No wildcard scope. An operator has to name the symbols a profile may trade,
  // so a new ticker in an alert can never inherit authority it was never given.
  if (!Array.isArray(input.symbol_scope) || input.symbol_scope.length === 0) {
    fail('INVALID_PROFILE_FIELD', 'symbol_scope must be a non-empty array of tickers');
  }
  const scope = [];
  for (const ticker of input.symbol_scope) {
    if (typeof ticker !== 'string' || !TICKER.test(ticker)) {
      fail('INVALID_PROFILE_FIELD', 'symbol_scope entries must be uppercase tickers');
    }
    if (scope.includes(ticker)) fail('INVALID_PROFILE_FIELD', `symbol_scope contains ${ticker} twice`);
    scope.push(ticker);
  }

  const right = requireEnum(input.right, 'right', RIGHTS);
  const expiryMode = requireEnum(input.expiry_mode, 'expiry_mode', EXPIRY_MODES);
  const resolutionMode = requireEnum(input.resolution_mode, 'resolution_mode', RESOLUTION_MODES);
  const targetMetric = requireEnum(input.target_metric, 'target_metric', TARGET_METRICS);
  const fallbackRule = requireEnum(input.fallback_rule, 'fallback_rule', FALLBACK_RULES);

  let targetDte = 0;
  if (expiryMode === 'EXACT_DTE') {
    if (!Object.hasOwn(input, 'target_dte')) {
      fail('MISSING_PROFILE_FIELD', 'target_dte is required when expiry_mode is EXACT_DTE');
    }
    targetDte = requireInteger(input.target_dte, 'target_dte', { min: 0, max: 3650 });
  } else if (Object.hasOwn(input, 'target_dte') && input.target_dte !== 0) {
    fail('INVALID_PROFILE_FIELD', 'target_dte must be omitted or 0 when expiry_mode is ZERO_DTE');
  }

  if (!isPlainObject(input.target_range)) {
    fail('INVALID_PROFILE_FIELD', 'target_range must be an object with lo and hi');
  }
  const rangeKeys = Object.keys(input.target_range);
  if (rangeKeys.length !== 2 || !rangeKeys.includes('lo') || !rangeKeys.includes('hi')) {
    fail('INVALID_PROFILE_FIELD', 'target_range must contain exactly lo and hi');
  }
  // DELTA is a probability-like magnitude, so it is bounded at 1; PREMIUM is a
  // dollar amount per share and is only bounded by the generic decimal cap.
  const metricMax = targetMetric === 'DELTA' ? 1 : null;
  const lo = requireDecimalString(input.target_range.lo, 'target_range.lo', { max: metricMax });
  const hi = requireDecimalString(input.target_range.hi, 'target_range.hi', { max: metricMax });
  if (lo.numeric > hi.numeric) {
    fail('INVALID_PROFILE_FIELD', 'target_range.lo must not exceed target_range.hi');
  }

  const windowSize = requireInteger(input.window_size, 'window_size', { min: 1, max: 50 });
  const quoteMaxAge = requireDecimalString(input.quote_max_age_seconds, 'quote_max_age_seconds', { max: 300 });
  const spreadDollars = requireDecimalString(input.max_option_spread_dollars, 'max_option_spread_dollars');
  // min matches the smallest value that survives profileToSignalOverlay's
  // 0-100->0-1 conversion (divide by 100, six decimal places) without
  // rounding to zero -- a value below this would save successfully here and
  // only fail, silently and permanently, at the core's positive-decimal check
  // once every subsequent alert against this profile is submitted.
  const spreadPercent = requireDecimalString(
    input.max_option_spread_percent, 'max_option_spread_percent', { min: 0.0001, max: 100 },
  );
  const capital = requireDecimalString(input.capital_per_trade, 'capital_per_trade');
  const maxContracts = requireInteger(input.max_contracts, 'max_contracts', { min: 1, max: 10_000 });

  let premiumCap = null;
  if (Object.hasOwn(input, 'max_contract_premium_dollars') && input.max_contract_premium_dollars !== null) {
    premiumCap = requireDecimalString(input.max_contract_premium_dollars, 'max_contract_premium_dollars').text;
  }

  return Object.freeze({
    strategyId: input.strategy_id,
    name: input.name.trim(),
    enabled: input.enabled,
    symbolScope: Object.freeze([...scope]),
    right,
    expiryMode,
    targetDte,
    resolutionMode,
    targetMetric,
    targetRange: Object.freeze({ lo: lo.text, hi: hi.text }),
    windowSize,
    quoteMaxAgeSeconds: quoteMaxAge.text,
    maxOptionSpreadDollars: spreadDollars.text,
    maxOptionSpreadPercent: spreadPercent.text,
    maxContractPremiumDollars: premiumCap,
    capitalPerTrade: capital.text,
    maxContracts,
    fallbackRule,
  });
}

/**
 * Resolve the app-owned profile that authorizes an inbound alert.
 *
 * Returns either `{ matched: profile }` or `{ blocked: { gate, code, message } }`.
 * The blocked shape is deliberately structured: the requirement is that a
 * refusal is recorded and surfaced with its reason, so the caller persists this
 * verbatim instead of collapsing every refusal into one opaque code.
 */
export function matchStrategyProfile(profiles, alert) {
  if (!Array.isArray(profiles)) throw new TypeError('profiles must be an array');
  if (!isPlainObject(alert)) throw new TypeError('alert must be an object');

  const requiredRight = ACTION_RIGHT[alert.action];
  if (!requiredRight) {
    return {
      blocked: {
        gate: 'GATE-002',
        code: 'STRATEGY_ACTION_NOT_EXECUTABLE',
        message: 'Only OPEN_LONG_CALL and OPEN_LONG_PUT alerts execute under a strategy profile',
      },
    };
  }

  const byId = profiles.filter((profile) => profile.strategyId === alert.strategy_id);
  if (byId.length === 0) {
    return {
      blocked: {
        gate: 'GATE-002',
        code: 'STRATEGY_PROFILE_NOT_FOUND',
        message: `No app-owned strategy profile is configured for strategy_id ${alert.strategy_id}`,
      },
    };
  }

  const inScope = byId.filter((profile) => profile.symbolScope.includes(alert.ticker)
    && (profile.right === 'BOTH' || profile.right === requiredRight));
  if (inScope.length === 0) {
    return {
      blocked: {
        gate: 'GATE-002',
        code: 'STRATEGY_SCOPE_MISMATCH',
        message: `Strategy ${alert.strategy_id} does not cover ${alert.ticker} ${requiredRight}`,
      },
    };
  }

  // Overlapping profiles are a configuration mistake, not a preference to be
  // guessed at. Picking one silently would make which policy executed depend on
  // row order, so refuse and make the operator disambiguate.
  if (inScope.length > 1) {
    return {
      blocked: {
        gate: 'GATE-002',
        code: 'STRATEGY_PROFILE_AMBIGUOUS',
        message: `${inScope.length} enabled-eligible profiles match ${alert.strategy_id} ${alert.ticker}; scopes must not overlap`,
      },
    };
  }

  const profile = inScope[0];
  if (!profile.enabled) {
    return {
      blocked: {
        gate: 'GATE-001',
        code: 'STRATEGY_PROFILE_DISABLED',
        message: `Strategy profile ${profile.strategyId} is disabled`,
      },
    };
  }

  return { matched: profile };
}

/**
 * Derive the execution fields the core must apply for this profile.
 *
 * This is the only place an alert-driven signal acquires strike, expiry, sizing,
 * or guard values, which is what keeps a single authoritative policy path: the
 * caller spreads this over the outbound signal and never copies alert-supplied
 * selection fields forward.
 *
 * `strike_policy` now carries the profile's full strike-selection policy, using
 * the frozen wire contract the execution core parses. Every field here is the
 * profile's own value renamed/passed through unchanged, with one exception:
 * `max_option_spread_percent` is stored (and shown to the operator) as a 0-100
 * percent number, but the core's wire contract and internal config represent
 * the same quantity as a 0-1 fraction -- exactly the conversion this file's UI
 * counterpart (`saveStrikeSelection` in src/ui/app.js) already applies before
 * sending the equivalent global setting to the core. Skipping this conversion
 * here would make the spread guard unenforceable for every profile-driven
 * trade, so it is applied unconditionally, and only in this function --
 * `profileAuditSnapshot` continues to report the profile's own native (0-100)
 * units for audit purposes.
 */
export function profileToSignalOverlay(profile) {
  if (!isPlainObject(profile)) throw new TypeError('profile must be a normalized strategy profile');
  const strikePolicy = {
    type: profile.resolutionMode,
    target_metric: profile.targetMetric,
    target_range: { lo: profile.targetRange.lo, hi: profile.targetRange.hi },
    candidate_count: profile.windowSize,
    fallback_rule: profile.fallbackRule,
    quote_max_age_seconds: profile.quoteMaxAgeSeconds,
    max_option_spread_dollars: profile.maxOptionSpreadDollars,
    max_option_spread_percent: (Number(profile.maxOptionSpreadPercent) / 100).toFixed(6),
  };
  if (profile.maxContractPremiumDollars !== null) {
    strikePolicy.max_contract_premium_dollars = profile.maxContractPremiumDollars;
  }
  return Object.freeze({
    target_dte: profile.expiryMode === 'ZERO_DTE' ? 0 : profile.targetDte,
    strike_policy: Object.freeze(strikePolicy),
    capital_per_trade_dollars: profile.capitalPerTrade,
    risk_hint: Object.freeze({ max_contracts: profile.maxContracts }),
  });
}

/**
 * Convert a normalized profile back to its operator-facing snake_case form.
 *
 * Persistence stores this rather than the camelCase internal shape so that the
 * stored row is exactly what `normalizeStrategyProfile` accepts. Every read can
 * therefore re-validate, which means a row edited outside the app is refused on
 * load instead of executing with values the validator never approved.
 */
export function serializeStrategyProfile(profile) {
  if (!isPlainObject(profile)) throw new TypeError('profile must be a normalized strategy profile');
  const input = {
    strategy_id: profile.strategyId,
    name: profile.name,
    enabled: profile.enabled,
    symbol_scope: [...profile.symbolScope],
    right: profile.right,
    expiry_mode: profile.expiryMode,
    resolution_mode: profile.resolutionMode,
    target_metric: profile.targetMetric,
    target_range: { lo: profile.targetRange.lo, hi: profile.targetRange.hi },
    window_size: profile.windowSize,
    quote_max_age_seconds: profile.quoteMaxAgeSeconds,
    max_option_spread_dollars: profile.maxOptionSpreadDollars,
    max_option_spread_percent: profile.maxOptionSpreadPercent,
    capital_per_trade: profile.capitalPerTrade,
    max_contracts: profile.maxContracts,
    fallback_rule: profile.fallbackRule,
  };
  // Both optional keys are omitted rather than written as null when unset:
  // ZERO_DTE rejects a non-zero target_dte, and the validator treats an absent
  // premium cap as "guard not enabled".
  if (profile.expiryMode === 'EXACT_DTE') input.target_dte = profile.targetDte;
  if (profile.maxContractPremiumDollars !== null) {
    input.max_contract_premium_dollars = profile.maxContractPremiumDollars;
  }
  return input;
}

/**
 * Snapshot of the policy actually applied, for the audit record.
 *
 * Guard thresholds are included even when the core owns their enforcement, so a
 * later reader can reconstruct which limits were in force at submission time
 * without having to trust that the profile row was never edited afterwards.
 */
export function profileAuditSnapshot(profile) {
  if (!isPlainObject(profile)) throw new TypeError('profile must be a normalized strategy profile');
  return Object.freeze({
    strategyId: profile.strategyId,
    name: profile.name,
    resolutionMode: profile.resolutionMode,
    targetMetric: profile.targetMetric,
    targetRange: profile.targetRange,
    expiryMode: profile.expiryMode,
    targetDte: profile.targetDte,
    windowSize: profile.windowSize,
    quoteMaxAgeSeconds: profile.quoteMaxAgeSeconds,
    maxOptionSpreadDollars: profile.maxOptionSpreadDollars,
    maxOptionSpreadPercent: profile.maxOptionSpreadPercent,
    maxContractPremiumDollars: profile.maxContractPremiumDollars,
    capitalPerTrade: profile.capitalPerTrade,
    maxContracts: profile.maxContracts,
    fallbackRule: profile.fallbackRule,
  });
}
