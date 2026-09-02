import { createHash, createHmac, timingSafeEqual } from 'node:crypto';

// -----------------------------------------------------------------------------
// Errors
// -----------------------------------------------------------------------------
export class WebhookError extends Error {
  constructor(code, message, statusCode = 400) {
    super(message);
    this.name = 'WebhookError';
    this.code = code;
    this.statusCode = statusCode;
  }
}

export class DedupeConflictError extends WebhookError {
  constructor() {
    super(
      'ALERT_ID_CONFLICT',
      'The alert_id was already used for a different payload',
      409,
    );
    this.name = 'DedupeConflictError';
  }
}

export class SubmissionUnknownError extends Error {
  constructor(message = 'Broker submission outcome is unknown', options = {}) {
    super(message, options);
    this.name = 'SubmissionUnknownError';
    this.code = 'SUBMISSION_UNKNOWN';
    this.ambiguous = true;
  }
}

// -----------------------------------------------------------------------------
// Redaction & Safe Logging
// -----------------------------------------------------------------------------
const SENSITIVE_KEY = /(?:authorization|cookie|secret|signature|token|password|passphrase|api[_-]?key|account(?:[_-]?id|[_-]?number)?)/i;

function redactString(value) {
  return value
    .replace(/\bBearer\s+[A-Za-z0-9._~+/=-]+/gi, 'Bearer [REDACTED]')
    .replace(/\b(?:secret|token|password|api[_-]?key|account(?:[_-]?id|[_-]?number)?)\s*[=:]\s*[^\s,;]+/gi, (match) => {
      const separator = match.includes('=') ? '=' : ':';
      return `${match.split(/[=:]/, 1)[0]}${separator}[REDACTED]`;
    });
}

export function redact(value, seen = new WeakSet()) {
  if (typeof value === 'string') return redactString(value);
  if (value === null || typeof value !== 'object') return value;
  if (seen.has(value)) return '[CIRCULAR]';
  seen.add(value);

  if (Array.isArray(value)) return value.map((item) => redact(item, seen));

  const result = {};
  for (const [key, item] of Object.entries(value)) {
    result[key] = SENSITIVE_KEY.test(key) ? '[REDACTED]' : redact(item, seen);
  }
  return result;
}

export function safeErrorCode(error, fallback = 'BROKER_ADAPTER_ERROR') {
  const candidate = typeof error?.code === 'string' ? error.code : fallback;
  return /^[A-Z0-9_]{1,64}$/.test(candidate) ? candidate : fallback;
}

// -----------------------------------------------------------------------------
// Authentication
// -----------------------------------------------------------------------------
function headerValue(headers, name) {
  if (typeof headers?.get === 'function') return headers.get(name);
  const target = name.toLowerCase();
  for (const [key, value] of Object.entries(headers ?? {})) {
    if (key.toLowerCase() === target) return Array.isArray(value) ? value[0] : value;
  }
  return undefined;
}

function constantTimeTextEqual(left, right) {
  const leftDigest = createHash('sha256').update(String(left)).digest();
  const rightDigest = createHash('sha256').update(String(right)).digest();
  return timingSafeEqual(leftDigest, rightDigest);
}

function validHmac(headers, rawBody, hmacSecret) {
  if (!((typeof hmacSecret === 'string' || Buffer.isBuffer(hmacSecret)) && hmacSecret.length >= 32)) return false;
  const supplied = headerValue(headers, 'x-tradingview-signature');
  if (typeof supplied !== 'string') return false;
  const match = /^sha256=([a-fA-F0-9]{64})$/.exec(supplied.trim());
  const suppliedHex = match?.[1]?.toLowerCase() ?? '0'.repeat(64);
  const expectedHex = createHmac('sha256', hmacSecret).update(rawBody).digest('hex');
  return Boolean(match) && constantTimeTextEqual(suppliedHex, expectedHex);
}

function validBearer(headers, bearerSecret) {
  if (!(typeof bearerSecret === 'string' && bearerSecret.length >= 32)) return false;
  const supplied = headerValue(headers, 'authorization');
  if (typeof supplied !== 'string') return false;
  const match = /^Bearer\s+(.+)$/i.exec(supplied.trim());
  const token = match?.[1] ?? '';
  return Boolean(match) && constantTimeTextEqual(token, bearerSecret);
}

function validBodyToken(bodyAuthToken, authTokenSecret) {
  if (!(typeof authTokenSecret === 'string' && authTokenSecret.length >= 32)) return false;
  const token = typeof bodyAuthToken === 'string' ? bodyAuthToken : '';
  return constantTimeTextEqual(token, authTokenSecret) && token.length > 0;
}

export function verifyWebhookAuth(
  { headers, rawBody, bodyAuthToken },
  { hmacSecret, bearerSecret, authTokenSecret } = {},
) {
  const hmacConfigured = typeof hmacSecret === 'string' || Buffer.isBuffer(hmacSecret);
  const bearerConfigured = typeof bearerSecret === 'string';
  const bodyTokenConfigured = typeof authTokenSecret === 'string';
  if (bodyTokenConfigured && authTokenSecret.length < 32) {
    throw new TypeError('authTokenSecret must contain at least 32 characters');
  }
  if ((!hmacConfigured || hmacSecret.length === 0)
    && (!bearerConfigured || bearerSecret.length === 0)
    && (!bodyTokenConfigured || authTokenSecret.length === 0)) {
    throw new TypeError('At least one webhook authentication secret must be configured');
  }
  if (validHmac(headers, rawBody, hmacSecret)
    || validBearer(headers, bearerSecret)
    || validBodyToken(bodyAuthToken, authTokenSecret)) return true;
  throw new WebhookError('UNAUTHORIZED', 'Webhook authentication failed', 401);
}

// -----------------------------------------------------------------------------
// Validation & Canonicalization
// -----------------------------------------------------------------------------
export const LIVE_SCHEMA_VERSION = '1';
export const ACTIONS = Object.freeze([
  'OPEN_LONG_CALL',
  'OPEN_LONG_PUT',
  'CLOSE_LONG_CALL',
  'CLOSE_LONG_PUT',
]);

const REQUIRED_FIELDS = Object.freeze([
  'schema_version',
  'alert_id',
  'sent_at',
  'strategy_id',
  'strategy_version',
  'action',
  'ticker',
]);
const OPTIONAL_FIELDS = Object.freeze([
  'target_dte',
  'strike_policy',
  'risk_hint',
  'exit_policy_id',
  'entry_alert_id',
  'trade_ref',
]);
const ALL_FIELDS = Object.freeze([...REQUIRED_FIELDS, ...OPTIONAL_FIELDS]);
const ALLOWED_SET = new Set(ALL_FIELDS);
const IDENTIFIER = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const VERSION = /^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$/;
const TICKER = /^[A-Z][A-Z0-9./-]{0,14}$/;
const ISO_WITH_ZONE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?(?:Z|[+-]\d{2}:\d{2})$/;
const BARE_TIMESTAMP_ALERT_ID = /^[0-9]+$|^\d{4}-\d{2}-\d{2}(?:[T:._-]\d{2})*(?:\.\d+)?Z?$/;
const STATIC_ALERT_ID = /^[A-Z]{1,5}$/;

function fail(code, message) {
  throw new WebhookError(code, message, 400);
}

function requireExactObject(value, field, requiredKeys) {
  if (value === null || Array.isArray(value) || typeof value !== 'object') {
    fail('INVALID_FIELD', `${field} must be an object`);
  }
  const keys = Object.keys(value);
  const unknown = keys.filter((key) => !requiredKeys.includes(key));
  const missing = requiredKeys.filter((key) => !Object.hasOwn(value, key));
  if (unknown.length > 0 || missing.length > 0) {
    fail('INVALID_FIELD', `${field} must contain exactly: ${requiredKeys.join(', ')}`);
  }
}

function requireIdentifier(value, field) {
  if (typeof value !== 'string' || value !== value.trim() || !IDENTIFIER.test(value)) {
    fail('INVALID_FIELD', `${field} has an invalid format`);
  }
}

export function toBodyBuffer(rawBody, maxBodyBytes = 64 * 1024) {
  if (!(typeof rawBody === 'string' || Buffer.isBuffer(rawBody) || rawBody instanceof Uint8Array)) {
    fail('INVALID_BODY', 'Webhook body must be raw UTF-8 bytes or a string');
  }
  const body = Buffer.isBuffer(rawBody) ? rawBody : Buffer.from(rawBody);
  if (body.byteLength === 0) fail('EMPTY_BODY', 'Webhook body cannot be empty');
  if (body.byteLength > maxBodyBytes) {
    throw new WebhookError('BODY_TOO_LARGE', `Webhook body exceeds ${maxBodyBytes} bytes`, 413);
  }
  return body;
}

export function parseAndValidatePayload(rawBody, {
  now = new Date(),
  maxAgeMs = 5 * 60 * 1000,
  maxFutureSkewMs = 30 * 1000,
  maxRiskHintContracts = 100,
  supportedSchemaVersion = LIVE_SCHEMA_VERSION,
  allowAtmOffsetStrikePolicy = true,
  // App-owned strike policy: an alert is setup context only, so at the real
  // ingress this is false and any selection field an alert tries to supply is
  // refused outright. It stays true by default so direct callers and unit tests
  // that exercise the legacy contract keep working.
  allowAlertSelectionFields = true,
} = {}) {
  if (!Number.isSafeInteger(maxRiskHintContracts) || maxRiskHintContracts < 1) {
    throw new TypeError('maxRiskHintContracts must be a positive integer');
  }
  let value;
  if (rawBody !== null && typeof rawBody === 'object' && !Buffer.isBuffer(rawBody) && !(rawBody instanceof Uint8Array)) {
    value = rawBody;
  } else {
    try {
      value = JSON.parse(Buffer.from(rawBody).toString('utf8'));
    } catch {
      fail('INVALID_JSON', 'Webhook body must be valid JSON');
    }
  }

  if (value === null || Array.isArray(value) || typeof value !== 'object') {
    fail('INVALID_PAYLOAD', 'Webhook payload must be a JSON object');
  }

  const keys = Object.keys(value);
  const unknown = keys.filter((key) => !ALLOWED_SET.has(key));
  const missing = REQUIRED_FIELDS.filter((key) => !Object.hasOwn(value, key));
  if (unknown.length > 0) fail('UNKNOWN_FIELDS', `Unknown payload fields: ${unknown.sort().join(', ')}`);
  if (missing.length > 0) fail('MISSING_FIELDS', `Missing payload fields: ${missing.join(', ')}`);

  for (const field of REQUIRED_FIELDS) {
    if (typeof value[field] !== 'string' || value[field].length === 0) {
      fail('INVALID_FIELD', `${field} must be a non-empty string`);
    }
    if (value[field] !== value[field].trim()) {
      fail('INVALID_FIELD', `${field} cannot have leading or trailing whitespace`);
    }
  }

  if (value.schema_version !== supportedSchemaVersion) {
    fail('UNSUPPORTED_SCHEMA_VERSION', `schema_version must be ${supportedSchemaVersion}`);
  }
  if (!IDENTIFIER.test(value.alert_id)) fail('INVALID_ALERT_ID', 'alert_id has an invalid format');
  if (STATIC_ALERT_ID.test(value.alert_id)) {
    fail('ALERT_ID_STATIC_DISALLOWED', 'alert_id cannot be a bare ticker or static identifier; include dynamic components like timestamp or order ID');
  }
  if (BARE_TIMESTAMP_ALERT_ID.test(value.alert_id)) {
    fail('INVALID_ALERT_ID', 'alert_id must identify the signal, not just its time (e.g. "mystrat-IWM-P-2026-07-24T13:40:00Z")');
  }
  if (!IDENTIFIER.test(value.strategy_id)) fail('INVALID_STRATEGY_ID', 'strategy_id has an invalid format');
  if (!VERSION.test(value.strategy_version)) fail('INVALID_STRATEGY_VERSION', 'strategy_version has an invalid format');
  if (!ACTIONS.includes(value.action)) fail('INVALID_ACTION', 'action is not supported');
  if (!TICKER.test(value.ticker)) fail('INVALID_TICKER', 'ticker must be an uppercase symbol');
  if (!ISO_WITH_ZONE.test(value.sent_at)) fail('INVALID_SENT_AT', 'sent_at must be an ISO-8601 timestamp with a timezone');

  const sentAtMs = Date.parse(value.sent_at);
  if (!Number.isFinite(sentAtMs)) fail('INVALID_SENT_AT', 'sent_at is not a valid timestamp');
  const nowMs = now instanceof Date ? now.getTime() : Number(now);
  if (!Number.isFinite(nowMs)) throw new TypeError('now must be a valid Date or epoch milliseconds');
  if (nowMs - sentAtMs > maxAgeMs) fail('ALERT_TOO_OLD', 'Alert timestamp is outside the accepted age window');
  if (sentAtMs - nowMs > maxFutureSkewMs) fail('ALERT_FROM_FUTURE', 'Alert timestamp exceeds the accepted clock skew');

  if (Object.hasOwn(value, 'target_dte')) {
    if (!allowAlertSelectionFields) {
      fail('EXPIRY_POLICY_NOT_ALLOWED',
        'target_dte is not accepted from TradingView; expiry is owned by the app strategy profile');
    }
    if (!Number.isSafeInteger(value.target_dte) || value.target_dte < 0 || value.target_dte > 3650) {
      fail('INVALID_TARGET_DTE', 'target_dte must be an integer from 0 through 3650');
    }
  }
  if (Object.hasOwn(value, 'strike_policy')) {
    if (!allowAlertSelectionFields) {
      fail('STRIKE_POLICY_NOT_ALLOWED',
        'strike_policy is not accepted from TradingView; strike selection is owned by the app strategy profile');
    }
    const policyType = value.strike_policy && typeof value.strike_policy === 'object'
      ? value.strike_policy.type
      : undefined;
    if (policyType === 'ATM_OFFSET') {
      if (!allowAtmOffsetStrikePolicy) {
        fail('STRIKE_POLICY_NOT_ALLOWED',
          'strike_policy ATM_OFFSET is not accepted from TradingView; omit strike_policy and let the app apply its configured strike band');
      }
      requireExactObject(value.strike_policy, 'strike_policy', ['type', 'offset']);
      if (!Number.isSafeInteger(value.strike_policy.offset)) {
        fail('INVALID_STRIKE_POLICY', 'strike_policy must use ATM_OFFSET with an integer offset');
      }
    } else if (policyType === 'TARGET_RANGE') {
      requireExactObject(value.strike_policy, 'strike_policy', ['type']);
    } else {
      fail('INVALID_STRIKE_POLICY', 'strike_policy must use ATM_OFFSET or TARGET_RANGE');
    }
  }
  if (Object.hasOwn(value, 'risk_hint')) {
    requireExactObject(value.risk_hint, 'risk_hint', ['max_contracts']);
    if (!Number.isSafeInteger(value.risk_hint.max_contracts)
      || value.risk_hint.max_contracts < 1
      || value.risk_hint.max_contracts > maxRiskHintContracts) {
      fail('INVALID_RISK_HINT', `risk_hint.max_contracts must be from 1 through ${maxRiskHintContracts}`);
    }
  }
  for (const field of ['exit_policy_id', 'entry_alert_id', 'trade_ref']) {
    if (Object.hasOwn(value, field)) requireIdentifier(value[field], field);
  }

  const isOpen = value.action === 'OPEN_LONG_CALL' || value.action === 'OPEN_LONG_PUT';
  if (isOpen) {
    if (Object.hasOwn(value, 'entry_alert_id') || Object.hasOwn(value, 'trade_ref')) {
      fail('INVALID_ACTION_FIELDS', 'Open alerts cannot contain close-reference fields');
    }
    if (!Object.hasOwn(value, 'target_dte')) {
      value.target_dte = 0;
    }
    if (!Object.hasOwn(value, 'strike_policy')) {
      value.strike_policy = { type: 'TARGET_RANGE' };
    }
  } else {
    if (['target_dte', 'strike_policy', 'risk_hint', 'exit_policy_id'].some((field) => Object.hasOwn(value, field))) {
      fail('INVALID_ACTION_FIELDS', 'Close alerts cannot contain open-selection fields');
    }
    const references = ['entry_alert_id', 'trade_ref'].filter((field) => Object.hasOwn(value, field));
    if (references.length !== 1) {
      fail('MISSING_CLOSE_REFERENCE', 'Close alerts require exactly one entry_alert_id or trade_ref');
    }
  }

  const normalized = {};
  for (const field of ALL_FIELDS) {
    if (!Object.hasOwn(value, field)) continue;
    if (field === 'strike_policy' || field === 'risk_hint') {
      normalized[field] = Object.freeze({ ...value[field] });
    } else {
      normalized[field] = value[field];
    }
  }
  return Object.freeze(normalized);
}

function canonicalize(value) {
  if (Array.isArray(value)) return value.map(canonicalize);
  if (value !== null && typeof value === 'object') {
    return Object.fromEntries(Object.keys(value).sort().map((key) => [key, canonicalize(value[key])]));
  }
  return value;
}

export function canonicalPayload(payload) {
  return JSON.stringify(canonicalize(payload));
}

function extractBodyAuth(rawBody) {
  try {
    const parsed = JSON.parse(rawBody.toString('utf8'));
    if (parsed === null || Array.isArray(parsed) || typeof parsed !== 'object') {
      return { bodyAuthToken: undefined, strippedPayload: parsed };
    }
    const bodyAuthToken = parsed.auth_token;
    const strippedPayload = Object.fromEntries(
      Object.entries(parsed).filter(([key]) => key !== 'auth_token'),
    );
    return { bodyAuthToken, strippedPayload };
  } catch {
    return { bodyAuthToken: undefined, strippedPayload: undefined };
  }
}

// -----------------------------------------------------------------------------
// Ingress
// -----------------------------------------------------------------------------
export class TradingViewWebhookIngress {
  constructor({
    store,
    hmacSecret,
    bearerSecret,
    authTokenSecret,
    source = 'tradingview',
    maxBodyBytes = 64 * 1024,
    maxAgeMs = 5 * 60 * 1000,
    maxFutureSkewMs = 30 * 1000,
    maxRiskHintContracts = 100,
    allowedTickers = undefined,
    allowedStrategies = undefined,
    executionEligible = false,
    managementResolver = () => ({ mode: 'APP_MANAGED', managementProfileId: null }),
    clock = () => new Date(),
    logger = undefined,
  }) {
    if (!store) throw new TypeError('store is required');
    if (!Number.isSafeInteger(maxRiskHintContracts) || maxRiskHintContracts < 1) {
      throw new TypeError('maxRiskHintContracts must be a positive integer');
    }
    this.store = store;
    this.auth = { hmacSecret, bearerSecret, authTokenSecret };
    this.source = source;
    this.maxBodyBytes = maxBodyBytes;
    this.maxAgeMs = maxAgeMs;
    this.maxFutureSkewMs = maxFutureSkewMs;
    this.maxRiskHintContracts = maxRiskHintContracts;
    this.allowedTickers = allowedTickers === undefined ? null : new Set(allowedTickers);
    this.allowedStrategies = allowedStrategies === undefined ? null : new Set(allowedStrategies);
    if (typeof executionEligible !== 'boolean') throw new TypeError('executionEligible must be boolean');
    this.executionEligible = executionEligible;
    if (typeof managementResolver !== 'function') throw new TypeError('managementResolver must be a function');
    this.managementResolver = managementResolver;
    this.clock = clock;
    this.logger = logger;
  }

  handle({ headers = {}, rawBody }) {
    const body = toBodyBuffer(rawBody, this.maxBodyBytes);
    const { bodyAuthToken, strippedPayload } = extractBodyAuth(body);
    verifyWebhookAuth({ headers, rawBody: body, bodyAuthToken }, this.auth);
    const payload = parseAndValidatePayload(strippedPayload === undefined ? body : strippedPayload, {
      now: this.clock(),
      maxAgeMs: this.maxAgeMs,
      maxFutureSkewMs: this.maxFutureSkewMs,
      maxRiskHintContracts: this.maxRiskHintContracts,
      allowAtmOffsetStrikePolicy: false,
      allowAlertSelectionFields: false,
    });
    if (this.allowedTickers && !this.allowedTickers.has(payload.ticker)) {
      throw new WebhookError('SYMBOL_NOT_ALLOWED', 'ticker is not in the local TradingView allowlist', 400);
    }
    if (this.allowedStrategies && this.allowedStrategies.size > 0
      && !this.allowedStrategies.has(payload.strategy_id)) {
      throw new WebhookError('STRATEGY_NOT_ALLOWED', 'strategy_id is not in the local TradingView allowlist', 400);
    }
    const payloadHash = createHash('sha256').update(canonicalPayload(payload)).digest('hex');
    const ownership = this.managementResolver();
    const executionEligible = this.executionEligible && ownership.mode === 'APP_MANAGED';
    const received = this.store.receive({
      source: this.source,
      alertId: payload.alert_id,
      payloadHash,
      payload,
      executionEligible,
      managementMode: ownership.mode,
      managementPolicyId: ownership.managementProfileId || null,
      managementPolicy: ownership.managementPolicy || null,
    });

    this.logger?.info?.('TradingView alert accepted', redact({
      source: this.source,
      alert_id: payload.alert_id,
      correlation_id: received.correlationId,
      intent_id: received.intentId,
      duplicate: received.duplicate,
    }));

    return Object.freeze({
      statusCode: 202,
      headers: { 'content-type': 'application/json' },
      body: Object.freeze({
        accepted: true,
        status: received.status,
        alert_id: payload.alert_id,
        correlation_id: received.correlationId,
        intent_id: received.intentId,
        duplicate: received.duplicate,
      }),
    });
  }
}

// -----------------------------------------------------------------------------
// Alert Processor
// -----------------------------------------------------------------------------
function isAmbiguous(error) {
  if (error instanceof SubmissionUnknownError) return true;
  if (error?.ambiguous === true) return true;
  if (error?.definitive === true) return false;
  return true;
}

export class AlertProcessor {
  constructor({ store, brokerAdapter, maxAgeMs = null, logger = undefined }) {
    if (!store) throw new TypeError('store is required');
    if (typeof brokerAdapter?.placeTrade !== 'function') {
      throw new TypeError('brokerAdapter.placeTrade is required');
    }
    this.store = store;
    this.brokerAdapter = brokerAdapter;
    this.maxAgeMs = maxAgeMs;
    this.logger = logger;
  }

  async processNext({ source = 'tradingview' } = {}) {
    const intentId = this.store.findNextReady(source, this.maxAgeMs);
    return intentId === null ? null : this.processIntent(intentId);
  }

  async processIntent(intentId) {
    const prepared = this.store.prepareSubmission(intentId);
    if (!prepared) return null;
    if (!prepared.claimed) return this.store.getIntent(intentId);

    const { intent, orderId, idempotencyKey } = prepared;
    try {
      const result = await this.brokerAdapter.placeTrade(Object.freeze({
        broker: 'ROBINHOOD',
        idempotencyKey,
        intentId: intent.id,
        correlationId: intent.correlation_id,
        source: intent.source,
        alertId: intent.alertId,
        managementMode: intent.managementMode,
        managementPolicyId: intent.managementPolicyId,
        managementPolicy: intent.managementPolicy,
        signal: Object.freeze({ ...intent.payload }),
      }));

      if (result?.status === 'BLOCKED') {
        const errorCode = safeErrorCode({ code: result.code }, 'ORDER_BLOCKED');
        return this.store.finishSubmission(intent.id, orderId, { status: 'BLOCKED', errorCode });
      }
      if (result?.status !== 'SUBMITTED' || typeof result.brokerOrderId !== 'string' || result.brokerOrderId.length === 0) {
        const error = new Error('Broker adapter returned an indeterminate result');
        error.ambiguous = true;
        error.code = 'INDETERMINATE_RESULT';
        throw error;
      }
      return this.store.finishSubmission(intent.id, orderId, {
        status: 'SUBMITTED',
        brokerOrderId: result.brokerOrderId,
      });
    } catch (error) {
      const unknown = isAmbiguous(error);
      const status = unknown ? 'SUBMISSION_UNKNOWN' : 'FAILED';
      const errorCode = safeErrorCode(error, unknown ? 'SUBMISSION_UNKNOWN' : 'SUBMISSION_FAILED');
      this.logger?.error?.('Alert processing ended without submission confirmation', redact({
        intent_id: intent.id,
        alert_id: intent.alertId,
        status,
        error_code: errorCode,
      }));
      return this.store.finishSubmission(intent.id, orderId, { status, errorCode });
    }
  }
}
