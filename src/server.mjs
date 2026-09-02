import http from 'node:http';
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdirSync, chmodSync, readFileSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { extname, join, normalize, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

import {
  canonicalPayload,
  DedupeConflictError,
  AlertProcessor,
  TradingViewStore,
  TradingViewWebhookIngress,
  WebhookError,
} from './tradingview/index.js';
import { OperatorStore } from './operator/store.js';
import {
  StrategyProfileError,
  matchStrategyProfile,
  profileAuditSnapshot,
  profileToSignalOverlay,
} from './strategy/profiles.js';

const SRC_DIR = fileURLToPath(new URL('.', import.meta.url));
const ROOT = resolve(join(SRC_DIR, '..'));
const UI_DIR = join(SRC_DIR, 'ui');
const CORE_DIR = join(SRC_DIR, 'core');

// Loads project-local `.env` (gitignored) into process.env for keys that
// aren't already set, so a real shell export always takes precedence. No
// dotenv dependency — this project's Node side is stdlib-only.
function loadEnvFile(path) {
  let content;
  try {
    content = readFileSync(path, 'utf8');
  } catch {
    return;
  }
  for (const line of content.split('\n')) {
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith('#')) continue;
    const eq = trimmed.indexOf('=');
    if (eq === -1) continue;
    const key = trimmed.slice(0, eq).trim();
    let value = trimmed.slice(eq + 1).trim();
    if (value.length >= 2 && (value[0] === '"' || value[0] === "'") && value[0] === value[value.length - 1]) {
      value = value.slice(1, -1);
    }
    if (!(key in process.env)) process.env[key] = value;
  }
}
loadEnvFile(join(ROOT, '.env'));

const PORT = integerEnv('PORT', 4173, 1, 65535);
const INGRESS_PORT = integerEnv('QT_WEBHOOK_INGRESS_PORT', 4180, 1, 65535);
if (INGRESS_PORT === PORT) throw new Error('QT_WEBHOOK_INGRESS_PORT must differ from PORT');
const DESKTOP_PARENT_PID = process.env.QT_DESKTOP_PARENT_PID
  ? integerEnv('QT_DESKTOP_PARENT_PID', 0, 1, 2_147_483_647)
  : null;
const DESKTOP_INSTANCE_TOKEN = process.env.QT_DESKTOP_INSTANCE_TOKEN || null;
const MODE = process.env.QT_TRADING_MODE || 'capture_only';
// When true (current default), TradingView alerts are auto-submitted with
// zero human review once ownership is APP_MANAGED (the default -- see
// src/operator/store.js). This is not a paper-only guarantee: whether the
// resulting order is paper or live is decided entirely by the Python core's
// account config (core/quickytrade_core/config.py), not by this flag or by
// QT_TRADING_MODE.
const APP_MANAGEMENT_EXECUTION_AVAILABLE = true;
if (!['capture_only', 'core_execution'].includes(MODE)) {
  throw new Error('QT_TRADING_MODE must be capture_only or core_execution');
}

const DATA_DIR = resolve(process.env.QT_DATA_DIR || join(ROOT, 'data'));
mkdirSync(DATA_DIR, { recursive: true, mode: 0o700 });
try { chmodSync(DATA_DIR, 0o700); } catch {}

const DATABASE_PATH = join(DATA_DIR, 'tradingview.sqlite');
const WEBHOOK_SECRET = process.env.QT_WEBHOOK_SECRET || '';
const WEBHOOK_CONFIGURED = WEBHOOK_SECRET.length >= 32;
const CORE_URL = (process.env.QT_CORE_URL || 'http://127.0.0.1:8765').replace(/\/$/, '');
const CORE_TOKEN = process.env.QT_CORE_TOKEN || '';
const WEBHOOK_MAX_BODY = integerEnv('QT_WEBHOOK_MAX_BODY_BYTES', 32 * 1024, 1024, 256 * 1024);
const WEBHOOK_MAX_AGE_MS = integerEnv('QT_WEBHOOK_MAX_AGE_MS', 5 * 60 * 1000, 1_000, 60 * 60 * 1000);
const WEBHOOK_MAX_FUTURE_SKEW_MS = integerEnv('QT_WEBHOOK_MAX_FUTURE_SKEW_MS', 30 * 1000, 0, 5 * 60 * 1000);
const ALLOWED_TICKERS = new Set((process.env.QT_ALLOWED_TICKERS || process.env.QT_ALLOWED_SYMBOLS || 'QQQ').split(',').map((value) => value.trim()).filter(Boolean));
const ALLOWED_STRATEGIES = new Set((process.env.QT_ALLOWED_STRATEGIES || '').split(',').map((value) => value.trim()).filter(Boolean));

const safeLogger = {
  info(message, fields) { safeLoggerMessage('info', message, fields); },
  error(message, fields) { safeLoggerMessage('error', message, fields); },
};

const store = new TradingViewStore(DATABASE_PATH);
const operatorStore = new OperatorStore(DATABASE_PATH);
const ingress = WEBHOOK_CONFIGURED ? new TradingViewWebhookIngress({
  store,
  hmacSecret: WEBHOOK_SECRET,
  bearerSecret: WEBHOOK_SECRET,
  authTokenSecret: WEBHOOK_SECRET,
  maxBodyBytes: WEBHOOK_MAX_BODY,
  maxAgeMs: WEBHOOK_MAX_AGE_MS,
  maxFutureSkewMs: WEBHOOK_MAX_FUTURE_SKEW_MS,
  maxRiskHintContracts: Number(process.env.QT_MAX_RISK_HINT_CONTRACTS || process.env.QT_MAX_CONTRACTS_PER_ORDER || 50),
  allowedTickers: ALLOWED_TICKERS,
  allowedStrategies: ALLOWED_STRATEGIES,
  executionEligible: MODE === 'core_execution' && APP_MANAGEMENT_EXECUTION_AVAILABLE,
  managementResolver: () => {
    const ownership = operatorStore.tradingViewOwnership();
    return {
      ...ownership,
      managementPolicy: operatorStore.managementPolicy(ownership.managementProfileId),
    };
  },
  logger: safeLogger,
}) : null;

let coreSnapshot = {
  ready: false,
  environment: null,
  strikeSelection: null,
  status: MODE === 'core_execution' ? 'CHECKING' : 'NOT_REQUIRED',
  checkedAt: null,
  reason: MODE === 'core_execution' ? 'CORE_NOT_CHECKED' : 'CAPTURE_ONLY',
  accountMask: null,
  robinhoodAuthRequired: false,
};

// Mirrors coreSnapshot exactly (see checkCore/checkPositions below), but for
// GET /private/v1/positions. `items` is `null` whenever `status !== 'OK'` --
// never `[]` -- so a caller can never mistake "the poll failed/hasn't run
// yet" for "the broker confirmed zero open positions" (AGENTS.md: never
// render missing broker evidence as a false-empty/zero state).
let positionSnapshot = {
  status: MODE === 'core_execution' ? 'CHECKING' : 'NOT_REQUIRED',
  items: null,
  checkedAt: null,
  reason: MODE === 'core_execution' ? 'POSITIONS_NOT_CHECKED' : 'CAPTURE_ONLY',
};

// checkCore()'s own /healthz timeout (2s) is fine for a single lightweight
// readiness ping. GET /private/v1/positions/protection can, in the worst
// case, read across several joined sqlite tables while briefly contending
// with the same shared RLock an in-flight broker-call evidence commit holds
// -- the same reasoning that already widened brokerAdapter.placeTrade/
// previewManualIntent's submit/preview timeouts (see their fetch calls
// below) away from a too-tight ~10s budget. Reusing that same widened-timeout
// philosophy here (rather than checkCore's tight 2s) avoids turning a
// merely-slow-but-healthy poll into a spurious "positions unavailable" flap.
const POSITIONS_TIMEOUT_MS = 15_000;

const sseClients = new Set();

function broadcastEvent(type, data = {}) {
  const payload = `event: ${type}\ndata: ${JSON.stringify({ ...data, timestamp: new Date().toISOString() })}\n\n`;
  for (const res of sseClients) {
    try {
      res.write(payload);
    } catch {
      sseClients.delete(res);
    }
  }
}

const sseHeartbeat = setInterval(() => {
  for (const res of sseClients) {
    try {
      res.write(': ping\n\n');
    } catch {
      sseClients.delete(res);
    }
  }
}, 25_000);
sseHeartbeat.unref?.();

// Lifecycle management for the separate `python -m quickytrade_core` process.
// server.mjs only ever talks to the core over loopback HTTP (see checkCore
// below); this section optionally also owns spawning/stopping that process so
// an operator can recover from a dead core without a terminal. Only ever one
// child is tracked — if a core is already listening on CORE_URL (started
// outside this app), `start` will still spawn a second process and let it
// fail to bind, surfacing that failure in the captured log tail rather than
// silently doing nothing.
const CORE_LOG_LIMIT = 200;
let coreProcess = null;
let coreProcessState = 'stopped'; // 'stopped' | 'starting' | 'running' | 'exited'
let coreProcessStartedAt = null;
let coreProcessExitInfo = null;
let coreProcessLog = [];

// The core's raw stderr is surfaced by GET /api/core/process, which any local
// process can read. A Python traceback can carry the bearer token from a
// request repr, and broker account identifiers appear in ordinary core logging --
// neither belongs in a readable buffer. Scrub before the line is ever stored,
// so nothing sensitive is retained even in memory.
function scrubCoreLogLine(line) {
  let scrubbed = String(line);
  for (const secret of [CORE_TOKEN, WEBHOOK_SECRET]) {
    if (secret && secret.length >= 8) scrubbed = scrubbed.split(secret).join('[redacted]');
  }
  return scrubbed
    .replace(/\b(bearer|token|secret|password|authorization)\b(\s*[:=]\s*|\s+)\S+/gi, '$1$2[redacted]')
    .replace(/\b(DU|U)\d{5,}\b/g, (match) => maskAccount(match));
}

function appendCoreLog(stream, text) {
  for (const line of String(text).split('\n')) {
    if (!line.trim()) continue;
    coreProcessLog.push({ stream, line: scrubCoreLogLine(line), at: new Date().toISOString() });
  }
  if (coreProcessLog.length > CORE_LOG_LIMIT) {
    coreProcessLog = coreProcessLog.slice(-CORE_LOG_LIMIT);
  }
}

function startCoreProcess() {
  if (MODE !== 'core_execution') {
    return { started: false, reason: 'CAPTURE_ONLY_MODE' };
  }
  if (coreProcess && coreProcessState !== 'exited') {
    return { started: false, reason: 'ALREADY_RUNNING' };
  }

  const coreEnv = { ...process.env, PYTHONPATH: '.' };
  // Deliberately does NOT inject a QT_RH_SIMULATED default here. The core
  // loads its own core/.env with os.environ.setdefault (see __main__.py), so
  // anything this process puts in the child environment *wins over the core's
  // own config file* -- injecting 'true' silently pinned every app-managed
  // core to simulation no matter what core/.env said, while core/.env sat
  // there reading QT_RH_SIMULATED=false. Safety is unchanged by dropping it:
  // config.py already defaults rh_simulated to true when the variable is
  // absent, so an unconfigured core still simulates. The difference is that
  // the core's own file is now authoritative instead of silently overridden.

  coreProcessLog = [];
  coreProcessExitInfo = null;
  const child = spawn('python3', ['-m', 'quickytrade_core'], {
    cwd: CORE_DIR,
    env: coreEnv,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  coreProcess = child;
  coreProcessState = 'starting';
  coreProcessStartedAt = new Date().toISOString();
  child.stdout.on('data', (chunk) => appendCoreLog('stdout', chunk));
  child.stderr.on('data', (chunk) => appendCoreLog('stderr', chunk));
  child.on('spawn', () => {
    if (coreProcess === child) {
      coreProcessState = 'running';
      broadcastEvent('core_state_changed', { state: 'running' });
    }
  });
  child.on('error', (error) => {
    appendCoreLog('stderr', `spawn error: ${error.message}`);
    if (coreProcess === child) {
      coreProcessState = 'exited';
      coreProcessExitInfo = { code: null, signal: null, error: error.message, at: new Date().toISOString() };
      broadcastEvent('core_state_changed', { state: 'exited', error: error.message });
    }
  });
  child.on('exit', (code, signal) => {
    if (coreProcess === child) {
      coreProcessState = 'exited';
      coreProcessExitInfo = { code, signal, error: null, at: new Date().toISOString() };
      broadcastEvent('core_state_changed', { state: 'exited', code, signal });
    }
  });
  return { started: true };
}

function stopCoreProcess() {
  if (!coreProcess || coreProcessState === 'exited') {
    return { stopped: false, reason: 'NOT_RUNNING' };
  }
  coreProcess.kill('SIGTERM');
  return { stopped: true };
}

function coreStartFailureMessage(reason) {
  if (reason === 'CAPTURE_ONLY_MODE') return 'QT_TRADING_MODE is capture_only; the core process is not used in this mode.';
  if (reason === 'ALREADY_RUNNING') return 'A managed core process is already running or starting.';
  return 'The core process could not be started.';
}

function coreProcessSnapshot() {
  return {
    state: coreProcessState,
    pid: coreProcess && coreProcessState !== 'exited' ? coreProcess.pid : null,
    startedAt: coreProcessStartedAt,
    exit: coreProcessExitInfo,
    managed: coreProcess !== null,
    logTail: coreProcessLog.slice(-40),
  };
}
let drainRunning = false;
let webhookInFlight = 0;
const rateWindows = new Map();

function coreManagementPolicy(policyId, snapshot = null) {
  const policy = snapshot || operatorStore.managementPolicy(policyId);
  if (!policy) return null;
  const wire = {
    policyId: policy.id,
    version: policy.version,
    takeProfitLevels: policy.targets.map((target) => ({
      levelId: target.id,
      triggerPercent: String(target.profitBps / 100),
      allocationPercent: String(target.allocationBps / 100),
    })),
    stopLossPercent: String(policy.stop.lossBps / 100),
  };
  if (policy.stop && policy.stop.coverageBps !== undefined) {
    wire.stopCoveragePercent = String(policy.stop.coverageBps / 100);
  }
  if (Array.isArray(policy.transitions) && policy.transitions.length > 0) {
    // Wire-boundary transform: the store keys transitions by the
    // "<levelId>_FILLED" event convention (e.g. "TP1_FILLED"); the core's
    // takeProfitLevels are keyed by bare levelId ("TP1"), so strip the
    // "_FILLED" suffix here. Store-side distanceBps (integer basis points)
    // becomes core-side distancePercent (percent-as-decimal-string), matching
    // the stopLossPercent/triggerPercent/allocationPercent convention.
    wire.transitions = policy.transitions.map((transition) => {
      const after = typeof transition.after === 'string' && transition.after.endsWith('_FILLED')
        ? transition.after.slice(0, -'_FILLED'.length)
        : transition.after;
      const entry = { after, action: transition.action };
      if (transition.action === 'TRAIL_FRESH_BID' && transition.distanceBps !== undefined) {
        entry.distancePercent = String(transition.distanceBps / 100);
      }
      return entry;
    });
  }
  return wire;
}

// Appends a strategy-profile decision to the alert's durable event log, and
// reports whether the write landed. The caller decides what a failure means:
// on the applied path the write happens before the broker call, so a failure
// there is turned into a refusal rather than being swallowed -- an order nobody
// can trace back to the policy that authorized it is worse than no order.
function recordStrategyDecision(intentId, decision) {
  try {
    if (!Number.isSafeInteger(intentId)) throw new Error('a durable intent id is required');
    store.recordStrategyDecision(intentId, decision);
    return true;
  } catch (cause) {
    safeLogger.error?.('A strategy profile decision could not be recorded', {
      intent_id: intentId ?? null,
      reason: cause.message,
    });
    return false;
  }
}

const brokerAdapter = {
  async placeTrade(request) {
    if (MODE !== 'core_execution') return { status: 'BLOCKED', code: 'CAPTURE_ONLY' };
    if (!coreSnapshot.ready) return { status: 'BLOCKED', code: coreSnapshot.reason || 'CORE_NOT_READY' };
    if (!ALLOWED_TICKERS.has(request.signal?.ticker)) return { status: 'BLOCKED', code: 'SYMBOL_NOT_ALLOWED' };
    if (ALLOWED_STRATEGIES.size > 0 && !ALLOWED_STRATEGIES.has(request.signal?.strategy_id)) {
      return { status: 'BLOCKED', code: 'STRATEGY_NOT_ALLOWED' };
    }

    // The core's _parse_request rejects any field outside its declared contract
    // (broker/idempotencyKey/intentId/correlationId/source/alertId/signal plus
    // optional ownership/managementMode/managementPolicy), so this must be built
    // from an explicit allowlist rather than spreading `request` -- internal-only
    // fields like managementPolicyId (a local lookup key, never part of the wire
    // contract) would otherwise reach the core and be rejected as unrecognized.
    const signal = { ...(request.signal || {}) };

    // App-owned strategy profiles are the only authority for strike, expiry, and
    // sizing on an alert-driven entry, now that the ingress refuses those fields
    // from TradingView. This is deliberately fail-closed: with no matching
    // enabled profile there is no policy at all, and submitting anyway would
    // execute on defaults nobody chose, so the entry is refused instead.
    //
    // Manual entries are untouched. There the operator is present and picks the
    // selection explicitly in the UI, so a profile is not what authorizes them.
    //
    // A TradingView-sourced close (anything other than OPEN_LONG_CALL/
    // OPEN_LONG_PUT) must bypass this gate entirely. A close carries no strike,
    // expiry, or sizing decision for a profile to authorize -- there is nothing
    // here to gate on -- and the correlation/quantity/broker-evidence checks
    // elsewhere on the close path are the real authorization for an exit. Gating
    // closes on a strategy profile would mean a TradingView exit signal can
    // never execute once the entry that opened it has no (or no longer has a)
    // matching profile, which is a real regression, not a safety improvement.
    // A general "is this an open" rule, not an enumeration of today's two
    // open action strings -- matches the core's own _parse_request, which
    // gates its open-only signal fields on `action.startswith("OPEN_")`.
    // A future open-type action (e.g. a spread leg) is covered by
    // construction instead of depending on this literal being kept in sync.
    const isOpenAction = typeof signal.action === 'string' && signal.action.startsWith('OPEN_');
    if (request.source === 'tradingview' && isOpenAction) {
      let outcome;
      try {
        outcome = matchStrategyProfile(operatorStore.strategyProfiles(), {
          strategy_id: signal.strategy_id,
          ticker: signal.ticker,
          action: signal.action,
        });
      } catch (cause) {
        // A stored profile that no longer validates must not fall through to a
        // permissive submit, so a load failure is itself a refusal.
        const blocked = {
          gate: 'GATE-002',
          code: cause instanceof StrategyProfileError ? 'STRATEGY_PROFILE_INVALID' : 'STRATEGY_PROFILE_UNREADABLE',
          message: cause.message,
        };
        recordStrategyDecision(request.intentId, { blocked });
        return { status: 'BLOCKED', ...blocked };
      }
      if (outcome.blocked) {
        recordStrategyDecision(request.intentId, { blocked: outcome.blocked });
        return { status: 'BLOCKED', ...outcome.blocked };
      }
      // The overlay is applied last and wins over anything already on the
      // signal, so no alert-supplied value can survive into the core request.
      Object.assign(signal, profileToSignalOverlay(outcome.matched));
      // Recorded before the broker call, so the policy that was in force stays
      // reconstructable even when the submission outcome ends up ambiguous.
      if (!recordStrategyDecision(request.intentId, { applied: profileAuditSnapshot(outcome.matched) })) {
        return {
          status: 'BLOCKED',
          gate: 'GATE-002',
          code: 'STRATEGY_AUDIT_UNWRITABLE',
          message: 'The strategy profile audit record could not be written, so the entry was not submitted',
        };
      }
    }

    if (!signal.capital_per_trade_dollars && (request.source === 'tradingview' || !request.source)) {
      const activeProfile = operatorStore.getSelectedProfile() || operatorStore.getProfile('robinhood-sim');
      const appCapital = activeProfile?.capitalPerTradeDollars || process.env.QT_CAPITAL_PER_TRADE_DOLLARS || null;
      if (appCapital) {
        signal.capital_per_trade_dollars = String(appCapital);
      }
    }
    const coreRequest = {
      broker: request.broker,
      idempotencyKey: request.idempotencyKey,
      intentId: request.intentId,
      correlationId: request.correlationId,
      source: request.source === 'manual' ? 'MANUAL_UI' : request.source,
      alertId: request.alertId,
      signal,
      ownership: 'APP_OWNED',
    };
    if (request.managementMode) coreRequest.managementMode = request.managementMode;
    if (request.managementMode === 'APP_MANAGED') {
      const policy = coreManagementPolicy(request.managementPolicyId, request.managementPolicy);
      if (!policy) return { status: 'BLOCKED', code: 'MANAGEMENT_POLICY_NOT_FOUND' };
      coreRequest.managementPolicy = policy;
    }

    let response;
    try {
      response = await fetch(`${CORE_URL}/private/v1/place-trade`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: `Bearer ${CORE_TOKEN}`,
        },
        body: JSON.stringify(coreRequest),
        // A TARGET_RANGE submit re-scans up to strike_candidate_count listed
        // strikes (qualify + live quote per candidate, sequentially) on top of
        // the qualify/quote/market-rule/placeOrder+ack chain, so real round trips
        // can comfortably exceed 10s under normal (non-degraded) conditions. An
        // abort here only ever yields a safe SUBMISSION_UNKNOWN, never a duplicate
        // order, but firing it too early turns healthy-but-slow submits into
        // spurious ambiguous outcomes.
        signal: AbortSignal.timeout(30_000),
      });
    } catch (cause) {
      const error = new Error('The execution core submission outcome is unknown', { cause });
      error.code = 'CORE_TRANSPORT_UNKNOWN';
      error.ambiguous = true;
      throw error;
    }

    const result = await response.json().catch(() => ({}));
    if (result.status === 'SUBMISSION_UNKNOWN') {
      const error = new Error('The execution core reported an unknown submission outcome');
      error.code = machineCode(result.code, 'CORE_SUBMISSION_UNKNOWN');
      error.ambiguous = true;
      throw error;
    }
    if (response.status >= 500) {
      const error = new Error('The execution core failed after receiving the submission request');
      error.code = machineCode(result.code, 'CORE_SERVER_UNKNOWN');
      error.ambiguous = true;
      throw error;
    }
    if (result.status === 'BLOCKED' || response.status >= 400) {
      return { status: 'BLOCKED', code: machineCode(result.code, 'CORE_BLOCKED') };
    }
    const brokerOrderId = result.brokerOrderId ?? result.broker_order_id;
    if (result.status === 'SUBMITTED' && brokerOrderId !== undefined && brokerOrderId !== null) {
      return { status: 'SUBMITTED', brokerOrderId: String(brokerOrderId) };
    }
    const error = new Error('The execution core returned an indeterminate result');
    error.code = 'CORE_INDETERMINATE';
    error.ambiguous = true;
    throw error;
  },

  // Thin proxy to the core's /private/v1/close-trade (Phase 5), mirroring
  // placeTrade's exact evidence/ambiguous-outcome mapping above -- this is a
  // real reduce-only broker SELL (or, for FULL_FLATTEN, a cancel-every-leg-
  // then-SELL sequence), so it gets the identical rigor, not a shortcut.
  async closeTrade(request) {
    if (MODE !== 'core_execution') return { status: 'BLOCKED', code: 'CAPTURE_ONLY' };
    if (!coreSnapshot.ready) return { status: 'BLOCKED', code: coreSnapshot.reason || 'CORE_NOT_READY' };

    let response;
    try {
      response = await fetch(`${CORE_URL}/private/v1/close-trade`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: `Bearer ${CORE_TOKEN}`,
        },
        body: JSON.stringify(request),
        // Same widened-timeout rationale as placeTrade's fetch above -- a
        // FULL_FLATTEN cancels every working protection leg (N sequential
        // cancel_order round trips) before its one flattening SELL, so this
        // can legitimately take longer than a plain open. An abort here only
        // ever yields a safe SUBMISSION_UNKNOWN, never a duplicate SELL.
        signal: AbortSignal.timeout(30_000),
      });
    } catch (cause) {
      const error = new Error('The execution core close/flatten outcome is unknown', { cause });
      error.code = 'CORE_CLOSE_TRANSPORT_UNKNOWN';
      error.ambiguous = true;
      throw error;
    }

    const result = await response.json().catch(() => ({}));
    if (result.status === 'SUBMISSION_UNKNOWN') {
      const error = new Error('The execution core reported an unknown close/flatten outcome');
      error.code = machineCode(result.code, 'CORE_CLOSE_SUBMISSION_UNKNOWN');
      error.ambiguous = true;
      throw error;
    }
    if (response.status >= 500) {
      const error = new Error('The execution core failed after receiving the close/flatten request');
      error.code = machineCode(result.code, 'CORE_CLOSE_SERVER_UNKNOWN');
      error.ambiguous = true;
      throw error;
    }
    if (result.status === 'BLOCKED' || response.status >= 400) {
      return { status: 'BLOCKED', code: machineCode(result.code, 'CORE_CLOSE_BLOCKED') };
    }
    const brokerOrderId = result.brokerOrderId ?? result.broker_order_id;
    if (result.status === 'SUBMITTED' && brokerOrderId !== undefined && brokerOrderId !== null) {
      return { status: 'SUBMITTED', brokerOrderId: String(brokerOrderId), quantity: result.quantity ?? null };
    }
    const error = new Error('The execution core returned an indeterminate close/flatten result');
    error.code = 'CORE_CLOSE_INDETERMINATE';
    error.ambiguous = true;
    throw error;
  },
};

// maxAgeMs is the same budget the ingress applies to `sent_at`, but enforced
// again at *drain* time. Ingress freshness alone is not enough: an alert
// accepted while the core was down sits READY for as long as the outage lasts,
// and the queue then flushes the whole backlog within milliseconds of
// reconnect -- three stale 0DTE entries went out that way. Without this, the
// only thing standing between a hours-old signal and a live order is the
// core's own age check on the far side of an HTTP hop.
const processor = new AlertProcessor({
  store,
  brokerAdapter,
  logger: safeLogger,
  maxAgeMs: WEBHOOK_MAX_AGE_MS,
});

function integerEnv(name, fallback, minimum, maximum) {
  const raw = process.env[name];
  const value = raw === undefined ? fallback : Number(raw);
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new Error(`${name} must be an integer from ${minimum} through ${maximum}`);
  }
  return value;
}

function machineCode(value, fallback) {
  return typeof value === 'string' && /^[A-Z0-9_]{1,64}$/.test(value) ? value : fallback;
}

function safeLoggerMessage(level, message, fields = {}) {
  const safe = Object.fromEntries(Object.entries(fields).filter(([key]) => !/secret|token|authorization|account/i.test(key)));
  console[level](`${message} ${JSON.stringify(safe)}`);
}

function json(res, status, data, headers = {}) {
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'cache-control': 'no-store',
    'x-content-type-options': 'nosniff',
    ...headers,
  });
  res.end(JSON.stringify(data));
}

async function rawBody(req, limit) {
  const chunks = [];
  let length = 0;
  for await (const chunk of req) {
    length += chunk.length;
    if (length > limit) throw new WebhookError('BODY_TOO_LARGE', `Webhook body exceeds ${limit} bytes`, 413);
    chunks.push(chunk);
  }
  return Buffer.concat(chunks, length);
}

// Fixed-window counter shared by both budgets below. Returns the count after
// charging this request; callers decide what limit applies to their bucket.
function chargeRateWindow(bucket, key) {
  const composite = `${bucket}|${key}`;
  const now = Date.now();
  const current = rateWindows.get(composite);
  if (!current || now - current.startedAt >= 1_000) {
    rateWindows.set(composite, { startedAt: now, count: 1 });
    // Opportunistic sweep so a flood of distinct keys cannot grow this map
    // without bound (see M9's unbounded-growth class of problem).
    if (rateWindows.size > 1_024) {
      for (const [existingKey, window] of rateWindows) {
        if (now - window.startedAt >= 1_000) rateWindows.delete(existingKey);
      }
    }
    return 1;
  }
  current.count += 1;
  return current.count;
}

function isLoopbackHostHeader(value) {
  if (typeof value !== 'string' || value === '') return false;
  // Strip the port without mangling a bracketed IPv6 literal ("[::1]:4173").
  const host = (value.startsWith('[') ? value.slice(1).split(']')[0] : value.split(':')[0]).toLowerCase();
  return host === '127.0.0.1' || host === 'localhost' || host === '::1';
}

function isLoopbackOrigin(value) {
  if (typeof value !== 'string' || value === '') return false;
  try {
    const { protocol, hostname } = new URL(value);
    if (protocol !== 'http:' && protocol !== 'https:') return false;
    const host = hostname.replace(/^\[|\]$/g, '').toLowerCase();
    return host === '127.0.0.1' || host === 'localhost' || host === '::1';
  } catch {
    return false;
  }
}

// CSRF policy for the private API. A Content-Type allowlist alone does not
// cover the actual attack: a bodyless cross-site
// `fetch(url, { method: 'POST', mode: 'no-cors' })` sends no Content-Type at
// all, so /api/core/process/{start,stop,restart} were reachable from any open
// page -- stopping the core mid-position also stops the sweep that maintains
// stops on an open position. Sec-Fetch-Site is the reliable signal (it is
// browser-set and unforgeable by page script); Origin is the fallback for
// engines that do not send it. Requests with neither header are not browser
// requests and are allowed, which is what keeps curl, the tests, and the
// Tauri shell working.
function crossOriginRejection(req) {
  const site = String(req.headers['sec-fetch-site'] || '').toLowerCase();
  if (site && site !== 'same-origin' && site !== 'none') {
    return { status: 403, code: 'CROSS_ORIGIN_FORBIDDEN', message: 'Cross-origin state-changing requests are forbidden' };
  }
  const origin = req.headers.origin;
  if (origin && origin !== 'null' && !isLoopbackOrigin(origin)) {
    return { status: 403, code: 'CROSS_ORIGIN_FORBIDDEN', message: 'Cross-origin state-changing requests are forbidden' };
  }
  // Defense in depth: the media types a cross-site HTML form can produce
  // without triggering a CORS preflight are never legitimate here.
  const contentType = String(req.headers['content-type'] || '').toLowerCase();
  for (const type of ['application/x-www-form-urlencoded', 'multipart/form-data', 'text/plain']) {
    if (contentType.includes(type)) {
      return { status: 415, code: 'UNSUPPORTED_MEDIA_TYPE', message: 'Simple form media types are forbidden on API endpoints' };
    }
  }
  return null;
}

// Admission control, applied *before* authentication. This deliberately does
// NOT include a per-address request budget. Behind ngrok every request
// presents as 127.0.0.1, so a pre-auth per-address budget is effectively
// global: an unauthenticated attacker exhausts it and genuine TradingView
// alerts are locked out (a denial-of-execution, not merely a nuisance). The
// only pre-auth bound is concurrency, which caps simultaneous work without
// letting anyone consume a *rate* budget they have not authenticated into.
function assertWebhookAdmission() {
  if (webhookInFlight >= 8) throw new WebhookError('TOO_MANY_CONCURRENT_REQUESTS', 'Too many concurrent webhook requests', 429);
}

// Charged only once a request has proven possession of the webhook secret.
// Bounds durable writes from a legitimate-but-runaway alert configuration.
// An attacker cannot reach this budget, so it can never starve real alerts.
function assertAuthenticatedWebhookRate(req) {
  const key = req.socket.remoteAddress || 'unknown';
  if (chargeRateWindow('authenticated', key) > 60) {
    throw new WebhookError('RATE_LIMITED', 'Authenticated webhook request rate exceeded', 429);
  }
}

// Charged when a request fails authentication. Keyed per address so a single
// noisy source is throttled quickly; because it is a separate bucket from the
// authenticated budget above, exhausting it has no effect on real alerts.
function assertUnauthenticatedWebhookRate(req) {
  const key = req.socket.remoteAddress || 'unknown';
  return chargeRateWindow('unauthenticated', key) <= 10;
}

function mapAlert(alert) {
  return {
    id: alert.id,
    correlationId: alert.correlation_id,
    source: alert.source,
    alertId: alert.alertId,
    payload: alert.payload,
    executionEligible: alert.executionEligible,
    managementMode: alert.managementMode,
    managementPolicyId: alert.managementPolicyId,
    managementPolicy: alert.managementPolicy,
    status: alert.status,
    createdAt: alert.createdAt,
    updatedAt: alert.updatedAt,
    order: alert.order,
  };
}

async function jsonBody(req, limit = 64 * 1024) {
  if (!String(req.headers['content-type'] || '').toLowerCase().startsWith('application/json')) {
    throw new WebhookError('CONTENT_TYPE_REQUIRED', 'Content-Type must be application/json', 415);
  }
  const raw = await rawBody(req, limit);
  try {
    const value = JSON.parse(raw.toString('utf8'));
    if (!value || Array.isArray(value) || typeof value !== 'object') throw new Error();
    return value;
  } catch {
    throw new WebhookError('INVALID_JSON', 'Request body must be a JSON object', 400);
  }
}

function operatorError(res, error) {
  if (error instanceof TypeError) {
    return json(res, 400, { code: 'INVALID_OPERATOR_REQUEST', message: error.message });
  }
  // A rejected strategy profile is an operator input problem, not a server
  // fault, and its specific code (which field, which rule) is the whole point
  // of the validator -- so it is surfaced rather than collapsed into a 500.
  if (error instanceof StrategyProfileError) {
    return json(res, 400, { code: error.code, message: error.message });
  }
  throw error;
}

// Shared by preview and submit so both surfaces resolve the identical
// contract/policy from the identical intent. Only APP_MANAGED manual intents
// are submittable today (mirrors the core's own management.py contract:
// USER_MANAGED/TRADINGVIEW_MANAGED must never reach the core as-is).
function buildManualCoreRequest(intent) {
  if (intent.managementMode !== 'APP_MANAGED') return null;
  const policy = coreManagementPolicy(intent.managementProfileId, intent.managementPolicy);
  if (!policy) return { error: { status: 'BLOCKED', code: 'MANAGEMENT_POLICY_NOT_FOUND' } };
  // The connection profile the intent was created against is this manual
  // entry's only source of capital_per_trade_dollars. It is operator-editable
  // (Settings, no core restart) and additive: when unset the core falls back
  // to its own pre-existing default-quantity-of-1 behavior driven by
  // intent.payload.quantity below.
  const profile = operatorStore.getProfile(intent.profileId);
  const signal = {
    schema_version: '1',
    alert_id: intent.id,
    sent_at: intent.createdAt,
    strategy_id: 'manual-ui',
    strategy_version: '1',
    action: intent.payload.right === 'C' ? 'OPEN_LONG_CALL' : 'OPEN_LONG_PUT',
    ticker: intent.payload.symbol,
    target_dte: 0,
    strike_policy: intent.payload.strikeSelection === 'TARGET_RANGE'
      ? { type: 'TARGET_RANGE' }
      : { type: 'EXACT_LISTED', expiry: intent.payload.expiry, strike: intent.payload.strike },
    quantity: intent.payload.quantity,
    exit_policy_id: policy.policyId,
  };
  if (profile?.capitalPerTradeDollars) {
    signal.capital_per_trade_dollars = profile.capitalPerTradeDollars;
  }
  return {
    policy,
    signal,
    request: {
      broker: 'ROBINHOOD',
      idempotencyKey: `manual:${intent.id}`,
      intentId: intent.intentId,
      correlationId: intent.correlationId,
      source: 'MANUAL_UI',
      alertId: intent.id,
      ownership: 'APP_OWNED',
      managementMode: 'APP_MANAGED',
      managementPolicy: policy,
      signal,
    },
  };
}

async function previewManualIntent(intent) {
  if (MODE !== 'core_execution' || !coreSnapshot.ready || CORE_TOKEN.length < 32) return null;
  const built = buildManualCoreRequest(intent);
  if (!built) return null;
  if (built.error) return built.error;
  try {
    const response = await fetch(`${CORE_URL}/private/v1/preview-trade`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${CORE_TOKEN}` },
      body: JSON.stringify(built.request),
      // See the matching comment on brokerAdapter.placeTrade's fetch above:
      // TARGET_RANGE preview does the same multi-candidate strike scan, so 10s
      // is too tight for a healthy-but-slow round trip.
      signal: AbortSignal.timeout(20_000),
    });
    const result = await response.json().catch(() => ({}));
    if (!response.ok) {
      return { status: 'BLOCKED', code: machineCode(result.code, 'CORE_PREVIEW_BLOCKED') };
    }
    // The core's preview body carries the full account number. Mask it on the
    // way out for the same reason the positions and closed-trade responses do
    // -- this body is rendered straight into the dashboard's review panel.
    return result && typeof result === 'object' && typeof result.account === 'string'
      ? { ...result, account: maskAccount(result.account) }
      : result;
  } catch {
    return { status: 'BLOCKED', code: 'CORE_PREVIEW_UNAVAILABLE' };
  }
}

// Manual trades keep an explicit human checkpoint (Review Trade -> inspect
// the resolved contract -> Submit, optionally automated by the operator's own
// Autosend setting) that TradingView's fully-automated queue does not. This is
// therefore a deliberately separate flag from APP_MANAGEMENT_EXECUTION_AVAILABLE
// -- enabling manual submission must never silently also unblock TradingView's
// zero-human-review queue.
const MANUAL_EXECUTION_AVAILABLE = true;

async function submitManualIntent(intent) {
  if (MODE !== 'core_execution' || !coreSnapshot.ready || CORE_TOKEN.length < 32 || !MANUAL_EXECUTION_AVAILABLE) {
    return { status: 'BLOCKED', code: 'MANUAL_EXECUTION_UNAVAILABLE' };
  }
  const built = buildManualCoreRequest(intent);
  if (!built) return { status: 'BLOCKED', code: 'MANAGEMENT_MODE_NOT_SUBMITTABLE' };
  if (built.error) return built.error;

  const payloadHash = createHash('sha256').update(canonicalPayload(built.signal)).digest('hex');
  let received;
  try {
    // Durably persists the signal/trade intent before any broker call, and
    // (source, alertId) uniqueness makes a repeated submit for the same
    // manual proposal id idempotent -- it returns the original correlation
    // rather than risking a second order, exactly like a TradingView replay.
    received = store.receive({
      // Local dedup/idempotencyKey namespace (matches TradingView's lowercase
      // 'tradingview'), distinct from the core's wire-level source vocabulary --
      // brokerAdapter.placeTrade() translates this to 'MANUAL_UI' before the core
      // sees it. The core's own idempotencyKey-prefix check expects lowercase
      // "manual:<alertId>" even though the wire `source` field must be uppercase.
      source: 'manual',
      alertId: intent.id,
      payloadHash,
      payload: built.signal,
      executionEligible: true,
      managementMode: intent.managementMode,
      managementPolicyId: intent.managementProfileId,
      // Raw operatorStore shape, matching the TradingView ingress path (server.mjs
      // ~line 93) -- brokerAdapter.placeTrade() applies coreManagementPolicy() itself
      // to build the wire shape. built.policy is already that wire shape (used to
      // call the core's preview endpoint directly above); persisting it here would
      // make placeTrade() re-transform an already-transformed object and crash on
      // the missing .targets field.
      managementPolicy: operatorStore.managementPolicy(intent.managementProfileId),
    });
  } catch (error) {
    if (error instanceof DedupeConflictError) {
      return { status: 'BLOCKED', code: 'MANUAL_SUBMISSION_PAYLOAD_CONFLICT' };
    }
    throw error;
  }

  await processor.processIntent(received.intentId);
  const alertStatus = store.getAlertStatus('manual', intent.id);
  const result = {
    status: alertStatus?.status || 'SUBMISSION_UNKNOWN',
    correlationId: received.correlationId,
    brokerOrderId: alertStatus?.order?.brokerOrderId || null,
    code: alertStatus?.order?.errorCode || null,
  };
  broadcastEvent('manual_trade_submitted', result);
  return result;
}

// Shared by checkCore()'s /healthz read and reconcileStrikeSelection()'s
// POST response -- both are raw JSON from the core, and neither is trusted
// blindly just because the loopback connection is authenticated: an
// unexpected type here becomes null (rendered as Unavailable), never a
// fabricated value.
function sanitizeStrikeSelection(raw) {
  if (!raw || typeof raw !== 'object') return null;
  return {
    metric: typeof raw.metric === 'string' ? raw.metric : null,
    lo: typeof raw.lo === 'string' ? raw.lo : null,
    hi: typeof raw.hi === 'string' ? raw.hi : null,
    candidateCount: Number.isSafeInteger(raw.candidateCount) ? raw.candidateCount : null,
    listedOffsetRank: Number.isSafeInteger(raw.listedOffsetRank) ? raw.listedOffsetRank : null,
    listedOffsetLabel: typeof raw.listedOffsetLabel === 'string' ? raw.listedOffsetLabel : null,
    maxOptionSpreadDollars: typeof raw.maxOptionSpreadDollars === 'string' ? raw.maxOptionSpreadDollars : null,
    maxOptionSpreadPercent: typeof raw.maxOptionSpreadPercent === 'string' ? raw.maxOptionSpreadPercent : null,
    maxContractPremiumDollars: typeof raw.maxContractPremiumDollars === 'string' ? raw.maxContractPremiumDollars : null,
  };
}

// A core restart re-seeds strike selection from core/.env, silently
// discarding any live operator choice made through the dashboard -- this app
// has hit exactly that kind of restart tonight (a stray orphaned core process
// coming back with stale state), so it is not a rare edge case. Rather than
// let the operator's choice quietly revert, every checkCore() poll compares
// what the now-ready core actually reports against the last value durably
// persisted here and re-pushes it when they differ, then folds the corrected
// values into the snapshot this same poll returns -- so a drift introduced by
// a restart is invisible for at most one poll interval, not indefinitely
// stale until the next unrelated change happens to trigger a fix. This is
// level-triggered, not edge-triggered: it is a no-op once synced and
// naturally retries on the next poll if this attempt fails, with no separate
// "have we already reapplied" state to track. A failed push is swallowed
// deliberately -- surfacing it as a dashboard error would misreport a
// background reconciliation as an operator-facing failure.
async function reconcileStrikeSelection(reported) {
  const saved = operatorStore.getSetting('strike_selection');
  if (!saved || typeof saved !== 'object') return reported;
  const body = {};
  if (typeof saved.metric === 'string' && saved.metric !== reported.metric) body.metric = saved.metric;
  if (Number.isSafeInteger(saved.listedOffsetRank) && saved.listedOffsetRank !== reported.listedOffsetRank) {
    body.listedOffsetRank = saved.listedOffsetRank;
  }
  if (typeof saved.maxOptionSpreadDollars === 'string' && saved.maxOptionSpreadDollars !== reported.maxOptionSpreadDollars) {
    body.maxOptionSpreadDollars = saved.maxOptionSpreadDollars;
  }
  if (typeof saved.maxOptionSpreadPercent === 'string' && saved.maxOptionSpreadPercent !== reported.maxOptionSpreadPercent) {
    body.maxOptionSpreadPercent = saved.maxOptionSpreadPercent;
  }
  if (typeof saved.maxContractPremiumDollars === 'string'
    && saved.maxContractPremiumDollars !== reported.maxContractPremiumDollars) {
    body.maxContractPremiumDollars = saved.maxContractPremiumDollars;
  }
  if (Object.keys(body).length === 0) return reported;
  try {
    const response = await fetch(`${CORE_URL}/private/v1/strike-selection`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${CORE_TOKEN}` },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(5_000),
    });
    if (!response.ok) return reported;
    const result = await response.json().catch(() => null);
    return sanitizeStrikeSelection(result?.strikeSelection) || reported;
  } catch {
    return reported;
  }
}

async function checkCore() {
  if (MODE !== 'core_execution') return coreSnapshot;
  if (CORE_TOKEN.length < 32) {
    coreSnapshot = {
      ready: false, environment: null, strikeSelection: null,
      status: 'BLOCKED', checkedAt: new Date().toISOString(), reason: 'CORE_TOKEN_NOT_CONFIGURED',
      robinhoodAuthRequired: false,
    };
    return coreSnapshot;
  }
  try {
    const response = await fetch(`${CORE_URL}/healthz`, {
      headers: { authorization: `Bearer ${CORE_TOKEN}` },
      signal: AbortSignal.timeout(2_000),
    });
    const result = await response.json().catch(() => ({}));
    // A missing or unrecognized environment is *unknown*, never PAPER. Mapping
    // it to PAPER is a fail-open on the single most consequential piece of
    // state in the app: it makes an unverified session render as the safe one,
    // and this value feeds overlayProfile's matchesRunningCore.
    const environment = result.environment === 'LIVE' ? 'LIVE'
      : result.environment === 'PAPER' ? 'PAPER'
        : null;
    const ready = response.ok && result.ready === true;
    const strikeSelection = sanitizeStrikeSelection(result.strikeSelection);
    coreSnapshot = {
      ready,
      environment,
      strikeSelection,
      status: ready ? 'READY' : 'BLOCKED',
      checkedAt: new Date().toISOString(),
      reason: ready ? null : machineCode(result.code, 'CORE_NOT_READY'),
      accountMask: typeof result.accountMask === 'string' ? result.accountMask : null,
      // Lets the dashboard show "connect Robinhood" specifically, rather
      // than a generic not-ready message, whenever this is the actual
      // reason. Defaults closed (false) on anything but an explicit true
      // from the core.
      robinhoodAuthRequired: result.robinhoodAuthRequired === true,
    };
    if (ready && strikeSelection) {
      coreSnapshot.strikeSelection = await reconcileStrikeSelection(strikeSelection);
    }
  } catch {
    coreSnapshot = {
      ready: false,
      environment: null,
      strikeSelection: null,
      status: 'UNAVAILABLE',
      checkedAt: new Date().toISOString(),
      reason: 'CORE_UNAVAILABLE',
      accountMask: null,
      robinhoodAuthRequired: false,
    };
  }
  return coreSnapshot;
}

// Mirrors checkCore() exactly: same Bearer CORE_TOKEN header, same
// AbortSignal.timeout pattern, same fail-closed-to-an-explicit-unavailable-
// state catch block. Never renders a poll failure (timeout, network error,
// non-OK/malformed response) as an empty items list -- that would silently
// read as "confirmed zero positions" to every caller, which is exactly the
// dishonest state AGENTS.md forbids. "positions unknown" (`items: null`)
// stays visibly distinct from "confirmed empty" (`items: []`, status 'OK')
// all the way through to the UI.
async function checkPositions() {
  if (MODE !== 'core_execution') return positionSnapshot;
  if (CORE_TOKEN.length < 32) {
    positionSnapshot = {
      status: 'BLOCKED', items: null, checkedAt: new Date().toISOString(), reason: 'CORE_TOKEN_NOT_CONFIGURED',
    };
    return positionSnapshot;
  }
  if (!coreSnapshot.ready) {
    // The core itself is not ready/reachable -- fail closed rather than
    // claiming any knowledge of positions one way or the other.
    positionSnapshot = {
      status: 'UNAVAILABLE', items: null, checkedAt: new Date().toISOString(),
      reason: coreSnapshot.reason || 'CORE_NOT_READY',
    };
    return positionSnapshot;
  }
  try {
    const response = await fetch(`${CORE_URL}/private/v1/positions`, {
      headers: { authorization: `Bearer ${CORE_TOKEN}` },
      signal: AbortSignal.timeout(POSITIONS_TIMEOUT_MS),
    });
    const result = await response.json().catch(() => ({}));
    if (!response.ok || result.status !== 'OK' || !Array.isArray(result.items)) {
      positionSnapshot = {
        status: 'UNAVAILABLE', items: null, checkedAt: new Date().toISOString(),
        reason: machineCode(result.code, 'CORE_POSITIONS_UNAVAILABLE'),
      };
      return positionSnapshot;
    }
    positionSnapshot = {
      status: 'OK', items: result.items, checkedAt: new Date().toISOString(), reason: null,
    };
  } catch {
    positionSnapshot = {
      status: 'UNAVAILABLE', items: null, checkedAt: new Date().toISOString(),
      reason: 'CORE_POSITIONS_TRANSPORT_UNKNOWN',
    };
  }
  return positionSnapshot;
}

// Per-position protection/transition detail read, same fail-closed pattern.
// Called once per confirmed open position when building the combined
// /api/trades/active response -- the number of concurrently open app-owned
// positions in this paper-first app is small, so an N-call fan-out (never
// TradingView-alert volume) keeps the UI simple without a second endpoint.
async function fetchCorePositionDetail(entryCorrelationId) {
  if (MODE !== 'core_execution' || !coreSnapshot.ready || CORE_TOKEN.length < 32) {
    return { status: 'UNAVAILABLE', protectionLegs: null, transitions: null };
  }
  try {
    const response = await fetch(`${CORE_URL}/private/v1/protection?correlationId=${encodeURIComponent(entryCorrelationId)}`, {
      headers: { authorization: `Bearer ${CORE_TOKEN}` },
      signal: AbortSignal.timeout(POSITIONS_TIMEOUT_MS),
    });
    const result = await response.json().catch(() => ({}));
    if (!response.ok || result.status !== 'OK') {
      return { status: 'UNAVAILABLE', protectionLegs: null, transitions: null };
    }
    return { status: 'OK', protectionLegs: result.protectionLegs || [], transitions: result.transitions || [] };
  } catch {
    return { status: 'UNAVAILABLE', protectionLegs: null, transitions: null };
  }
}

// Thin proxy for the core's /private/v1/reconciliation read -- mirrors
// checkPositions()/fetchCorePositionDetail()'s exact fail-closed pattern
// (never fabricates a false/empty result when the core or a ledger is
// unavailable; UNAVAILABLE stays visibly distinct from a genuine "nothing
// unresolved"). This is deliberately the one endpoint that lets an operator
// see *why* _verify_readiness() is globally blocking new opens (unresolved
// submission/protection/transition ambiguity) -- see
// GET /api/reconciliation below and its dashboard "why is this blocked"
// surfacing in app.js.
async function fetchCoreReconciliation() {
  if (MODE !== 'core_execution' || CORE_TOKEN.length < 32) {
    return { status: 'UNAVAILABLE', reason: 'CORE_TOKEN_NOT_CONFIGURED', recentRuns: null, unresolved: null };
  }
  if (!coreSnapshot.ready) {
    return { status: 'UNAVAILABLE', reason: coreSnapshot.reason || 'CORE_NOT_READY', recentRuns: null, unresolved: null };
  }
  try {
    const response = await fetch(`${CORE_URL}/private/v1/reconciliation`, {
      headers: { authorization: `Bearer ${CORE_TOKEN}` },
      signal: AbortSignal.timeout(POSITIONS_TIMEOUT_MS),
    });
    const result = await response.json().catch(() => ({}));
    if (!response.ok || result.status !== 'OK') {
      return {
        status: 'UNAVAILABLE',
        reason: machineCode(result.code, 'CORE_RECONCILIATION_UNAVAILABLE'),
        recentRuns: null,
        unresolved: null,
      };
    }
    return {
      status: 'OK',
      reason: null,
      recentRunsStatus: result.recentRunsStatus || 'UNAVAILABLE',
      recentRuns: Array.isArray(result.recentRuns) ? result.recentRuns : null,
      unresolved: result.unresolved && typeof result.unresolved === 'object' ? result.unresolved : null,
    };
  } catch {
    return { status: 'UNAVAILABLE', reason: 'CORE_RECONCILIATION_TRANSPORT_UNKNOWN', recentRuns: null, unresolved: null };
  }
}

// signal_intents (this Node store) and broker_submissions (the core's own
// registry) are two separate durable stores, and nothing ever syncs a
// SUBMISSION_UNKNOWN intent back once the core's own reconciliation
// (ExecutionLedger.mark_reconciliation_outcome) resolves the ambiguity --
// without this, GET /api/tradingview/attention-risks (the dashboard's
// ACTIVE RISKS panel) would show an ambiguous submission forever, even
// after the underlying broker order is fully confirmed one way or the
// other. Called at the top of that same endpoint, so this stays purely
// reactive to an operator actually looking at the panel rather than a new
// background polling loop. Best-effort: a core timeout/error on any one row
// just leaves it SUBMISSION_UNKNOWN for this pass -- never throws, and
// never invents an outcome the core did not actually report.
async function syncSubmissionUnknownOutcomes() {
  if (MODE !== 'core_execution' || !coreSnapshot.ready || CORE_TOKEN.length < 32) return;
  const unresolved = store.listSubmissionUnknownAlerts();
  if (!unresolved.length) return;
  await Promise.all(unresolved.map(async (alert) => {
    // The core's broker_submissions.correlation_id is the wire idempotencyKey
    // ("<source>:<alertId>"), never Node's own separate UUID correlation_id
    // -- see store.js's claimNext() building the identical string, and
    // http_service.py's _get_submission_outcome docstring.
    const idempotencyKey = `${alert.source}:${alert.alertId}`;
    let body;
    try {
      const response = await fetch(
        `${CORE_URL}/private/v1/submission-outcome?correlationId=${encodeURIComponent(idempotencyKey)}`,
        { headers: { authorization: `Bearer ${CORE_TOKEN}` }, signal: AbortSignal.timeout(POSITIONS_TIMEOUT_MS) },
      );
      if (!response.ok) return;
      body = await response.json().catch(() => null);
    } catch {
      return;
    }
    if (!body || body.status !== 'OK') return;
    if (body.reconciliationOutcome === 'CONFIRMED_FILLED') {
      store.resolveSubmissionUnknown(alert.id, { status: 'SUBMITTED' });
    } else if (body.reconciliationOutcome === 'CONFIRMED_NO_FILL') {
      store.resolveSubmissionUnknown(alert.id, { status: 'FAILED', errorCode: 'CONFIRMED_NO_FILL' });
    }
    // null/other -- still genuinely unresolved at the core too; leave as-is.
  }));
}

// Robinhood accepts no option stop order and gives no one-cancels-all
// guarantee (see protection.py's Phase 6 doc comment), so a STOP_LOSS leg's
// "SUBMITTED" status never meant a resting order at the broker -- it means
// this app has armed a local trigger and placed nothing anywhere.
// synthetic_status/synthetic_order_id already carry that truth in the core's
// own ledger (SELECT * in legs_for_correlation); this was the one place that
// truth was being dropped before reaching the UI, which is why the operator
// had no way to tell a real working order from a locally-watched one.
function mapProtectionLeg(leg) {
  const syntheticStatus = leg.synthetic_status || null;
  const isSyntheticStop = leg.role === 'STOP_LOSS'
    && typeof leg.broker_order_id === 'string'
    && leg.broker_order_id.startsWith('SYNTH-STOP:');
  return {
    protectionId: leg.protection_id,
    role: leg.role,
    levelId: leg.level_id,
    ocaGroup: leg.oca_group,
    status: leg.status,
    quantity: leg.quantity,
    triggerPrice: leg.trigger_price,
    limitPrice: leg.limit_price,
    brokerOrderId: leg.broker_order_id,
    modifyStatus: leg.modify_status,
    cancelStatus: leg.cancel_status,
    updatedAt: leg.updated_at,
    // True once a real Robinhood order exists for this leg: always true for
    // TAKE_PROFIT (placed at submission time); for STOP_LOSS, only once the
    // synthetic trigger has actually fired a real marketable SELL.
    restingAtBroker: !isSyntheticStop || syntheticStatus === 'FIRED',
    syntheticStatus: isSyntheticStop ? (syntheticStatus || 'ARMED') : null,
    syntheticOrderId: isSyntheticStop ? (leg.synthetic_order_id || null) : null,
    syntheticNote: isSyntheticStop ? (leg.synthetic_note || null) : null,
  };
}

// H5. `largest_remainder_allocation(1, [50,25,25])` yields TP1:1, TP2:0,
// TP3:0 -- one contract cannot be split three ways. That is arithmetic, not a
// bug, but reporting it as an unqualified success is: `paper-balanced-v1`
// executed as "exit 100% at +20%, stop 100% at -25%", a materially different
// strategy that caps every winner at the first tier, and nothing said so.
// Derived here from the durable leg rows rather than added to the core's
// schema -- SKIPPED_ZERO_ALLOCATION is already recorded per level.
function summarizeLadder(legs) {
  const takeProfitLegs = (legs || []).filter((leg) => leg.role === 'TAKE_PROFIT');
  if (takeProfitLegs.length === 0) return null;
  const levels = new Map();
  for (const leg of takeProfitLegs) {
    const funded = leg.status !== 'SKIPPED_ZERO_ALLOCATION';
    levels.set(leg.level_id, (levels.get(leg.level_id) || false) || funded);
  }
  const configuredLevels = levels.size;
  const fundedLevels = [...levels.values()].filter(Boolean).length;
  const unfundedLevels = [...levels.entries()].filter(([, funded]) => !funded).map(([levelId]) => levelId);
  return {
    configuredLevels,
    fundedLevels,
    unfundedLevels,
    underfunded: fundedLevels < configuredLevels,
    message: fundedLevels < configuredLevels
      ? `Position size funded only ${fundedLevels} of ${configuredLevels} take-profit tiers `
        + `(${unfundedLevels.join(', ')} received no order). The configured ladder is not what is working at the broker.`
      : null,
  };
}

// H6. At a low premium one tick is a double-digit percentage of the position,
// so a 20%/-25% policy can execute as +27.3%/-27.3%. Rounding is directionally
// safe, but nothing reported the divergence. Computed from the entry fill and
// the leg's actual working price, so it reflects what the broker is really holding.
function protectionDrift(leg, entryAvgPrice) {
  const entry = Number(entryAvgPrice);
  const price = Number(leg.role === 'STOP_LOSS' ? leg.trigger_price : leg.limit_price);
  if (!Number.isFinite(entry) || entry <= 0 || !Number.isFinite(price) || price <= 0) return null;
  return `${(((price - entry) / entry) * 100).toFixed(1)}%`;
}

function mapTransition(transition) {
  return {
    transitionId: transition.transition_id,
    after: transition.after,
    action: transition.action,
    status: transition.status,
    appliedAt: transition.applied_at,
    updatedAt: transition.updated_at,
    // INERT means the transition can never fire because the level it waits on
    // never received a real broker order. The reason lives in details_json and
    // was previously dropped here, leaving the operator with a bare status.
    reason: parseTransitionReason(transition.details_json),
  };
}

function parseTransitionReason(detailsJson) {
  if (!detailsJson) return null;
  try {
    const details = typeof detailsJson === 'string' ? JSON.parse(detailsJson) : detailsJson;
    return details?.note || details?.reason || null;
  } catch {
    return null;
  }
}

// position.correlation_id is whatever the core keyed its own
// broker_submissions row on, and that is the Node-side *idempotencyKey*
// ("tradingview:<alertId>" / "manual:<alertId>"), not the UUID persistence
// receipt -- see engine.py's `registry_key = normalized["idempotencyKey"]`.
// An earlier version of this comment asserted the opposite, and the close
// path returned ENTRY_REFERENCE_NOT_FOUND for every position as a result.
// Both shapes are now resolved by getAlertStatusByCorrelationId (UUID
// receipt first, then orders.idempotency_key), so the originating signal
// (ticker, OPEN_LONG_CALL/OPEN_LONG_PUT) is recoverable from this app's own
// durable TradingViewStore with no new core endpoint required.
// Returns null (never guesses) for anything that doesn't match a stored
// intent.
function lookupOriginatingAlert(coreCorrelationId) {
  return store.getAlertStatusByCorrelationId(coreCorrelationId);
}

function rightFromOpenAction(alert) {
  const action = alert?.payload?.action;
  if (action === 'OPEN_LONG_CALL') return 'C';
  if (action === 'OPEN_LONG_PUT') return 'P';
  return null;
}

// The operator works the US options session.  Date-only filters must use the
// market day, never the server's UTC date (which changes during the NY
// afternoon/evening and would put the same close in two different "today"
// views depending on where the service runs).
function newYorkDate(value) {
  const date = new Date(value);
  if (!Number.isFinite(date.getTime())) return null;
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'America/New_York', year: 'numeric', month: '2-digit', day: '2-digit',
  }).formatToParts(date);
  const part = (type) => parts.find((item) => item.type === type)?.value;
  const year = part('year');
  const month = part('month');
  const day = part('day');
  return year && month && day ? `${year}-${month}-${day}` : null;
}

// closed_at is the core's normalized broker execution time and nothing else.
// Falling back to updated_at -- the projection/reconciliation cache-write
// timestamp -- keys daily P&L on when a row was last touched, so any sweep
// over an old row silently re-dates yesterday's realized P&L into today. A
// missing close time means "cannot confirm", which the caller surfaces as
// CLOSE_EXECUTION_TIME_UNAVAILABLE rather than a reassuring number.
function isClosedToday(position, today = newYorkDate(new Date())) {
  return position?.lifecycle_status === 'CLOSED'
    && Boolean(today)
    && Boolean(position?.closed_at)
    && newYorkDate(position.closed_at) === today;
}

function computeDailyPnl(items) {
  if (!Array.isArray(items)) return { realizedPnlToday: null, totalCommissionToday: null, tradesClosedToday: null };
  const todayStr = newYorkDate(new Date());
  let totalPnl = 0;
  let totalComm = 0;
  let closedCount = 0;
  let missingPnl = false;
  let missingCommission = false;
  for (const pos of items) {
    if (!pos.updated_at) continue;
    if (isClosedToday(pos, todayStr)) {
      closedCount += 1;
      if (pos.realized_pnl !== null && pos.realized_pnl !== undefined) {
        totalPnl += Number(pos.realized_pnl);
      } else missingPnl = true;
      if (pos.total_commission !== null && pos.total_commission !== undefined) {
        totalComm += Number(pos.total_commission);
      } else missingCommission = true;
    }
  }
  return {
    // A missing broker P&L/commission is not zero.  The UI renders this as
    // Unavailable rather than inventing a reassuring number.
    realizedPnlToday: closedCount > 0 && !missingPnl ? totalPnl.toFixed(2) : null,
    totalCommissionToday: closedCount > 0 && !missingCommission ? totalComm.toFixed(2) : null,
    tradesClosedToday: closedCount,
  };
}

function maskAccount(account) {
  if (!account || typeof account !== 'string') return account;
  const trimmed = account.trim();
  if (trimmed.length <= 4) return '****';
  return `${trimmed.slice(0, 2)}${'*'.repeat(Math.max(1, trimmed.length - 5))}${trimmed.slice(-3)}`;
}

async function mapActiveTradeItem(position) {
  const alert = lookupOriginatingAlert(position.correlation_id);
  const detail = await fetchCorePositionDetail(position.correlation_id);
  const pnlNum = position.realized_pnl !== null && position.realized_pnl !== undefined ? Number(position.realized_pnl) : null;
  const pnlFormatted = pnlNum !== null
    ? `${pnlNum >= 0 ? '+' : ''}$${pnlNum.toFixed(2)}`
    : 'Unavailable';
  const unPnlNum = position.unrealized_pnl !== null && position.unrealized_pnl !== undefined ? Number(position.unrealized_pnl) : null;
  const unrealizedPnlFormatted = unPnlNum !== null && Number.isFinite(unPnlNum)
    ? `${unPnlNum >= 0 ? '+' : ''}$${unPnlNum.toFixed(2)}`
    : 'Unavailable';
  const right = position.right || rightFromOpenAction(alert);
  return {
    correlationId: position.correlation_id,
    account: maskAccount(position.account),
    conId: position.con_id,
    symbol: position.symbol,
    right,
    strike: position.strike || null,
    expiry: position.expiry || null,
    localSymbol: position.local_symbol || null,
    source: alert?.source || null,
    managementMode: alert?.managementMode || null,
    quantity: {
      opened: position.opened_quantity,
      closed: position.closed_quantity,
      open: position.open_quantity,
    },
    entryAvgPrice: position.entry_avg_price,
    markPrice: position.mark_price || null,
    realizedPnl: position.realized_pnl,
    pnlFormatted,
    unrealizedPnl: position.unrealized_pnl || null,
    unrealizedPnlFormatted,
    totalCommission: position.total_commission,
    lifecycleStatus: position.lifecycle_status,
    lastReconciledAt: position.broker_position_checked_at || position.last_reconciled_at,
    updatedAt: position.updated_at,
    protection: {
      status: detail.status,
      legs: (detail.protectionLegs || []).map((leg) => ({
        ...mapProtectionLeg(leg),
        realizedDriftPercent: protectionDrift(leg, position.entry_avg_price),
      })),
      transitions: (detail.transitions || []).map(mapTransition),
      ladder: summarizeLadder(detail.protectionLegs),
    },
  };
}

function mapClosedTradeItem(position) {
  const alert = lookupOriginatingAlert(position.correlation_id);
  const pnlNum = position.realized_pnl !== null && position.realized_pnl !== undefined ? Number(position.realized_pnl) : null;
  const right = position.right || rightFromOpenAction(alert);
  return {
    correlationId: position.correlation_id,
    account: maskAccount(position.account),
    symbol: position.symbol,
    right,
    strike: position.strike || null,
    expiry: position.expiry || null,
    localSymbol: position.local_symbol || null,
    quantityClosed: position.closed_quantity,
    realizedPnl: position.realized_pnl,
    pnlFormatted: pnlNum !== null && Number.isFinite(pnlNum) ? `${pnlNum >= 0 ? '+' : ''}$${pnlNum.toFixed(2)}` : 'Unavailable',
    totalCommission: position.total_commission,
    // This is a normalized broker SLD execution timestamp from the core,
    // never the mutable projection/reconciliation update timestamp.
    closedAt: position.closed_at,
    source: alert?.source || null,
    outcome: alert?.status || position.lifecycle_status,
  };
}

const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

// Thin proxy to /private/v1/close-trade, applying the exact same durable-
// evidence-before-broker-call discipline submitManualIntent already uses for
// entries: the close intent is persisted via the identical TradingViewStore
// receive()/prepareSubmission() pipeline (source 'manual', matching the same
// 'manual:<id>' idempotencyKey prefix the core expects) BEFORE brokerAdapter.
// closeTrade is ever called, so a retried requestId (the operator's own
// action, or a network retry that reuses the same UI-held id) returns the
// original durable outcome and never submits a second SELL -- including
// across a Node restart, exactly like every other broker side effect in this
// app. requestId MUST be supplied by the caller (never generated here) so a
// retry can actually reuse it; see POST /api/trades/:correlationId/close.
async function submitCloseIntent({ entryCorrelationId, mode, quantity, requestId }) {
  // Every block below this point (once store.receive() has run) is already
  // durable via TradingViewStore's own alert ledger. The three paths that
  // can block *before* store.receive() ever gets a chance to persist
  // anything are not -- without this, a blocked FLATTEN/PARTIAL CLOSE left
  // no trace anywhere once the operator's browser session ended, unlike
  // every other broker-facing outcome in this app. blockedHere() closes that
  // gap and forwards the *real* reason instead of a generic catch-all code.
  const blockedHere = (code) => {
    operatorStore.recordManualActionBlock({ action: mode, code, entryCorrelationId, requestId });
    return { status: 'BLOCKED', code };
  };
  if (MODE !== 'core_execution') {
    return blockedHere('MANUAL_EXECUTION_UNAVAILABLE');
  }
  if (CORE_TOKEN.length < 32) {
    return blockedHere('CORE_TOKEN_NOT_CONFIGURED');
  }
  if (!coreSnapshot.ready) {
    // Forward the core's own readiness reason (e.g. BROKER_NOT_READY,
    // RECONCILIATION_REQUIRED, ACCOUNT_MISMATCH) rather than collapsing
    // every readiness failure into the same opaque code.
    return blockedHere(coreSnapshot.reason || 'CORE_NOT_READY');
  }

  // A retried requestId (the operator's own action, or a network retry that
  // reuses the same UI-held id) must short-circuit to its already-durable
  // outcome BEFORE anything below is (re)computed -- in particular, before a
  // fresh, time-varying `sent_at` is generated and hashed, which would make
  // an otherwise-identical retry look like a *different* payload (a false
  // CLOSE_REQUEST_PAYLOAD_CONFLICT) instead of the safe no-op replay this is
  // supposed to be. This mirrors submitManualIntent's own durable-replay
  // guarantee, just checked one step earlier since this function (unlike
  // submitManualIntent) builds its own signal payload from scratch each call.
  const existingAlert = store.getAlertStatus('manual', requestId);
  if (existingAlert) {
    return {
      status: existingAlert.status,
      correlationId: existingAlert.correlation_id,
      brokerOrderId: existingAlert.order?.brokerOrderId || null,
      code: existingAlert.order?.errorCode || null,
    };
  }

  const alert = lookupOriginatingAlert(entryCorrelationId);
  const right = rightFromOpenAction(alert);
  if (!alert || !right || typeof alert.payload?.ticker !== 'string') {
    return blockedHere('ENTRY_REFERENCE_NOT_FOUND');
  }

  const signal = {
    schema_version: '1',
    alert_id: requestId,
    sent_at: new Date().toISOString(),
    strategy_id: 'manual-close-ui',
    strategy_version: '1',
    action: mode === 'FULL_FLATTEN'
      ? (right === 'C' ? 'CLOSE_LONG_CALL_FULL_FLATTEN' : 'CLOSE_LONG_PUT_FULL_FLATTEN')
      : (right === 'C' ? 'CLOSE_LONG_CALL_REDUCE_ONLY_PARTIAL' : 'CLOSE_LONG_PUT_REDUCE_ONLY_PARTIAL'),
    ticker: alert.payload.ticker,
    // trade_ref must equal the referenced entry's own core-side registry key
    // exactly (position.correlation_id / broker_submissions.correlation_id),
    // never Node's own distinct UUID correlationId -- see
    // ExecutionEngine._entry_reference / _prepare_close.
    trade_ref: entryCorrelationId,
  };
  if (mode === 'REDUCE_ONLY_PARTIAL') signal.quantity = quantity;

  const payloadHash = createHash('sha256').update(canonicalPayload(signal)).digest('hex');
  let received;
  try {
    received = store.receive({
      source: 'manual',
      alertId: requestId,
      payloadHash,
      payload: signal,
      executionEligible: true,
      managementMode: 'USER_MANAGED',
    });
  } catch (error) {
    if (error instanceof DedupeConflictError) {
      return blockedHere('CLOSE_REQUEST_PAYLOAD_CONFLICT');
    }
    throw error;
  }

  const prepared = store.prepareSubmission(received.intentId);
  if (!prepared || !prepared.claimed) {
    // Not claimable: either already terminal (a genuine duplicate submit of
    // this exact requestId -- return the durable prior outcome, never call
    // the core again) or a crash-recovered PROCESSING/SUBMISSION_UNKNOWN
    // row -- either way, this must never attempt a second broker call.
    const alertStatus = store.getAlertStatus('manual', requestId);
    return {
      status: alertStatus?.status || 'SUBMISSION_UNKNOWN',
      correlationId: received.correlationId,
      brokerOrderId: alertStatus?.order?.brokerOrderId || null,
      code: alertStatus?.order?.errorCode || null,
    };
  }

  const coreRequest = {
    broker: 'ROBINHOOD',
    idempotencyKey: `manual:${requestId}`,
    // The signal_intents rowid, matching what the entry path sends
    // (processor.js passes intent.id). This previously sent the `orders`
    // rowid, so the core persisted a different node_intent_id for closes than
    // for entries and treated a retried close as CORRELATION_CONFLICT.
    intentId: received.intentId,
    correlationId: received.correlationId,
    source: 'MANUAL_UI',
    alertId: requestId,
    ownership: 'APP_OWNED',
    // parse_management_contract (protection.py) requires both ownership and
    // managementMode for any MANUAL_UI-sourced request -- ownership was set
    // above but managementMode was never included here, so every close and
    // flatten submitted through this app's own UI was unconditionally
    // rejected with MANUAL_MANAGEMENT_SELECTION_REQUIRED before it ever
    // reached the broker. USER_MANAGED, matching the local store.receive()
    // call a few lines up: a close is terminal, there is no future exit to
    // hand an app management policy for.
    managementMode: 'USER_MANAGED',
    signal,
  };

  try {
    const result = await brokerAdapter.closeTrade(coreRequest);
    if (result.status === 'BLOCKED') {
      store.finishSubmission(received.intentId, prepared.orderId, { status: 'BLOCKED', errorCode: result.code });
      return { status: 'BLOCKED', code: result.code, correlationId: received.correlationId };
    }
    store.finishSubmission(received.intentId, prepared.orderId, {
      status: 'SUBMITTED', brokerOrderId: result.brokerOrderId,
    });
    const outcome = { status: 'SUBMITTED', correlationId: received.correlationId, brokerOrderId: result.brokerOrderId };
    broadcastEvent('close_trade_submitted', outcome);
    return outcome;
  } catch (error) {
    const errorCode = machineCode(error.code, 'CLOSE_SUBMISSION_UNKNOWN');
    store.finishSubmission(received.intentId, prepared.orderId, { status: 'SUBMISSION_UNKNOWN', errorCode });
    const outcome = { status: 'SUBMISSION_UNKNOWN', code: errorCode, correlationId: received.correlationId };
    broadcastEvent('close_trade_submitted', outcome);
    return outcome;
  }
}

function overlayProfile(profile) {
  // Robinhood is the only broker/connection profile this app supports, so a
  // profile matches the running core exactly when its environment category
  // (PAPER/LIVE) equals what the core actually reported.
  const matchesRunningCore = profile.environment === coreSnapshot.environment;
  return {
    ...profile,
    ready: matchesRunningCore && coreSnapshot.ready === true,
    liveUnlocked: profile.environment === 'LIVE' && matchesRunningCore && coreSnapshot.ready === true,
  };
}

async function drainQueue() {
  if (MODE !== 'core_execution' || drainRunning) return;
  drainRunning = true;
  try {
    await checkCore();
    // Same background cadence as checkCore() (this function already runs
    // every drainTimer tick, see below) -- keeps positionSnapshot from ever
    // going more than ~2s stale even with no pending TradingView queue work.
    await checkPositions();
    if (!coreSnapshot.ready) return;
    // Both the gate and processNext apply the same expiry budget, so a
    // backlog accumulated during a core outage is expired here rather than
    // submitted in a burst on reconnect.
    while (store.findNextReady('tradingview', WEBHOOK_MAX_AGE_MS) !== null) {
      await processor.processNext({ source: 'tradingview' });
    }
  } finally {
    drainRunning = false;
  }
}

async function handleWebhook(req, res) {
  let counted = false;
  try {
    if (!ingress) {
      throw new WebhookError('WEBHOOK_NOT_CONFIGURED', 'TradingView webhook authentication is not configured', 503);
    }
    if (!String(req.headers['content-type'] || '').toLowerCase().startsWith('application/json')) {
      throw new WebhookError('CONTENT_TYPE_REQUIRED', 'Content-Type must be application/json', 415);
    }
    assertWebhookAdmission();
    webhookInFlight += 1;
    counted = true;
    const body = await rawBody(req, WEBHOOK_MAX_BODY);
    const accepted = ingress.handle({ headers: req.headers, rawBody: body });
    // Charged after ingress.handle proved possession of the webhook secret.
    assertAuthenticatedWebhookRate(req);
    json(res, accepted.statusCode, accepted.body, accepted.headers);
    broadcastEvent('alert_received', { correlationId: accepted.body?.correlationId });
    setImmediate(() => drainQueue().catch((error) => safeLogger.error('TradingView queue drain failed', { code: machineCode(error.code, 'QUEUE_DRAIN_FAILED') })));
  } catch (error) {
    if (error instanceof WebhookError) {
      // An unauthenticated caller must not be able to drive unbounded durable
      // writes into security_events (synchronous=FULL). Past the per-address
      // unauthenticated budget the rejection still stands -- only the audit
      // row is dropped, and the budget itself is the record of the flood.
      const withinBudget = assertUnauthenticatedWebhookRate(req);
      if (withinBudget) {
        store.recordSecurityEvent({
          source: 'tradingview',
          code: machineCode(error.code, 'WEBHOOK_REJECTED'),
          details: { http_status: error.statusCode },
        });
      }
    }
    throw error;
  } finally {
    if (counted) webhookInFlight -= 1;
  }
}

async function route(req, res) {
  // Host must be present AND loopback. Requiring presence matters: an absent
  // Host (HTTP/1.0, or a hand-rolled client) previously skipped validation
  // entirely, which left a bypass sitting next to the control that exists to
  // stop DNS rebinding.
  if (!isLoopbackHostHeader(req.headers.host)) {
    return json(res, 403, { code: 'FORBIDDEN_HOST', message: 'Forbidden Host header' });
  }

  if (req.method !== 'GET' && req.method !== 'HEAD' && req.url.startsWith('/api/')) {
    const csrf = crossOriginRejection(req);
    if (csrf) return json(res, csrf.status, { code: csrf.code, message: csrf.message });
  }

  const url = new URL(req.url, 'http://localhost');

  if (url.pathname === '/healthz') {
    const suppliedToken = url.searchParams.get('instanceToken');
    return json(res, 200, {
      status: 'ok',
      listenersReady: mainListenerReady && ingressListenerReady,
      instanceToken: DESKTOP_INSTANCE_TOKEN && suppliedToken === DESKTOP_INSTANCE_TOKEN
        ? DESKTOP_INSTANCE_TOKEN
        : null,
    });
  }

  if (url.pathname === '/api/events/stream' && req.method === 'GET') {
    res.writeHead(200, {
      'content-type': 'text/event-stream',
      'cache-control': 'no-cache, no-transform',
      'connection': 'keep-alive',
      'access-control-allow-origin': '*',
    });
    res.write(`event: connected\ndata: ${JSON.stringify({ status: 'connected', at: new Date().toISOString() })}\n\n`);
    sseClients.add(res);
    req.on('close', () => {
      sseClients.delete(res);
    });
    return;
  }

  if (url.pathname === '/api/tradingview/runtime' && req.method === 'GET') {
    const forceRefresh = url.searchParams.get('refresh') === '1';
    if (MODE === 'core_execution' && (forceRefresh || !coreSnapshot.checkedAt || Date.now() - new Date(coreSnapshot.checkedAt).getTime() > 5_000)) {
      await checkCore();
    }
    const profiles = operatorStore.listProfiles();
    const activeProfile = profiles.find((profile) => profile.selected) || null;
    return json(res, 200, {
      // Null when the connected session has not reported one. The dashboard
      // renders that as UNVERIFIED; it must never be defaulted to PAPER here,
      // because the operator reads this badge to decide whether a real account
      // is at risk. `activeProfile.environment` is the operator's *dropdown
      // selection*, which is an intent, not evidence about the live session --
      // so it is reported separately rather than substituted in.
      environment: coreSnapshot.environment || null,
      selectedProfileEnvironment: activeProfile?.environment || null,
      activeProfileId: activeProfile?.id || null,
      mode: MODE,
      webhook: { configured: WEBHOOK_CONFIGURED, endpoint: `http://127.0.0.1:${INGRESS_PORT}/webhooks/tradingview` },
      ledger: { ready: true },
      core: coreSnapshot,
      capabilities: {
        // TradingView-sourced alerts ARE auto-submitted with zero human
        // review once ownership is APP_MANAGED (the default -- see
        // src/operator/store.js) and this evaluates true. Protection and
        // transition management run unconditionally alongside it (see
        // __main__.py). Do not reintroduce "still gated" language here or
        // in docs/ without also actually gating the code.
        tradingviewPaperEntry: MODE === 'core_execution' && APP_MANAGEMENT_EXECUTION_AVAILABLE,
        manualProposal: true,
        // Manual paper entry (POST /api/trade-intents/manual + its /submit)
        // is real and working as of this build -- gated by the same
        // MODE/MANUAL_EXECUTION_AVAILABLE condition submitManualIntent()
        // itself checks, not a hardcoded false.
        manualPaperEntry: MODE === 'core_execution' && MANUAL_EXECUTION_AVAILABLE,
        // App-managed protection/transitions (protection.py/transitions.py's
        // periodic sweep, driven by an APP_MANAGED entry) are real and
        // working as of this build, and reachable through both submission
        // paths that can create an APP_MANAGED entry: manual submission
        // (buildManualCoreRequest with managementMode === 'APP_MANAGED') and
        // TradingView auto-submit (APP_MANAGEMENT_EXECUTION_AVAILABLE);
        // true whenever either is available.
        appTradeManagement: MODE === 'core_execution' && (MANUAL_EXECUTION_AVAILABLE || APP_MANAGEMENT_EXECUTION_AVAILABLE),
        // Live entry itself is never Node-flipped -- the core independently
        // refuses to trade unless its own live account/confirmation-phrase
        // config is satisfied (AGENTS.md) -- but whichever submission path is
        // available (manual and/or TradingView) does carry a live order
        // through once the core self-reports a genuinely live-configured,
        // ready session, so this must track the same availability as the
        // paper capabilities above, not just the TradingView-only flag.
        liveEntry: MODE === 'core_execution' && coreSnapshot.environment === 'LIVE'
          && (MANUAL_EXECUTION_AVAILABLE || APP_MANAGEMENT_EXECUTION_AVAILABLE),
      },
      updatedAt: new Date().toISOString(),
    });
  }

  if (url.pathname === '/api/core/process' && req.method === 'GET') {
    return json(res, 200, coreProcessSnapshot());
  }

  if (url.pathname === '/api/core/process/start' && req.method === 'POST') {
    const result = startCoreProcess();
    await new Promise((resolve) => setTimeout(resolve, 500));
    await checkCore();
    return json(res, result.started ? 200 : 409, {
      ...result,
      message: result.started ? 'Core process started.' : coreStartFailureMessage(result.reason),
      process: coreProcessSnapshot(),
      core: coreSnapshot,
    });
  }

  if (url.pathname === '/api/core/process/stop' && req.method === 'POST') {
    const result = stopCoreProcess();
    return json(res, result.stopped ? 200 : 409, {
      ...result,
      message: result.stopped ? 'Core process stop signal sent.' : 'No managed core process is running.',
      process: coreProcessSnapshot(),
    });
  }

  if (url.pathname === '/api/core/process/restart' && req.method === 'POST') {
    stopCoreProcess();
    await new Promise((resolve) => setTimeout(resolve, 1_000));
    const result = startCoreProcess();
    await new Promise((resolve) => setTimeout(resolve, 500));
    await checkCore();
    return json(res, result.started ? 200 : 409, {
      ...result,
      message: result.started ? 'Core process restarted.' : coreStartFailureMessage(result.reason),
      process: coreProcessSnapshot(),
      core: coreSnapshot,
    });
  }

  if (url.pathname === '/api/robinhood/logout' && req.method === 'POST') {
    if (MODE !== 'core_execution') {
      return json(res, 400, { authenticated: false, detail: 'CAPTURE_ONLY_MODE' });
    }
    if (CORE_TOKEN.length < 32) {
      return json(res, 503, { authenticated: false, detail: 'CORE_TOKEN_NOT_CONFIGURED' });
    }
    let response;
    try {
      response = await fetch(`${CORE_URL}/private/v1/robinhood/logout`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${CORE_TOKEN}` },
        body: JSON.stringify({}),
        signal: AbortSignal.timeout(5_000),
      });
    } catch {
      return json(res, 503, { authenticated: false, detail: 'ROBINHOOD_LOGOUT_CORE_UNAVAILABLE' });
    }
    const result = await response.json().catch(() => ({ authenticated: false, detail: 'ROBINHOOD_LOGOUT_RESPONSE_INVALID' }));
    await checkCore();
    return json(res, response.ok ? 200 : response.status, { ...result, core: coreSnapshot });
  }

  if (url.pathname === '/api/robinhood/session' && req.method === 'GET') {
    if (MODE !== 'core_execution') {
      return json(res, 200, { status: 'OK', simulated: true, authenticated: false });
    }
    if (CORE_TOKEN.length < 32) {
      return json(res, 503, { status: 'UNAVAILABLE', code: 'CORE_TOKEN_NOT_CONFIGURED' });
    }
    let response;
    try {
      response = await fetch(`${CORE_URL}/private/v1/robinhood/session`, {
        method: 'GET',
        headers: { authorization: `Bearer ${CORE_TOKEN}` },
        signal: AbortSignal.timeout(5_000),
      });
    } catch {
      return json(res, 503, { status: 'UNAVAILABLE', code: 'CORE_UNAVAILABLE' });
    }
    const result = await response.json().catch(() => ({ status: 'UNAVAILABLE', code: 'INVALID_RESPONSE' }));
    return json(res, response.ok ? 200 : response.status, result);
  }

  // Real Robinhood account discovery. A Robinhood login usually exposes
  // several accounts; the operator must be able to see all of them and which
  // one execution is pointed at. Deactivated and non-allowlisted accounts come
  // back flagged rather than filtered, so "not shown" never has to be guessed
  // at -- and `selectable` is decided by the core against the live allowlist,
  // never by this process or by the browser.
  if (url.pathname === '/api/robinhood/accounts' && req.method === 'GET') {
    if (MODE !== 'core_execution') {
      return json(res, 200, { available: false, reason: 'CAPTURE_ONLY_MODE', accounts: [], selected: null });
    }
    if (CORE_TOKEN.length < 32) {
      return json(res, 503, { available: false, reason: 'CORE_TOKEN_NOT_CONFIGURED', accounts: [], selected: null });
    }
    let response;
    try {
      response = await fetch(`${CORE_URL}/private/v1/robinhood/accounts`, {
        method: 'GET',
        headers: { authorization: `Bearer ${CORE_TOKEN}` },
        signal: AbortSignal.timeout(8_000),
      });
    } catch {
      return json(res, 503, { available: false, reason: 'CORE_UNAVAILABLE', accounts: [], selected: null });
    }
    const result = await response.json().catch(() => ({ available: false, reason: 'INVALID_RESPONSE', accounts: [] }));
    return json(res, response.ok ? 200 : response.status, result);
  }

  if (url.pathname === '/api/robinhood/launch-login' && req.method === 'POST') {
    if (MODE !== 'core_execution') {
      return json(res, 400, { launched: false, detail: 'CAPTURE_ONLY_MODE' });
    }
    if (CORE_TOKEN.length < 32) {
      return json(res, 503, { launched: false, detail: 'CORE_TOKEN_NOT_CONFIGURED' });
    }
    let payload = {};
    try {
      payload = await jsonBody(req).catch(() => ({}));
    } catch {}
    let response;
    try {
      response = await fetch(`${CORE_URL}/private/v1/robinhood/launch-login`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${CORE_TOKEN}` },
        body: JSON.stringify(payload),
        signal: AbortSignal.timeout(10_000),
      });
    } catch {
      return json(res, 503, { launched: false, detail: 'CORE_UNAVAILABLE' });
    }
    const result = await response.json().catch(() => ({ launched: false, detail: 'INVALID_RESPONSE' }));
    return json(res, response.ok ? 200 : response.status, result);
  }

  if (url.pathname === '/api/robinhood/login-status' && req.method === 'GET') {
    if (MODE !== 'core_execution') {
      return json(res, 200, { available: false, status: 'IDLE', detail: 'CAPTURE_ONLY_MODE', authenticated: false });
    }
    if (CORE_TOKEN.length < 32) {
      return json(res, 503, { available: false, status: 'UNAVAILABLE', detail: 'CORE_TOKEN_NOT_CONFIGURED' });
    }
    let response;
    try {
      response = await fetch(`${CORE_URL}/private/v1/robinhood/login-status`, {
        method: 'GET',
        headers: { authorization: `Bearer ${CORE_TOKEN}` },
        signal: AbortSignal.timeout(5_000),
      });
    } catch {
      return json(res, 503, { available: false, status: 'UNAVAILABLE', detail: 'CORE_UNAVAILABLE' });
    }
    const result = await response.json().catch(() => ({ available: false, status: 'ERROR', detail: 'INVALID_RESPONSE' }));
    if (result.status === 'CAPTURED' || result.authenticated) {
      await checkCore();
    }
    return json(res, response.ok ? 200 : response.status, { ...result, core: coreSnapshot });
  }

  if (url.pathname === '/api/robinhood/cancel-login' && req.method === 'POST') {
    if (MODE !== 'core_execution') {
      return json(res, 400, { cancelled: false, detail: 'CAPTURE_ONLY_MODE' });
    }
    if (CORE_TOKEN.length < 32) {
      return json(res, 503, { cancelled: false, detail: 'CORE_TOKEN_NOT_CONFIGURED' });
    }
    let response;
    try {
      response = await fetch(`${CORE_URL}/private/v1/robinhood/cancel-login`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${CORE_TOKEN}` },
        body: JSON.stringify({}),
        signal: AbortSignal.timeout(5_000),
      });
    } catch {
      return json(res, 503, { cancelled: false, detail: 'CORE_UNAVAILABLE' });
    }
    const result = await response.json().catch(() => ({ cancelled: false, detail: 'INVALID_RESPONSE' }));
    return json(res, response.ok ? 200 : response.status, result);
  }

  // Operator-facing live switch between the core's three strike-selection
  // algorithms (PREMIUM / DELTA / LISTED_OFFSET, plus LISTED_OFFSET's
  // ITM/ATM/OTM rank), plus the max option-spread and per-contract-premium
  // risk limits (maxOptionSpreadDollars/maxOptionSpreadPercent/
  // maxContractPremiumDollars) -- a deliberate departure from
  // lo/hi/candidateCount, which stay env-configured/restart-required as
  // a narrower, more directly price-sensitive surface; see engine.py's
  // set_strike_selection docstring. Takes effect on the running core's very
  // next TARGET_RANGE resolution / spread check, no core restart. The core
  // is the sole validator
  // and source of truth for whether a value is accepted; this route only
  // forwards the request and, once the core confirms it, durably remembers
  // the choice so a later core restart (which re-seeds from core/.env) can be
  // reconciled back to it automatically -- see checkCore()'s reapply below.
  if (url.pathname === '/api/strike-selection' && req.method === 'PUT') {
    if (MODE !== 'core_execution') {
      return json(res, 400, { status: 'BLOCKED', code: 'CAPTURE_ONLY_MODE' });
    }
    if (CORE_TOKEN.length < 32) {
      return json(res, 503, { status: 'BLOCKED', code: 'CORE_TOKEN_NOT_CONFIGURED' });
    }
    let payload;
    try {
      payload = await jsonBody(req);
    } catch (error) {
      return json(res, 400, { status: 'BLOCKED', code: error.code || 'INVALID_JSON' });
    }
    const body = {};
    if (payload && typeof payload.metric === 'string') body.metric = payload.metric;
    if (payload && Number.isSafeInteger(payload.listedOffsetRank)) body.listedOffsetRank = payload.listedOffsetRank;
    if (payload && typeof payload.maxOptionSpreadDollars === 'string') body.maxOptionSpreadDollars = payload.maxOptionSpreadDollars;
    if (payload && typeof payload.maxOptionSpreadPercent === 'string') body.maxOptionSpreadPercent = payload.maxOptionSpreadPercent;
    if (payload && typeof payload.maxContractPremiumDollars === 'string') body.maxContractPremiumDollars = payload.maxContractPremiumDollars;
    if (Object.keys(body).length === 0) {
      return json(res, 400, { status: 'BLOCKED', code: 'STRIKE_SELECTION_FIELD_REQUIRED' });
    }
    let response;
    try {
      response = await fetch(`${CORE_URL}/private/v1/strike-selection`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${CORE_TOKEN}` },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(5_000),
      });
    } catch {
      return json(res, 503, { status: 'BLOCKED', code: 'CORE_UNAVAILABLE' });
    }
    const result = await response.json().catch(() => ({ status: 'BLOCKED', code: 'INVALID_RESPONSE' }));
    if (response.ok) {
      // Merge onto whatever was last persisted rather than overwrite, so
      // "change only the rank" (metric omitted from this request) doesn't
      // erase a previously-remembered metric from the reapply-on-restart
      // record -- mirrors the core's own set_strike_selection() semantics.
      const previous = operatorStore.getSetting('strike_selection') || {};
      operatorStore.setSetting('strike_selection', { ...previous, ...body });
      await checkCore();
    }
    return json(res, response.ok ? 200 : response.status, result);
  }



  if (url.pathname === '/api/connection-profiles' && req.method === 'GET') {
    const items = operatorStore.listProfiles().map(overlayProfile);
    return json(res, 200, {
      items,
      activeProfileId: items.find((profile) => profile.selected)?.id || null,
    });
  }

  if (url.pathname.startsWith('/api/connection-profiles/') && req.method === 'PUT') {
    try {
      const id = decodeURIComponent(url.pathname.slice('/api/connection-profiles/'.length));
      const body = await jsonBody(req);
      const updates = { selected: body.selected === true };
      // host/port/clientId are meaningless for Robinhood and the dashboard no
      // longer sends them -- forwarded only when a caller explicitly
      // includes them, so operatorStore.updateProfile falls back to the
      // profile's existing stored values otherwise. Same story for
      // capitalPerTradeDollars: only touched when the request body
      // explicitly includes the key (even as null, to intentionally clear
      // it) -- e.g. switching the selected profile must never silently reset
      // a previously configured value.
      for (const key of ['host', 'port', 'clientId', 'capitalPerTradeDollars']) {
        if (Object.hasOwn(body, key)) updates[key] = body[key];
      }
      const profile = operatorStore.updateProfile(id, updates);
      if (!profile) return json(res, 404, { code: 'PROFILE_NOT_FOUND', message: 'Connection profile was not found' });
      return json(res, 200, { profile: overlayProfile(profile) });
    } catch (error) {
      return operatorError(res, error);
    }
  }

  if (url.pathname === '/api/management/defaults' && req.method === 'GET') {
    return json(res, 200, operatorStore.managementDefaults());
  }

  // Durable audit trail for manual close/flatten attempts blocked before
  // TradingViewStore's own alert ledger ever saw them -- see
  // manual_action_blocks / submitCloseIntent's blockedHere().
  if (url.pathname === '/api/manual-action-blocks' && req.method === 'GET') {
    return json(res, 200, { items: operatorStore.listManualActionBlocks() });
  }

  if (url.pathname === '/api/management/defaults' && req.method === 'PUT') {
    try {
      return json(res, 200, await Promise.resolve(operatorStore.updateManagementDefaults(await jsonBody(req))));
    } catch (error) {
      return operatorError(res, error);
    }
  }

  // Strategy profiles: the operator surface for the policy that authorizes
  // alert-driven entries. Reads and writes use the same snake_case shape the
  // validator accepts, so what the UI edits is exactly what is stored.
  if (url.pathname === '/api/strategy-profiles' && req.method === 'GET') {
    return json(res, 200, { profiles: operatorStore.strategyProfileInputs() });
  }

  // Whole-set replacement, so removing a profile is expressible and the stored
  // set is never left half-updated.
  if (url.pathname === '/api/strategy-profiles' && req.method === 'PUT') {
    try {
      const body = await jsonBody(req);
      if (!Array.isArray(body?.profiles)) {
        throw new TypeError('Body must be an object with a profiles array');
      }
      operatorStore.replaceStrategyProfiles(body.profiles);
      return json(res, 200, { profiles: operatorStore.strategyProfileInputs() });
    } catch (error) {
      return operatorError(res, error);
    }
  }

  if (url.pathname === '/api/strategy-profiles' && req.method === 'POST') {
    try {
      const body = await jsonBody(req);
      // The store validates before its atomic write. Pass the public snake_case
      // shape through unchanged; the normalized camelCase object is internal.
      operatorStore.upsertStrategyProfile(body);
      return json(res, 200, { profiles: operatorStore.strategyProfileInputs() });
    } catch (error) {
      return operatorError(res, error);
    }
  }

  if (url.pathname.startsWith('/api/strategy-profiles/') && req.method === 'DELETE') {
    const strategyId = decodeURIComponent(url.pathname.slice('/api/strategy-profiles/'.length));
    try {
      if (operatorStore.deleteStrategyProfile(strategyId) === null) {
        return json(res, 404, {
          code: 'STRATEGY_PROFILE_NOT_FOUND',
          message: `No strategy profile is configured for strategy_id ${strategyId}`,
        });
      }
      return json(res, 200, { profiles: operatorStore.strategyProfileInputs() });
    } catch (error) {
      return operatorError(res, error);
    }
  }

  if (url.pathname === '/api/tradingview/ownership' && req.method === 'GET') {
    return json(res, 200, operatorStore.tradingViewOwnership());
  }

  if (url.pathname === '/api/tradingview/ownership' && req.method === 'PUT') {
    try {
      return json(res, 200, operatorStore.updateTradingViewOwnership(await jsonBody(req)));
    } catch (error) {
      return operatorError(res, error);
    }
  }

  if (url.pathname === '/api/trade-intents/manual' && req.method === 'POST') {
    try {
      const intent = operatorStore.createManualIntent(await jsonBody(req));
      const preview = await previewManualIntent(intent);
      // Autosend collapses review->submit into the single round trip a 0DTE
      // entry needs; it only ever fires on a successful, freshly-resolved
      // preview, never on a blocked/stale one.
      const submission = preview?.status === 'PREVIEW_READY' && operatorStore.managementDefaults().manualAutosend
        ? await submitManualIntent(intent)
        : null;
      return json(res, 202, { intent, preview, submission });
    } catch (error) {
      return operatorError(res, error);
    }
  }

  if (url.pathname.startsWith('/api/trade-intents/manual/') && url.pathname.endsWith('/submit') && req.method === 'POST') {
    const id = decodeURIComponent(url.pathname.slice('/api/trade-intents/manual/'.length, -'/submit'.length));
    const intent = operatorStore.getManualIntent(id);
    if (!intent) return json(res, 404, { code: 'MANUAL_INTENT_NOT_FOUND', message: 'Manual proposal was not found' });
    return json(res, 202, { submission: await submitManualIntent(intent) });
  }

  if (url.pathname === '/api/trades/active' && req.method === 'GET') {
    const forceRefresh = url.searchParams.get('refresh') === '1';
    if (MODE === 'core_execution' && (forceRefresh || !positionSnapshot.checkedAt || Date.now() - new Date(positionSnapshot.checkedAt).getTime() > 5_000)) {
      await checkPositions();
    }
    if (MODE !== 'core_execution') {
      return json(res, 200, {
        items: [],
        positionsStatus: 'NOT_REQUIRED',
        checkedAt: positionSnapshot.checkedAt,
        reason: 'CAPTURE_ONLY',
        message: 'Active position tracking requires core_execution mode.',
      });
    }
    if (positionSnapshot.status !== 'OK') {
      // Fail closed: `items` stays null, never `[]` -- a poll failure or a
      // not-yet-checked state must never render as "confirmed zero
      // positions" (see AGENTS.md and checkPositions() above).
      return json(res, 200, {
        items: null,
        positionsStatus: positionSnapshot.status,
        checkedAt: positionSnapshot.checkedAt,
        reason: positionSnapshot.reason,
        message: 'Broker-confirmed position data is currently unavailable; this is not the same as zero open positions.',
      });
    }
    const activePositions = positionSnapshot.items.filter(
      (pos) => pos.operator_position_status === 'ACTIVE_CONFIRMED'
        && pos.lifecycle_status !== 'CLOSED'
        && pos.open_quantity !== '0'
        && Number(pos.open_quantity || 0) > 0
    );
    const items = await Promise.all(activePositions.map(mapActiveTradeItem));
    const dailyPnl = computeDailyPnl(positionSnapshot.items);
    return json(res, 200, {
      items,
      dailyPnl,
      positionsStatus: 'OK',
      checkedAt: positionSnapshot.checkedAt,
      reason: null,
      message: null,
    });
  }

  if (url.pathname === '/api/trades/closed-today' && req.method === 'GET') {
    const forceRefresh = url.searchParams.get('refresh') === '1';
    if (MODE === 'core_execution' && (forceRefresh || !positionSnapshot.checkedAt || Date.now() - new Date(positionSnapshot.checkedAt).getTime() > 5_000)) {
      await checkPositions();
    }
    if (MODE !== 'core_execution') {
      return json(res, 200, {
        items: [], positionsStatus: 'NOT_REQUIRED', checkedAt: positionSnapshot.checkedAt,
        reason: 'CAPTURE_ONLY', message: 'Closed-position tracking requires core_execution mode.',
        marketDate: newYorkDate(new Date()), timeZone: 'America/New_York',
      });
    }
    if (positionSnapshot.status !== 'OK') {
      return json(res, 200, {
        items: null, positionsStatus: positionSnapshot.status, checkedAt: positionSnapshot.checkedAt,
        reason: positionSnapshot.reason,
        message: 'Broker-confirmed closed-position data is currently unavailable; this is not the same as no closed positions.',
        marketDate: newYorkDate(new Date()), timeZone: 'America/New_York',
      });
    }
    const today = newYorkDate(new Date());
    const closedWithoutExecutionTime = positionSnapshot.items.some((position) => position.lifecycle_status === 'CLOSED' && !newYorkDate(position.closed_at));
    if (closedWithoutExecutionTime) {
      return json(res, 200, {
        items: null, positionsStatus: 'UNAVAILABLE', checkedAt: positionSnapshot.checkedAt,
        reason: 'CLOSE_EXECUTION_TIME_UNAVAILABLE',
        message: 'A closed position lacks a normalized broker close-execution time; today cannot be confirmed.',
        marketDate: today, timeZone: 'America/New_York',
      });
    }
    const items = positionSnapshot.items.filter((position) => isClosedToday(position, today)).map(mapClosedTradeItem);
    return json(res, 200, {
      items, positionsStatus: 'OK', checkedAt: positionSnapshot.checkedAt, reason: null, message: null,
      marketDate: today, timeZone: 'America/New_York',
    });
  }

  // Read-only proxy for the core's /private/v1/reconciliation -- lets the
  // operator see *why* new opens are globally blocked (an unresolved
  // submission/protection/transition outcome) without inventing a second
  // source of truth. Always live-fetched (no snapshot/cache like
  // positions/runtime) since it's only ever read on demand from a small
  // "why is this blocked" panel, never polled at TradingView-alert volume.
  if (url.pathname === '/api/reconciliation' && req.method === 'GET') {
    if (MODE !== 'core_execution') {
      return json(res, 200, {
        status: 'NOT_REQUIRED', reason: 'CAPTURE_ONLY', recentRuns: null, unresolved: null,
        message: 'Reconciliation requires core_execution mode.',
      });
    }
    const reconciliation = await fetchCoreReconciliation();
    return json(res, 200, reconciliation);
  }

  if (url.pathname.startsWith('/api/trades/') && url.pathname.endsWith('/close') && req.method === 'POST') {
    const entryCorrelationId = decodeURIComponent(url.pathname.slice('/api/trades/'.length, -'/close'.length));
    if (!entryCorrelationId) {
      return json(res, 400, { code: 'ENTRY_REFERENCE_REQUIRED', message: 'An entry correlationId path segment is required' });
    }
    const body = await jsonBody(req);
    const mode = body.mode;
    if (mode !== 'REDUCE_ONLY_PARTIAL' && mode !== 'FULL_FLATTEN') {
      return json(res, 400, { code: 'CLOSE_MODE_INVALID', message: 'mode must be REDUCE_ONLY_PARTIAL or FULL_FLATTEN' });
    }
    if (typeof body.requestId !== 'string' || !UUID_PATTERN.test(body.requestId)) {
      return json(res, 400, {
        code: 'CLOSE_REQUEST_ID_REQUIRED',
        message: 'requestId must be a stable, client-generated UUID (reused on retry) so a retry cannot submit a second order',
      });
    }
    let quantity;
    if (mode === 'REDUCE_ONLY_PARTIAL') {
      quantity = body.quantity;
      if (!Number.isSafeInteger(quantity) || quantity < 1) {
        return json(res, 400, { code: 'CLOSE_QUANTITY_INVALID', message: 'quantity must be a positive integer for REDUCE_ONLY_PARTIAL' });
      }
    } else if (Object.hasOwn(body, 'quantity')) {
      return json(res, 400, { code: 'CLOSE_QUANTITY_NOT_ALLOWED', message: 'FULL_FLATTEN must not include a quantity' });
    }
    const submission = await submitCloseIntent({ entryCorrelationId, mode, quantity, requestId: body.requestId });
    return json(res, 202, { submission });
  }

  if (url.pathname === '/api/tradingview/alerts' && req.method === 'GET') {
    const limit = Number(url.searchParams.get('limit') || 100);
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 500) {
      return json(res, 400, { code: 'INVALID_LIMIT', message: 'limit must be an integer from 1 through 500' });
    }
    return json(res, 200, { items: store.listAlerts(limit).map(mapAlert), asOf: new Date().toISOString() });
  }

  if (url.pathname === '/api/tradingview/attention-risks' && req.method === 'GET') {
    await syncSubmissionUnknownOutcomes();
    return json(res, 200, {
      items: store.listSubmissionUnknownAlerts().map(mapAlert),
      asOf: new Date().toISOString(),
    });
  }

  if (url.pathname.startsWith('/api/tradingview/alerts/') && req.method === 'GET') {
    const correlationId = decodeURIComponent(url.pathname.slice('/api/tradingview/alerts/'.length));
    const listed = store.listAlerts(500).find((item) => item.correlation_id === correlationId);
    if (!listed) return json(res, 404, { code: 'ALERT_NOT_FOUND', message: 'Alert correlation was not found' });
    const alert = store.getAlertStatus(listed.source, listed.alertId);
    const timeline = store.getAlertTimeline(listed.source, listed.alertId);
    return json(res, 200, { alert: mapAlert(alert), timeline });
  }

  if (url.pathname === '/api/orders' && req.method === 'POST') {
    return json(res, 410, {
      code: 'LEGACY_ORDER_PATH_DISABLED',
      message: 'Direct manual order submission is disabled; use the durable TradingView paper pipeline',
    });
  }
  if (url.pathname.startsWith('/api/')) return json(res, 404, { code: 'API_ROUTE_NOT_FOUND', message: 'API route not found' });

  const rawPath = url.pathname === '/' ? 'index.html' : normalize(url.pathname).replace(/^\.{2}(\/|\\|$)/, '');
  if (rawPath.startsWith('.') || rawPath.includes('/.') || rawPath.includes('\\.')) {
    return json(res, 403, { code: 'FORBIDDEN', message: 'Forbidden' });
  }

  const file = resolve(join(UI_DIR, rawPath));
  if (!file.startsWith(UI_DIR)) return json(res, 403, { code: 'FORBIDDEN', message: 'Forbidden' });

  const allowedExtensions = new Set(['.html', '.js', '.css', '.json', '.svg', '.ico', '.png', '.woff2']);
  const ext = extname(file).toLowerCase();
  const relPath = file.slice(UI_DIR.length).replace(/^[/\\]/, '');

  const isAllowedFile = ['index.html', 'app.js', 'styles.css'].includes(relPath);

  if (!allowedExtensions.has(ext) || !isAllowedFile) {
    return json(res, 403, { code: 'FORBIDDEN', message: 'Access to this path is forbidden' });
  }
  const types = {
    '.html': 'text/html; charset=utf-8',
    '.js': 'text/javascript; charset=utf-8',
    '.css': 'text/css; charset=utf-8',
    '.json': 'application/json; charset=utf-8',
  };
  try {
    const data = await readFile(file);
    res.writeHead(200, {
      'content-type': types[extname(file)] || 'application/octet-stream',
      'x-content-type-options': 'nosniff',
      'referrer-policy': 'no-referrer',
      'content-security-policy': "default-src 'self'; script-src 'self'; style-src 'self' https://fonts.googleapis.com; font-src https://fonts.gstatic.com; connect-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
      // No validator (ETag/Last-Modified) is sent above, so without this a
      // browser is free to serve index.html/app.js from disk cache on a
      // plain navigation with no revalidation at all -- an edited dashboard
      // can silently keep showing the previous version until the operator
      // thinks to hard-refresh. These files are re-read from disk on every
      // request anyway (no build step), so there is no cost to always
      // revalidating.
      'cache-control': 'no-cache',
    });
    res.end(data);
  } catch {
    json(res, 404, { code: 'NOT_FOUND', message: 'Not found' });
  }
}

const server = http.createServer((req, res) => route(req, res).catch((error) => {
  const status = error instanceof WebhookError ? error.statusCode : 500;
  const code = machineCode(error.code, status === 500 ? 'INTERNAL_ERROR' : 'REQUEST_REJECTED');
  if (status === 500) safeLogger.error('Request failed', { code });
  json(res, status, { code, message: status === 500 ? 'Internal service error' : error.message });
}));

async function ingressRoute(req, res) {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname === '/healthz' && req.method === 'GET') {
    return json(res, 200, { status: 'ok', webhookConfigured: WEBHOOK_CONFIGURED });
  }
  if (url.pathname === '/webhooks/tradingview' && req.method === 'POST') return handleWebhook(req, res);
  return json(res, 404, { code: 'PUBLIC_ROUTE_NOT_FOUND', message: 'Public ingress exposes only the TradingView webhook' });
}

const ingressServer = http.createServer((req, res) => ingressRoute(req, res).catch((error) => {
  const status = error instanceof WebhookError ? error.statusCode : 500;
  const code = machineCode(error.code, status === 500 ? 'INTERNAL_ERROR' : 'REQUEST_REJECTED');
  if (status === 500) safeLogger.error('Public ingress failed', { code });
  json(res, status, { code, message: status === 500 ? 'Internal service error' : error.message });
}));

let mainListenerReady = false;
let ingressListenerReady = false;

// Opt-in single-terminal startup: with this set, `npm start` alone brings up
// the dashboard AND the Robinhood execution core -- no second terminal
// running `python3 -m quickytrade_core` by hand, and no dashboard click needed
// either. Defaults OFF: this process starting a broker-connected core is a
// side effect the operator should ask for explicitly, not one `npm start`
// triggers silently by default (the same reasoning AGENTS.md applies to
// every other automated broker-facing action). A `QT_CORE_URL` pointed at
// an external core is left alone either way -- startCoreProcess() only ever
// spawns a second local process, it does not touch that setting.
function maybeAutoStartCore() {
  if (!mainListenerReady || !ingressListenerReady) return;
  if (process.env.QT_AUTO_START_CORE !== 'true') return;
  if (MODE !== 'core_execution') {
    console.log('QT_AUTO_START_CORE is set but QT_TRADING_MODE is not core_execution; not starting a core.');
    return;
  }
  const result = startCoreProcess();
  if (result.started) {
    console.log('QT_AUTO_START_CORE: execution core process starting.');
  } else {
    console.log(`QT_AUTO_START_CORE: core process not started (${result.reason}).`);
  }
}

server.listen(PORT, '127.0.0.1', () => {
  mainListenerReady = true;
  console.log(`QuickyTrade running at http://127.0.0.1:${PORT}`);
  console.log(`TradingView mode: ${MODE}; webhook authentication: ${WEBHOOK_CONFIGURED ? 'configured' : 'not configured'}`);
  maybeAutoStartCore();
});
ingressServer.listen(INGRESS_PORT, '127.0.0.1', () => {
  ingressListenerReady = true;
  console.log(`TradingView-only ingress at http://127.0.0.1:${INGRESS_PORT}/webhooks/tradingview`);
  maybeAutoStartCore();
});

const drainTimer = setInterval(() => drainQueue().catch(() => {}), 2_000);
drainTimer.unref();

let shutdownStarted = false;
const desktopParentWatch = DESKTOP_PARENT_PID
  ? setInterval(() => {
    // When the Tauri process is replaced or killed, macOS reparents this Node
    // child. Exit instead of leaving a stale loopback service on the app port.
    if (process.ppid !== DESKTOP_PARENT_PID) shutdown();
  }, 1_000)
  : null;
desktopParentWatch?.unref();
if (DESKTOP_PARENT_PID) {
  // Rust owns the write end of this pipe. It closes even when the Tauri
  // process is killed before any application cleanup hook can run.
  process.stdin.resume();
  process.stdin.once('end', shutdown);
  process.stdin.once('error', shutdown);
}

function shutdown() {
  if (shutdownStarted) return;
  shutdownStarted = true;
  clearInterval(drainTimer);
  clearInterval(sseHeartbeat);
  for (const client of sseClients) {
    try { client.end(); } catch {}
  }
  sseClients.clear();
  if (desktopParentWatch) clearInterval(desktopParentWatch);
  stopCoreProcess();
  let remaining = 2;
  const closed = () => {
    remaining -= 1;
    if (remaining > 0) return;
    store.close();
    operatorStore.close();
    process.exit(0);
  };
  server.close(closed);
  ingressServer.close(closed);
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
