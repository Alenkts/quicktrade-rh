import { randomUUID } from 'node:crypto';
import { DatabaseSync } from 'node:sqlite';

import {
  StrategyProfileError,
  normalizeStrategyProfile,
  serializeStrategyProfile,
} from '../strategy/profiles.js';

export const MANAGEMENT_MODES = Object.freeze([
  'APP_MANAGED',
  'USER_MANAGED',
  'TRADINGVIEW_MANAGED',
]);

// Robinhood has no broker-provided paper-trading product at all: "Robinhood -
// App-Simulated" places no order with Robinhood and touches no Robinhood
// account; every quote and fill is fabricated locally by this app
// (QT_RH_SIMULATED=true, the default). Calling it plain "Paper" implied a
// broker-side sandbox that does not exist for this broker, so the label says
// "App-Simulated" instead. `environment` stays 'PAPER' (the schema's CHECK
// constraint only allows PAPER/LIVE, and no real money moves either way),
// but the *label* is what an operator actually reads.
const ROBINHOOD_SIM_LABEL = 'Robinhood - App-Simulated (No Broker Paper Account)';
// The core decides PAPER vs LIVE from its own QT_RH_SIMULATED, and a profile
// is only usable when its environment matches what the core actually reports
// (see overlayProfile in server.mjs). Seeding only the PAPER row meant an
// operator who enabled live execution got a permanently LOCKED console with no
// selectable profile -- the environments could never match. Both rows exist so
// the dropdown can follow the core either way; selecting one stays an explicit
// operator action, and live execution is still gated entirely by the core's
// own allowlist and confirmation phrase, never by picking this row.
const ROBINHOOD_LIVE_LABEL = 'Robinhood - Live (Real Money)';
const PROFILE_SEEDS = Object.freeze([
  ['robinhood-sim', ROBINHOOD_SIM_LABEL, 'PAPER', 'ROBINHOOD', 8765],
  ['robinhood-live', ROBINHOOD_LIVE_LABEL, 'LIVE', 'ROBINHOOD', 8765],
]);

const PAPER_POLICY = Object.freeze({
  id: 'paper-balanced-v1',
  version: 2,
  label: 'Paper balanced 20/40/60/runner',
  qualification: 'PAPER_EXPERIMENTAL',
  targets: [
    { id: 'TP1', profitBps: 2000, allocationBps: 4000 },
    { id: 'TP2', profitBps: 4000, allocationBps: 2500 },
    { id: 'TP3', profitBps: 6000, allocationBps: 2000 },
    // TP4 is the "runner" slice: its own limit order sits far out as a
    // ceiling, but in practice the tightening TRAIL_FRESH_BID transition
    // below is what actually captures its profit if price stalls before
    // ever reaching this trigger.
    { id: 'TP4', profitBps: 10000, allocationBps: 1500 },
  ],
  stop: { lossBps: 2500, coverageBps: 10000 },
  transitions: [
    { after: 'TP1_FILLED', action: 'MOVE_STOP_TO_BREAKEVEN' },
    { after: 'TP2_FILLED', action: 'TRAIL_FRESH_BID', distanceBps: 1500 },
    // Runner phase: once TP3 fills, only the TP4 runner slice remains --
    // tighten the trail so the ratchet locks in more of its gain instead of
    // giving back 15% of a fresh bid the whole way to TP4.
    { after: 'TP3_FILLED', action: 'TRAIL_FRESH_BID', distanceBps: 800 },
  ],
});

const SCHEMA = `
PRAGMA foreign_keys = ON;
PRAGMA journal_mode = WAL;
PRAGMA synchronous = FULL;

CREATE TABLE IF NOT EXISTS connection_profiles (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  environment TEXT NOT NULL CHECK(environment IN ('PAPER','LIVE')),
  gateway_type TEXT NOT NULL CHECK(gateway_type = 'ROBINHOOD'),
  host TEXT NOT NULL,
  port INTEGER NOT NULL CHECK(port BETWEEN 1 AND 65535),
  client_id INTEGER NOT NULL CHECK(client_id BETWEEN 0 AND 2147483647),
  account_mask TEXT,
  selected INTEGER NOT NULL DEFAULT 0 CHECK(selected IN (0,1)),
  -- Operator-editable, no core restart required. NULL means "not configured":
  -- entries fall back to the pre-existing default-quantity-of-1 behavior. When
  -- set, it drives capital-based dynamic sizing in the core (contracts =
  -- floor(capital / option mid-price)), which the core additionally clamps to
  -- its own deployment-level max_contracts_per_order safety ceiling.
  capital_per_trade_dollars TEXT,
  updated_at TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS one_selected_connection_profile
  ON connection_profiles(selected) WHERE selected = 1;

CREATE TABLE IF NOT EXISTS operator_settings (
  key TEXT PRIMARY KEY,
  value_json TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS manual_trade_intents (
  id TEXT PRIMARY KEY,
  source TEXT NOT NULL CHECK(source = 'MANUAL_UI'),
  profile_id TEXT NOT NULL REFERENCES connection_profiles(id),
  payload_json TEXT NOT NULL,
  management_mode TEXT NOT NULL CHECK(management_mode IN ('APP_MANAGED','USER_MANAGED','TRADINGVIEW_MANAGED')),
  management_policy_id TEXT,
  status TEXT NOT NULL CHECK(status IN ('PROPOSAL','BLOCKED','READY')),
  status_reason TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

-- Durable record of a manual close/flatten request blocked before it ever
-- reached TradingViewStore's own durable alert ledger (submitCloseIntent's
-- pre-flight MODE/CORE_TOKEN/coreSnapshot.ready gate, and its
-- ENTRY_REFERENCE_NOT_FOUND / CLOSE_REQUEST_PAYLOAD_CONFLICT checks that run
-- before store.receive()). Every later block in that same flow is already
-- durable via store.receive()/finishSubmission() -- this table exists solely
-- to close the gap for the three paths that were previously unpersisted:
-- "was flatten blocked and why" must be answerable after the fact, exactly
-- like every other broker-facing outcome in this app.
CREATE TABLE IF NOT EXISTS manual_action_blocks (
  id TEXT PRIMARY KEY,
  action TEXT NOT NULL,
  code TEXT NOT NULL,
  entry_correlation_id TEXT,
  request_id TEXT,
  created_at TEXT NOT NULL
);
`;

function nowIso() {
  return new Date().toISOString();
}

function setting(value) {
  return JSON.stringify(value);
}

function isLoopbackHost(value) {
  return value === '127.0.0.1' || value === 'localhost' || value === '::1';
}

function assertMode(value) {
  if (!MANAGEMENT_MODES.includes(value)) throw new TypeError('Unsupported management mode');
}

// Last-resort sanity ceiling only -- mirrors the identical bound enforced
// independently by the core (quickytrade_core.engine.MAX_CAPITAL_PER_TRADE_DOLLARS).
// The real safety mechanism is the core's own deployment-level
// max_contracts_per_order ceiling; this just rejects an obviously
// fat-fingered value (an extra zero or three) before it is even sent.
const MAX_CAPITAL_PER_TRADE_DOLLARS = 1_000_000;

function normalizeCapitalPerTradeDollars(value) {
  if (value === null || value === undefined || value === '') return null;
  const numeric = typeof value === 'number' ? value : Number(value);
  if (!Number.isFinite(numeric) || numeric <= 0 || numeric > MAX_CAPITAL_PER_TRADE_DOLLARS) {
    throw new TypeError(`capitalPerTradeDollars must be a positive number up to ${MAX_CAPITAL_PER_TRADE_DOLLARS}`);
  }
  return String(numeric);
}

const TRANSITION_ACTIONS = Object.freeze(['MOVE_STOP_TO_BREAKEVEN', 'TRAIL_FRESH_BID']);

function validatePolicy(policy) {
  if (!policy || !Array.isArray(policy.targets) || policy.targets.length === 0) {
    throw new TypeError('Management policy requires at least one target');
  }
  const allocation = policy.targets.reduce((sum, target) => sum + target.allocationBps, 0);
  if (allocation !== 10000) throw new TypeError('Management target allocations must total 10000 basis points');
  if (policy.stop?.coverageBps !== 10000) throw new TypeError('Management stop must cover 10000 basis points');
  if (policy.transitions !== undefined) validateTransitions(policy.transitions, policy.targets);
}

// Store-side transitions key `after` by the "<levelId>_FILLED" event
// convention (e.g. "TP1_FILLED"); this is stripped to the bare levelId at the
// wire boundary to the core (see server.mjs's coreManagementPolicy).
function validateTransitions(transitions, targets) {
  if (!Array.isArray(transitions)) throw new TypeError('Management transitions must be an array');
  const targetIds = new Set(targets.map((target) => target.id));
  for (const transition of transitions) {
    if (!transition || typeof transition !== 'object') {
      throw new TypeError('Each management transition must be an object');
    }
    const after = transition.after;
    if (
      typeof after !== 'string'
      || !after.endsWith('_FILLED')
      || !targetIds.has(after.slice(0, -'_FILLED'.length))
    ) {
      throw new TypeError('Management transition "after" must reference an existing target as "<levelId>_FILLED"');
    }
    if (!TRANSITION_ACTIONS.includes(transition.action)) {
      throw new TypeError('Management transition action must be MOVE_STOP_TO_BREAKEVEN or TRAIL_FRESH_BID');
    }
    if (transition.action === 'TRAIL_FRESH_BID') {
      if (!Number.isSafeInteger(transition.distanceBps) || transition.distanceBps <= 0) {
        throw new TypeError('TRAIL_FRESH_BID transitions require a positive integer distanceBps');
      }
    } else if (Object.hasOwn(transition, 'distanceBps')) {
      throw new TypeError('MOVE_STOP_TO_BREAKEVEN transitions must not include distanceBps');
    }
  }
}

/**
 * SQLite store for Operator configurations:
 * connection profiles (Robinhood), management policies (TP ladders/stops/transitions),
 * manual trade proposals, and audit logs of blocked operator actions.
 */
export class OperatorStore {
  // In-memory cache of the normalized strategy-profile list. `placeTrade`
  // calls strategyProfiles() on every single TradingView alert; profiles only
  // change through the write methods below, which invalidate this. Avoids a
  // synchronous SQLite read + JSON.parse + full re-validation of every stored
  // profile on the front of every alert's submission path.
  #strategyProfilesCache = null;

  /**
   * @param {string} [path] SQLite database path, defaults to in-memory ':memory:'
   */
  constructor(path = ':memory:') {
    this.db = new DatabaseSync(path);
    this.db.exec(SCHEMA);
    this.#migrateColumns();
    this.#migrateGatewayTypeCheck();
    this.#seed();
    this.#migrateManagementProfiles();
  }

  close() {
    this.db.close();
  }

  // Additive-only migration for an already-populated pre-capital-per-trade
  // database (mirrors TradingViewStore's own #migrate* methods): the
  // `CREATE TABLE IF NOT EXISTS` above only benefits a brand-new file, so an
  // existing connection_profiles table predating this column is otherwise
  // left without it -- #seed()'s INSERT OR IGNORE below unconditionally
  // references capital_per_trade_dollars and would fail closed (a hard
  // startup crash, not a silent skip) against such a database.
  #migrateColumns() {
    const columns = this.db.prepare(`PRAGMA table_info(connection_profiles)`).all();
    if (!columns.some((column) => column.name === 'capital_per_trade_dollars')) {
      this.db.exec(`ALTER TABLE connection_profiles ADD COLUMN capital_per_trade_dollars TEXT`);
    }
    // One-time label correction for a database seeded before the
    // "Robinhood - Simulated (Paper)" wording was found to misleadingly
    // imply a broker-provided paper account. Only touches a row still
    // carrying that exact original seed text -- an operator who has since
    // renamed this profile keeps their own name, and this never runs again
    // once the row no longer matches.
    this.db.prepare(
      `UPDATE connection_profiles SET name=? WHERE id='robinhood-sim' AND name='Robinhood - Simulated (Paper)'`
    ).run(ROBINHOOD_SIM_LABEL);
    // Robinhood is now the only supported broker/connection profile -- an
    // existing database from before this change may still carry the four
    // TWS/Gateway paper+live profile rows this app used to seed. Drop them
    // outright rather than leaving stale, never-connectable rows an operator
    // could still select in the dashboard. If one of them was the selected
    // profile, #seed() below re-selects robinhood-sim since nothing will be
    // selected afterward. Guarded: a manual_trade_intents row still
    // referencing one of these profiles (foreign_keys=ON) blocks the delete
    // rather than orphaning history -- fail open and leave the stale profile
    // in place rather than crash startup over it.
    try {
      this.db.exec(`DELETE FROM connection_profiles WHERE gateway_type != 'ROBINHOOD'`);
    } catch {
      // Left in place; see comment above.
    }
  }

  // A database created before Robinhood became this app's only broker still
  // carries the IBKR-era `CHECK(gateway_type IN ('TWS','GATEWAY'))`, and
  // `CREATE TABLE IF NOT EXISTS` never rewrites a constraint on a table that
  // already exists. #seed()'s `INSERT OR IGNORE` of the ROBINHOOD profile then
  // violates that stale CHECK and is *silently swallowed by the OR IGNORE* --
  // leaving connection_profiles permanently empty, the dashboard showing
  // "Profiles unavailable", and execution stuck at LOCKED with no error
  // anywhere to explain why. SQLite cannot ALTER a CHECK, so rebuild the table.
  #migrateGatewayTypeCheck() {
    const table = this.db.prepare(
      `SELECT sql FROM sqlite_master WHERE type='table' AND name='connection_profiles'`
    ).get();
    if (!table || String(table.sql).includes("'ROBINHOOD'")) return;

    // manual_trade_intents.profile_id REFERENCES connection_profiles(id), so
    // the drop/rename below has to run with enforcement off or the FK blocks
    // it. Only ROBINHOOD rows are carried over -- the TWS/GATEWAY rows this
    // constraint used to permit are exactly what #migrateColumns() already
    // deletes, and they are not connectable by any code path that remains.
    this.db.exec('PRAGMA foreign_keys=OFF');
    try {
      this.db.exec('BEGIN');
      this.db.exec(`
        CREATE TABLE connection_profiles__rebuilt (
          id TEXT PRIMARY KEY,
          name TEXT NOT NULL,
          environment TEXT NOT NULL CHECK(environment IN ('PAPER','LIVE')),
          gateway_type TEXT NOT NULL CHECK(gateway_type = 'ROBINHOOD'),
          host TEXT NOT NULL,
          port INTEGER NOT NULL CHECK(port BETWEEN 1 AND 65535),
          client_id INTEGER NOT NULL CHECK(client_id BETWEEN 0 AND 2147483647),
          account_mask TEXT,
          selected INTEGER NOT NULL DEFAULT 0 CHECK(selected IN (0,1)),
          capital_per_trade_dollars TEXT,
          updated_at TEXT NOT NULL
        )
      `);
      this.db.exec(`
        INSERT INTO connection_profiles__rebuilt
          (id,name,environment,gateway_type,host,port,client_id,account_mask,selected,capital_per_trade_dollars,updated_at)
        SELECT id,name,environment,gateway_type,host,port,client_id,account_mask,selected,capital_per_trade_dollars,updated_at
        FROM connection_profiles WHERE gateway_type='ROBINHOOD'
      `);
      this.db.exec('DROP TABLE connection_profiles');
      this.db.exec('ALTER TABLE connection_profiles__rebuilt RENAME TO connection_profiles');
      this.db.exec(`
        CREATE UNIQUE INDEX IF NOT EXISTS one_selected_connection_profile
          ON connection_profiles(selected) WHERE selected = 1
      `);
      this.db.exec('COMMIT');
    } catch (error) {
      try { this.db.exec('ROLLBACK'); } catch { /* nothing to roll back */ }
      throw error;
    } finally {
      this.db.exec('PRAGMA foreign_keys=ON');
    }
  }

  #seed() {
    const timestamp = nowIso();
    const insert = this.db.prepare(`
      INSERT OR IGNORE INTO connection_profiles
        (id,name,environment,gateway_type,host,port,client_id,selected,capital_per_trade_dollars,updated_at)
      VALUES (?,?,?,?,?,?,?,0,NULL,?)
    `);
    for (const [id, name, environment, type, port] of PROFILE_SEEDS) {
      insert.run(id, name, environment, type, '127.0.0.1', port, 17, timestamp);
    }
    const selected = this.db.prepare('SELECT id FROM connection_profiles WHERE selected=1').get();
    // Robinhood is this app's only broker (see config.py and README.md's
    // opening line). Only fires when nothing is selected at all (a
    // genuinely fresh database, or one that just had its stale non-Robinhood
    // rows dropped above) -- never overrides an operator's own later choice.
    if (!selected) this.db.prepare("UPDATE connection_profiles SET selected=1 WHERE id='robinhood-sim'").run();
    this.#insertSetting('management_defaults', {
      manualMode: 'APP_MANAGED',
      tradingviewMode: 'APP_MANAGED',
      manualManagementProfileId: PAPER_POLICY.id,
      tradingviewManagementProfileId: PAPER_POLICY.id,
      manualAutosend: false,
    });
    this.#insertSetting('tradingview_ownership', {
      mode: 'APP_MANAGED',
      managementProfileId: PAPER_POLICY.id,
    });
    this.#insertSetting('management_profiles', [PAPER_POLICY]);
  }

  // #seed()'s INSERT OR IGNORE only ever populates management_profiles on a
  // brand-new database -- an already-initialized install keeps whatever
  // PAPER_POLICY looked like at the time it was first seeded, forever,
  // otherwise. This additive, version-gated migration lets a bundled
  // PAPER_POLICY change (e.g. adding a TP4 runner level) actually reach an
  // existing database: it replaces only the built-in policy's own array
  // entry (matched by id), and only when the stored copy's version is
  // strictly older, so an operator's own hand-edited profiles -- and any
  // other profile they've added -- are left untouched. A trade already open
  // under the old policy is unaffected either way: its management_policy is
  // captured onto that correlation_id's own submission row at open time
  // (see ExecutionEngine.submission_evidence), never re-read live from this
  // table.
  #migrateManagementProfiles() {
    const profiles = this.getSetting('management_profiles');
    if (!profiles) return;
    const index = profiles.findIndex((profile) => profile.id === PAPER_POLICY.id);
    if (index === -1) {
      this.setSetting('management_profiles', [...profiles, PAPER_POLICY]);
      return;
    }
    const stored = profiles[index];
    if ((stored.version ?? 0) >= PAPER_POLICY.version) return;
    const updated = [...profiles];
    updated[index] = PAPER_POLICY;
    this.setSetting('management_profiles', updated);
  }

  #insertSetting(key, value) {
    this.db.prepare(`
      INSERT OR IGNORE INTO operator_settings (key,value_json,updated_at) VALUES (?,?,?)
    `).run(key, setting(value), nowIso());
  }

  getSetting(key) {
    const row = this.db.prepare('SELECT value_json FROM operator_settings WHERE key=?').get(key);
    return row ? JSON.parse(row.value_json) : null;
  }

  setSetting(key, value) {
    this.db.prepare(`
      INSERT INTO operator_settings (key,value_json,updated_at) VALUES (?,?,?)
      ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,updated_at=excluded.updated_at
    `).run(key, setting(value), nowIso());
    // Any write to this key -- not just through replaceStrategyProfiles --
    // must invalidate the strategyProfiles() cache, or a write made this way
    // (a test harness, a future migration) would be masked by a stale cached
    // list for the rest of this process's life.
    if (key === 'strategy_profiles') this.#strategyProfilesCache = null;
    return value;
  }

  listProfiles() {
    return this.db.prepare('SELECT * FROM connection_profiles ORDER BY environment DESC,gateway_type DESC').all()
      .map((row) => this.#profile(row));
  }

  getProfile(id) {
    const row = this.db.prepare('SELECT * FROM connection_profiles WHERE id=?').get(id);
    return row ? this.#profile(row) : null;
  }

  // The operator's currently selected connection profile, or null. The schema
  // guarantees at most one (`one_selected_connection_profile`), and #seed()
  // selects `robinhood-sim` when a fresh database has none -- but this must
  // still tolerate null rather than assume, because callers use it to derive
  // capital-per-trade for a real order and a wrong default is worse than none.
  getSelectedProfile() {
    const row = this.db.prepare('SELECT * FROM connection_profiles WHERE selected=1').get();
    return row ? this.#profile(row) : null;
  }

  #profile(row) {
    return {
      id: row.id,
      name: row.name,
      environment: row.environment,
      gatewayType: row.gateway_type,
      host: row.host,
      port: Number(row.port),
      clientId: Number(row.client_id),
      accountMask: row.account_mask,
      accountStatus: row.account_mask ? 'CONFIGURED_UNVERIFIED' : 'NOT_CONFIGURED',
      selected: row.selected === 1,
      // A canonical decimal string, or null when the operator has not
      // configured capital-based sizing for this profile (falls back to the
      // pre-existing default-quantity-of-1 behavior in the core).
      capitalPerTradeDollars: row.capital_per_trade_dollars ?? null,
      liveUnlocked: false,
      ready: false,
      readinessReasons: ['PROFILE_NOT_CONNECTED', 'BROKER_RECONCILIATION_REQUIRED'],
      updatedAt: row.updated_at,
    };
  }

  updateProfile(id, options) {
    const { selected = false } = options;
    const existing = this.getProfile(id);
    if (!existing) return null;
    // host/port/clientId are meaningless for Robinhood (this app's only
    // broker/gateway_type) and are no longer operator-editable UI fields --
    // only touched when the caller explicitly supplies them (kept purely for
    // schema/API backward compatibility with anything that still sends
    // them), otherwise the profile's existing stored values pass through
    // unchanged.
    const host = Object.hasOwn(options, 'host') ? options.host : existing.host;
    const port = Object.hasOwn(options, 'port') ? options.port : existing.port;
    const clientId = Object.hasOwn(options, 'clientId') ? options.clientId : existing.clientId;
    if (!isLoopbackHost(host)) throw new TypeError('Broker host must be loopback');
    if (!Number.isSafeInteger(port) || port < 1 || port > 65535) throw new TypeError('Invalid broker port');
    if (!Number.isSafeInteger(clientId) || clientId < 0 || clientId > 2147483647) throw new TypeError('Invalid broker client ID');
    // capitalPerTradeDollars is only touched when the caller explicitly
    // supplies the key (even as null, to intentionally clear it) -- an
    // unrelated profile update (e.g. just switching `selected`) must never
    // silently reset a previously configured capital-per-trade value.
    const capitalPerTradeDollars = Object.hasOwn(options, 'capitalPerTradeDollars')
      ? normalizeCapitalPerTradeDollars(options.capitalPerTradeDollars)
      : existing.capitalPerTradeDollars;
    this.db.exec('BEGIN IMMEDIATE');
    try {
      if (selected) this.db.prepare('UPDATE connection_profiles SET selected=0 WHERE selected=1').run();
      this.db.prepare(`
        UPDATE connection_profiles SET host=?,port=?,client_id=?,selected=?,capital_per_trade_dollars=?,updated_at=? WHERE id=?
      `).run(host, port, clientId, selected ? 1 : existing.selected ? 1 : 0, capitalPerTradeDollars, nowIso(), id);
      this.db.exec('COMMIT');
    } catch (error) {
      this.db.exec('ROLLBACK');
      throw error;
    }
    return this.getProfile(id);
  }

  managementDefaults() {
    const defaults = this.getSetting('management_defaults');
    return { ...defaults, profiles: this.getSetting('management_profiles') };
  }

  managementPolicy(id) {
    const policy = this.getSetting('management_profiles').find((candidate) => candidate.id === id);
    return policy ? JSON.parse(JSON.stringify(policy)) : null;
  }

  updateManagementDefaults(value) {
    assertMode(value.manualMode);
    assertMode(value.tradingviewMode);
    if (typeof value.manualAutosend !== 'boolean') throw new TypeError('manualAutosend must be boolean');
    const profiles = this.getSetting('management_profiles');
    for (const policy of profiles) validatePolicy(policy);
    const ids = new Set(profiles.map((policy) => policy.id));
    if (!ids.has(value.manualManagementProfileId) || !ids.has(value.tradingviewManagementProfileId)) {
      throw new TypeError('Unknown management profile');
    }
    this.setSetting('management_defaults', {
      manualMode: value.manualMode,
      tradingviewMode: value.tradingviewMode,
      manualManagementProfileId: value.manualManagementProfileId,
      tradingviewManagementProfileId: value.tradingviewManagementProfileId,
      manualAutosend: value.manualAutosend,
    });
    this.setSetting('tradingview_ownership', {
      mode: value.tradingviewMode,
      managementProfileId: value.tradingviewManagementProfileId,
    });
    return this.managementDefaults();
  }

  // Strategy profiles live in operator_settings alongside the other
  // operator-editable policy documents rather than in a wide column-per-field
  // table. The whole set is rewritten atomically, and normalizeStrategyProfile
  // stays the single validator, so there is no second schema to drift out of
  // step with it. There is deliberately no seeded default: an empty set means
  // no alert-driven strategy is authorized yet, which is the fail-closed
  // starting state rather than a permissive one.
  strategyProfileInputs() {
    return this.getSetting('strategy_profiles') || [];
  }

  // Re-validates on first read after this process starts or after this app
  // itself last wrote the set, so a row edited outside the app (or written by
  // an older build with a different field set) is refused before reaching the
  // submission path. A row that fails to normalize is skipped rather than
  // thrown for the whole set -- the alternative would let one malformed
  // profile block every alert-driven entry for every OTHER, unrelated,
  // still-valid strategy, which is a worse outage than refusing just the one
  // broken strategy_id (its own alerts still fail closed via
  // STRATEGY_PROFILE_NOT_FOUND once it's excluded here).
  //
  // The result is cached in memory (see #strategyProfilesCache) since this is
  // called on every TradingView alert; a hand-edit of the underlying SQLite
  // row made directly, without going through this app, while the process is
  // already running is only picked up on the next app-driven write or
  // restart, not on the very next alert.
  strategyProfiles() {
    if (this.#strategyProfilesCache !== null) return this.#strategyProfilesCache;
    const profiles = [];
    for (const input of this.strategyProfileInputs()) {
      try {
        profiles.push(normalizeStrategyProfile(input));
      } catch (error) {
        console.error(
          `Stored strategy profile ${input?.strategy_id ?? '(unknown id)'} failed validation and was `
          + `excluded from matching: ${error.message}`,
        );
      }
    }
    this.#strategyProfilesCache = profiles;
    return profiles;
  }

  strategyProfile(strategyId) {
    return this.strategyProfiles().find((profile) => profile.strategyId === strategyId) || null;
  }

  replaceStrategyProfiles(inputs) {
    if (!Array.isArray(inputs)) throw new TypeError('strategy profiles must be an array');
    const seen = new Set();
    const normalized = [];
    for (const input of inputs) {
      const profile = normalizeStrategyProfile(input);
      // Two rows sharing a strategy_id would make matching ambiguous for every
      // alert on that strategy, so it is rejected at write time rather than
      // being discovered as a blocked submission later.
      if (seen.has(profile.strategyId)) {
        throw new StrategyProfileError(
          'DUPLICATE_PROFILE_ID',
          `More than one strategy profile uses strategy_id ${profile.strategyId}`,
        );
      }
      seen.add(profile.strategyId);
      normalized.push(profile);
    }
    this.setSetting('strategy_profiles', normalized.map((profile) => serializeStrategyProfile(profile)));
    this.#strategyProfilesCache = null;
    return normalized;
  }

  // Only rows that still normalize are kept when rebuilding the set around an
  // edit or delete. An unrelated stored row that no longer validates must
  // never block writing this change -- an operator fixing/removing profile A
  // must not be told the write failed because of unrelated profile B; B is
  // dropped from the stored set here rather than resurrected as an ongoing
  // write-lockout (it was already excluded from matching by strategyProfiles()
  // above, so this does not change which alerts it could authorize).
  #keptStrategyProfileInputs(excludeStrategyId) {
    const kept = [];
    for (const existing of this.strategyProfileInputs()) {
      if (existing.strategy_id === excludeStrategyId) continue;
      try {
        normalizeStrategyProfile(existing);
        kept.push(existing);
      } catch (error) {
        console.error(
          `Stored strategy profile ${existing?.strategy_id ?? '(unknown id)'} failed validation and was `
          + `dropped while writing an unrelated change: ${error.message}`,
        );
      }
    }
    return kept;
  }

  upsertStrategyProfile(input) {
    const incoming = normalizeStrategyProfile(input);
    const kept = this.#keptStrategyProfileInputs(incoming.strategyId);
    return this.replaceStrategyProfiles([...kept, serializeStrategyProfile(incoming)]);
  }

  deleteStrategyProfile(strategyId) {
    const before = this.strategyProfileInputs();
    if (!before.some((existing) => existing.strategy_id === strategyId)) return null;
    return this.replaceStrategyProfiles(this.#keptStrategyProfileInputs(strategyId));
  }

  tradingViewOwnership() {
    return this.getSetting('tradingview_ownership');
  }

  updateTradingViewOwnership(value) {
    assertMode(value.mode);
    const policies = new Set(this.getSetting('management_profiles').map((policy) => policy.id));
    if (value.managementProfileId && !policies.has(value.managementProfileId)) {
      throw new TypeError('Unknown management profile');
    }
    const ownership = this.setSetting('tradingview_ownership', {
      mode: value.mode,
      managementProfileId: value.managementProfileId || null,
    });
    const defaults = this.getSetting('management_defaults');
    this.setSetting('management_defaults', {
      ...defaults,
      tradingviewMode: ownership.mode,
      tradingviewManagementProfileId: ownership.managementProfileId,
    });
    return ownership;
  }

  createManualIntent(payload) {
    const profile = this.getProfile(payload.profileId);
    if (!profile) throw new TypeError('Unknown connection profile');
    assertMode(payload.managementMode);
    if (payload.managementMode === 'TRADINGVIEW_MANAGED') {
      throw new TypeError('Manual entries cannot use TradingView-managed exits');
    }
    if (!/^[A-Z]{1,8}$/.test(payload.symbol || '')) throw new TypeError('Invalid symbol');
    if (!['C', 'P'].includes(payload.right)) throw new TypeError('right must be C or P');
    if (!['EXACT', 'TARGET_RANGE'].includes(payload.strikeSelection)) {
      throw new TypeError('strikeSelection must be EXACT or TARGET_RANGE');
    }
    if (payload.strikeSelection === 'EXACT') {
      if (!/^\d{8}$/.test(payload.expiry || '')) throw new TypeError('expiry must be YYYYMMDD');
      if (typeof payload.strike !== 'number' || !Number.isFinite(payload.strike) || payload.strike <= 0) throw new TypeError('Invalid strike');
    } else {
      if (Object.hasOwn(payload, 'expiry')) throw new TypeError('expiry must not be present when strikeSelection is TARGET_RANGE');
      if (Object.hasOwn(payload, 'strike')) throw new TypeError('strike must not be present when strikeSelection is TARGET_RANGE');
    }
    // quantity is now optional: the core computes the actual contract count
    // from the connection profile's capitalPerTradeDollars and the option's
    // fresh mid-price at preview/submit time (Manual Trade Desk no longer
    // collects it as operator input). A caller-supplied value is still
    // validated as a sane positive integer for backward compatibility.
    if (payload.quantity !== undefined && (!Number.isSafeInteger(payload.quantity) || payload.quantity < 1)) {
      throw new TypeError('Invalid quantity');
    }
    if (payload.entryPolicy !== 'MARKETABLE_LIMIT') throw new TypeError('Only fresh-quote marketable limits are currently supported');
    const policyIds = new Set(this.getSetting('management_profiles').map((policy) => policy.id));
    if (payload.managementMode === 'APP_MANAGED' && !policyIds.has(payload.managementProfileId)) {
      throw new TypeError('App-managed trades require a known management profile');
    }
    const timestamp = nowIso();
    const id = randomUUID();
    const managementPolicy = payload.managementMode === 'APP_MANAGED'
      ? this.managementPolicy(payload.managementProfileId)
      : null;
    const snapshot = Object.freeze({ ...payload, managementPolicy, source: 'MANUAL_UI' });
    const inserted = this.db.prepare(`
      INSERT INTO manual_trade_intents
        (id,source,profile_id,payload_json,management_mode,management_policy_id,status,status_reason,created_at,updated_at)
      VALUES (?,'MANUAL_UI',?,?,?,?, 'PROPOSAL',?,?,?)
    `).run(id, profile.id, JSON.stringify(snapshot), payload.managementMode,
      payload.managementProfileId || null, null, timestamp, timestamp);
    return {
      id,
      intentId: Number(inserted.lastInsertRowid),
      correlationId: id,
      source: 'MANUAL_UI',
      profileId: profile.id,
      payload: snapshot,
      managementMode: payload.managementMode,
      managementProfileId: payload.managementProfileId || null,
      managementPolicy,
      status: 'PROPOSAL',
      createdAt: timestamp,
    };
  }

  getManualIntent(id) {
    const row = this.db.prepare(`SELECT rowid AS row_id, * FROM manual_trade_intents WHERE id = ?`).get(id);
    if (!row) return null;
    const payload = JSON.parse(row.payload_json);
    return {
      id: row.id,
      intentId: Number(row.row_id),
      correlationId: row.id,
      source: 'MANUAL_UI',
      profileId: row.profile_id,
      payload,
      managementMode: row.management_mode,
      managementProfileId: row.management_policy_id,
      managementPolicy: payload.managementPolicy,
      status: row.status,
      createdAt: row.created_at,
    };
  }

  // See the manual_action_blocks table comment above: this durably records a
  // manual close/flatten block from the one part of submitCloseIntent's flow
  // that runs before store.receive() ever gets a chance to persist anything.
  recordManualActionBlock({ action, code, entryCorrelationId = null, requestId = null }) {
    const id = randomUUID();
    const timestamp = nowIso();
    this.db.prepare(`
      INSERT INTO manual_action_blocks (id,action,code,entry_correlation_id,request_id,created_at)
      VALUES (?,?,?,?,?,?)
    `).run(id, action, code, entryCorrelationId, requestId, timestamp);
    return { id, action, code, entryCorrelationId, requestId, createdAt: timestamp };
  }

  listManualActionBlocks(limit = 50) {
    return this.db.prepare(`
      SELECT id, action, code, entry_correlation_id, request_id, created_at
      FROM manual_action_blocks ORDER BY created_at DESC LIMIT ?
    `).all(limit).map((row) => ({
      id: row.id,
      action: row.action,
      code: row.code,
      entryCorrelationId: row.entry_correlation_id,
      requestId: row.request_id,
      createdAt: row.created_at,
    }));
  }
}
