const state = {
  runtime: null,
  alerts: [],
  // Unbounded durable Node-ledger risks (currently SUBMISSION_UNKNOWN) are
  // loaded separately so the 500-row Activity window cannot hide them.
  attentionAlerts: [],
  nodeAttentionStatus: null,
  selectedCorrelation: null,
  toastTimer: null,
  profiles: [],
  activeProfileId: null,
  strategyProfiles: [],
  strategyProfileEditingId: null,
  strategyProfileDirty: false,
  strategyProfileDeleteArmedUntil: 0,
  strategyProfilesAvailable: false,
  // True once the operator has made ANY explicit choice on the strategy
  // profile picker (selected one, explicitly deselected via the blank
  // option, or started a new profile) -- distinguishes that from "nothing
  // chosen yet" so the ~3s poll's auto-select-first-profile convenience
  // never overrides a deliberate deselection.
  strategyProfileUserChoiceMade: false,
  managementDefaults: null,
  tradingviewOwnership: null,
  activeTrades: [],
  // Defensive quarantine for an older/stale backend that returns CLOSED or
  // zero-quantity rows from /api/trades/active. These never receive close
  // controls. Any still-working exit orders remain visible in Attention.
  excludedNonOpenTrades: [],
  closedTrades: [],
  closedPositionsStatus: null,
  closedPositionsReason: null,
  closedPositionsCheckedAt: null,
  closedMarketDate: null,
  manualDeskExpanded: false,
  // True from the moment the operator changes a strike-selection radio until
  // APPLY (or a page reload) resolves it -- stops the ~3s runtime poll from
  // silently reverting an in-progress, not-yet-applied choice back to the
  // server's last-known state.
  strikeSelectionDirty: false,
  operatorApisAvailable: false,
  lastManualIntentId: null,
  // Active Positions panel: distinguishes "positions unavailable/unknown"
  // (positionsStatus !== 'OK') from "confirmed zero open positions"
  // (positionsStatus === 'OK' && activeTrades.length === 0) everywhere below
  // -- never render a failed/pending poll as an empty-looking table.
  positionsStatus: null,
  positionsReason: null,
  positionsCheckedAt: null,
  selectedTradeCorrelationId: null,
  // Per (correlationId, mode) client-generated close requestId, held until a
  // definitive response arrives so a retry of the identical action (a second
  // click, or this app's own fetch failing before any response) reuses the
  // same id -- the Node endpoint requires this for its durable dedupe, the
  // same "persist a unique intent before any broker side effect" contract
  // used everywhere else in this app.
  pendingCloseRequestIds: new Map(),
  pendingFlatten: null,
  // Pending stop/restart action while a custom <dialog> is visible. Embedded
  // web views do not reliably implement window.confirm, and stopping the core
  // disables the app-held option stop supervisor while Robinhood positions remain.
  pendingCoreProcessAction: null,
  // GET /api/reconciliation proxy result -- the "why is this blocked" panel
  // (see renderReconciliation) reads this to surface an unresolved
  // submission/protection/management-transition outcome, exactly the class
  // of ambiguity that globally blocks new opens in ExecutionEngine.
  // _verify_readiness(). null (not `{}`) while unavailable/not yet fetched --
  // never rendered as "nothing is unresolved".
  reconciliation: null,
  // UI-only acknowledgement of definitive terminal notices. Keys include the
  // status and updated timestamp so a later state/version automatically
  // resurfaces. This never mutates the durable alert, timeline, or broker.
  attentionAcknowledgements: new Set(),
  // Operator-explicit dismissal of non-clearable active risks (EXPIRED,
  // SUBMISSION_UNKNOWN, BLOCKED+SIGNAL_EXPIRED). Keyed on correlationId alone
  // so a same-signal re-occurrence with a changed status re-surfaces.
  // Deliberately separate from attentionAcknowledgements -- those cover
  // definitive safe refusals; these cover "I reviewed this and accept it".
  operatorDismissals: new Set(),
  // Pending operator dismissal awaiting confirmation in #dismissConfirmDialog
  // -- { alerts: Alert[], doneMessage: string } -- or null. A native <dialog>
  // is used here (not window.confirm) because this app's Tauri WKWebView does
  // not implement JS confirm()/alert() panels; showModal() does not depend on
  // that native delegate and already works for FLATTEN/PARTIAL CLOSE.
  pendingDismiss: null,
  // The Active Positions table re-renders on a 3s poll (renderActiveTrades
  // rebuilds every <tr> from scratch every cycle). A brand-new qty <input>
  // element on every rebuild silently discards whatever the operator is
  // mid-typing into PARTIAL CLOSE's quantity field -- keyed here by
  // correlationId so buildActiveTradeRow can reuse the *same* input element
  // across renders (moving an element to a new parent via appendChild
  // preserves its value and focus; recreating it does not). Only the input
  // itself needs this -- the PARTIAL CLOSE/FLATTEN buttons are safely
  // recreated every render since their click handlers just need to close
  // over the current trade, not preserve any operator-typed state.
  qtyInputsByTrade: new Map(),
};
const $ = (selector) => document.querySelector(selector);

async function api(url, options) {
  const response = await fetch(url, options);
  const data = await response.json().catch(() => ({}));
  if (!response.ok) {
    // `detail` is what the Robinhood/core proxy routes report their reason in
    // (CORE_UNAVAILABLE, CAPTURE_ONLY_MODE, ...). Without it these surfaced in
    // the failure log as a bare "HTTP 503" with the cause thrown away.
    const error = new Error(data.message || data.error || data.detail || `HTTP ${response.status}`);
    error.code = data.code || data.detail;
    throw error;
  }
  return data;
}

function notify(message) {
  const toast = $('#toast');
  toast.textContent = message;
  toast.classList.add('show');
  clearTimeout(state.toastTimer);
  state.toastTimer = setTimeout(() => toast.classList.remove('show'), 3500);
}

// Failures of broker or operator actions (flatten, partial close, manual
// submit, profile save, core start/stop) are recorded here rather than only
// flashed as a toast. A toast auto-dismisses in 3.5 seconds and keeps no
// history, which is not an acceptable way to report that a FLATTEN did not go
// through. The toast still fires for immediacy; this is the durable record.
const operatorErrors = [];

function notifyFailure(action, message, context = {}) {
  operatorErrors.unshift({
    action,
    message: String(message || 'Unknown failure'),
    context,
    at: new Date().toISOString(),
  });
  if (operatorErrors.length > 50) operatorErrors.length = 50;
  renderOperatorErrors();
  notify(message);
}

function renderOperatorErrors() {
  const panel = $('#operatorErrorsPanel');
  const list = $('#operatorErrors');
  panel.hidden = operatorErrors.length === 0;
  clear(list);
  for (const failure of operatorErrors) {
    const item = document.createElement('li');
    const title = document.createElement('strong');
    title.textContent = failure.action;
    const body = document.createElement('span');
    body.textContent = failure.message;
    const meta = document.createElement('small');
    const parts = [formatMarketTime(failure.at)];
    if (failure.context.correlationId) parts.push(failure.context.correlationId);
    if (failure.context.code) parts.push(failure.context.code);
    meta.textContent = parts.filter(Boolean).join(' · ');
    item.append(title, body, meta);
    list.append(item);
  }
}

function display(value) {
  return value === null || value === undefined || value === '' ? 'Unavailable' : String(value);
}

function short(value, length = 12) {
  const text = display(value);
  return text.length > length ? `${text.slice(0, length)}…` : text;
}

// Deliberately removed: an unlabelled browser-local formatter. It rendered the
// same timestamp in a different zone from the adjacent NY-labelled column with
// nothing to say so, which is a misreading hazard for an operator outside ET.
// Every timestamp in this app now goes through formatMarketTime.

function formatMarketTime(value) {
  if (!value) return 'Unavailable';
  const date = new Date(value);
  return Number.isFinite(date.getTime())
    ? date.toLocaleString(undefined, { timeZone: 'America/New_York', timeZoneName: 'short' })
    : 'Unavailable';
}

function marketDate(value) {
  if (!value) return null;
  const date = new Date(value);
  if (!Number.isFinite(date.getTime())) return null;
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'America/New_York', year: 'numeric', month: '2-digit', day: '2-digit',
  }).formatToParts(date);
  const get = (type) => parts.find((part) => part.type === type)?.value;
  const year = get('year'); const month = get('month'); const day = get('day');
  return year && month && day ? `${year}-${month}-${day}` : null;
}

const ATTENTION_ACK_STORAGE_KEY = 'quickytrade.attentionAcknowledgements.v1';
const OPERATOR_DISMISSAL_STORAGE_KEY = 'quickytrade.operatorDismissals.v1';
const CLEARABLE_ATTENTION_STATES = new Set(['BLOCKED', 'FAILED']);
// Reason codes that must be surfaced as an ACTIVE RISK even though they arrive
// on a BLOCKED alert. An expired signal means a real entry was dropped: the
// operator needs to see it against the chart, not dismiss it as history.
const NON_CLEARABLE_REASON_CODES = new Set(['SIGNAL_EXPIRED', 'EXCEEDED_MAX_AGE_IN_QUEUE']);

function isPriorSessionAlert(alert) {
  const alertDate = marketDate(alert.createdAt);
  const todayDate = marketDate(new Date().toISOString());
  return alertDate && todayDate && alertDate < todayDate;
}

// A notice may only be acknowledged away when it is a definitive, already-
// handled refusal or from a prior trading session. An EXPIRED intent from
// today's session stays an ACTIVE RISK until explicitly reviewed/dismissed.
function isClearableAttention(alert) {
  if (isPriorSessionAlert(alert)) return true;
  if (!CLEARABLE_ATTENTION_STATES.has(alert.status)) return false;
  return !NON_CLEARABLE_REASON_CODES.has(alert.order?.errorCode);
}

// An alert is operator-dismissable if the operator has explicitly reviewed and
// accepted the risk. Keyed on correlationId so a status change re-surfaces it.
function isOperatorDismissed(alert) {
  return state.operatorDismissals.has(alert.correlationId);
}

function attentionAcknowledgementKey(alert) {
  return `${alert.correlationId}:${alert.status}:${alert.updatedAt || alert.createdAt || 'unknown'}`;
}

function loadAttentionAcknowledgements() {
  try {
    const stored = JSON.parse(localStorage.getItem(ATTENTION_ACK_STORAGE_KEY) || '[]');
    state.attentionAcknowledgements = new Set(Array.isArray(stored) ? stored.filter((item) => typeof item === 'string') : []);
  } catch {
    state.attentionAcknowledgements = new Set();
  }
}

function saveAttentionAcknowledgements() {
  try {
    localStorage.setItem(ATTENTION_ACK_STORAGE_KEY, JSON.stringify([...state.attentionAcknowledgements]));
    return true;
  } catch {
    return false;
  }
}

function loadOperatorDismissals() {
  try {
    const stored = JSON.parse(localStorage.getItem(OPERATOR_DISMISSAL_STORAGE_KEY) || '[]');
    state.operatorDismissals = new Set(Array.isArray(stored) ? stored.filter((item) => typeof item === 'string') : []);
  } catch {
    state.operatorDismissals = new Set();
  }
}

function saveOperatorDismissals() {
  try {
    localStorage.setItem(OPERATOR_DISMISSAL_STORAGE_KEY, JSON.stringify([...state.operatorDismissals]));
    return true;
  } catch {
    return false;
  }
}

function dismissAlerts(alerts) {
  for (const alert of alerts) state.operatorDismissals.add(alert.correlationId);
  if (!saveOperatorDismissals()) {
    for (const alert of alerts) state.operatorDismissals.delete(alert.correlationId);
    return false;
  }
  return true;
}

// Native <dialog> confirmation for a pending dismiss (single or bulk) -- see
// the state.pendingDismiss comment for why this replaces window.confirm().
function openDismissConfirm(alerts, summary, doneMessage) {
  state.pendingDismiss = { alerts, doneMessage };
  setText('#dismissSummary', summary);
  $('#dismissConfirmDialog').showModal();
}

function ensureTodayAlertDate() {
  const control = $('#alertDateFilter');
  if (control) control.value = marketDate(new Date());
}

function age(value) {
  if (!value) return 'Unavailable';
  const elapsed = Date.now() - new Date(value).getTime();
  if (!Number.isFinite(elapsed)) return 'Unavailable';
  if (elapsed < 1_000) return 'now';
  if (elapsed < 60_000) return `${Math.floor(elapsed / 1_000)}s ago`;
  if (elapsed < 3_600_000) return `${Math.floor(elapsed / 60_000)}m ago`;
  return `${Math.floor(elapsed / 3_600_000)}h ago`;
}

function statusLabel(status) {
  return status === 'READY' ? 'RECEIVED' : display(status);
}

function statusClass(status) {
  if (['FILLED', 'PROTECTED'].includes(status)) return 'ok';
  if (['SUBMITTED', 'ACCEPTED', 'PARTIALLY_FILLED', 'PROCESSING'].includes(status)) return 'working';
  if (status === 'BLOCKED') return 'blocked';
  if (status === 'INERT') return 'blocked';
  if (['FAILED', 'EXPIRED', 'UNPROTECTED', 'SUBMISSION_UNKNOWN'].includes(status)) return 'critical';
  return 'queued';
}

function attentionReason(alert) {
  const symbol = alert.payload?.ticker || 'This';
  const code = alert.order?.errorCode;
  if (alert.status === 'SUBMISSION_UNKNOWN') {
    return 'Broker submission outcome is unknown. Do not resend. Verify the order reference at the broker, then reconcile.';
  }
  if (code === 'LOCAL_EXPOSURE_UNRESOLVED') {
    return `${symbol} entry was blocked because earlier local exposure was unresolved. No new order was sent. Inspect this lifecycle before resending.`;
  }
  if (code === 'SAME_DAY_ENTRY_CUTOFF') {
    return 'Entry arrived after the same-day cutoff. No order was sent and no action is required.';
  }
  if (alert.status === 'EXPIRED' || NON_CLEARABLE_REASON_CODES.has(code)) {
    return `${symbol} signal expired before it could be submitted, so no order was sent and this entry was silently skipped. Repeated expiries mean alerts are arriving faster than the core can accept them -- check ingress latency and core readiness against the chart.`;
  }
  if (alert.status === 'BLOCKED') {
    return `A safety check blocked this signal${code ? ` (${code})` : ''}. No order was sent.`;
  }
  if (alert.status === 'FAILED') {
    return `Processing ended before a confirmed broker submission${code ? ` (${code})` : ''}. Inspect the lifecycle for details.`;
  }
  if (alert.status === 'REJECTED') {
    return `The broker or execution core rejected this request${code ? ` (${code})` : ''}. Inspect the lifecycle before taking action.`;
  }
  if (alert.status === 'STALE') {
    return 'The signal is stale. Confirm that no broker order exists before taking any manual action.';
  }
  return `${code || 'Safety state requires operator review'}. Inspect the lifecycle before taking action.`;
}

function appendAttentionHeading(list, label, count, className) {
  const heading = element('div', undefined, `attention-section-heading ${className}`);
  heading.append(element('strong', label), element('span', String(count)));
  list.append(heading);
}

function setText(selector, value) {
  $(selector).textContent = display(value);
}

function setValue(selector, value) {
  const control = $(selector);
  control.value = value === null || value === undefined ? '' : String(value);
}

// The dashboard re-renders on a 3s poll. Writing to an input the operator is
// currently editing silently reverts their typing -- they then press SAVE
// believing they changed a host/port/capital value and write back the old one.
// A control is left alone while it has focus or has been edited since the last
// successful save.
function setValuePreservingEdits(selector, value) {
  const control = $(selector);
  if (control === document.activeElement || control.dataset.dirty === '1') return;
  control.value = value === null || value === undefined ? '' : String(value);
}

function markDirtyOnInput(selector) {
  const control = $(selector);
  control.addEventListener('input', () => { control.dataset.dirty = '1'; });
}

function clearDirty(selectors) {
  for (const selector of selectors) delete $(selector).dataset.dirty;
}

function clear(element) {
  element.replaceChildren();
}

function capability(action) {
  const capabilities = state.runtime?.capabilities;
  if (!capabilities) return false;
  if (capabilities[action] === true) return true;
  const aliases = {
    connection_profiles_read: 'manualProposal',
    connection_profiles_write: 'manualProposal',
    management_defaults_write: 'manualProposal',
    manual_trade_intents_write: 'manualProposal',
  };
  if (aliases[action] && capabilities[aliases[action]] === true) return true;
  return capabilities.actions?.includes?.(action) === true;
}

function selectedProfile() {
  return state.profiles.find((profile) => profile.id === state.activeProfileId) || null;
}

function setControlDisabled(selector, disabled) {
  const control = $(selector);
  if (control) control.disabled = disabled;
}

function profileIsUsable(profile) {
  if (!profile || profile.ready !== true) return false;
  if (profile.environment === 'LIVE') return profile.liveUnlocked === true;
  return true;
}

function profileIsReady(profile) {
  return profileIsUsable(profile);
}

function profileCanCreateProposal(profile) {
  return profileIsUsable(profile);
}

function profileIsEditable(profile) {
  return Boolean(profile) && capability('connection_profiles_write');
}

function appendOption(select, value, label, selected = false) {
  const option = element('option', label);
  option.value = value;
  option.selected = selected;
  select.append(option);
}

function renderProfiles() {
  const select = $('#profileSelect');
  const profile = selectedProfile();
  clear(select);
  if (!state.profiles.length) {
    appendOption(select, '', 'Profiles unavailable');
    select.disabled = true;
  } else {
    for (const item of state.profiles) {
      appendOption(select, item.id, `${item.name || item.id} · ${item.environment || 'Unavailable'}`, item.id === state.activeProfileId);
    }
    select.disabled = !capability('connection_profiles_read');
  }

  const environment = profile?.environment || 'Unavailable';
  const isLive = environment === 'LIVE';
  const isReady = Boolean(profile?.ready);
  const isUsable = profileIsUsable(profile);
  const profilePill = $('#profilePill');
  profilePill.textContent = isLive
    ? (isUsable ? 'LIVE SESSION VERIFIED' : 'LIVE LOCKED')
    : (isReady ? 'PAPER READY' : 'NOT READY');
  profilePill.className = `status-pill ${isUsable ? 'ok' : 'blocked'}`;
  setText('#profileEnvironment', environment);
  setText('#profileLockStatus', isLive
    ? (isUsable ? 'LIVE VERIFIED' : 'LIVE LOCKED')
    : (isReady ? 'PAPER VERIFIED' : 'NOT VERIFIED'));
  $('#profileEnvironment').className = isLive ? 'live-environment' : 'paper-environment';
  setValue('#profileAccount', profile?.accountMask || profile?.account || 'Unavailable');
  setValuePreservingEdits('#profileCapitalPerTrade', profile?.capitalPerTradeDollars ?? '');
  const editable = profileIsEditable(profile);
  setControlDisabled('#profileCapitalPerTrade', !editable);
  setControlDisabled('#saveProfile', !editable);
  setText('#profileNote', isLive
    ? (isUsable
      ? 'Live profile is verified for its exact account. Saving settings requires a fresh readiness check before any entry. Live trading places real capital at risk.'
      : 'Live profile is locked until the connected core reports a verified LIVE-ready session for this exact account. Saving settings cannot unlock live trading.')
    : isReady
      ? 'Paper profile is verified for its exact account. Saving settings requires a fresh readiness check before any entry.'
      : (profile?.readinessReasons?.join?.(' · ') || 'Select a verified profile before creating a trade intent.'));
  renderManualDesk();
}

function renderManualDesk() {
  const profile = selectedProfile();
  const ready = profileCanCreateProposal(profile);
  const manualApi = capability('manual_trade_intents_write');
  const enabled = ready && manualApi;
  const isLive = profile?.environment === 'LIVE';
  const status = $('#manualDeskStatus');
  status.textContent = enabled ? (isLive ? 'LIVE PROPOSAL' : 'PAPER PROPOSAL') : isLive ? 'LIVE LOCKED' : 'NOT READY';
  status.className = `status-pill ${enabled ? 'ok' : 'blocked'}`;
  const controls = [
    '#manualSymbol', '#manualStrikeSelection', '#manualRight',
    '#manualManagementProfile', '#reviewManualTrade',
  ];
  for (const selector of controls) setControlDisabled(selector, !enabled);
  document.querySelectorAll('input[name="managementMode"]').forEach((input) => { input.disabled = !enabled; });
  setText('#manualDeskNote', enabled
    ? `Review creates one durable ${isLive ? 'Live' : 'Paper'} proposal and resolves its contract. Submit (or Autosend) sends it to the broker; ongoing fill/protection tracking in Active Trades remains blocked until the execution ledger is qualified.`
    : `New entries are blocked until a verified ${isLive ? 'Live' : 'Paper'} profile and the manual-intent service are available.`);
  setText('#manualDeskSummary', enabled
    ? `${isLive ? 'Live' : 'Paper'} ${profile?.accountMask || profile?.account || 'account'} is eligible. ${state.managementDefaults?.manualAutosend ? 'Autosend is ON: a successful preview can submit immediately.' : 'Autosend is OFF: submission requires the final Submit action.'} Open a proposal to resolve and review a contract before any submission.`
    : `New entries are blocked: ${profile?.readinessReasons?.join?.(' · ') || 'a verified profile and manual-intent service are required.'}`);
  $('#manualTradeForm').hidden = !state.manualDeskExpanded;
  const toggle = $('#toggleManualTrade');
  toggle.textContent = state.manualDeskExpanded ? 'HIDE MANUAL PROPOSAL' : 'NEW MANUAL PROPOSAL';
  toggle.setAttribute('aria-expanded', String(state.manualDeskExpanded));

  updateStrikeSelectionFields(enabled);

  const profileSelect = $('#manualManagementProfile');
  const previous = profileSelect.value;
  clear(profileSelect);
  const profiles = state.managementDefaults?.profiles || [];
  if (!profiles.length) {
    appendOption(profileSelect, '', 'No management profiles available');
  } else {
    for (const item of profiles) appendOption(profileSelect, item.id, item.name || item.id, item.id === previous);
  }
}

function updateStrikeSelectionFields(enabled) {
  const isExact = $('#manualStrikeSelection').value !== 'TARGET_RANGE';
  setControlDisabled('#manualExpiry', !enabled || !isExact);
  setControlDisabled('#manualStrike', !enabled || !isExact);
  $('#manualExpiryField').hidden = !isExact;
  $('#manualStrikeField').hidden = !isExact;
}

function renderManagementDefaults() {
  const defaults = state.managementDefaults;
  const enabled = Boolean(defaults) && capability('management_defaults_write');
  const manual = $('#manualDefaultMode');
  const tradingview = $('#tradingviewDefaultMode');
  if (defaults) {
    manual.value = defaults.manualMode || 'MANAGED';
    tradingview.value = defaults.tradingviewMode || 'MANAGED';
    $('#manualAutosend').checked = Boolean(defaults.manualAutosend);
  }
  for (const selector of ['#manualDefaultMode', '#tradingviewDefaultMode', '#manualAutosend', '#saveManagementDefaults']) {
    setControlDisabled(selector, !enabled);
  }
  setText('#managementSettingsNote', defaults
    ? 'Changing a default affects future app-owned intents only. Existing trade instructions are immutable without a reconciled management action. Autosend submits a manual entry to the broker immediately after a successful preview, with no further click.'
    : 'Management defaults are unavailable. The app will not infer an exit-management policy.');
  renderManualDesk();
}

const STRATEGY_PROFILE_DEFAULTS = Object.freeze({
  strategy_id: '',
  name: '',
  enabled: true,
  symbol_scope: [],
  right: 'BOTH',
  expiry_mode: 'ZERO_DTE',
  target_dte: 0,
  target_metric: 'DELTA',
  target_range: { lo: '0.35', hi: '0.45' },
  window_size: 12,
  quote_max_age_seconds: '5',
  max_option_spread_dollars: '0.25',
  max_option_spread_percent: '8',
  max_contract_premium_dollars: null,
  capital_per_trade: '2000',
  max_contracts: 5,
  fallback_rule: 'NONE',
});

function updateStrategyExpiryField() {
  $('#strategyTargetDteField').hidden = $('#strategyExpiryMode').value !== 'EXACT_DTE';
}

function writeStrategyProfileForm(profile = STRATEGY_PROFILE_DEFAULTS) {
  $('#strategyId').value = profile.strategy_id || '';
  $('#strategyId').disabled = Boolean(state.strategyProfileEditingId);
  $('#strategyName').value = profile.name || '';
  $('#strategyEnabled').checked = profile.enabled !== false;
  $('#strategySymbols').value = (profile.symbol_scope || []).join(', ');
  $('#strategyRight').value = profile.right || 'BOTH';
  $('#strategyMetric').value = profile.target_metric || 'DELTA';
  $('#strategyExpiryMode').value = profile.expiry_mode || 'ZERO_DTE';
  $('#strategyTargetDte').value = profile.target_dte ?? 0;
  $('#strategyRangeLo').value = profile.target_range?.lo ?? '0.35';
  $('#strategyRangeHi').value = profile.target_range?.hi ?? '0.45';
  $('#strategyWindowSize').value = profile.window_size ?? 12;
  $('#strategyFallback').value = profile.fallback_rule || 'NONE';
  $('#strategyQuoteMaxAge').value = profile.quote_max_age_seconds ?? '5';
  $('#strategyMaxSpreadDollars').value = profile.max_option_spread_dollars ?? '0.25';
  $('#strategyMaxSpreadPercent').value = profile.max_option_spread_percent ?? '8';
  $('#strategyPremiumCap').value = profile.max_contract_premium_dollars ?? '';
  $('#strategyCapital').value = profile.capital_per_trade ?? '2000';
  $('#strategyMaxContracts').value = profile.max_contracts ?? 5;
  updateStrategyExpiryField();
}

function renderStrategyProfiles() {
  const profiles = state.strategyProfiles;
  const picker = $('#strategyProfileSelect');
  const prior = state.strategyProfileEditingId;
  clear(picker);
  appendOption(picker, '', profiles.length ? 'Select a profile' : 'No profiles configured');
  for (const profile of profiles) {
    appendOption(
      picker,
      profile.strategy_id,
      `${profile.enabled ? '●' : '○'} ${profile.name} · ${profile.strategy_id}`,
      profile.strategy_id === prior,
    );
  }

  if (prior && !profiles.some((profile) => profile.strategy_id === prior)) {
    state.strategyProfileEditingId = null;
  }
  picker.value = state.strategyProfileEditingId || '';
  picker.disabled = !state.strategyProfilesAvailable || state.strategyProfileDirty;
  $('#newStrategyProfile').disabled = !state.strategyProfilesAvailable || state.strategyProfileDirty;
  $('#saveStrategyProfile').disabled = !state.strategyProfilesAvailable;
  $('#deleteStrategyProfile').disabled = !state.strategyProfilesAvailable || !state.strategyProfileEditingId;

  const enabledCount = profiles.filter((profile) => profile.enabled).length;
  const pill = $('#strategyProfilesPill');
  pill.textContent = !state.strategyProfilesAvailable
    ? 'UNAVAILABLE'
    : profiles.length === 0
      ? 'NOT CONFIGURED'
      : `${enabledCount} ENABLED`;
  pill.className = `status-pill ${state.strategyProfilesAvailable && enabledCount > 0 ? 'ok' : 'blocked'}`;

  // The runtime refreshes every three seconds. Never repopulate controls while
  // the operator is typing; only an explicit select/new/save changes the form.
  if (!state.strategyProfileDirty) {
    const selected = profiles.find((profile) => profile.strategy_id === state.strategyProfileEditingId);
    writeStrategyProfileForm(selected || STRATEGY_PROFILE_DEFAULTS);
  }
  $('#strategyProfileDirty').hidden = !state.strategyProfileDirty;
  setText('#strategyProfileNote', !state.strategyProfilesAvailable
    ? 'Strategy profiles are unavailable. TradingView entries remain fail-closed.'
    : state.strategyProfileDirty
      ? 'Review the pending profile and save it before leaving this section.'
      : state.strategyProfileEditingId
        ? 'Saved policy. Changes affect future entries only; existing trade instructions are immutable.'
        : 'Create and enable a profile whose strategy ID, symbol, and option side match the TradingView alert.');
}

function strategyProfilePayload() {
  const expiryMode = $('#strategyExpiryMode').value;
  const premiumCap = $('#strategyPremiumCap').value.trim();
  const profile = {
    strategy_id: $('#strategyId').value.trim(),
    name: $('#strategyName').value.trim(),
    enabled: $('#strategyEnabled').checked,
    symbol_scope: [...new Set($('#strategySymbols').value
      .split(',')
      .map((symbol) => symbol.trim().toUpperCase())
      .filter(Boolean))],
    right: $('#strategyRight').value,
    expiry_mode: expiryMode,
    resolution_mode: 'TARGET_RANGE',
    target_metric: $('#strategyMetric').value,
    target_range: {
      lo: $('#strategyRangeLo').value.trim(),
      hi: $('#strategyRangeHi').value.trim(),
    },
    window_size: Number($('#strategyWindowSize').value),
    quote_max_age_seconds: $('#strategyQuoteMaxAge').value.trim(),
    max_option_spread_dollars: $('#strategyMaxSpreadDollars').value.trim(),
    max_option_spread_percent: $('#strategyMaxSpreadPercent').value.trim(),
    capital_per_trade: $('#strategyCapital').value.trim(),
    max_contracts: Number($('#strategyMaxContracts').value),
    fallback_rule: $('#strategyFallback').value,
  };
  if (expiryMode === 'EXACT_DTE') profile.target_dte = Number($('#strategyTargetDte').value);
  if (premiumCap) profile.max_contract_premium_dollars = premiumCap;
  return profile;
}

async function saveStrategyProfile(event) {
  event.preventDefault();
  const button = $('#saveStrategyProfile');
  button.disabled = true;
  try {
    const payload = strategyProfilePayload();
    const result = await api('/api/strategy-profiles', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(payload),
    });
    state.strategyProfiles = result.profiles || [];
    state.strategyProfileEditingId = payload.strategy_id;
    state.strategyProfileDirty = false;
    notify(`Strategy profile ${payload.strategy_id} saved. Future matching alerts use this policy.`);
    renderStrategyProfiles();
  } catch (error) {
    notify(`${error.code ? `${error.code}: ` : ''}${error.message}`);
    setText('#strategyProfileNote', `${error.code ? `${error.code}: ` : ''}${error.message}`);
  } finally {
    button.disabled = !state.strategyProfilesAvailable;
  }
}

async function deleteStrategyProfile() {
  const strategyId = state.strategyProfileEditingId;
  if (!strategyId) return;
  const button = $('#deleteStrategyProfile');
  const now = Date.now();
  // Two-click confirmation avoids an accidental destructive action without a
  // browser-native confirm dialog (unsupported in the app's WKWebView).
  if (state.strategyProfileDeleteArmedUntil < now) {
    state.strategyProfileDeleteArmedUntil = now + 5_000;
    button.textContent = 'CLICK AGAIN TO DELETE';
    setTimeout(() => {
      if (Date.now() >= state.strategyProfileDeleteArmedUntil) button.textContent = 'DELETE';
    }, 5_100);
    return;
  }
  button.disabled = true;
  try {
    const result = await api(`/api/strategy-profiles/${encodeURIComponent(strategyId)}`, { method: 'DELETE' });
    state.strategyProfiles = result.profiles || [];
    state.strategyProfileEditingId = null;
    state.strategyProfileDirty = false;
    state.strategyProfileDeleteArmedUntil = 0;
    button.textContent = 'DELETE';
    notify(`Strategy profile ${strategyId} deleted. Matching alerts are now blocked unless another profile authorizes them.`);
    renderStrategyProfiles();
  } catch (error) {
    notify(`${error.code ? `${error.code}: ` : ''}${error.message}`);
    button.disabled = false;
  }
}

function managementLabel(trade) {
  const mode = trade.managementMode;
  if (mode === 'APP_MANAGED') return 'APP MANAGED';
  if (mode === 'USER_MANAGED') return 'TRACK ONLY';
  if (mode === 'TRADINGVIEW_MANAGED') return 'TV MANAGED';
  return 'Unavailable';
}

// Summarizes a position's protection.legs into one status-pill label.
// protection.status !== 'OK' means the per-position protection/transitions
// read itself failed or was never wired -- distinct from a position that is
// genuinely unprotected (protection.status === 'OK' and legs is empty).
function summarizeProtection(protection) {
  if (!protection || protection.status !== 'OK') return { label: 'UNAVAILABLE', cls: 'blocked' };
  const ladder = protection.ladder;
  const legs = protection.legs || [];
  if (!legs.length) return { label: 'UNPROTECTED', cls: 'critical' };
  const allocatedLegs = legs.filter((leg) => Number(leg.quantity || 0) > 0);
  if (!allocatedLegs.length) return { label: 'UNPROTECTED', cls: 'critical' };
  const unresolved = allocatedLegs.some((leg) => (
    leg.status === 'SUBMISSION_UNKNOWN'
    || leg.modifyStatus === 'MODIFY_UNKNOWN'
    || leg.cancelStatus === 'CANCEL_UNKNOWN'
  ));
  if (unresolved) return { label: 'UNRESOLVED', cls: 'critical' };
  const unhedged = allocatedLegs.some((leg) => (
    leg.syntheticStatus === 'FIRE_REJECTED'
    || leg.status === 'FAILED'
    || (leg.role === 'STOP_LOSS' && (leg.status === 'BLOCKED' || leg.status === 'INERT'))
  ));
  if (unhedged) return { label: 'UNHEDGED', cls: 'critical' };
  if (ladder?.underfunded) {
    return { label: `UNDERFUNDED (${ladder.fundedLevels}/${ladder.configuredLevels})`, cls: 'blocked' };
  }
  const working = allocatedLegs.filter((leg) => leg.status === 'SUBMITTED').length;
  const filled = allocatedLegs.filter((leg) => leg.status === 'FILLED').length;
  // A single working sibling must not mask a blocked/pending/cancelled leg
  // (for example, a take-profit working while its stop failed).
  if (working === allocatedLegs.length) return { label: `${working} WORKING`, cls: 'ok' };
  if (filled > 0) return { label: `${filled} FILLED`, cls: 'working' };
  return { label: 'PENDING', cls: 'queued' };
}

// Robinhood has no option stop order and no one-cancels-all guarantee (see
// protection.py's Phase 6 doc comment), so a STOP_LOSS leg's 'SUBMITTED'
// status has never meant a resting order at the broker the way a
// TAKE_PROFIT leg's does -- it means this app is watching the option's live
// bid locally and will send a real marketable SELL only once the trigger is
// breached. The status pill alone doesn't say which is which; these three
// read the restingAtBroker/syntheticStatus truth the server now forwards
// (see server.mjs mapProtectionLeg) so the operator isn't left assuming a
// broker-side stop order exists when none does.
// restingAtBroker is undefined only when talking to a server that predates
// this field (mapProtectionLeg always sets a real boolean once deployed) --
// never render a guess in that case. Showing nothing is honest; showing
// 'ARMED -- NOT AT BROKER' for a leg that might be a real working order
// (e.g. TAKE_PROFIT, always resting at the broker once submitted) would be
// actively wrong, not just uninformative.
function legPlacementKnown(leg) {
  return leg.restingAtBroker !== undefined;
}

function legPlacementLabel(leg) {
  if (leg.restingAtBroker) return leg.role === 'STOP_LOSS' ? 'FIRED · SOLD AT BROKER' : 'AT BROKER';
  switch (leg.syntheticStatus) {
    case 'FIRING': return 'FIRING — SELL IN FLIGHT';
    case 'FIRE_UNKNOWN': return 'FIRE UNKNOWN — VERIFY AT BROKER';
    // finish_synthetic_fire_blocked (protection.py) deliberately does NOT
    // re-arm this leg after a definitive broker rejection -- an automatic
    // retry loop against an order the broker just refused would hammer it
    // every sweep. That means this position has NO working stop-loss and
    // never will again for this leg without the operator acting. Calling
    // it 'STILL ARMED' (the previous label) said the opposite of what the
    // code does.
    case 'FIRE_REJECTED': return 'REJECTED — NO STOP IS ARMED';
    case 'ARMED':
    default: return 'ARMED — NOT AT BROKER';
  }
}

function legPlacementClass(leg) {
  if (leg.restingAtBroker) return 'ok';
  switch (leg.syntheticStatus) {
    case 'FIRE_UNKNOWN':
    case 'FIRE_REJECTED': return 'critical';
    case 'FIRING': return 'working';
    default: return 'queued';
  }
}

function legPlacementDetail(leg) {
  switch (leg.syntheticStatus) {
    case 'FIRE_UNKNOWN':
      return 'The SELL may or may not have reached Robinhood -- verify the order at the broker before assuming either outcome.';
    case 'FIRE_REJECTED':
      return `Robinhood definitively rejected this stop's sell order (${leg.syntheticNote || 'reason unavailable'}) and it will not retry -- `
        + 'this leg has no protection working anywhere. A common cause on Robinhood: the OCA take-profit sibling is still resting and Robinhood '
        + 'will not let a second sell claim shares already committed to it. Cancel the sibling order or close the position manually at the broker.';
    case 'FIRING':
      return 'A real SELL was just sent; broker confirmation is pending.';
    default:
      return `No order is resting at Robinhood for this leg. This app is watching the option's live bid and will submit a real SELL only if ${leg.triggerPrice ? `$${leg.triggerPrice}` : 'the trigger'} is breached.`;
  }
}

function reconciledAgeState(trade) {
  if (!trade || !trade.lastReconciledAt) {
    return {
      label: '⚠️ STALE · never reconciled',
      cls: 'stale-critical',
      isStale: true,
    };
  }
  const elapsedMs = Date.now() - new Date(trade.lastReconciledAt).getTime();
  if (!Number.isFinite(elapsedMs)) {
    return {
      label: '⚠️ STALE · invalid date',
      cls: 'stale-critical',
      isStale: true,
    };
  }
  const ageSec = elapsedMs / 1000;
  if (ageSec >= 45) {
    return {
      label: `⚠️ STALE · as of ${age(trade.lastReconciledAt)}`,
      cls: 'stale-critical',
      isStale: true,
    };
  }
  if (ageSec >= 15) {
    return {
      label: `as of ${age(trade.lastReconciledAt)}`,
      cls: 'stale-warning',
      isStale: false,
    };
  }
  return {
    label: `as of ${age(trade.lastReconciledAt)}`,
    cls: 'stale-normal',
    isStale: false,
  };
}

function reconciledAgeLabel(trade) {
  return reconciledAgeState(trade).label;
}

// Repurposes the allocation-grid area (below the positions table) as the
// selected position's real protection-leg / management-transition detail --
// broker-confirmed status, not just the pre-fill configured policy.
function renderPositionDetail(trade) {
  const grid = $('#allocationGrid');
  clear(grid);
  if (!trade) {
    grid.append(element('p', 'Select an active position to see its protection legs and management transitions.', 'empty-note'));
    return;
  }
  const header = element('div', undefined, 'allocation-heading');
  const rightLabel = trade.right === 'C' ? 'CALL' : trade.right === 'P' ? 'PUT' : (trade.right || '');
  const optionTitle = `${display(trade.symbol)}${trade.strike ? ` $${trade.strike}` : ''} ${rightLabel}`.trim();
  const contractInfo = trade.localSymbol || (trade.conId ? `ConID ${trade.conId}` : 'Contract details unavailable');
  const expiryInfo = trade.expiry ? ` · Exp ${trade.expiry}` : '';
  header.append(
    element('strong', `${optionTitle} (${contractInfo}${expiryInfo}) · ${managementLabel(trade)}`),
    element('span', `Realized P&L: ${trade.pnlFormatted || 'Unavailable'} · Unrealized P&L: ${trade.unrealizedPnlFormatted || 'Unavailable'} · Commission: ${trade.totalCommission ?? 'Unavailable'}`),
  );
  grid.append(header);
  const ladder = trade.protection?.ladder;
  if (ladder?.underfunded) {
    const warning = element('div', undefined, 'allocation-heading ladder-underfunded');
    warning.append(
      element('strong', `LADDER UNDERFUNDED · ${ladder.fundedLevels}/${ladder.configuredLevels} TIERS`),
      element('span', ladder.message),
    );
    grid.append(warning);
  }
  // SKIPPED_ZERO_ALLOCATION legs never received a broker order and never
  // will (see H5 in server.mjs's summarizeLadder: the position was too small
  // to split across every configured tier). The LADDER UNDERFUNDED banner
  // above already names exactly which tiers those are -- listing each one
  // again here as its own row added noise, not information, especially with
  // a 4-tier policy on a 1-contract position (3 dead rows for 1 live leg).
  const allLegs = trade.protection?.legs || [];
  const legs = allLegs.filter((leg) => leg.status !== 'SKIPPED_ZERO_ALLOCATION');
  if (!legs.length) {
    // Distinguish "nothing was ever recorded" (unknown state) from "every
    // configured tier came back zero-allocation" (known state: this position
    // is genuinely unprotected, not just under-displayed) -- collapsing both
    // into one generic message would hide the second, worse case.
    const allSkipped = allLegs.length > 0 && allLegs.every((leg) => leg.status === 'SKIPPED_ZERO_ALLOCATION');
    grid.append(element('p', allSkipped
      ? 'Every configured protection tier received zero allocation for this position size -- no stop or take-profit is working at the broker.'
      : trade.protection?.status === 'OK'
        ? 'No protection legs are recorded for this position.'
        : 'Protection legs are unavailable for this position (the last read failed).', 'empty-note'));
  } else {
    for (const leg of legs) {
      const item = element('div', undefined, 'allocation-item');
      item.append(
        element('small', `${leg.role}${leg.levelId ? ` · ${leg.levelId}` : ''}`),
        element('strong', display(leg.status)),
      );
      if (legPlacementKnown(leg)) {
        item.append(element('span', legPlacementLabel(leg), `leg-placement ${legPlacementClass(leg)}`));
      }
      item.append(
        element('span', leg.triggerPrice ? `Trigger ${leg.triggerPrice}` : 'No trigger'),
        element('span', leg.limitPrice ? `Limit ${leg.limitPrice}` : 'No limit'),
        element('span', `Qty ${display(leg.quantity)}`),
        element('span', leg.realizedDriftPercent
          ? `Actual ${leg.realizedDriftPercent} vs entry`
          : 'Actual % unavailable'),
      );
      if (legPlacementKnown(leg) && leg.syntheticStatus && leg.syntheticStatus !== 'FIRED') {
        item.append(element('span', legPlacementDetail(leg), 'leg-placement-detail'));
      }
      grid.append(item);
    }
  }
  const transitions = trade.protection?.transitions || [];
  if (transitions.length) {
    const transitionsHeader = element('div', undefined, 'allocation-heading');
    transitionsHeader.append(element('strong', 'MANAGEMENT TRANSITIONS'));
    grid.append(transitionsHeader);
    for (const transition of transitions) {
      const item = element('div', undefined, 'allocation-item');
      item.append(
        element('small', transition.after),
        element('strong', transition.action),
        element('span', transition.status === 'INERT' ? 'INERT · NEVER FIRED' : display(transition.status)),
        element('span', transition.status === 'INERT'
          ? (transition.reason || 'This transition could never fire; no stop was moved.')
          : transition.appliedAt
            ? `Applied ${formatMarketTime(transition.appliedAt)}`
            : 'Not yet applied'),
      );
      grid.append(item);
    }
  }
}

function buildActiveTradeRow(trade) {
  const row = element('tr');
  row.dataset.tradeId = trade.correlationId || '';
  row.tabIndex = 0;
  // Deliberately NOT role="button". That role removes the row from the table's
  // accessibility tree entirely -- the <td>s stop being exposed as cells, so a
  // screen-reader user loses the SYMBOL/QTY/PROTECTION/LIFECYCLE column-header
  // association -- and it nests three interactive controls (qty input, PARTIAL
  // CLOSE, FLATTEN) inside a button, which is invalid. The row keeps native
  // row/cell semantics; it is still focusable and Enter/Space still selects it
  // (see the #activeTradeRows keydown handler).
  row.setAttribute('aria-label', `Show protection detail for ${trade.symbol || 'position'}`);
  const rightLabel = trade.right === 'C' ? 'CALL' : trade.right === 'P' ? 'PUT' : (trade.right || '');
  const strikeLabel = trade.strike ? `$${trade.strike}` : '';
  const symbolDisplay = `${display(trade.symbol)}${strikeLabel ? ` ${strikeLabel}` : ''}${rightLabel ? ` ${rightLabel}` : ''}`;
  const protectionSummary = summarizeProtection(trade.protection);
  const protectionCell = element('td');
  protectionCell.append(element('span', protectionSummary.label, `status-pill ${protectionSummary.cls}`));
  const lifecycleCell = element('td');
  lifecycleCell.append(element('span', display(trade.lifecycleStatus), `status-pill ${statusClass(trade.lifecycleStatus)}`));
  const staleState = reconciledAgeState(trade);
  const staleCell = element('td', reconciledAgeLabel(trade));
  if (staleState.cls) staleCell.classList.add(staleState.cls);
  if (staleState.isStale) staleCell.classList.add('stale-cell');

  const pnlNum = trade.realizedPnl !== null && trade.realizedPnl !== undefined ? Number(trade.realizedPnl) : null;
  const pnlCell = element('td');
  if (pnlNum !== null) {
    const pnlClass = pnlNum > 0 ? 'ok' : pnlNum < 0 ? 'critical' : 'queued';
    pnlCell.append(element('span', trade.pnlFormatted || `${pnlNum >= 0 ? '+' : ''}$${pnlNum.toFixed(2)}`, `status-pill ${pnlClass}`));
  } else {
    pnlCell.append(element('span', '—', 'muted'));
  }

  const unPnlNum = trade.unrealizedPnl !== null && trade.unrealizedPnl !== undefined ? Number(trade.unrealizedPnl) : null;
  const unrealizedPnlCell = element('td');
  if (unPnlNum !== null && Number.isFinite(unPnlNum)) {
    const unPnlClass = unPnlNum > 0 ? 'ok' : unPnlNum < 0 ? 'critical' : 'queued';
    unrealizedPnlCell.append(element('span', trade.unrealizedPnlFormatted || `${unPnlNum >= 0 ? '+' : ''}$${unPnlNum.toFixed(2)}`, `status-pill ${unPnlClass}`));
  } else {
    unrealizedPnlCell.append(element('span', '—', 'muted'));
  }

  const actionsCell = element('td');
  const actionsWrap = element('div', undefined, 'row-actions');
  // Reuse the same qty <input> element across renders (see
  // state.qtyInputsByTrade) so an in-progress PARTIAL CLOSE quantity never
  // vanishes on the next 3s poll -- only ever set up once per trade; its
  // value is never touched again here, since there is no "server value" to
  // reconcile against (unlike setValuePreservingEdits' settings inputs).
  const correlationId = trade.correlationId || '';
  let qtyInput = state.qtyInputsByTrade.get(correlationId);
  if (!qtyInput) {
    qtyInput = element('input');
    qtyInput.type = 'number';
    qtyInput.min = '1';
    qtyInput.step = '1';
    qtyInput.className = 'control qty-input';
    qtyInput.placeholder = 'Qty';
    qtyInput.dataset.correlationId = correlationId;
    state.qtyInputsByTrade.set(correlationId, qtyInput);
  }
  if (trade.quantity?.open) qtyInput.max = trade.quantity.open;
  const partialButton = element('button', 'PARTIAL CLOSE', 'secondary');
  partialButton.type = 'button';
  partialButton.title = 'Reduce-only: never exceeds verified long quantity minus working exits.';
  partialButton.addEventListener('click', () => {
    const qty = Number(qtyInput.value);
    const openQty = Number(trade.quantity?.open);
    if (!Number.isInteger(qty) || qty < 1 || (Number.isInteger(openQty) && qty > openQty)) {
      const bound = Number.isInteger(openQty) && openQty > 0 ? ` between 1 and ${openQty}` : '';
      notifyFailure('PARTIAL CLOSE', `Enter a whole number of contracts${bound}.`, {
        correlationId: trade.correlationId,
        code: 'CLOSE_QUANTITY_INVALID',
      });
      qtyInput.focus();
      return;
    }
    openPartialCloseConfirm(trade, qty);
  });
  const flattenButton = element('button', 'FLATTEN', 'secondary flatten-button');
  flattenButton.type = 'button';
  flattenButton.title = 'Cancels every working protection leg, then sells the entire remaining quantity.';
  flattenButton.addEventListener('click', () => openFlattenConfirm(trade));
  actionsWrap.append(qtyInput, partialButton, flattenButton);
  actionsCell.append(actionsWrap);

  row.append(
    element('td', symbolDisplay),
    element('td', display(trade.account)),
    element('td', trade.quantity?.open ?? 'Unavailable'),
    element('td', trade.entryAvgPrice ? `$${trade.entryAvgPrice}` : 'Unavailable'),
    pnlCell,
    unrealizedPnlCell,
    protectionCell,
    lifecycleCell,
    staleCell,
    actionsCell,
  );
  return row;
}

function positionsStatusLabel(status) {
  if (status === 'OK') return 'CONFIRMED';
  if (status === 'NOT_REQUIRED') return 'CAPTURE ONLY';
  if (status === 'CHECKING') return 'CHECKING';
  return 'UNAVAILABLE';
}

function isConfirmedOpenTrade(trade) {
  const openQuantity = Number(trade?.quantity?.open);
  return trade?.lifecycleStatus !== 'CLOSED'
    && Number.isFinite(openQuantity)
    && openQuantity > 0;
}

function isConfirmedNonOpenTrade(trade) {
  const openQuantity = Number(trade?.quantity?.open);
  return trade?.lifecycleStatus === 'CLOSED'
    || (Number.isFinite(openQuantity) && openQuantity === 0);
}

function hasWorkingProtection(trade) {
  return trade?.protection?.status === 'OK'
    && (trade.protection.legs || []).some((leg) => ['SUBMITTED', 'WORKING', 'PRESUBMITTED'].includes(String(leg.status).toUpperCase()));
}

function renderActiveTrades() {
  const rows = $('#activeTradeRows');
  // clear(rows) below fully detaches every row (and the qty input inside
  // it) from the document -- a detached element cannot hold focus, so even
  // though buildActiveTradeRow reuses the same input object, the browser
  // still blurs it mid-render. Capture what the operator was doing before
  // that happens so it can be restored once the (possibly reused) input is
  // back in the document -- see the restore below.
  const focusedQtyInput = document.activeElement?.classList?.contains('qty-input') ? document.activeElement : null;
  const focusedCorrelationId = focusedQtyInput?.dataset.correlationId ?? null;
  const focusedSelectionStart = focusedQtyInput?.selectionStart ?? null;
  const focusedSelectionEnd = focusedQtyInput?.selectionEnd ?? null;
  clear(rows);
  // Drop any reusable qty-input entries for trades that are no longer active
  // (closed, or positions currently unavailable) -- otherwise
  // state.qtyInputsByTrade grows unboundedly across a long session.
  const activeCorrelationIds = new Set(state.activeTrades.map((trade) => trade.correlationId || ''));
  for (const correlationId of state.qtyInputsByTrade.keys()) {
    if (!activeCorrelationIds.has(correlationId)) state.qtyInputsByTrade.delete(correlationId);
  }
  const status = state.positionsStatus || 'CHECKING';
  const confirmed = status === 'OK';
  const statusPill = $('#positionsStatusPill');
  statusPill.textContent = positionsStatusLabel(status);
  statusPill.className = `status-pill ${confirmed ? 'ok' : status === 'NOT_REQUIRED' ? 'queued' : 'critical'}`;
  setText('#positionsStatusNote', confirmed
    ? `Broker-confirmed ${state.positionsCheckedAt ? age(state.positionsCheckedAt) : ''}.`
    : status === 'NOT_REQUIRED'
      ? 'Position tracking requires core_execution mode.'
      : `Broker-confirmed position data is unavailable (${display(state.positionsReason)}) — this is not the same as zero open positions.`);

  const dailyPnlObj = state.dailyPnl;
  const dailyPnlElem = $('#dailyPnlStatus');
  if (dailyPnlElem) {
    if (dailyPnlObj && dailyPnlObj.realizedPnlToday !== null) {
      const val = Number(dailyPnlObj.realizedPnlToday);
      dailyPnlElem.textContent = `${val >= 0 ? '+' : ''}$${val.toFixed(2)}`;
      dailyPnlElem.style.color = val > 0 ? 'var(--green)' : val < 0 ? 'var(--red)' : 'var(--text)';
    } else {
      dailyPnlElem.textContent = 'Unavailable';
      dailyPnlElem.style.color = 'var(--dim)';
    }
  }

  if (!confirmed) {
    const row = element('tr');
    const cell = element('td', 'Positions are unavailable; broker truth could not be confirmed. This is not the same as zero open positions.', 'empty-cell critical-cell');
    cell.colSpan = 10;
    row.append(cell);
    rows.append(row);
    renderPositionDetail(null);
    return;
  }
  if (!state.activeTrades.length) {
    const row = element('tr');
    const cell = element('td', 'Confirmed: no open app-owned positions.', 'empty-cell');
    cell.colSpan = 10;
    row.append(cell);
    rows.append(row);
    renderPositionDetail(null);
    return;
  }
  for (const trade of state.activeTrades) {
    rows.append(buildActiveTradeRow(trade));
  }
  if (focusedCorrelationId) {
    const restored = state.qtyInputsByTrade.get(focusedCorrelationId);
    if (restored) {
      restored.focus();
      if (focusedSelectionStart !== null) {
        // type="number" inputs reject setSelectionRange in some browsers --
        // losing cursor position is harmless, losing focus/value is not.
        try {
          restored.setSelectionRange(focusedSelectionStart, focusedSelectionEnd);
        } catch {
          // ignored -- see comment above.
        }
      }
    }
  }
  const selected = (state.selectedTradeCorrelationId
    && state.activeTrades.find((item) => item.correlationId === state.selectedTradeCorrelationId))
    || state.activeTrades[0];
  renderPositionDetail(selected);
}

function renderClosedTrades() {
  const rows = $('#closedTradeRows');
  clear(rows);
  const status = state.closedPositionsStatus || 'CHECKING';
  const confirmed = status === 'OK';
  const pill = $('#closedPositionsStatusPill');
  pill.textContent = positionsStatusLabel(status);
  pill.className = `status-pill ${confirmed ? 'ok' : status === 'NOT_REQUIRED' ? 'queued' : 'critical'}`;
  setText('#closedPositionsStatusNote', confirmed
    ? `Broker-confirmed for ${state.closedMarketDate || 'the current New York market day'} · ${state.closedPositionsCheckedAt ? age(state.closedPositionsCheckedAt) : 'age unavailable'}.`
    : status === 'NOT_REQUIRED'
      ? 'Closed-position tracking requires core_execution mode.'
      : `Broker-confirmed closed-position data is unavailable (${display(state.closedPositionsReason)}) — this is not the same as no closed positions.`);
  if (!confirmed) {
    const row = element('tr');
    const cell = element('td', 'Closed positions are unavailable; broker truth could not be confirmed.', 'empty-cell critical-cell');
    cell.colSpan = 9; row.append(cell); rows.append(row); return;
  }
  if (!state.closedTrades.length) {
    const row = element('tr');
    const cell = element('td', 'Confirmed: no app-owned positions closed during the current New York market day.', 'empty-cell');
    cell.colSpan = 9; row.append(cell); rows.append(row); return;
  }
  for (const trade of state.closedTrades) {
    const row = element('tr');
    const pnl = element('td');
    const pnlNum = trade.realizedPnl !== null && trade.realizedPnl !== undefined ? Number(trade.realizedPnl) : null;
    if (pnlNum !== null && Number.isFinite(pnlNum)) pnl.append(element('span', trade.pnlFormatted, `status-pill ${pnlNum > 0 ? 'ok' : pnlNum < 0 ? 'critical' : 'queued'}`));
    else pnl.textContent = 'Unavailable';
    const outcome = element('td');
    const rightLabel = trade.right === 'C' ? 'CALL' : trade.right === 'P' ? 'PUT' : (trade.right || '');
    const strikeLabel = trade.strike ? `$${trade.strike}` : '';
    const symbolDisplay = `${display(trade.symbol)}${strikeLabel ? ` ${strikeLabel}` : ''}${rightLabel ? ` ${rightLabel}` : ''}`;
    row.append(
      element('td', symbolDisplay), element('td', display(trade.account)),
      element('td', display(trade.quantityClosed)), pnl,
      element('td', trade.totalCommission ?? 'Unavailable'),
      element('td', formatMarketTime(trade.closedAt)), element('td', display(trade.source)),
      outcome, element('td', short(trade.correlationId)),
    );
    rows.append(row);
  }
}

async function loadOperatorState() {
  const results = await Promise.allSettled([
    api('/api/connection-profiles'),
    api('/api/management/defaults'),
    api('/api/tradingview/ownership'),
    api('/api/strategy-profiles'),
    api('/api/trades/active'),
    api('/api/trades/closed-today'),
  ]);
  const [profiles, defaults, ownership, strategyProfiles, trades, closedTrades] = results;
  state.operatorApisAvailable = results.some((result) => result.status === 'fulfilled');
  if (profiles.status === 'fulfilled') {
    state.profiles = profiles.value.items || [];
    state.activeProfileId = profiles.value.activeProfileId || state.profiles.find((profile) => profile.selected)?.id || state.profiles[0]?.id || null;
  } else {
    state.profiles = [];
    state.activeProfileId = null;
  }
  state.managementDefaults = defaults.status === 'fulfilled' ? defaults.value : null;
  state.tradingviewOwnership = ownership.status === 'fulfilled' ? ownership.value : null;
  state.strategyProfilesAvailable = strategyProfiles.status === 'fulfilled';
  if (strategyProfiles.status === 'fulfilled') {
    state.strategyProfiles = strategyProfiles.value.profiles || [];
    if (
      !state.strategyProfileUserChoiceMade
      && !state.strategyProfileEditingId
      && !state.strategyProfileDirty
      && state.strategyProfiles.length > 0
    ) {
      state.strategyProfileEditingId = state.strategyProfiles[0].strategy_id;
    }
  } else {
    state.strategyProfiles = [];
  }
  if (trades.status === 'fulfilled') {
    // positionsStatus (not the presence of `items`) is the single source of
    // truth for "confirmed empty" vs. "unavailable" -- see renderActiveTrades.
    const returnedTrades = trades.value.items || [];
    state.excludedNonOpenTrades = returnedTrades.filter(isConfirmedNonOpenTrade);
    state.activeTrades = returnedTrades.filter(isConfirmedOpenTrade);
    state.dailyPnl = trades.value.dailyPnl || null;
    state.positionsStatus = trades.value.positionsStatus || null;
    state.positionsReason = trades.value.reason || null;
    state.positionsCheckedAt = trades.value.checkedAt || null;
    if (state.positionsStatus === 'OK'
      && returnedTrades.some((trade) => !isConfirmedOpenTrade(trade) && !isConfirmedNonOpenTrade(trade))) {
      state.positionsStatus = 'UNAVAILABLE';
      state.positionsReason = 'ACTIVE_POSITION_ROW_INVALID';
      state.activeTrades = [];
    }
  } else {
    state.activeTrades = [];
    state.excludedNonOpenTrades = [];
    state.dailyPnl = null;
    state.positionsStatus = 'UNAVAILABLE';
    state.positionsReason = 'ACTIVE_TRADES_API_UNAVAILABLE';
    state.positionsCheckedAt = null;
  }
  if (closedTrades.status === 'fulfilled') {
    state.closedTrades = closedTrades.value.items || [];
    state.closedPositionsStatus = closedTrades.value.positionsStatus || null;
    state.closedPositionsReason = closedTrades.value.reason || null;
    state.closedPositionsCheckedAt = closedTrades.value.checkedAt || null;
    state.closedMarketDate = closedTrades.value.marketDate || null;
  } else {
    state.closedTrades = [];
    state.closedPositionsStatus = 'UNAVAILABLE';
    state.closedPositionsReason = 'CLOSED_TRADES_API_UNAVAILABLE';
    state.closedPositionsCheckedAt = null;
    state.closedMarketDate = null;
  }
  renderRuntime();
  renderProfiles();
  renderManagementDefaults();
  renderStrategyProfiles();
  renderActiveTrades();
  renderClosedTrades();
  // Position and protection reads finish after the alert fetch. Recompute
  // Attention now so it never shows the previous poll's risk state.
  renderAlerts();
}

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text === null ? 'Unavailable' : String(text);
  if (className) node.className = className;
  return node;
}

// Single source of truth for how the connected session's environment is named
// anywhere in the UI. Never defaults to PAPER -- see renderRuntime().
function setDialogEnvironment(selector) {
  const label = environmentLabelForDisplay();
  const node = $(selector);
  node.textContent = `ENVIRONMENT: ${label}`;
  node.className = `field-note dialog-environment ${label.toLowerCase()}`;
}

function environmentLabelForDisplay() {
  const reported = state.runtime?.core?.environment;
  return reported === 'LIVE' || reported === 'PAPER' ? reported : 'UNVERIFIED';
}

const STRIKE_METRIC_RADIO_IDS = {
  PREMIUM: '#strikeMetricPremium',
  DELTA: '#strikeMetricDelta',
  LISTED_OFFSET: '#strikeMetricListedOffset',
};

// Whichever metric radio is CURRENTLY CHECKED drives the rank picker and
// range-facts visibility -- deliberately read from the DOM, not from
// `state.strikeSelection`, so the panel previews the operator's pending
// selection the instant they click a different metric, before APPLY is ever
// pressed. Exactly one of the three is ever checked (native radio-group
// exclusivity), matching the backend's single-enum guarantee.
function updateStrikeMetricUI() {
  const checked = document.querySelector('input[name="strikeMetricChoice"]:checked');
  const metric = checked?.value || null;
  const isListedOffset = metric === 'LISTED_OFFSET';
  const rankPicker = $('#strikeRankPicker');
  const rangeRow = $('#strikeRangeRow');
  const candidateRow = $('#strikeCandidateCountRow');
  if (rankPicker) rankPicker.hidden = !isListedOffset;
  if (rangeRow) rangeRow.hidden = isListedOffset;
  if (candidateRow) candidateRow.hidden = isListedOffset;
}

function renderStrikeSelection(strikeSelection) {
  const pill = $('#strikeSelectionPill');
  const applyButton = $('#saveStrikeSelection');
  const metricRadios = document.querySelectorAll('input[name="strikeMetricChoice"]');
  const rankRadios = document.querySelectorAll('input[name="strikeRankChoice"]');

  if (!strikeSelection || !strikeSelection.metric) {
    pill.textContent = 'UNAVAILABLE';
    pill.className = 'status-pill blocked';
    setText('#strikeRange', 'Unavailable');
    setText('#strikeCandidateCount', 'Unavailable');
    setText('#strikeSelectionNote', 'Strike selection is unavailable until the execution core responds.');
    for (const radio of metricRadios) { radio.disabled = true; radio.checked = false; }
    for (const radio of rankRadios) { radio.disabled = true; radio.checked = false; }
    const dollarsInputUnavailable = $('#strikeMaxSpreadDollars');
    const percentInputUnavailable = $('#strikeMaxSpreadPercent');
    const premiumInputUnavailable = $('#strikeMaxPremiumDollars');
    if (dollarsInputUnavailable) dollarsInputUnavailable.disabled = true;
    if (percentInputUnavailable) percentInputUnavailable.disabled = true;
    if (premiumInputUnavailable) premiumInputUnavailable.disabled = true;
    if (applyButton) applyButton.disabled = true;
    updateStrikeMetricUI();
    return;
  }

  pill.textContent = 'ACTIVE';
  pill.className = 'status-pill ok';

  for (const radio of metricRadios) radio.disabled = false;
  for (const radio of rankRadios) radio.disabled = false;
  if (applyButton) applyButton.disabled = false;

  // Only re-check radios to match the server when the operator has no
  // pending, unapplied edit of their own -- otherwise a background runtime
  // poll (every ~3s) would silently discard a selection they just clicked
  // but haven't hit APPLY on yet.
  if (!state.strikeSelectionDirty) {
    const activeMetricSelector = STRIKE_METRIC_RADIO_IDS[strikeSelection.metric];
    for (const radio of metricRadios) radio.checked = activeMetricSelector === `#${radio.id}`;
    const activeRank = String(strikeSelection.listedOffsetRank ?? 0);
    for (const radio of rankRadios) radio.checked = radio.value === activeRank;
  }
  updateStrikeMetricUI();

  const unit = strikeSelection.metric === 'DELTA' ? '' : '$';
  setText('#strikeRange', `${unit}${strikeSelection.lo} – ${unit}${strikeSelection.hi}`);
  setText('#strikeCandidateCount', strikeSelection.candidateCount);
  setText('#strikeSelectionNote', state.strikeSelectionDirty
    ? 'Pending: click APPLY to switch to the selection above.'
    : `Live: currently ${strikeSelection.metric}${strikeSelection.metric === 'LISTED_OFFSET' ? ` (${strikeSelection.listedOffsetLabel})` : ''}. No core restart needed to change this.`);

  const dollarsInput = $('#strikeMaxSpreadDollars');
  const percentInput = $('#strikeMaxSpreadPercent');
  const premiumInput = $('#strikeMaxPremiumDollars');
  if (dollarsInput) dollarsInput.disabled = false;
  if (percentInput) percentInput.disabled = false;
  if (premiumInput) premiumInput.disabled = false;
  // Same dirty-guard as the metric/rank radios above: never clobber an
  // operator's pending, unapplied edit with a background runtime poll.
  if (!state.strikeSelectionDirty) {
    if (dollarsInput && strikeSelection.maxOptionSpreadDollars != null) {
      dollarsInput.value = strikeSelection.maxOptionSpreadDollars;
    }
    if (percentInput && strikeSelection.maxOptionSpreadPercent != null) {
      // Wire format is a fraction (e.g. "0.20"); the field displays a whole
      // percent (e.g. 20) since that is what an operator actually types.
      percentInput.value = String(Number(strikeSelection.maxOptionSpreadPercent) * 100);
    }
    if (premiumInput && strikeSelection.maxContractPremiumDollars != null) {
      premiumInput.value = strikeSelection.maxContractPremiumDollars;
    }
  }
}

async function saveStrikeSelection(button) {
  const metric = document.querySelector('input[name="strikeMetricChoice"]:checked')?.value;
  const rankRadio = document.querySelector('input[name="strikeRankChoice"]:checked');
  if (!metric) {
    notify('Choose a strike-selection metric first.');
    return;
  }
  const dollarsInput = $('#strikeMaxSpreadDollars');
  const percentInput = $('#strikeMaxSpreadPercent');
  const premiumInput = $('#strikeMaxPremiumDollars');
  const dollarsValue = dollarsInput?.value?.trim();
  const percentValue = percentInput?.value?.trim();
  const premiumValue = premiumInput?.value?.trim();
  if (dollarsValue && !(Number(dollarsValue) > 0)) {
    notify('Max option spread ($) must be a positive number.');
    return;
  }
  if (percentValue && !(Number(percentValue) > 0)) {
    notify('Max option spread (%) must be a positive number.');
    return;
  }
  if (premiumValue && !(Number(premiumValue) > 0)) {
    notify('Max per-contract premium ($) must be a positive number.');
    return;
  }
  button.disabled = true;
  try {
    const body = { metric, listedOffsetRank: rankRadio ? Number(rankRadio.value) : 0 };
    // Sent as canonical decimal strings, matching every other wire-level
    // decimal field in this app (e.g. management-policy percentages) -- and
    // only when the operator actually entered something, so leaving these
    // blank never overwrites the live value with garbage.
    if (dollarsValue) body.maxOptionSpreadDollars = Number(dollarsValue).toFixed(2);
    // Precision matches src/strategy/profiles.js's profileToSignalOverlay,
    // which performs the identical 0-100->0-1 conversion for a Strategy
    // Profile's own spread-percent guard -- keep the two in sync if this
    // ever changes; a mismatch here previously let the two diverge silently.
    if (percentValue) body.maxOptionSpreadPercent = (Number(percentValue) / 100).toFixed(6);
    if (premiumValue) body.maxContractPremiumDollars = Number(premiumValue).toFixed(2);
    const result = await api('/api/strike-selection', {
      method: 'PUT',
      headers: { 'content-type': 'application/json' },
      // Rank is sent unconditionally (not only when LISTED_OFFSET is
      // selected): it is stored regardless of the active metric and only
      // takes effect once that metric IS LISTED_OFFSET, so switching to
      // LISTED_OFFSET and picking its rank can be one APPLY instead of two.
      body: JSON.stringify(body),
    });
    state.strikeSelectionDirty = false;
    notify(`Strike selection switched to ${result.strikeSelection?.metric || metric}. Takes effect on the next order.`);
    await refresh({ force: true });
  } catch (error) {
    notifyFailure('STRIKE SELECTION', `${error.code ? `${error.code}: ` : ''}${error.message}`, { code: error.code });
  } finally {
    button.disabled = false;
  }
}

function renderRuntime() {
  const runtime = state.runtime || {};
  const configured = runtime.webhook?.configured === true;
  const mode = runtime.mode || 'capture_only';
  const coreReady = runtime.core?.ready === true;
  const ledgerReady = runtime.ledger?.ready === true;
  const paperExecution = mode === 'core_execution';
  const profile = selectedProfile();
  // The environment is a property of the *connected session*, reported by the
  // core. The operator's profile dropdown is an intent, not evidence, so it is
  // deliberately not a fallback here -- a selected paper profile must
  // never make an unverified live session render as PAPER. Anything other than
  // an affirmative LIVE or PAPER is UNVERIFIED, and UNVERIFIED is presented as
  // a risk state, not as the safe one.
  const reported = runtime.core?.environment;
  const environment = reported === 'LIVE' || reported === 'PAPER' ? reported : 'UNVERIFIED';
  const isLive = environment === 'LIVE';
  const isVerifiedEnvironment = environment !== 'UNVERIFIED';
  const usable = profileIsReady(profile);

  setText('#webhookStatus', configured ? 'READY' : 'NOT CONFIGURED');
  setText('#executionStatus', paperExecution
    ? `${isLive ? 'LIVE SESSION' : (environment === 'UNVERIFIED' ? 'UNVERIFIED SESSION' : 'PAPER SESSION')} · ${usable ? 'VERIFIED' : 'LOCKED'}`
    : 'CAPTURE ONLY');
  setText('#coreStatus', coreReady ? 'ADAPTER READY' : 'UNAVAILABLE');
  setText('#accountStatus', runtime.core?.accountMask || 'Unavailable');
  setText('#lastUpdate', runtime.updatedAt ? age(runtime.updatedAt) : 'Unavailable');
  setText('#webhookEndpoint', runtime.webhook?.endpoint || `${location.origin}/webhooks/tradingview`);
  setText('#authStatus', configured ? 'Configured · secret redacted' : 'Missing QT_WEBHOOK_SECRET');
  setText('#ledgerStatus', ledgerReady ? 'SQLite WAL ready' : 'Unavailable');
  const environmentLabel = isLive ? 'LIVE' : isVerifiedEnvironment ? 'PAPER' : 'UNVERIFIED';
  setText('#environmentBadge', isVerifiedEnvironment
    ? `${environmentLabel} · ${isLive ? (usable ? 'SESSION VERIFIED' : 'LOCKED') : (usable ? 'READY' : 'LOCKED')}`
    : 'UNVERIFIED · ENVIRONMENT UNKNOWN');
  $('#environmentBadge').className = `mode-badge ${isLive ? 'live' : ''}${isVerifiedEnvironment ? '' : ' unverified'}`;

  const ingressPill = $('#ingressPill');
  ingressPill.textContent = configured && ledgerReady ? 'READY' : 'BLOCKED';
  ingressPill.className = `status-pill ${configured && ledgerReady ? 'ok' : 'blocked'}`;

  renderStrikeSelection(runtime.core?.strikeSelection || null);
  renderRobinhoodSession();

  const banner = $('#safetyBanner');
  clear(banner);
  const title = element('strong', paperExecution ? `CONTROLLED ${isLive ? 'LIVE SESSION' : environmentLabel} ADAPTER` : 'CAPTURE-ONLY SAFETY MODE');
  const message = element('span', paperExecution
    ? (!isVerifiedEnvironment
      ? 'The connected core has not reported whether this session is PAPER or LIVE. Treat this as potentially live: do not assume orders are simulated.'
      : coreReady
      ? `The ${isLive ? 'live' : 'paper'} core is connected. Manual entries may be reviewed and submitted (or autosent, per Settings); TradingView-sourced alerts remain execution-blocked until fill and protection management is qualified.`
      : `${isLive ? 'Live' : 'Paper'} execution is configured but the execution core is not ready; new entries are blocked.`)
    : 'Alerts can be authenticated and recorded; no broker order can be placed in this mode.');
  banner.append(title, message);
  banner.className = `safety-banner ${paperExecution && (!coreReady || !isVerifiedEnvironment) ? 'danger' : ''}`;

  const checks = [
    ['Webhook secret configured', configured],
    ['Durable SQLite ledger ready', ledgerReady],
    // "U…"/"DU…" were IBKR's live/paper account prefixes; Robinhood account
    // numbers carry no such marker, so the label names the environment instead
    // of a prefix that no longer exists.
    [isLive ? 'Live Robinhood account verified' : 'Simulated account verified', coreReady && Boolean(runtime.core?.accountMask)],
    ['Basic core readiness (execution ledger incomplete)', coreReady],
  ];
  const list = $('#readinessList');
  clear(list);
  for (const [label, passed] of checks) {
    const item = element('li');
    item.className = passed ? 'pass' : 'fail';
    item.append(element('span', passed ? 'PASS' : 'BLOCK'), element('strong', label));
    list.append(item);
  }
  const passedCount = checks.filter(([, passed]) => passed).length;
  setText('#readinessCount', `${passedCount} / ${checks.length}`);
  renderNavSignals(checks.length - passedCount);
  renderOverviewBanner(checks.length - passedCount);
}

// The Overview banner exists to answer "is anything wrong?" without leaving
// the page. It reports the worst of the three things Diagnostics covers, and
// only claims ALL CLEAR when every one of them is genuinely clear -- an
// unknown count is never rendered as zero.
function renderOverviewBanner(blockedCount) {
  const banner = $('#allClearBanner');
  if (!banner) return;
  const risks = state.attentionAlerts?.length ?? null;
  const unknownRisks = state.nodeAttentionStatus !== 'OK' || risks === null;
  const clear = blockedCount === 0 && !unknownRisks && risks === 0;

  banner.hidden = false;
  banner.className = `clear-banner ${clear ? '' : 'clear-banner--attention'}`;
  setText('#allClearTag', clear ? 'ALL CLEAR' : unknownRisks ? 'UNKNOWN' : 'ATTENTION');
  if (clear) {
    setText('#allClearText', 'No active risks, no unacknowledged notices, no reconciliation blocks.');
    return;
  }
  const parts = [];
  if (blockedCount > 0) parts.push(`${blockedCount} readiness check${blockedCount === 1 ? '' : 's'} blocked`);
  if (unknownRisks) parts.push('active risk status unavailable');
  else if (risks > 0) parts.push(`${risks} active risk${risks === 1 ? '' : 's'}`);
  setText('#allClearText', `${parts.join(' · ')}.`);
}

// "Why is this blocked" panel: surfaces GET /api/reconciliation's unresolved
// submission/protection/management-transition ambiguity flags -- exactly the
// broker-evidence gaps ExecutionEngine._verify_readiness() globally blocks
// new opens on (UNRESOLVED_SUBMISSION / UNRESOLVED_PROTECTION_SUBMISSION /
// UNRESOLVED_TRANSITION_FAILURE), otherwise invisible to the operator.
function renderReconciliation() {
  const pill = $('#reconciliationPill');
  const list = $('#reconciliationList');
  if (!pill || !list) return; // defensive: panel may not exist in an older cached index.html.
  clear(list);
  const data = state.reconciliation;
  if (!data || data.status !== 'OK' || !data.unresolved) {
    pill.textContent = 'UNAVAILABLE';
    pill.className = 'status-pill blocked';
    list.append(element('p', 'Reconciliation status is currently unavailable; this is not the same as "nothing unresolved".', 'empty-note'));
    return;
  }
  const u = data.unresolved;
  const reasons = [
    [u.hasUnresolvedSubmission === true, 'An entry/close submission outcome is unknown (SUBMISSION_UNKNOWN) and unreconciled.'],
    [u.hasUnresolvedProtection === true, 'A protection-order placement or modify outcome is unknown and unreconciled.'],
    [u.hasUnresolvedTransition === true, 'A management transition (e.g. move-stop-to-breakeven) outcome is unknown and unreconciled.'],
  ].filter(([active]) => active);
  if (!reasons.length) {
    pill.textContent = 'CLEAR';
    pill.className = 'status-pill ok';
    list.append(element('p', 'No unresolved broker outcomes -- new opens are not blocked by reconciliation ambiguity.', 'empty-note'));
    return;
  }
  pill.textContent = 'BLOCKED';
  pill.className = 'status-pill blocked';
  for (const [, label] of reasons) {
    const item = element('li');
    item.className = 'fail';
    item.append(element('span', 'BLOCK'), element('strong', label));
    list.append(item);
  }
}

function renderAlerts() {
  ensureTodayAlertDate();
  const rows = $('#alertRows');
  clear(rows);
  const stateFilter = $('#alertStateFilter')?.value || 'ALL';
  const symbolFilter = ($('#alertSymbolFilter')?.value || '').trim().toUpperCase();
  const dateFilter = $('#alertDateFilter')?.value || '';
  const attentionStates = ['BLOCKED', 'FAILED', 'EXPIRED', 'SUBMISSION_UNKNOWN'];
  const visibleAlerts = state.alerts.filter((alert) => {
    if (stateFilter === 'ATTENTION' ? !attentionStates.includes(alert.status) : stateFilter !== 'ALL' && alert.status !== stateFilter) return false;
    if (symbolFilter && alert.payload?.ticker?.toUpperCase() !== symbolFilter) return false;
    return !dateFilter || marketDate(alert.createdAt) === dateFilter;
  });
  setText('#alertResultCount', `Showing ${visibleAlerts.length} of latest ${state.alerts.length} alerts · NY time`);
  if (!visibleAlerts.length) {
    const row = element('tr');
    const cell = element('td', state.alerts.length ? 'No alerts match the current filters.' : 'No TradingView alerts captured yet.', 'empty-cell');
    cell.colSpan = 7;
    row.append(cell);
    rows.append(row);
  }

  for (const alert of visibleAlerts) {
    const row = element('tr');
    if (alert.correlationId === state.selectedCorrelation) row.classList.add('selected');
    row.append(
      element('td', formatMarketTime(alert.createdAt)),
      element('td', alert.alertId),
      element('td', `${alert.payload?.ticker || '—'} · ${alert.payload?.action || '—'}`),
      element('td', `${alert.payload?.strategy_id || '—'} @ ${alert.payload?.strategy_version || '—'}`),
    );
    const statusCell = element('td');
    statusCell.append(element('span', statusLabel(alert.status), `status-pill ${statusClass(alert.status)}`));
    row.append(statusCell, element('td', short(alert.correlationId)));
    const actionCell = element('td');
    const button = element('button', 'VIEW', 'text-button');
    button.type = 'button';
    button.dataset.correlation = alert.correlationId;
    actionCell.append(button);
    row.append(actionCell);
    rows.append(row);
  }

  const mergedAttentionAlerts = [...state.alerts];
  const knownAttentionCorrelations = new Set(mergedAttentionAlerts.map((alert) => alert.correlationId));
  for (const alert of state.attentionAlerts) {
    if (!knownAttentionCorrelations.has(alert.correlationId)) mergedAttentionAlerts.push(alert);
  }
  const attention = mergedAttentionAlerts.filter((alert) => attentionStates.includes(alert.status)
    && !(isClearableAttention(alert)
      && state.attentionAcknowledgements.has(attentionAcknowledgementKey(alert))));
  // Only a definitive working protection status is safe. Unavailable,
  // unresolved, pending, filled-only, and unprotected states all require
  // operator action for a currently open position.
  const unsafeProtectionTrades = state.positionsStatus === 'OK'
    ? state.activeTrades.filter((trade) => !summarizeProtection(trade.protection).label.endsWith(' WORKING'))
    : [];
  const closedWithWorkingProtection = state.excludedNonOpenTrades.filter(hasWorkingProtection);
  const historicalNotices = attention.filter(isClearableAttention);
  // Non-clearable alerts that the operator has explicitly reviewed and dismissed
  // drop out of the active risk count but remain in Alert Activity history.
  const activeAlertRisks = attention.filter((alert) => !isClearableAttention(alert) && !isOperatorDismissed(alert));
  const dismissedAlertRisks = attention.filter((alert) => !isClearableAttention(alert) && isOperatorDismissed(alert));
  const positionEvidenceUnavailable = state.positionsStatus !== 'OK';
  const reconciliationEvidenceUnavailable = !state.reconciliation || state.reconciliation.status !== 'OK';
  const nodeAttentionEvidenceUnavailable = state.nodeAttentionStatus !== 'OK';
  const unresolvedReconciliation = state.reconciliation?.status === 'OK'
    && state.reconciliation.unresolved
    && (
      state.reconciliation.unresolved.hasUnresolvedSubmission === true
      || state.reconciliation.unresolved.hasUnresolvedProtection === true
      || state.reconciliation.unresolved.hasUnresolvedTransition === true
    );
  const activeRiskCount = activeAlertRisks.length
    + unsafeProtectionTrades.length
    + closedWithWorkingProtection.length
    + (positionEvidenceUnavailable ? 1 : 0)
    + (reconciliationEvidenceUnavailable || unresolvedReconciliation ? 1 : 0)
    + (nodeAttentionEvidenceUnavailable ? 1 : 0);
  const clearButton = $('#clearResolvedAttention');
  clearButton.textContent = `ACKNOWLEDGE NOTICES${historicalNotices.length ? ` (${historicalNotices.length})` : ''}`;
  clearButton.disabled = historicalNotices.length === 0;
  const dismissButton = $('#dismissReviewedRisks');
  if (dismissButton) {
    dismissButton.textContent = `DISMISS OLD RISKS${dismissedAlertRisks.length ? ` · ${dismissedAlertRisks.length} HIDDEN` : ''}`;
    dismissButton.disabled = activeAlertRisks.filter((a) => !isOperatorDismissed(a)).length === 0;
  }
  const riskCount = $('#attentionRiskCount');
  riskCount.textContent = `${activeRiskCount} ACTIVE RISK${activeRiskCount === 1 ? '' : 'S'}`;
  riskCount.className = `attention-risk-count ${activeRiskCount ? 'critical' : 'ok'}`;
  setText('#attentionNoticeCount', `${historicalNotices.length} NOTICE${historicalNotices.length === 1 ? '' : 'S'}`);
  const attentionList = $('#attentionList');
  clear(attentionList);
  appendAttentionHeading(attentionList, 'ACTIVE RISKS', activeRiskCount, activeRiskCount ? 'critical' : 'ok');
  if (!activeRiskCount) {
    attentionList.append(element('p', 'No active broker or position risk is currently detected.', 'attention-empty-state'));
  } else {
    if (positionEvidenceUnavailable) {
      const item = element('div', undefined, 'attention-item critical');
      item.append(
        element('strong', 'POSITION EVIDENCE UNAVAILABLE'),
        element('span', 'Open-position risk cannot be confirmed. New entries remain unsafe until the selected account is refreshed from the broker.'),
        element('small', `${display(state.positionsReason)} · checked ${age(state.positionsCheckedAt)}`, 'attention-item-meta'),
      );
      attentionList.append(item);
    }
    if (reconciliationEvidenceUnavailable || unresolvedReconciliation) {
      const item = element('div', undefined, 'attention-item critical');
      item.append(
        element('strong', reconciliationEvidenceUnavailable ? 'RECONCILIATION EVIDENCE UNAVAILABLE' : 'BROKER OUTCOME REQUIRES RECONCILIATION'),
        element(
          'span',
          reconciliationEvidenceUnavailable
            ? 'Unknown submissions, protection changes, and management transitions cannot be ruled out. Do not resend or open until reconciliation is available.'
            : 'At least one broker submission or management outcome is unresolved. Review the reconciliation panel and the broker before taking action.',
        ),
        element('small', `Checked ${age(state.reconciliation?.checkedAt)}`, 'attention-item-meta'),
      );
      attentionList.append(item);
    }
    if (nodeAttentionEvidenceUnavailable) {
      const item = element('div', undefined, 'attention-item critical');
      item.append(
        element('strong', 'ALERT-RISK HISTORY UNAVAILABLE'),
        element('span', 'Older Node-side unknown submissions cannot be ruled out. Do not resend a prior signal until alert-risk history is available.'),
      );
      attentionList.append(item);
    }
    for (const trade of closedWithWorkingProtection) {
      const item = element('button', undefined, 'attention-item critical');
      item.type = 'button';
      item.dataset.correlation = trade.correlationId || '';
      item.append(
        element('strong', `CLOSED · WORKING EXIT · ${trade.symbol || '—'}`),
        element('span', 'A zero-quantity position still has working protection evidence. Verify/cancel the orders at the broker and reconcile.'),
        element('small', `Lifecycle ${display(trade.lifecycleStatus)} · ${short(trade.correlationId)}`, 'attention-item-meta'),
      );
      attentionList.append(item);
    }
    for (const trade of unsafeProtectionTrades) {
      const protection = summarizeProtection(trade.protection);
      const item = element('button', undefined, 'attention-item critical');
      item.type = 'button';
      item.dataset.tradeId = trade.correlationId || '';
      item.append(
        element('strong', `${protection.label} PROTECTION · ${trade.symbol || '—'}`),
        element('span', 'A confirmed open position does not have definitively working protective exits. Review the position and orders at the broker now.'),
        element('small', `${trade.source || 'Source unavailable'} · ${short(trade.correlationId)}`, 'attention-item-meta'),
      );
      attentionList.append(item);
    }
    for (const alert of activeAlertRisks) {
      const item = element('div', undefined, `attention-item ${statusClass(alert.status)}`);
      item.dataset.correlation = alert.correlationId;
      const mainBtn = element('button', undefined, 'attention-item-main');
      mainBtn.type = 'button';
      mainBtn.dataset.correlation = alert.correlationId;
      mainBtn.append(
        element('strong', `${statusLabel(alert.status)} · ${alert.payload?.ticker || '—'}`),
        element('span', attentionReason(alert)),
        element('small', `${formatMarketTime(alert.createdAt)} · ${age(alert.createdAt)} · ${short(alert.correlationId)}`, 'attention-item-meta'),
      );
      const dismissBtn = element('button', 'DISMISS', 'attention-item-dismiss');
      dismissBtn.type = 'button';
      dismissBtn.title = 'Mark as reviewed. The alert remains in history and will reappear if its status changes.';
      dismissBtn.addEventListener('click', (e) => {
        e.stopPropagation();
        const label = alert.payload?.ticker ? `${alert.payload.ticker} ${statusLabel(alert.status)}` : statusLabel(alert.status);
        openDismissConfirm(
          [alert],
          `Mark "${label}" as reviewed and hide it from Active Risks? The alert remains in history and will reappear if its status changes.`,
          `Dismissed "${label}". It remains in Alert Activity history.`,
        );
      });
      item.append(mainBtn, dismissBtn);
      attentionList.append(item);
    }
  }

  appendAttentionHeading(attentionList, 'HISTORICAL SIGNAL NOTICES', historicalNotices.length, 'notice');
  if (!historicalNotices.length) {
    attentionList.append(element('p', 'No unacknowledged blocked or failed signal notices.', 'attention-empty-state'));
  } else {
    for (const alert of historicalNotices) {
      const item = element('button', undefined, 'attention-item notice');
      item.type = 'button';
      item.dataset.correlation = alert.correlationId;
      item.append(
        element('strong', `${statusLabel(alert.status)} · ${alert.payload?.ticker || '—'} · ${alert.status === 'BLOCKED' ? 'NO ORDER SENT' : 'TERMINAL NOTICE'}`),
        element('span', attentionReason(alert)),
        element('small', `${formatMarketTime(alert.createdAt)} · ${age(alert.createdAt)} · ${short(alert.correlationId)}`, 'attention-item-meta'),
      );
      attentionList.append(item);
    }
  }
}

function summaryItem(label, value) {
  const item = element('div');
  item.append(element('small', label), element('strong', value));
  return item;
}

async function selectAlert(correlationId) {
  state.selectedCorrelation = correlationId;
  renderAlerts();
  try {
    const detail = await api(`/api/tradingview/alerts/${encodeURIComponent(correlationId)}`);
    const alert = detail.alert;
    setText('#selectedCorrelation', alert.correlationId);
    const selectedStatus = $('#selectedStatus');
    selectedStatus.textContent = statusLabel(alert.status);
    selectedStatus.className = `status-pill ${statusClass(alert.status)}`;
    $('#detailEmpty').hidden = true;
    $('#detailContent').hidden = false;
    const summary = $('#alertSummary');
    clear(summary);
    summary.append(
      summaryItem('Alert ID', alert.alertId),
      summaryItem('Signal', `${alert.payload?.ticker || '—'} · ${alert.payload?.action || '—'}`),
      summaryItem('Strategy', `${alert.payload?.strategy_id || '—'} @ ${alert.payload?.strategy_version || '—'}`),
      summaryItem('Received', `${formatMarketTime(alert.createdAt)} · ${age(alert.createdAt)}`),
      // Never the literal "Paper adapter". That string was rendered on orders
      // executed against a live U-account, because it described the *feature*
      // rather than the session. Report the environment the connected core
      // actually reports, and say UNVERIFIED when it reports nothing.
      summaryItem('Execution eligibility', alert.executionEligible
        ? `Submittable · ${environmentLabelForDisplay()} session`
        : 'Capture only · permanent'),
      summaryItem('Management', `${alert.managementMode || 'Unavailable'}${alert.managementMode === 'APP_MANAGED' ? ' · protection active' : ''}`),
      summaryItem('Management policy', alert.managementPolicyId || 'Unavailable'),
      summaryItem('Broker order', alert.order?.brokerOrderId || 'Not acknowledged'),
      summaryItem('Reason code', alert.order?.errorCode || 'None'),
    );
    const timeline = $('#alertTimeline');
    clear(timeline);
    for (const event of detail.timeline || []) {
      const item = element('li');
      item.append(
        element('span', '', `timeline-dot ${statusClass(event.type)}`),
        element('strong', statusLabel(event.type)),
        element('small', formatMarketTime(event.occurredAt)),
        element('p', event.details?.error_code || event.details?.broker_order_id || 'Durably recorded'),
      );
      timeline.append(item);
    }
    $('#unknownWarning').hidden = alert.status !== 'SUBMISSION_UNKNOWN';
  } catch (error) {
    notify(`${error.code ? `${error.code}: ` : ''}${error.message}`);
  }
}

// Loaded and rendered independently of the main runtime/alerts fetch above --
// a reconciliation-proxy failure must never block the rest of the dashboard
// from refreshing, and vice versa.
async function loadReconciliation() {
  try {
    state.reconciliation = await api('/api/reconciliation');
  } catch {
    state.reconciliation = null;
  }
  renderReconciliation();
  // Reconciliation is the unbounded source for unknown broker outcomes,
  // including ones older than the recent Alert Activity window.
  renderAlerts();
}

async function refresh(options) {
  const forceCoreCheck = options?.force === true;
  try {
    const [runtime, result, attentionResult] = await Promise.all([
      api(forceCoreCheck ? '/api/tradingview/runtime?refresh=1' : '/api/tradingview/runtime'),
      api('/api/tradingview/alerts?limit=500'),
      api('/api/tradingview/attention-risks'),
    ]);
    state.runtime = runtime;
    state.alerts = result.items || [];
    state.attentionAlerts = attentionResult.items || [];
    state.nodeAttentionStatus = 'OK';
    renderRuntime();
    renderAlerts();
    await loadOperatorState();
    await loadReconciliation();
    // Both now live on the main screen rather than behind SETTINGS, so they
    // have to track the normal refresh cycle instead of only being fetched
    // when the settings dialog is opened.
    await loadCoreProcess();
    await loadAccounts();
    if (state.selectedCorrelation && state.alerts.some((item) => item.correlationId === state.selectedCorrelation)) {
      await selectAlert(state.selectedCorrelation);
    }
  } catch (error) {
    // A failed dashboard fetch tells us nothing about the backend. Reporting
    // mode 'capture_only' here made the banner assert "no broker order can be
    // placed in this mode" -- a fabricated safety claim, while the backend may
    // well still be in core_execution auto-submitting TradingView alerts. Keep the
    // previously observed mode and drop the environment to unknown.
    state.runtime = {
      ...(state.runtime || {}),
      core: null,
      transportStatus: 'UNAVAILABLE',
      updatedAt: state.runtime?.updatedAt || null,
    };
    state.nodeAttentionStatus = 'UNAVAILABLE';
    renderRuntime();
    await loadOperatorState();
    await loadReconciliation();
    notifyFailure('MANUAL SUBMIT', `${error.code ? `${error.code}: ` : ''}${error.message}`, { code: error.code });
  }
}

async function saveProfile() {
  const profile = selectedProfile();
  if (!profileIsEditable(profile)) return notify('Connection settings are locked until the Paper profile service confirms this action.');
  const capitalPerTrade = $('#profileCapitalPerTrade').value.trim();
  try {
    await api(`/api/connection-profiles/${encodeURIComponent(profile.id)}`, {
      method: 'PUT', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        selected: true,
        // Empty clears any previously configured capital-per-trade amount,
        // which is a legitimate operator action (falls back to the
        // pre-existing default of one contract, never a wider risk budget).
        capitalPerTradeDollars: capitalPerTrade === '' ? null : Number(capitalPerTrade),
      }),
    });
    clearDirty(['#profileCapitalPerTrade']);
    notify(`${profile.environment === 'LIVE' ? 'Live' : 'Paper'} profile saved.`);
    await loadOperatorState();
  } catch (error) {
    notifyFailure('SAVE PROFILE', `${error.code ? `${error.code}: ` : ''}${error.message}`, { code: error.code });
  }
}

async function activateProfile(id) {
  const profile = state.profiles.find((item) => item.id === id);
  if (!profile || !capability('connection_profiles_write')) return;
  try {
    await api(`/api/connection-profiles/${encodeURIComponent(profile.id)}`, {
      method: 'PUT', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ host: profile.host, port: profile.port, clientId: profile.clientId, selected: true }),
    });
    await loadOperatorState();
  } catch (error) {
    notify(`${error.code ? `${error.code}: ` : ''}${error.message}`);
    await loadOperatorState();
  }
}

function manualTradePayload() {
  const selectedMode = document.querySelector('input[name="managementMode"]:checked')?.value || 'DEFAULT';
  const defaults = state.managementDefaults || {};
  const mode = selectedMode === 'DEFAULT' ? (defaults.manualMode || 'USER_MANAGED') : selectedMode;
  const strikeSelection = $('#manualStrikeSelection').value;
  // No quantity field: the core computes the actual contract count from this
  // profile's capital-per-trade amount and the option's fresh mid-price at
  // preview/submit time (see #previewQuantity in renderTradePreview()).
  const payload = {
    profileId: state.activeProfileId,
    source: 'MANUAL_UI',
    symbol: $('#manualSymbol').value.trim().toUpperCase(),
    strikeSelection,
    right: $('#manualRight').value === 'CALL' ? 'C' : 'P',
    entryPolicy: 'MARKETABLE_LIMIT',
    managementMode: mode,
  };
  if (strikeSelection === 'EXACT') {
    payload.expiry = $('#manualExpiry').value.replaceAll('-', '');
    payload.strike = Number($('#manualStrike').value);
  }
  if (mode === 'APP_MANAGED') payload.managementProfileId = selectedMode === 'DEFAULT'
    ? defaults.manualManagementProfileId
    : ($('#manualManagementProfile').value || undefined);
  return payload;
}

function renderTradePreview(preview) {
  const panel = $('#manualTradePreview');
  const submitButton = $('#submitManualTrade');
  if (!preview || preview.status !== 'PREVIEW_READY') {
    panel.hidden = true;
    submitButton.hidden = true;
    state.lastManualIntentId = null;
    return;
  }
  setText('#previewLocalSymbol', preview.localSymbol || `conId ${preview.conId}`);
  setText('#previewAccount', preview.account || 'Unavailable');
  setText('#previewAction', preview.action || 'Unavailable');
  setText('#previewQuantity', preview.quantity ?? 'Unavailable');
  setText('#previewOrder', preview.orderType && preview.limitPrice ? `${preview.orderType} ${preview.limitPrice}` : 'Unavailable');
  setText('#previewSubmission', 'Not submitted');
  panel.hidden = false;
}

function renderSubmissionResult(submission) {
  const submitButton = $('#submitManualTrade');
  if (!submission) {
    setText('#previewSubmission', 'Not submitted');
    return;
  }
  setText('#previewSubmission', submission.brokerOrderId
    ? `${submission.status} · broker order ${submission.brokerOrderId}`
    : submission.code
      ? `${submission.status} · ${submission.code}`
      : submission.status);
  submitButton.hidden = true;
}

async function reviewManualTrade(event) {
  event.preventDefault();
  const profile = selectedProfile();
  if (!profileCanCreateProposal(profile) || !capability('manual_trade_intents_write')) {
    notify('Manual proposal is blocked: select a verified, connected Paper or Live profile and wait for the manual-intent API.');
    return;
  }
  const form = $('#manualTradeForm');
  if (!form.reportValidity()) return;
  const envLabel = profile.environment === 'LIVE' ? 'Live' : 'Paper';
  const payload = manualTradePayload();
  try {
    const result = await api('/api/trade-intents/manual', {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(payload),
    });
    const preview = result.preview;
    renderTradePreview(preview);
    state.lastManualIntentId = result.intent?.id || null;
    const previewText = preview?.status === 'PREVIEW_READY'
      ? ` Resolved ${preview.localSymbol || `conId ${preview.conId}`} at ${preview.orderType} ${preview.limitPrice}.`
      : preview?.code
        ? ` Preview blocked: ${preview.code}.`
        : '';
    const submitButton = $('#submitManualTrade');
    let outcomeText;
    if (result.submission) {
      renderSubmissionResult(result.submission);
      outcomeText = result.submission.status === 'SUBMITTED'
        ? ` Autosend submitted to broker — broker order ${result.submission.brokerOrderId}.`
        : ` Autosend result: ${result.submission.status}${result.submission.code ? ` (${result.submission.code})` : ''}.`;
    } else if (preview?.status === 'PREVIEW_READY') {
      submitButton.hidden = false;
      submitButton.disabled = false;
      outcomeText = ' No broker order was sent — click SUBMIT to send it.';
    } else {
      submitButton.hidden = true;
      outcomeText = ' No broker order was sent.';
    }
    notify(`${envLabel} proposal ${short(result.intent?.correlationId || result.intent?.id || 'created')} was stored.${previewText}${outcomeText}`);
    await refresh();
  } catch (error) {
    renderTradePreview(null);
    notify(`${error.code ? `${error.code}: ` : ''}${error.message}`);
  }
}

async function submitReviewedTrade() {
  const id = state.lastManualIntentId;
  const button = $('#submitManualTrade');
  if (!id) return;
  button.disabled = true;
  try {
    const result = await api(`/api/trade-intents/manual/${encodeURIComponent(id)}/submit`, { method: 'POST' });
    renderSubmissionResult(result.submission);
    const submission = result.submission;
    notify(submission?.status === 'SUBMITTED'
      ? `Submitted to broker — broker order ${submission.brokerOrderId}.`
      : `Submission result: ${submission?.status || 'UNKNOWN'}${submission?.code ? ` (${submission.code})` : ''}.`);
    await refresh();
  } catch (error) {
    button.disabled = false;
    notify(`${error.code ? `${error.code}: ` : ''}${error.message}`);
  }
}

// A retried click for the identical (position, close mode) reuses the same
// requestId until a definitive response arrives -- the Node close endpoint
// requires this so a retry never submits a second broker order (see
// server.mjs's submitCloseIntent). Cleared only once the outcome is known.
function pendingCloseRequestId(correlationId, mode) {
  const key = `${correlationId}:${mode}`;
  if (!state.pendingCloseRequestIds.has(key)) {
    state.pendingCloseRequestIds.set(key, crypto.randomUUID());
  }
  return state.pendingCloseRequestIds.get(key);
}

function clearPendingCloseRequest(correlationId, mode) {
  state.pendingCloseRequestIds.delete(`${correlationId}:${mode}`);
}

function closeSubmissionIsDefinitive(submission) {
  // A timeout/disconnect is intentionally not a retryable result. Retain the
  // exact client request id so another operator click cannot mint a second
  // close intent before broker reconciliation proves what happened.
  return ['SUBMITTED', 'BLOCKED', 'FAILED', 'REJECTED'].includes(submission?.status);
}

async function submitPartialClose(trade, quantity) {
  if (!Number.isFinite(quantity) || quantity < 1 || !Number.isInteger(quantity)) {
    notifyFailure('PARTIAL CLOSE', 'Enter a positive whole number of contracts to partially close.', {
      correlationId: trade.correlationId, code: 'CLOSE_QUANTITY_INVALID',
    });
    return;
  }
  const requestId = pendingCloseRequestId(trade.correlationId, 'REDUCE_ONLY_PARTIAL');
  try {
    const result = await api(`/api/trades/${encodeURIComponent(trade.correlationId)}/close`, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ mode: 'REDUCE_ONLY_PARTIAL', quantity, requestId }),
    });
    const submission = result.submission;
    if (closeSubmissionIsDefinitive(submission)) clearPendingCloseRequest(trade.correlationId, 'REDUCE_ONLY_PARTIAL');
    if (submission.status === 'SUBMITTED') {
      notify(`Partial close submitted — broker order ${submission.brokerOrderId}.`);
    } else {
      notifyFailure('PARTIAL CLOSE', `Partial close result: ${submission.status}.`, {
        correlationId: trade.correlationId, code: submission.code,
      });
    }
    await loadOperatorState();
  } catch (error) {
    notifyFailure('PARTIAL CLOSE', `${error.code ? `${error.code}: ` : ''}${error.message}`, {
      correlationId: trade.correlationId, code: error.code,
    });
  }
}

function openPartialCloseConfirm(trade, quantity) {
  state.pendingPartialClose = { trade, quantity };
  const dialog = $('#partialCloseConfirmDialog');
  if (dialog) {
    setDialogEnvironment('#partialCloseEnvironment');
    setText('#partialCloseSummary', `${display(trade.symbol)} · ${quantity} contract(s) · account ${display(trade.account)}`);
    dialog.showModal();
  } else {
    const confirmed = window.confirm(`Confirm reduce-only partial close of ${quantity} contract(s) for ${display(trade.symbol)}?`);
    if (confirmed) {
      submitPartialClose(trade, quantity);
    }
  }
}

// FLATTEN is the most consequential position action in this app (cancels
// every protection leg, then sells the entire remaining quantity) -- it gets
// its own explicitly-confirmed dialog rather than a plain button, the same
// weight of friction this app already gives the live-trading confirmation
// phrase and the Autosend opt-in, not a single unguarded click.
function openFlattenConfirm(trade) {
  state.pendingFlatten = trade;
  setDialogEnvironment('#flattenEnvironment');
  setText('#flattenSummary', `${display(trade.symbol)} · qty ${trade.quantity?.open ?? 'Unavailable'} · account ${display(trade.account)}`);
  $('#flattenConfirmInput').value = '';
  $('#confirmFlatten').disabled = true;
  $('#flattenConfirmDialog').showModal();
}

async function submitFlatten() {
  const trade = state.pendingFlatten;
  if (!trade) return;
  const button = $('#confirmFlatten');
  button.disabled = true;
  const requestId = pendingCloseRequestId(trade.correlationId, 'FULL_FLATTEN');
  try {
    const result = await api(`/api/trades/${encodeURIComponent(trade.correlationId)}/close`, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ mode: 'FULL_FLATTEN', requestId }),
    });
    const submission = result.submission;
    if (closeSubmissionIsDefinitive(submission)) clearPendingCloseRequest(trade.correlationId, 'FULL_FLATTEN');
    if (submission.status === 'SUBMITTED') {
      notify(`Flatten submitted — broker order ${submission.brokerOrderId}.`);
    } else {
      notifyFailure('FLATTEN', `Flatten result: ${submission.status}.`, {
        correlationId: trade.correlationId, code: submission.code,
      });
    }
    $('#flattenConfirmDialog').close();
    state.pendingFlatten = null;
    await loadOperatorState();
  } catch (error) {
    notifyFailure('FLATTEN', `${error.code ? `${error.code}: ` : ''}${error.message}`, {
      correlationId: trade.correlationId, code: error.code,
    });
  } finally {
    button.disabled = false;
  }
}

function renderRobinhoodSession() {
  const core = state.runtime?.core || {};
  const pill = $('#robinhoodSessionPill');
  const note = $('#robinhoodSessionNote');
  const activeCard = $('#robinhoodActiveCard');
  const accountMask = $('#robinhoodAccountMask');
  if (!pill || !note) return; // Settings dialog not open yet; nothing to update.
  if (core.checkedAt == null && core.status == null) {
    pill.textContent = 'UNKNOWN';
    pill.className = 'status-pill';
    note.textContent = 'Robinhood session status is unavailable until the execution core responds.';
    if (activeCard) activeCard.hidden = true;
    return;
  }
  if (core.robinhoodAuthRequired === true) {
    pill.textContent = 'NOT CONNECTED';
    pill.className = 'status-pill blocked';
    note.textContent = 'The execution core is running but has no proven Robinhood session. Paste your OAuth token below to authenticate.';
    if (activeCard) activeCard.hidden = true;
    return;
  }
  if (core.ready === true) {
    pill.textContent = 'CONNECTED';
    pill.className = 'status-pill ok';
    note.textContent = `Execution core reports an active ${core.environment || 'AUTHENTICATED'} session${core.accountMask ? ` (${core.accountMask})` : ''}. Session token cached at ~/.tokens/robinhood.pickle.`;
    if (activeCard) {
      activeCard.hidden = false;
      if (accountMask) accountMask.textContent = core.accountMask || core.selectedAccount || 'Authenticated';
    }
    return;
  }
  pill.textContent = 'UNKNOWN';
  pill.className = 'status-pill';
  note.textContent = 'Execution core is not reporting Robinhood-specific readiness right now -- start or restart the core process above, then refresh.';
  if (activeCard) activeCard.hidden = true;
}

async function robinhoodLogout(button) {
  button.disabled = true;
  try {
    const result = await api('/api/robinhood/logout', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({}),
    });
    if (result.core) {
      state.runtime = { ...state.runtime, core: result.core };
      renderRuntime();
    }
    renderRobinhoodSession();
    notify('Robinhood session disconnected and pickle removed.');
  } catch (error) {
    notifyFailure('ROBINHOOD LOGOUT', `${error.code ? `${error.code}: ` : ''}${error.message}`, { code: error.code });
  } finally {
    button.disabled = false;
  }
}

let rhLoginPollTimer = null;

async function robinhoodLaunchLogin(button) {
  button.disabled = true;
  try {
    const result = await api('/api/robinhood/launch-login', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ timeoutSeconds: 300 }),
    });
    if (result.launched) {
      $('#rhLauncherActions').hidden = true;
      $('#rhLauncherActive').hidden = false;
      $('#rhLauncherStatusTitle').textContent = '⏳ Login Window Active';
      $('#rhLauncherStatusNote').textContent = 'Log into Robinhood & approve MFA in the browser window...';
      startRobinhoodLoginPolling();
      notify('Robinhood login window opened. Log in to authenticate.');
    } else {
      notify(`Could not launch login window: ${result.detail || 'unknown error'}.`);
    }
  } catch (error) {
    notifyFailure('ROBINHOOD LOGIN LAUNCH', `${error.code ? `${error.code}: ` : ''}${error.message}`, { code: error.code });
  } finally {
    button.disabled = false;
  }
}

function resetRobinhoodLauncherPanel() {
  if (rhLoginPollTimer) {
    clearInterval(rhLoginPollTimer);
    rhLoginPollTimer = null;
  }
  $('#rhLauncherActive').hidden = true;
  $('#rhLauncherActions').hidden = false;
}

function startRobinhoodLoginPolling() {
  if (rhLoginPollTimer) clearInterval(rhLoginPollTimer);
  // A login window that is no longer running must never keep reading as
  // "Active". The panel is driven purely by what the core's launcher reports,
  // and every state that is not LAUNCHING/AWAITING_LOGIN tears it back down --
  // including IDLE, which is what a *restarted* core reports (its launcher is
  // a fresh object that never saw our launch). Leaving IDLE unhandled stranded
  // the panel on "Login Window Active" with no window behind it.
  let pollFailures = 0;
  rhLoginPollTimer = setInterval(async () => {
    let res;
    try {
      res = await api('/api/robinhood/login-status');
    } catch (error) {
      // The core going away mid-login is the common case here and it is not
      // transient: the login window died with it. Tolerate a couple of blips,
      // then tell the operator instead of polling a corpse in silence.
      pollFailures += 1;
      if (pollFailures >= 3) {
        resetRobinhoodLauncherPanel();
        notifyFailure(
          'ROBINHOOD LOGIN LAUNCH',
          `Lost contact with the execution core during login (${error.code || error.message}). The login window is gone; start the core and launch again.`,
          { code: error.code },
        );
      }
      return;
    }
    pollFailures = 0;
    if (res.core) {
      state.runtime = { ...state.runtime, core: res.core };
      renderRuntime();
    }
    if (res.status === 'CAPTURED' || res.authenticated) {
      resetRobinhoodLauncherPanel();
      renderRobinhoodSession();
      notify('✅ Robinhood session connected! Token saved to ~/.tokens/robinhood.pickle.');
    } else if (res.status === 'IDLE') {
      resetRobinhoodLauncherPanel();
      notify('Robinhood login window is no longer running. Launch it again to retry.');
    } else if (res.status === 'CLOSED_BY_USER' || res.status === 'TIMED_OUT' || res.status === 'ERROR') {
      resetRobinhoodLauncherPanel();
      notify(res.status === 'CLOSED_BY_USER' ? 'Robinhood login window was closed.' : `Login launcher: ${res.detail || res.status}`);
    }
  }, 1500);
}

async function robinhoodCancelLogin() {
  resetRobinhoodLauncherPanel();
  try {
    await api('/api/robinhood/cancel-login', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({}),
    });
  } catch {}
  notify('Robinhood login window cancelled.');
}



// The execution-control pill answers one question at a glance: can this app
// trade right now? It deliberately reports the *worst* of the two things it
// covers (core process alive, account selected) rather than the friendliest,
// and never renders a missing value as a benign one.
function renderExecutionControlPill() {
  const processState = state.coreProcessState || 'UNKNOWN';
  const accounts = state.accounts;
  const pill = $('#executionControlPill');
  if (!pill) return;

  // One control for two mutually exclusive actions. A running core can only
  // be stopped and a stopped one can only be started, so a pair of buttons
  // would always leave one of them a no-op the operator has to reason about.
  const toggle = $('#toggleCoreProcess');
  if (toggle) {
    const running = processState === 'RUNNING' || processState === 'STARTING';
    toggle.textContent = running ? 'STOP' : 'START';
    toggle.dataset.action = running ? 'stop' : 'start';
  }

  let label = processState;
  let tone = 'blocked';
  if (processState === 'RUNNING') {
    if (accounts?.available && accounts.selected) {
      const selected = (accounts.accounts || []).find((item) => item.accountNumber === accounts.selected);
      // A core pointed at an account the broker no longer permits (deactivated,
      // or removed from the live allowlist) is not "ready" -- say so here
      // rather than letting the green pill imply an order would go through.
      if (selected && !selected.selectable) {
        label = 'ACCOUNT NOT SELECTABLE';
      } else {
        label = 'READY';
        tone = 'ok';
      }
    } else if (accounts && !accounts.available) {
      label = accounts.reason === 'SIMULATED_MODE' ? 'SIMULATED' : 'NO ACCOUNT';
      if (accounts.reason === 'SIMULATED_MODE') tone = 'ok';
    }
  }
  pill.textContent = label;
  pill.className = `status-pill ${tone}`;
  const dot = $('#executionBarDot');
  if (dot) dot.className = `execution-bar-dot ${tone}`;
  const navDot = $('#navCoreDot');
  if (navDot) {
    navDot.className = `nav-core-dot ${processState === 'RUNNING' ? 'ok' : 'blocked'}`;
    navDot.title = `Execution core: ${processState.toLowerCase()}`;
  }
}

// Nav rail dots carry no decorative color -- only real, current state. The
// Diagnostics dot lights only when Readiness actually holds a BLOCK, so a
// colored dot on this console always means "look here", never "this is the
// diagnostics icon".
function renderNavSignals(blockedCount) {
  const dot = $('#navDotDiagnostics');
  if (!dot) return;
  dot.className = blockedCount > 0 ? 'nav-dot is-blocked' : 'nav-dot';
  dot.title = blockedCount > 0 ? `${blockedCount} readiness check(s) blocked` : '';
}

function renderAccounts(payload) {
  state.accounts = payload;
  const select = $('#accountSelect');
  const note = $('#accountNote');
  if (!select) return;
  clear(select);

  if (!payload?.available) {
    const reasons = {
      SIMULATED_MODE: 'The core is running in app-simulated mode, so no real Robinhood account is in use. Set QT_RH_SIMULATED=false in core/.env to trade a real account.',
      ROBIN_STOCKS_NOT_INSTALLED: 'The robin_stocks package is not installed in the core, so Robinhood accounts cannot be read.',
      NOT_AUTHENTICATED: 'No authenticated Robinhood session. Capture one from Settings → Robinhood Session.',
      ACCOUNT_READ_FAILED: 'Robinhood rejected the account read. The session may have expired -- capture a new one.',
      CORE_UNAVAILABLE: 'The execution core is not running.',
      CAPTURE_ONLY_MODE: 'QT_TRADING_MODE is capture_only; no broker account is used.',
    };
    appendOption(select, '', payload?.reason === 'SIMULATED_MODE' ? 'App-simulated (no real account)' : 'No accounts available');
    select.disabled = true;
    note.textContent = reasons[payload?.reason] || 'Account list is unavailable until the execution core is connected.';
    renderExecutionControlPill();
    return;
  }

  const accounts = payload.accounts || [];
  if (!accounts.length) {
    appendOption(select, '', 'No accounts returned by Robinhood');
    select.disabled = true;
    note.textContent = 'The session authenticated but Robinhood returned no accounts.';
    renderExecutionControlPill();
    return;
  }

  for (const account of accounts) {
    // Deactivated / non-allowlisted accounts are listed but disabled, so an
    // operator can see the account exists and why it cannot be used, instead
    // of wondering whether the app simply failed to find it.
    const suffix = account.deactivated
      ? ' — deactivated'
      : account.selectable ? '' : ' — not live-allowlisted';
    const label = `${account.accountNumber} · ${account.brokerageType} / ${account.accountType}${suffix}`;
    const option = element('option', label);
    option.value = account.accountNumber;
    option.selected = account.accountNumber === payload.selected;
    option.disabled = !account.selectable;
    select.append(option);
  }

  // Selecting an account is a core-level, restart-scoped decision
  // (QT_RH_ACCOUNT), never something the browser flips mid-session -- see
  // AGENTS.md on not automating account selection.
  select.disabled = true;
  const selected = accounts.find((item) => item.accountNumber === payload.selected);
  note.textContent = selected
    ? `Execution is pointed at ${selected.accountNumber} (${selected.brokerageType} / ${selected.accountType}). To trade a different account, set QT_RH_ACCOUNT and QT_RH_LIVE_ACCOUNT_ALLOWLIST in core/.env and restart the core.`
    : 'The core is not pointed at any of the accounts this session can see.';
  renderExecutionControlPill();
}

async function loadAccounts() {
  try {
    renderAccounts(await api('/api/robinhood/accounts'));
  } catch (error) {
    renderAccounts({ available: false, reason: error.code || 'CORE_UNAVAILABLE', accounts: [] });
  }
}

function renderCoreProcess(snapshot) {
  if (!snapshot) return;
  const pillLabel = { stopped: 'STOPPED', starting: 'STARTING', running: 'RUNNING', exited: 'EXITED' }[snapshot.state] || 'UNKNOWN';
  state.coreProcessState = pillLabel;
  // The pill reports whether the app can trade; this reports the process
  // itself. They are different facts (a RUNNING core with no selectable
  // account is not READY), so label it rather than showing a bare word.
  setText('#coreProcessState', `core ${pillLabel.toLowerCase()}`);
  renderExecutionControlPill();
  setText('#coreProcessPid', snapshot.pid);
  setText('#coreProcessStarted', snapshot.startedAt);
  const log = (snapshot.logTail || []).map((entry) => `[${entry.stream}] ${entry.line}`).join('\n');
  $('#coreProcessLog').textContent = log || (snapshot.managed ? '(no output yet)' : '(not managed by this app)');
  $('#coreProcessLog').scrollTop = $('#coreProcessLog').scrollHeight;
}

async function loadCoreProcess() {
  try {
    const snapshot = await api('/api/core/process');
    renderCoreProcess(snapshot);
  } catch (error) {
    notify(`${error.code ? `${error.code}: ` : ''}${error.message}`);
  }
}

async function coreProcessAction(action, button) {
  button.disabled = true;
  try {
    const result = await api(`/api/core/process/${action}`, { method: 'POST' });
    notify(result.message || 'Done.');
    renderCoreProcess(result.process);
    if (result.core) {
      state.runtime = { ...state.runtime, core: result.core };
      renderRuntime();
    }
  } catch (error) {
    notifyFailure(`CORE ${action.toUpperCase()}`, `${error.code ? `${error.code}: ` : ''}${error.message}`, { code: error.code });
  } finally {
    button.disabled = false;
  }
}

function requestCoreProcessAction(action, button) {
  const interruptsProtection = ['stop', 'restart'].includes(action)
    && state.activeTrades.length > 0;
  if (!interruptsProtection) {
    coreProcessAction(action, button);
    return;
  }
  state.pendingCoreProcessAction = { action, button };
  $('#coreProcessConfirmSummary').textContent = `${state.activeTrades.length} active position${state.activeTrades.length === 1 ? '' : 's'} detected. ${action === 'restart' ? 'Restarting briefly interrupts' : 'Stopping disables'} synthetic stop-loss supervision and active protection monitoring.`;
  $('#confirmCoreProcessAction').textContent = action === 'restart' ? 'RESTART CORE' : 'STOP CORE';
  $('#coreProcessConfirmDialog').showModal();
}

async function saveManagementDefaults() {
  if (!state.managementDefaults || !capability('management_defaults_write')) {
    notify('Trade-management defaults are unavailable. No policy was changed.');
    return;
  }
  const payload = {
    manualMode: $('#manualDefaultMode').value,
    tradingviewMode: $('#tradingviewDefaultMode').value,
    tradingviewOwnershipMode: $('#tradingviewDefaultMode').value,
    manualManagementProfileId: state.managementDefaults.manualManagementProfileId,
    tradingviewManagementProfileId: state.managementDefaults.tradingviewManagementProfileId,
    manualAutosend: $('#manualAutosend').checked,
  };
  try {
    await api('/api/management/defaults', { method: 'PUT', headers: { 'content-type': 'application/json' }, body: JSON.stringify(payload) });
    await api('/api/tradingview/ownership', { method: 'PUT', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ mode: payload.tradingviewOwnershipMode, managementProfileId: payload.tradingviewManagementProfileId }) });
    notify('Defaults saved for future intents only. Existing trade-management instructions were not changed.');
    await loadOperatorState();
  } catch (error) {
    notify(`${error.code ? `${error.code}: ` : ''}${error.message}`);
  }
}

document.addEventListener('click', (event) => {
  const button = event.target.closest('button');
  if (!button) return;
  if (button.dataset.correlation) selectAlert(button.dataset.correlation);
});

// ---------------------------------------------------------------------------
// Console navigation. Five pages behind a fixed rail, replacing the old single
// scroll plus an overloaded settings modal. Purely a view swap -- every panel
// keeps the same element ids, so all existing data wiring is untouched.
// ---------------------------------------------------------------------------
const PAGES = ['overview', 'positions', 'alerts', 'diagnostics', 'settings'];
const PAGE_TITLES = {
  overview: 'OVERVIEW',
  positions: 'POSITIONS',
  alerts: 'ALERTS',
  diagnostics: 'DIAGNOSTICS',
  settings: 'SETTINGS',
};

function showPage(page) {
  const target = PAGES.includes(page) ? page : 'overview';
  state.page = target;
  for (const name of PAGES) {
    const element_ = $(`#page-${name}`);
    if (element_) element_.hidden = name !== target;
  }
  for (const button of document.querySelectorAll('.nav-item')) {
    const active = button.dataset.page === target;
    button.classList.toggle('is-active', active);
    if (active) button.setAttribute('aria-current', 'page');
    else button.removeAttribute('aria-current');
  }
  setText('#pageTitle', PAGE_TITLES[target]);

  // Active Positions exists once in the DOM and moves to whichever page is
  // showing it; rendering it twice would duplicate every id bound above.
  const panel = $('#activeTradesPanel');
  if (panel) {
    const slot = target === 'positions' ? $('#activePositionsSlotPositions') : $('#activePositionsSlot');
    if (slot && panel.parentElement !== slot) slot.append(panel);
    panel.hidden = target !== 'overview' && target !== 'positions';
  }
  $('.console-content')?.scrollTo({ top: 0 });
}

function showSettingsTab(tab) {
  state.settingsTab = tab;
  for (const button of document.querySelectorAll('.settings-tab')) {
    button.classList.toggle('is-active', button.dataset.tab === tab);
  }
  for (const section of document.querySelectorAll('.settings-section')) {
    section.hidden = section.id !== `tab-${tab}`;
  }
}

document.addEventListener('click', (event) => {
  const navButton = event.target.closest('[data-page]');
  if (navButton) {
    showPage(navButton.dataset.page);
    return;
  }
  const tabButton = event.target.closest('.settings-tab');
  if (tabButton) showSettingsTab(tabButton.dataset.tab);
});
$('#refreshDashboard').addEventListener('click', async (event) => {
  event.target.disabled = true;
  try {
    await refresh({ force: true });
    notify('Dashboard and execution core status refreshed.');
  } finally {
    event.target.disabled = false;
  }
});
markDirtyOnInput('#profileCapitalPerTrade');
$('#clearOperatorErrors').addEventListener('click', () => {
  operatorErrors.length = 0;
  renderOperatorErrors();
});
// The toggle's action is whatever renderExecutionControlPill last decided the
// core's state makes available, so the click can never mean "start" while the
// button reads STOP.
$('#toggleCoreProcess').addEventListener('click', (event) => {
  requestCoreProcessAction(event.target.dataset.action === 'stop' ? 'stop' : 'start', event.target);
});
$('#restartCoreProcess').addEventListener('click', (event) => requestCoreProcessAction('restart', event.target));
$('#robinhoodLaunchLogin')?.addEventListener('click', (event) => robinhoodLaunchLogin(event.target));
$('#robinhoodCancelLogin')?.addEventListener('click', () => robinhoodCancelLogin());
$('#robinhoodLogout')?.addEventListener('click', (event) => robinhoodLogout(event.target));

const closeCoreProcessModal = () => {
  state.pendingCoreProcessAction = null;
  $('#coreProcessConfirmDialog').close();
};
$('#cancelCoreProcessAction').addEventListener('click', closeCoreProcessModal);
$('#closeCoreProcessDialog').addEventListener('click', closeCoreProcessModal);
$('#coreProcessConfirmDialog').addEventListener('click', (event) => {
  if (event.target === $('#coreProcessConfirmDialog')) closeCoreProcessModal();
});
$('#confirmCoreProcessAction').addEventListener('click', () => {
  const pending = state.pendingCoreProcessAction;
  closeCoreProcessModal();
  if (pending) coreProcessAction(pending.action, pending.button);
});

$('#flattenConfirmInput').addEventListener('input', (event) => {
  // Exact match, case-sensitive and untrimmed. The label says "Type FLATTEN";
  // accepting "flatten" or "  fLaTtEn  " made the friction decorative, and this
  // is the last gate before an irreversible market-hours sale of the whole
  // position.
  $('#confirmFlatten').disabled = event.target.value !== 'FLATTEN';
});
$('#cancelFlatten').addEventListener('click', () => {
  state.pendingFlatten = null;
  $('#flattenConfirmDialog').close();
});
$('#closeFlattenDialog').addEventListener('click', () => {
  state.pendingFlatten = null;
  $('#flattenConfirmDialog').close();
});
$('#flattenConfirmDialog').addEventListener('click', (event) => {
  if (event.target === $('#flattenConfirmDialog')) {
    state.pendingFlatten = null;
    $('#flattenConfirmDialog').close();
  }
});
$('#confirmFlatten').addEventListener('click', submitFlatten);

const closeDismissModal = () => {
  state.pendingDismiss = null;
  $('#dismissConfirmDialog').close();
};
$('#cancelDismiss').addEventListener('click', closeDismissModal);
$('#closeDismissDialog').addEventListener('click', closeDismissModal);
$('#dismissConfirmDialog').addEventListener('click', (event) => {
  if (event.target === $('#dismissConfirmDialog')) closeDismissModal();
});
$('#confirmDismiss').addEventListener('click', () => {
  const pending = state.pendingDismiss;
  if (!pending) { closeDismissModal(); return; }
  if (dismissAlerts(pending.alerts)) {
    renderAlerts();
    notify(pending.doneMessage);
  } else {
    notify('Dismissal could not be saved because local storage is unavailable. No alert record was changed.');
  }
  closeDismissModal();
});

const closePartialModal = () => {
  state.pendingPartialClose = null;
  const dialog = $('#partialCloseConfirmDialog');
  if (dialog && typeof dialog.close === 'function') dialog.close();
};

const cancelPartialBtn = $('#cancelPartialClose');
if (cancelPartialBtn) cancelPartialBtn.addEventListener('click', closePartialModal);
const closePartialBtn = $('#closePartialDialog');
if (closePartialBtn) closePartialBtn.addEventListener('click', closePartialModal);
const partialModal = $('#partialCloseConfirmDialog');
if (partialModal) {
  partialModal.addEventListener('click', (event) => {
    if (event.target === partialModal) closePartialModal();
  });
}
const confirmPartialBtn = $('#confirmPartialClose');
if (confirmPartialBtn) {
  confirmPartialBtn.addEventListener('click', async () => {
    const pending = state.pendingPartialClose;
    closePartialModal();
    if (pending?.trade && pending?.quantity) {
      await submitPartialClose(pending.trade, pending.quantity);
    }
  });
}

$('#copyEndpoint').addEventListener('click', async () => {
  try {
    await navigator.clipboard.writeText($('#webhookEndpoint').textContent);
    notify('Webhook endpoint copied. Expose only this path through a TLS edge.');
  } catch {
    notify('Clipboard access is unavailable. Copy the endpoint manually.');
  }
});
$('#refreshAlerts').addEventListener('click', refresh);
$('#refreshActiveTrades').addEventListener('click', loadOperatorState);
$('#profileSelect').addEventListener('change', async (event) => {
  state.activeProfileId = event.target.value || null;
  renderRuntime();
  renderProfiles();
  await activateProfile(state.activeProfileId);
});
$('#saveProfile').addEventListener('click', saveProfile);
$('#strategyProfileSelect').addEventListener('change', (event) => {
  state.strategyProfileEditingId = event.target.value || null;
  state.strategyProfileDirty = false;
  state.strategyProfileDeleteArmedUntil = 0;
  state.strategyProfileUserChoiceMade = true;
  $('#deleteStrategyProfile').textContent = 'DELETE';
  renderStrategyProfiles();
});
$('#newStrategyProfile').addEventListener('click', () => {
  state.strategyProfileEditingId = null;
  state.strategyProfileDirty = true;
  state.strategyProfileUserChoiceMade = true;
  state.strategyProfileDeleteArmedUntil = 0;
  $('#strategyProfileSelect').value = '';
  $('#deleteStrategyProfile').textContent = 'DELETE';
  writeStrategyProfileForm(STRATEGY_PROFILE_DEFAULTS);
  renderStrategyProfiles();
  $('#strategyId').focus();
});
$('#strategyProfileForm').addEventListener('input', () => {
  state.strategyProfileDirty = true;
  $('#strategyProfileSelect').disabled = true;
  $('#newStrategyProfile').disabled = true;
  $('#strategyProfileDirty').hidden = false;
  setText('#strategyProfileNote', 'Review the pending profile and save it before leaving this section.');
});
$('#strategyExpiryMode').addEventListener('change', updateStrategyExpiryField);
$('#strategyProfileForm').addEventListener('submit', saveStrategyProfile);
$('#deleteStrategyProfile').addEventListener('click', deleteStrategyProfile);
$('#manualStrikeSelection').addEventListener('change', renderManualDesk);
$('#manualTradeForm').addEventListener('submit', reviewManualTrade);
$('#manualTradeForm').addEventListener('input', () => renderTradePreview(null));
$('#submitManualTrade').addEventListener('click', submitReviewedTrade);
$('#saveManagementDefaults').addEventListener('click', saveManagementDefaults);
$('#saveStrikeSelection').addEventListener('click', (event) => saveStrikeSelection(event.target));
for (const radio of document.querySelectorAll('input[name="strikeMetricChoice"], input[name="strikeRankChoice"]')) {
  radio.addEventListener('change', () => {
    state.strikeSelectionDirty = true;
    updateStrikeMetricUI();
    setText('#strikeSelectionNote', 'Pending: click APPLY to switch to the selection above.');
  });
}
for (const input of [$('#strikeMaxSpreadDollars'), $('#strikeMaxSpreadPercent'), $('#strikeMaxPremiumDollars')]) {
  input?.addEventListener('input', () => {
    state.strikeSelectionDirty = true;
    setText('#strikeSelectionNote', 'Pending: click APPLY to switch to the selection above.');
  });
}
$('#toggleManualTrade').addEventListener('click', () => {
  state.manualDeskExpanded = !state.manualDeskExpanded;
  renderManualDesk();
  if (state.manualDeskExpanded) $('#manualSymbol').focus();
});
$('#refreshClosedTrades').addEventListener('click', loadOperatorState);
$('#clearResolvedAttention').addEventListener('click', async () => {
  const clearable = state.alerts.filter((alert) => isClearableAttention(alert)
    && !state.attentionAcknowledgements.has(attentionAcknowledgementKey(alert)));
  const addedKeys = clearable.map(attentionAcknowledgementKey);
  for (const key of addedKeys) state.attentionAcknowledgements.add(key);
  if (!saveAttentionAcknowledgements()) {
    for (const key of addedKeys) state.attentionAcknowledgements.delete(key);
    renderAlerts();
    notify('Notices could not be acknowledged because local storage is unavailable. No notice or trading record was changed.');
    return;
  }
  renderAlerts();
  notify(`Acknowledged ${clearable.length} historical notice${clearable.length === 1 ? '' : 's'} on this device. Alert history was not deleted; active risks remain visible.`);
});
$('#dismissReviewedRisks')?.addEventListener('click', () => {
  // Collect all current non-clearable active risks that are not yet dismissed.
  const mergedAll = [...state.alerts];
  const known = new Set(mergedAll.map((a) => a.correlationId));
  for (const a of state.attentionAlerts) { if (!known.has(a.correlationId)) mergedAll.push(a); }
  const attentionStates = ['BLOCKED', 'FAILED', 'EXPIRED', 'SUBMISSION_UNKNOWN'];
  const dismissible = mergedAll.filter((a) =>
    attentionStates.includes(a.status) && !isClearableAttention(a) && !isOperatorDismissed(a));
  if (!dismissible.length) return;
  openDismissConfirm(
    dismissible,
    `Hide ${dismissible.length} reviewed risk${dismissible.length === 1 ? '' : 's'} from Active Risks? They remain in Alert Activity history and will reappear if their status changes.`,
    `Dismissed ${dismissible.length} reviewed risk${dismissible.length === 1 ? '' : 's'}. They remain in Alert Activity history.`,
  );
});
$('#clearAlertFilters').addEventListener('click', () => {
  $('#alertStateFilter').value = 'ALL';
  $('#alertSymbolFilter').value = '';
  ensureTodayAlertDate();
  renderAlerts();
});
for (const selector of ['#alertStateFilter', '#alertSymbolFilter', '#alertDateFilter']) {
  $(selector).addEventListener(selector === '#alertSymbolFilter' ? 'input' : 'change', renderAlerts);
}

function selectActiveTrade(correlationId) {
  const trade = state.activeTrades.find((item) => item.correlationId === correlationId);
  if (!trade) return;
  state.selectedTradeCorrelationId = correlationId;
  renderActiveTrades();
  document.querySelector('.active-trades-panel')?.scrollIntoView({ behavior: 'smooth', block: 'start' });
  document.querySelector(`#activeTradeRows tr[data-trade-id="${CSS.escape(correlationId)}"]`)?.focus();
}
$('#activeTradeRows').addEventListener('click', (event) => {
  const row = event.target.closest('tr[data-trade-id]');
  if (!row) return;
  selectActiveTrade(row.dataset.tradeId || '');
});
$('#activeTradeRows').addEventListener('keydown', (event) => {
  if (!['Enter', ' '].includes(event.key)) return;
  // Only the row itself. Previously this matched the ancestor row even when
  // focus was on FLATTEN or PARTIAL CLOSE, and the preventDefault() below
  // suppressed the button's own Enter/Space activation -- leaving the two
  // destructive position controls reachable by mouse only (WCAG 2.1.1).
  if (event.target !== event.currentTarget && !event.target.matches('tr[data-trade-id]')) return;
  const row = event.target.closest('tr[data-trade-id]');
  if (!row) return;
  event.preventDefault();
  selectActiveTrade(row.dataset.tradeId || '');
});
document.addEventListener('click', (event) => {
  const attentionTrade = event.target.closest('button[data-trade-id]');
  if (attentionTrade?.dataset.tradeId) selectActiveTrade(attentionTrade.dataset.tradeId);
});

function setupEventStream() {
  if (typeof EventSource === 'undefined') return;
  try {
    const stream = new EventSource('/api/events/stream');
    stream.addEventListener('alert_received', () => refresh());
    stream.addEventListener('manual_trade_submitted', () => refresh());
    stream.addEventListener('close_trade_submitted', () => refresh());
    stream.addEventListener('core_state_changed', () => refresh());
    stream.addEventListener('queue_drained', () => refresh());
    stream.onerror = () => {
      // EventSource auto-reconnects; periodic refresh interval serves as fallback
    };
  } catch {}
}

loadAttentionAcknowledgements();
loadOperatorDismissals();
ensureTodayAlertDate();
showPage('overview');
showSettingsTab('profile');
renderRuntime();
renderAlerts();
refresh();
setupEventStream();
setInterval(refresh, 3_000);
