let snapshot = null;
let config = null;
let bootstrap = null;
let activeSignal = null;
let selectedSymbol = null;
let selectedRuleIdx = 0;
let selectedLegs = new Map();
let currentFilter = "all";
let userPickedFilter = false;
let currentSearch = "";
let previewSeq = 0;
let loadSeq = 0;
let armedCoverId = null;
let armedCoverTimer = null;

const esc = (v) =>
  String(v ?? "").replace(/[&<>"']/g, (ch) =>
    ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[ch])
  );

const fmtInr = (n, signed = false) => {
  const v = Number(n || 0);
  const sign = signed ? (v > 0 ? "+" : v < 0 ? "-" : "") : v < 0 ? "-" : "";
  return `${sign}\u20B9${Math.abs(v).toLocaleString("en-IN", { maximumFractionDigits: 0 })}`;
};

const fmtStrike = (k) => {
  const n = Number(k || 0);
  return Math.abs(n - Math.round(n)) < 0.01 ? Math.round(n).toString() : n.toFixed(1);
};

const fmtStepLabel = (step) => {
  const n = Number(step || 0);
  if (n === 0) return "ATM";
  return n > 0 ? `ATM + ${n}` : `ATM - ${Math.abs(n)}`;
};

function showToast(msg, tone = "pos") {
  const stack = document.getElementById("toastContainer");
  const el = document.createElement("div");
  el.className = `toast toast-${tone}`;
  el.textContent = msg;
  stack.appendChild(el);
  setTimeout(() => {
    el.style.opacity = "0";
    el.style.transition = "opacity 0.25s ease";
    setTimeout(() => el.remove(), 260);
  }, 4200);
}

const api = async (path, method = "GET", body = null) => {
  const headers = { "Content-Type": "application/json" };
  if (bootstrap?.desk_token) {
    headers["X-Desk-Token"] = bootstrap.desk_token;
  }
  const opts = { method, headers };
  if (body !== null) opts.body = JSON.stringify(body);
  const res = await fetch(path, opts);
  const txt = await res.text();
  let data = {};
  try {
    data = txt ? JSON.parse(txt) : {};
  } catch {
    data = {};
  }
  if (!res.ok) throw new Error(data.error || `Request failed (${res.status})`);
  return data;
};

function connectWs() {
  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  const ws = new WebSocket(`${proto}//${location.host}/ws`);
  ws.onmessage = (ev) => {
    try {
      snapshot = JSON.parse(ev.data);
      renderSnapshot();
    } catch {}
  };
  ws.onclose = () => setTimeout(connectWs, 1500);
}

function renderSnapshot() {
  if (!snapshot) return;
  document.getElementById("istClock").textContent = `${snapshot.ist_time} IST`;
  document.getElementById("phasePill").textContent =
    `Expiry ${snapshot.active_expiry} · ${snapshot.effective_dte} Days Left`;

  const dot = document.getElementById("feedDot");
  const st = snapshot.feed_status || {};
  dot.className = "status-dot " + (st.state === "connected" ? "ok" : st.state === "error" ? "bad" : "warn");
  document.getElementById("feedStatusText").textContent =
    st.state === "connected"
      ? "Kite Live"
      : st.state === "error"
      ? "Feed Error"
      : st.state === "connecting"
      ? "Connecting"
      : "Kite Offline";

  const kiteHdr = document.getElementById("kiteHeaderBtn");
  const kiteBadge = document.getElementById("kiteSessionBadge");
  const kiteUserLbl = document.getElementById("kiteUserLabel");
  if (snapshot.kite_logged_in) {
    const who = snapshot.kite_user_name || "Connected";
    const firstName = who.split(/\s+/)[0] || who;
    kiteHdr.textContent = `Kite · ${firstName}`;
    kiteHdr.title = `Signed in as ${who}`;
    kiteHdr.className = "btn btn-sm btn-pos-ghost";
    kiteBadge.textContent = "Signed in";
    kiteBadge.className = "tag-pill badge-pos";
    kiteUserLbl.textContent = `Signed in as ${who}`;
  } else {
    kiteHdr.textContent = "Sign in to Kite";
    kiteHdr.title = "Sign in with Zerodha Kite";
    kiteHdr.className = "btn btn-sm btn-accent";
    kiteBadge.textContent = "Not signed in";
    kiteBadge.className = "tag-pill badge-warn";
    kiteUserLbl.textContent = "Sign in needed for today's session";
  }

  const scrBtn = document.getElementById("screenerToggleBtn");
  scrBtn.textContent = snapshot.screener_active ? "Screener On" : "Screener Paused";
  scrBtn.className = "btn btn-sm btn-ghost btn-pause" + (snapshot.screener_active ? "" : " is-paused");

  // Pending Gap Alerts Strip
  const pending = snapshot.pending_signals || [];
  const alertBar = document.getElementById("signalAlertBar");
  if (pending.length > 0) {
    alertBar.classList.remove("hidden");
    document.getElementById("signalAlertText").textContent = `${pending.length} stock(s) crossed your gap %:`;
    document.getElementById("signalAlertChips").innerHTML = pending
      .map(
        (s) =>
          `<button type="button" class="btn btn-sm ${s.option_type === "CE" ? "btn-danger-ghost" : "btn-pos-ghost"} js-load-alert" data-symbol="${esc(s.symbol)}">${esc(s.symbol)} (${s.gap_pct >= 0 ? "+" : ""}${Number(s.gap_pct).toFixed(2)}% · ${s.option_type === "CE" ? "Sell Call" : "Sell Put"})</button>`
      )
      .join("");
  } else {
    alertBar.classList.add("hidden");
    document.getElementById("signalAlertChips").innerHTML = "";
  }

  if (snapshot.nfo_stock_count > 0) {
    document.getElementById("nfoMasterMeta").textContent =
      `${snapshot.nfo_stock_count} NSE F&O stocks synced · ${snapshot.nfo_synced_at}`;
  }

  // Show/hide Skip Alert button based on whether activeSignal is a pending alert
  if (activeSignal) {
    const isPending = pending.some((s) => s.symbol === activeSignal.symbol);
    document.getElementById("mDismissBtn").classList.toggle("hidden", !isPending);
  }

  // Screener Panes: Positive Gaps (Opened Up -> Sell PUT) and Negative Gaps (Opened Down -> Sell CALL)
  const allRows = snapshot.scanner || [];
  const activeRule = snapshot.active_dte_rule;
  const reqDown = activeRule ? Number(activeRule.gap_down_pct || 2) : 2;
  const reqUp = activeRule ? Number(activeRule.gap_up_pct || 2) : 2;
  const triggeredRows = allRows.filter((row) => Boolean(row.signal_side || row.pending_signal_id));

  document.getElementById("pillReady").textContent = `2%+ (${triggeredRows.length})`;
  document.getElementById("pillAll").textContent = `All F&O (${allRows.length})`;
  document.getElementById("scannerMandateSub").textContent =
    triggeredRows.length > 0
      ? `${triggeredRows.length} of ${allRows.length} stocks crossed ${reqDown}%/${reqUp}% mandate`
      : `0 of ${allRows.length} crossed ${reqDown}%/${reqUp}% yet — showing all F&O`;

  if (!userPickedFilter) {
    const autoTarget = triggeredRows.length > 0 ? "ready" : "all";
    if (currentFilter !== autoTarget) {
      currentFilter = autoTarget;
      document.querySelectorAll("#scannerFilters .pill-btn").forEach((b) => {
        b.classList.toggle("active", b.dataset.filter === currentFilter);
      });
    }
  }

  const q = currentSearch.trim().toUpperCase();
  const baseRows = allRows.filter((row) => (!q || row.symbol.toUpperCase().includes(q)));

  const posRows = baseRows
    .filter((row) =>
      currentFilter === "ready"
        ? row.gap_pct >= reqUp && Boolean(row.signal_side === "PE" || row.pending_signal_id)
        : row.gap_pct >= 0
    )
    .sort((a, b) => b.gap_pct - a.gap_pct || a.symbol.localeCompare(b.symbol));

  const negRows = baseRows
    .filter((row) =>
      currentFilter === "ready"
        ? row.gap_pct <= -reqDown && Boolean(row.signal_side === "CE" || row.pending_signal_id)
        : row.gap_pct < 0
    )
    .sort((a, b) => a.gap_pct - b.gap_pct || a.symbol.localeCompare(b.symbol));

  const totalShown = posRows.length + negRows.length;
  document.getElementById("scannerCount").textContent =
    totalShown === allRows.length
      ? `(${allRows.length})`
      : `(${totalShown} of ${allRows.length})`;
  document.getElementById("posPaneCount").textContent = `${posRows.length} stock${posRows.length === 1 ? "" : "s"}`;
  document.getElementById("negPaneCount").textContent = `${negRows.length} stock${negRows.length === 1 ? "" : "s"}`;

  const compactContract = (row) => {
    const c = String(row.preview_contract || "—");
    if (c === "—") return "—";
    const m = c.match(/(\d+(?:\.\d+)?)(CE|PE)$/);
    return m ? `${m[1]} ${m[2]}` : c;
  };

  const renderScannerRow = (row) => {
    const gapCls = row.gap_pct >= 0 ? "pos" : "neg";
    const isSel = selectedSymbol === row.symbol ? "selected-row" : "";
    const statusFlag =
      row.status === "Trade Open"
        ? `<span class="inline-flag inline-flag-open" title="Open trade">Open</span>`
        : row.ignored_today
        ? `<span class="inline-flag inline-flag-skip" title="Skipped today">Skipped</span>`
        : "";
    return `<tr class="clickable ${isSel}" data-symbol="${esc(row.symbol)}" title="${esc(row.status)}">
      <td><strong>${esc(row.symbol)}</strong>${statusFlag}</td>
      <td class="num muted">${Number(row.prev_close).toFixed(1)}</td>
      <td class="num muted">${Number(row.open).toFixed(1)}</td>
      <td class="num">${Number(row.ltp).toFixed(1)}</td>
      <td class="num ${gapCls}">${row.gap_pct > 0 ? "+" : ""}${Number(row.gap_pct).toFixed(2)}%</td>
      <td class="mono muted" title="${esc(row.preview_contract)}">${esc(compactContract(row))}</td>
      <td class="num">
        <button type="button" class="btn btn-sm btn-ghost js-ignore" data-symbol="${esc(row.symbol)}">${row.ignored_today ? "Show" : "Skip"}</button>
      </td>
    </tr>`;
  };

  const emptyRowHtml = (msg) =>
    `<tr><td colspan="7" class="muted" style="text-align:center;padding:14px 8px;">${esc(msg)}</td></tr>`;

  document.getElementById("scannerPosBody").innerHTML =
    posRows.length > 0
      ? posRows.map(renderScannerRow).join("")
      : emptyRowHtml(`No stocks opened up >= ${reqUp}%`);
  document.getElementById("scannerNegBody").innerHTML =
    negRows.length > 0
      ? negRows.map(renderScannerRow).join("")
      : emptyRowHtml(`No stocks opened down >= ${reqDown}%`);

  // Open Sold Trades
  const openPos = snapshot.open_positions || [];
  document.getElementById("positionsCount").textContent = `(${openPos.length})`;
  const posBody = document.getElementById("positionsBody");
  const posEmpty = document.getElementById("openPositionsEmpty");
  const posWrap = document.getElementById("openPositionsTableWrap");
  const flatBtn = document.getElementById("flattenAllBtn");
  if (openPos.length === 0) {
    posEmpty.classList.remove("hidden");
    posWrap.classList.add("hidden");
    flatBtn.classList.add("hidden");
    posBody.innerHTML = "";
  } else {
    posEmpty.classList.add("hidden");
    posWrap.classList.remove("hidden");
    flatBtn.classList.remove("hidden");
    posBody.innerHTML = openPos
      .map((p) => {
        const pnlCls = p.unrealized_pnl >= 0 ? "pos" : "neg";
        const alertBadge = p.alert_status
          ? `<span class="badge badge-neg">${esc(p.alert_status)}</span>`
          : `<span class="badge badge-neutral">Normal</span>`;
        const priceNote = p.ltp_source === "Live Kite" ? "" : ` <span class="muted">(Est)</span>`;
        const isPendingClose = String(p.order_status || "").startsWith("Close Open");
        const isArmed = armedCoverId === p.id;
        const actionBtn = isPendingClose
          ? `<button type="button" class="btn btn-sm btn-ghost" disabled title="Buy order open on Kite — click Sync from Kite once filled">Pending</button>`
          : isArmed
          ? `<button type="button" class="btn btn-sm btn-danger-solid js-cover" data-pos-id="${esc(p.id)}">Confirm?</button>`
          : `<button type="button" class="btn btn-sm btn-danger-ghost js-cover" data-pos-id="${esc(p.id)}">Close</button>`;
        return `<tr>
          <td><strong class="mono">${esc(p.contract_symbol)}</strong> <span class="badge badge-neutral">${p.dte_at_entry}d</span></td>
          <td class="mono muted">${esc(p.order_id || "—")} · ${esc(p.order_status)}</td>
          <td class="num">${p.lots} (${p.quantity})</td>
          <td class="num">\u20B9${Number(p.entry_price).toFixed(2)}</td>
          <td class="num">\u20B9${Number(p.ltp).toFixed(2)}${priceNote}</td>
          <td class="num">\u20B9${Number(p.sl_price).toFixed(1)} / \u20B9${Number(p.target_price).toFixed(1)}</td>
          <td>${alertBadge}</td>
          <td class="num ${pnlCls}">${fmtInr(p.unrealized_pnl, true)}</td>
          <td class="num">${actionBtn}</td>
        </tr>`;
      })
      .join("");
  }

  // Closed Trades & Log
  const closed = snapshot.completed_trades || [];
  document.getElementById("tradesCount").textContent = `(${closed.length})`;
  document.getElementById("tradesBody").innerHTML = closed
    .map((t) => {
      const cls = t.realized_pnl >= 0 ? "pos" : "neg";
      return `<tr>
        <td class="mono">${esc(t.closed_at)}</td>
        <td class="mono">${esc(t.contract_symbol)}</td>
        <td class="num">${t.quantity}</td>
        <td class="num">\u20B9${Number(t.entry_price).toFixed(2)}</td>
        <td class="num">\u20B9${Number(t.exit_price).toFixed(2)}</td>
        <td class="num ${cls}">${fmtInr(t.realized_pnl, true)}</td>
      </tr>`;
    })
    .join("");

  document.getElementById("logsList").innerHTML = (snapshot.logs || [])
    .map(
      (l) =>
        `<div class="log-row"><span class="muted">[${esc(l.timestamp)}]</span> <strong>${esc(l.level)}</strong> ${esc(l.message)}</div>`
    )
    .join("");

  // Auto-load initial stock grid on first snapshot
  if (!selectedSymbol && (snapshot.scanner || []).length > 0) {
    const firstTriggered =
      pending[0]?.symbol ||
      snapshot.scanner.find((r) => r.signal_side)?.symbol ||
      snapshot.scanner[0].symbol;
    if (firstTriggered) {
      selectScannerSymbol(firstTriggered);
    }
  }
}

// Inline DTE Rules Strip
function buildSignedStepOptions(selectedVal, side) {
  const opts = [];
  for (let s = 10; s >= -10; s--) {
    let hint = "";
    if (s === 0) hint = " (Nearest)";
    else if ((side === "CE" && s > 0) || (side === "PE" && s < 0)) hint = " (Safer)";
    else hint = " (Closer)";
    opts.push(`<option value="${s}" ${Number(selectedVal) === s ? "selected" : ""}>${fmtStepLabel(s)}${hint}</option>`);
  }
  return opts.join("");
}

function renderInlineRulesBar() {
  if (!config?.strategy?.dte_rules?.length) return;
  const rules = config.strategy.dte_rules;
  if (selectedRuleIdx >= rules.length) selectedRuleIdx = 0;

  const activeId = snapshot?.active_dte_rule?.id;
  document.getElementById("dteRulePills").innerHTML = rules
    .map((r, i) => {
      const activeCls = i === selectedRuleIdx ? "active" : "";
      const liveCls = r.id === activeId ? "is-live-rule" : "";
      return `<button type="button" class="pill-btn ${activeCls} ${liveCls}" data-rule-idx="${i}">${r.min_dte}-${r.max_dte}d</button>`;
    })
    .join("");

  const r = rules[selectedRuleIdx];
  const callStep = r.call_offset_steps ?? r.strike_offset_steps ?? 0;
  const putStep = r.put_offset_steps ?? -(r.strike_offset_steps ?? 0);
  const gridRange = r.grid_max_steps || 10;

  document.getElementById("ruleMinDte").value = r.min_dte;
  document.getElementById("ruleMaxDte").value = r.max_dte;
  document.getElementById("ruleGapDown").value = r.gap_down_pct;
  document.getElementById("ruleGapUp").value = r.gap_up_pct;
  document.getElementById("ruleCallOffset").innerHTML = buildSignedStepOptions(callStep, "CE");
  document.getElementById("rulePutOffset").innerHTML = buildSignedStepOptions(putStep, "PE");
  document.getElementById("ruleGridRange").innerHTML = Array.from({ length: 10 }, (_, idx) => {
    const n = idx + 1;
    return `<option value="${n}" ${gridRange === n ? "selected" : ""}>±${n} Strikes</option>`;
  }).join("");
  document.getElementById("ruleSlPct").value = r.stop_loss_pct;
  document.getElementById("ruleTgtPct").value = r.target_pct;
  document.getElementById("ruleAutoRoll").checked = Boolean(r.auto_roll_next_expiry);
  document.getElementById("delDteRuleBtn").disabled = rules.length <= 1;

  const summaryEl = document.getElementById("rulesSummaryText");
  if (summaryEl) {
    const gapTxt = r.gap_down_pct === r.gap_up_pct ? `≥${r.gap_down_pct}%` : `-${r.gap_down_pct}% / +${r.gap_up_pct}%`;
    summaryEl.textContent = `Gap ${gapTxt} · Call ${fmtStepLabel(callStep)} · Put ${fmtStepLabel(putStep)} · ±${gridRange} · SL ${r.stop_loss_pct}% / Tgt ${r.target_pct}%`;
  }
}

document.getElementById("dteRulePills").addEventListener("click", (e) => {
  const btn = e.target.closest("[data-rule-idx]");
  if (!btn) return;
  selectedRuleIdx = Number(btn.dataset.ruleIdx);
  renderInlineRulesBar();
});

[
  ["ruleMinDte", "min_dte", false],
  ["ruleMaxDte", "max_dte", false],
  ["ruleGapDown", "gap_down_pct", false],
  ["ruleGapUp", "gap_up_pct", false],
  ["ruleCallOffset", "call_offset_steps", false],
  ["rulePutOffset", "put_offset_steps", false],
  ["ruleGridRange", "grid_max_steps", false],
  ["ruleSlPct", "stop_loss_pct", false],
  ["ruleTgtPct", "target_pct", false],
  ["ruleAutoRoll", "auto_roll_next_expiry", true],
].forEach(([elId, field, isChk]) => {
  document.getElementById(elId).addEventListener("change", (e) => {
    const rule = config?.strategy?.dte_rules?.[selectedRuleIdx];
    if (!rule) return;
    rule[field] = isChk ? e.target.checked : Number(e.target.value);
    if (field === "call_offset_steps") {
      rule.strike_offset_steps = Number(e.target.value);
    }
    if (field === "min_dte" || field === "max_dte") {
      rule.name = `Window (${rule.min_dte}-${rule.max_dte} Days Left)`;
      renderInlineRulesBar();
    }
  });
});

document.getElementById("addDteRuleBtn").onclick = () => {
  if (!config?.strategy?.dte_rules) return;
  config.strategy.dte_rules.push({
    id: `rule_${Date.now()}`,
    name: "New Window (0-5 Days Left)",
    min_dte: 0,
    max_dte: 5,
    enabled: true,
    block_new_entries: false,
    auto_roll_next_expiry: false,
    gap_down_pct: 2.0,
    gap_up_pct: 2.0,
    strike_offset_steps: 0,
    call_offset_steps: 0,
    put_offset_steps: 0,
    grid_max_steps: 10,
    stop_loss_pct: 35,
    target_pct: 60,
    trailing_sl_enabled: true,
    tsl_activate_pct: 25,
    tsl_trail_pct: 12,
  });
  selectedRuleIdx = config.strategy.dte_rules.length - 1;
  renderInlineRulesBar();
};

document.getElementById("delDteRuleBtn").onclick = () => {
  if (!config?.strategy?.dte_rules || config.strategy.dte_rules.length <= 1) return;
  config.strategy.dte_rules.splice(selectedRuleIdx, 1);
  selectedRuleIdx = Math.max(0, selectedRuleIdx - 1);
  renderInlineRulesBar();
};

// Strike Grid & Order Logic (Always Visible Right Pane)
function setConfirmStep(step2) {
  document.getElementById("mFinalReviewBox").classList.toggle("hidden", !step2);
  document.getElementById("mStep1Actions").classList.toggle("hidden", step2);
  document.getElementById("mStep2Actions").classList.toggle("hidden", !step2);
}

function getGridRows(sig) {
  return Array.isArray(sig?.strike_grid) ? sig.strike_grid : [];
}

function makeLegFromRow(row, defaultLots) {
  return {
    step: row.step,
    label: row.label,
    strike: row.strike,
    contract_symbol: row.contract_symbol,
    lots: Math.max(1, Number(defaultLots) || 1),
    limitPrice: Number(row.premium || 0),
    customPrice: false,
  };
}

function resetSelectionToStep(sig, targetStep) {
  const rows = getGridRows(sig);
  const picked =
    rows.find((r) => r.step === targetStep) ||
    rows.find((r) => Math.abs(r.strike - sig.strike) < 0.05) ||
    rows.find((r) => r.is_recommended) ||
    rows[0];
  selectedLegs.clear();
  if (picked) {
    const defLots = Math.max(1, Number(document.getElementById("mLotsInput").value) || 1);
    selectedLegs.set(picked.step, makeLegFromRow(picked, defLots));
  }
}

function syncSelectionWithGrid(sig) {
  const rows = getGridRows(sig);
  const byStep = new Map(rows.map((r) => [r.step, r]));
  if (selectedLegs.size === 0) {
    resetSelectionToStep(sig, sig.strike_offset_steps);
    return;
  }
  const updated = new Map();
  for (const [step, leg] of selectedLegs.entries()) {
    const row = byStep.get(step);
    if (!row) continue;
    updated.set(step, {
      ...leg,
      label: row.label,
      strike: row.strike,
      contract_symbol: row.contract_symbol,
      limitPrice: leg.customPrice ? leg.limitPrice : Number(row.premium || 0),
    });
  }
  selectedLegs = updated;
  if (selectedLegs.size === 0) {
    resetSelectionToStep(sig, sig.strike_offset_steps);
  }
}

function getOrderedSelectedLegs() {
  return Array.from(selectedLegs.values()).sort((a, b) => a.step - b.step);
}

function renderGridRowHtml(row, sig) {
  const checked = selectedLegs.has(row.step);
  const cls = [
    "clickable",
    row.step === 0 ? "is-atm" : "",
    row.is_recommended ? "is-rec" : "",
    checked ? "is-checked" : "",
  ]
    .filter(Boolean)
    .join(" ");
  const mCls = row.moneyness === "OTM" ? "is-otm" : row.moneyness === "ITM" ? "is-itm" : "";
  const mLabel = row.moneyness === "ATM" ? "" : `<span class="m-hint ${mCls}">${esc(row.moneyness)}</span>`;
  const recDot = row.is_recommended ? `<span class="rec-dot" title="DTE rule default"></span>` : "";
  const bidAskTitle =
    row.bid_price != null && row.ask_price != null
      ? `Bid ₹${Number(row.bid_price).toFixed(2)} / Ask ₹${Number(row.ask_price).toFixed(2)}`
      : row.price_source;
  return `<tr class="${cls}" data-step="${row.step}" title="${esc(row.contract_symbol)} · ${esc(bidAskTitle)}">
    <td><input type="checkbox" class="js-grid-chk" data-step="${row.step}" ${checked ? "checked" : ""} aria-label="Select ${esc(row.label)}" /></td>
    <td><span class="step-tag">${esc(row.label)}</span>${mLabel}${recDot}</td>
    <td><strong class="mono">${fmtStrike(row.strike)} ${esc(sig.option_type)}</strong></td>
    <td class="num mono">\u20B9${Number(row.premium).toFixed(2)}</td>
    <td class="num mono">${fmtInr(row.credit_per_lot_inr)}</td>
    <td class="num mono muted">\u20B9${Number(row.breakeven).toFixed(1)}</td>
  </tr>`;
}

function renderStrikeGrid(sig) {
  const rows = getGridRows(sig);
  const maxStep = rows.reduce((m, r) => Math.max(m, Math.abs(r.step)), 0) || 10;
  const optWord = sig.option_type === "CE" ? "Call" : "Put";
  document.getElementById("mGridHeading").textContent = `${sig.symbol} ${optWord} grid (ATM ±${maxStep})`;
  const leftHead = document.getElementById("mLeftColTitle");
  const rightHead = document.getElementById("mRightColTitle");
  if (sig.option_type === "CE") {
    leftHead.textContent = `ATM to +${maxStep} Call · Safer (OTM)`;
    rightHead.textContent = `ATM to -${maxStep} Call · Closer (ITM)`;
    leftHead.className = "strike-col-head is-safer";
    rightHead.className = "strike-col-head is-closer";
  } else {
    leftHead.textContent = `ATM to +${maxStep} Put · Closer (ITM)`;
    rightHead.textContent = `ATM to -${maxStep} Put · Safer (OTM)`;
    leftHead.className = "strike-col-head is-closer";
    rightHead.className = "strike-col-head is-safer";
  }

  const leftRows = rows.filter((r) => r.step >= 0).sort((a, b) => a.step - b.step);
  const rightRows = rows.filter((r) => r.step <= 0).sort((a, b) => b.step - a.step);

  document.getElementById("mGridLeftBody").innerHTML = leftRows.map((r) => renderGridRowHtml(r, sig)).join("");
  document.getElementById("mGridRightBody").innerHTML = rightRows.map((r) => renderGridRowHtml(r, sig)).join("");
}

function syncSideToggleUI(optType) {
  document.querySelectorAll("#mSideToggle .side-btn").forEach((b) => {
    b.classList.remove("active-ce", "active-pe");
    if (b.dataset.side === optType) {
      b.classList.add(optType === "CE" ? "active-ce" : "active-pe");
    }
  });
}

function applySignalToDesk(sig, keepUserEdits = false) {
  activeSignal = sig;
  selectedSymbol = sig.symbol;
  syncSideToggleUI(sig.option_type);

  document.getElementById("gridTitle").textContent = sig.symbol;
  document.getElementById("gridSub").textContent =
    `Spot \u20B9${Number(sig.spot).toFixed(2)} · Expiry ${sig.expiry_date} (${sig.dte}d left)`;

  const trigBadge = document.getElementById("gridTriggerBadge");
  if (Math.abs(sig.gap_pct) > 0.01) {
    trigBadge.textContent =
      sig.gap_pct < 0
        ? `${Number(sig.gap_pct).toFixed(2)}% down`
        : `+${Number(sig.gap_pct).toFixed(2)}% up`;
    trigBadge.className = `tag-pill mono ${sig.gap_pct < 0 ? "badge-neg" : "badge-pos"}`;
  } else {
    trigBadge.className = "tag-pill hidden";
  }

  const badge = document.getElementById("gridPriceBadge");
  if (sig.price_source === "Live Kite Quote") {
    badge.textContent = "Live Kite";
    badge.className = "price-src-tag is-live";
  } else if (sig.price_source === "Your Price") {
    badge.textContent = "Custom limit";
    badge.className = "price-src-tag";
  } else {
    badge.textContent = "Estimated";
    badge.className = "price-src-tag is-warn";
  }

  const isPending = (snapshot?.pending_signals || []).some((s) => s.symbol === sig.symbol);
  document.getElementById("mDismissBtn").classList.toggle("hidden", !isPending);

  document.getElementById("mLotSize").textContent = sig.lot_size;
  if (!keepUserEdits) {
    document.getElementById("mLotsInput").value = "1";
    document.getElementById("mOrderType").value = sig.order_type || "limit";
    document.getElementById("mProductType").value = sig.product_type || "MIS";
    document.getElementById("mSlPct").value = String(sig.suggested_sl_pct);
    document.getElementById("mTgtPct").value = String(sig.suggested_target_pct);
    resetSelectionToStep(sig, sig.strike_offset_steps);
  } else {
    syncSelectionWithGrid(sig);
  }

  const bidAskHint =
    sig.bid_price != null && sig.ask_price != null
      ? `Bid \u20B9${Number(sig.bid_price).toFixed(2)} / Ask \u20B9${Number(sig.ask_price).toFixed(2)}`
      : snapshot?.kite_logged_in
      ? "Kite Live"
      : "Estimated";
  document.getElementById("mBidAskHint").textContent = bidAskHint;
  document.getElementById("mMarginLabel").textContent =
    sig.margin_source === "Live Kite Margin" ? "Live Kite Margin" : "Margin Needed (Est)";
  document.getElementById("mLimitPrice").disabled =
    document.getElementById("mOrderType").value === "market";

  renderStrikeGrid(sig);
  renderDeskImpact(sig);
}

function renderDeskImpact(sig) {
  const legs = getOrderedSelectedLegs();
  const count = legs.length;
  const countBadge = document.getElementById("mSelectedCountBadge");
  countBadge.textContent =
    count === 0
      ? "0 selected"
      : count === 1
      ? `1 strike · ${legs[0].label}`
      : `${count} strikes (basket)`;
  countBadge.className = `selected-count mono${count > 1 ? " has-basket" : ""}`;

  const slPct = Math.max(5, Number(document.getElementById("mSlPct").value) || sig.suggested_sl_pct);
  const tgtPct = Math.max(5, Math.min(98, Number(document.getElementById("mTgtPct").value) || sig.suggested_target_pct));
  const isMarket = document.getElementById("mOrderType").value === "market";

  const singleBar = document.getElementById("mSingleEditBar");
  const basketWrap = document.getElementById("mBasketWrap");
  const reviewBtn = document.getElementById("mReviewBtn");
  const confirmBtn = document.getElementById("mConfirmBtn");

  if (count === 0) {
    singleBar.classList.remove("hidden");
    basketWrap.classList.add("hidden");
    document.getElementById("mContractPreview").textContent = "Select a strike from the grid above";
    document.getElementById("mCalcMargin").textContent = "--";
    document.getElementById("mCalcCredit").textContent = "--";
    document.getElementById("mBreakeven").textContent = "--";
    reviewBtn.disabled = true;
    reviewBtn.textContent = "Select a Strike";
    return;
  }

  reviewBtn.disabled = false;
  if (count === 1) {
    const leg = legs[0];
    singleBar.classList.remove("hidden");
    basketWrap.classList.add("hidden");
    const lots = Math.max(1, Number(document.getElementById("mLotsInput").value) || leg.lots || 1);
    leg.lots = lots;
    const priceInput = document.getElementById("mLimitPrice");
    if (!leg.customPrice) {
      priceInput.value = Number(leg.limitPrice || sig.entry_premium).toFixed(2);
    }
    const price = Math.max(0.05, Number(priceInput.value) || leg.limitPrice || sig.entry_premium);
    const qty = lots * sig.lot_size;
    const marginReq = sig.margin_per_lot * lots;
    const credit = price * qty;
    const be = sig.option_type === "CE" ? leg.strike + price : Math.max(0, leg.strike - price);

    document.getElementById("mContractPreview").textContent = `${leg.label} · ${leg.contract_symbol}`;
    document.getElementById("mBreakeven").textContent = `\u20B9${be.toFixed(1)}`;
    document.getElementById("mCalcMargin").textContent = fmtInr(marginReq);
    document.getElementById("mCalcCredit").textContent = fmtInr(credit);
    reviewBtn.textContent = "Review Live Order";
    confirmBtn.textContent = "Yes, Send Order to Kite";
    return;
  }

  singleBar.classList.add("hidden");
  basketWrap.classList.remove("hidden");
  document.getElementById("mBasketCount").textContent = String(count);

  let totalMargin = 0;
  let totalCredit = 0;
  const bes = [];

  document.getElementById("mBasketBody").innerHTML = legs
    .map((leg) => {
      const lots = Math.max(1, Number(leg.lots) || 1);
      const px = Math.max(0.05, Number(leg.limitPrice) || 0.5);
      const qty = lots * sig.lot_size;
      const legMargin = sig.margin_per_lot * lots;
      const legCredit = px * qty;
      const slPx = px * (1 + slPct / 100);
      const tgtPx = Math.max(0.5, px * (1 - tgtPct / 100));
      const be = sig.option_type === "CE" ? leg.strike + px : Math.max(0, leg.strike - px);

      totalMargin += legMargin;
      totalCredit += legCredit;
      bes.push(`\u20B9${be.toFixed(0)}`);

      return `<tr>
        <td><span class="step-tag">${esc(leg.label)}</span> <span class="mono">${esc(leg.contract_symbol)}</span></td>
        <td class="num"><input type="number" min="1" step="1" class="ctrl-input basket-input js-leg-lots" data-step="${leg.step}" value="${lots}" /></td>
        <td class="num"><input type="number" min="0.05" step="0.05" class="ctrl-input basket-input js-leg-px" data-step="${leg.step}" value="${px.toFixed(2)}" ${isMarket ? "disabled" : ""} /></td>
        <td class="num mono">\u20B9${slPx.toFixed(1)} / \u20B9${tgtPx.toFixed(1)}</td>
        <td class="num pos">${fmtInr(legCredit)}</td>
        <td class="num"><button type="button" class="btn btn-sm js-leg-rm" data-step="${leg.step}" title="Remove">&times;</button></td>
      </tr>`;
    })
    .join("");

  document.getElementById("mCalcMargin").textContent = fmtInr(totalMargin);
  document.getElementById("mCalcCredit").textContent = fmtInr(totalCredit);
  document.getElementById("mBreakeven").textContent =
    bes.length <= 2 ? bes.join(" / ") : `${bes[0]} .. ${bes[bes.length - 1]}`;
  reviewBtn.textContent = `Review ${count} Live Orders`;
  confirmBtn.textContent = `Yes, Send ${count} Orders to Kite`;
}

async function selectScannerSymbol(symbol, optionType = null) {
  const seq = ++loadSeq;
  selectedSymbol = symbol;
  renderSnapshot();
  document.getElementById("mOrderError").classList.add("hidden");
  setConfirmStep(false);
  selectedLegs.clear();
  try {
    const res = await api("/api/signals/manual", "POST", {
      symbol,
      option_type: optionType,
      inspect_only: true,
    });
    if (seq !== loadSeq || !res.signal) return;
    applySignalToDesk(res.signal, false);
  } catch (err) {
    showToast(`Could not load strike grid: ${err.message}`, "neg");
  }
}

async function requestBackendPreview(priceEdited = false, clearStrikeForSideSwitch = false) {
  if (!activeSignal) return;
  const seq = ++previewSeq;
  const sideBtn = document.querySelector("#mSideToggle .side-btn.active-ce, #mSideToggle .side-btn.active-pe");
  const optType = sideBtn ? sideBtn.dataset.side : activeSignal.option_type;
  const legs = getOrderedSelectedLegs();
  const primaryLeg = legs[0];
  const strike = clearStrikeForSideSwitch ? null : (primaryLeg ? primaryLeg.strike : activeSignal.strike);
  const lots = Math.max(1, Number(document.getElementById("mLotsInput").value) || 1);
  const slPct = Number(document.getElementById("mSlPct").value) || 35;
  const tgtPct = Number(document.getElementById("mTgtPct").value) || 60;
  const orderType = document.getElementById("mOrderType").value;
  const productType = document.getElementById("mProductType").value;
  const manualPrice = priceEdited ? Number(document.getElementById("mLimitPrice").value) || null : null;

  try {
    const res = await api("/api/signals/preview", "POST", {
      signal_id: activeSignal.id,
      option_type: optType,
      strike,
      lots,
      sl_pct: slPct,
      target_pct: tgtPct,
      order_type: orderType,
      product_type: productType,
      manual_price: manualPrice,
    });
    if (seq !== previewSeq || !res.signal) return;
    res.signal.id = activeSignal.id;
    applySignalToDesk(res.signal, true);
  } catch {
    renderDeskImpact(activeSignal);
  }
}

function handleGridToggleStep(step, viaCheckbox) {
  if (!activeSignal) return;
  const row = getGridRows(activeSignal).find((r) => r.step === step);
  if (!row) return;
  const defLots = Math.max(1, Number(document.getElementById("mLotsInput").value) || 1);

  if (viaCheckbox) {
    if (selectedLegs.has(step)) {
      selectedLegs.delete(step);
    } else {
      selectedLegs.set(step, makeLegFromRow(row, defLots));
    }
  } else if (selectedLegs.size <= 1) {
    selectedLegs.clear();
    selectedLegs.set(step, makeLegFromRow(row, defLots));
  } else if (selectedLegs.has(step)) {
    selectedLegs.delete(step);
  } else {
    selectedLegs.set(step, makeLegFromRow(row, defLots));
  }

  setConfirmStep(false);
  if (selectedLegs.size === 1) {
    const single = getOrderedSelectedLegs()[0];
    const singleRow = getGridRows(activeSignal).find((r) => r.step === single.step);
    if (singleRow) {
      activeSignal.strike = singleRow.strike;
      activeSignal.strike_offset_steps = singleRow.step;
      activeSignal.contract_symbol = singleRow.contract_symbol;
      activeSignal.entry_premium = singleRow.premium;
      activeSignal.bid_price = singleRow.bid_price;
      activeSignal.ask_price = singleRow.ask_price;
      activeSignal.price_source = singleRow.price_source;
    }
  }
  renderStrikeGrid(activeSignal);
  renderDeskImpact(activeSignal);
  if (selectedLegs.size === 1) {
    requestBackendPreview(false);
  }
}

["mGridLeftBody", "mGridRightBody"].forEach((tbodyId) => {
  document.getElementById(tbodyId).addEventListener("click", (e) => {
    const chk = e.target.closest(".js-grid-chk");
    if (chk) {
      e.stopPropagation();
      handleGridToggleStep(Number(chk.dataset.step), true);
      return;
    }
    const tr = e.target.closest("tr[data-step]");
    if (tr) {
      handleGridToggleStep(Number(tr.dataset.step), false);
    }
  });
});

document.getElementById("mBasketBody").addEventListener("input", (e) => {
  const el = e.target;
  const step = Number(el.dataset.step);
  const leg = selectedLegs.get(step);
  if (!leg || !activeSignal) return;
  setConfirmStep(false);
  if (el.classList.contains("js-leg-lots")) {
    leg.lots = Math.max(1, Number(el.value) || 1);
  } else if (el.classList.contains("js-leg-px")) {
    leg.limitPrice = Math.max(0.05, Number(el.value) || 0.05);
    leg.customPrice = true;
  }
  const slPct = Math.max(5, Number(document.getElementById("mSlPct").value) || activeSignal.suggested_sl_pct);
  const tgtPct = Math.max(5, Math.min(98, Number(document.getElementById("mTgtPct").value) || activeSignal.suggested_target_pct));
  let totalMargin = 0;
  let totalCredit = 0;
  const bes = [];
  for (const l of getOrderedSelectedLegs()) {
    const lots = Math.max(1, Number(l.lots) || 1);
    const px = Math.max(0.05, Number(l.limitPrice) || 0.5);
    const legCredit = px * lots * activeSignal.lot_size;
    const slPx = px * (1 + slPct / 100);
    const tgtPx = Math.max(0.5, px * (1 - tgtPct / 100));
    const be = activeSignal.option_type === "CE" ? l.strike + px : Math.max(0, l.strike - px);
    totalMargin += activeSignal.margin_per_lot * lots;
    totalCredit += legCredit;
    bes.push(`\u20B9${be.toFixed(0)}`);
    if (l.step === step) {
      const tr = el.closest("tr");
      if (tr) {
        const tds = tr.querySelectorAll("td");
        if (tds[3]) tds[3].textContent = `\u20B9${slPx.toFixed(1)} / \u20B9${tgtPx.toFixed(1)}`;
        if (tds[4]) tds[4].textContent = fmtInr(legCredit);
      }
    }
  }
  document.getElementById("mCalcMargin").textContent = fmtInr(totalMargin);
  document.getElementById("mCalcCredit").textContent = fmtInr(totalCredit);
  document.getElementById("mBreakeven").textContent =
    bes.length <= 2 ? bes.join(" / ") : `${bes[0]} .. ${bes[bes.length - 1]}`;
});

document.getElementById("mBasketBody").addEventListener("click", (e) => {
  const rm = e.target.closest(".js-leg-rm");
  if (!rm || !activeSignal) return;
  selectedLegs.delete(Number(rm.dataset.step));
  setConfirmStep(false);
  renderStrikeGrid(activeSignal);
  renderDeskImpact(activeSignal);
});

document.getElementById("mResetDefaultBtn").onclick = () => {
  if (!activeSignal) return;
  const rows = getGridRows(activeSignal);
  const rec = rows.find((r) => r.is_recommended) || rows.find((r) => r.step === 0) || rows[0];
  if (!rec) return;
  resetSelectionToStep(activeSignal, rec.step);
  setConfirmStep(false);
  renderStrikeGrid(activeSignal);
  renderDeskImpact(activeSignal);
  requestBackendPreview(false);
};

document.getElementById("mRefreshPricesBtn").onclick = () => {
  if (!activeSignal) return;
  requestBackendPreview(false);
  showToast("Refreshing live option prices for all grid strikes...", "pos");
};

document.getElementById("mSideToggle").addEventListener("click", (e) => {
  const btn = e.target.closest(".side-btn");
  if (!btn || !activeSignal) return;
  syncSideToggleUI(btn.dataset.side);
  activeSignal.option_type = btn.dataset.side;
  selectedLegs.clear();
  setConfirmStep(false);
  requestBackendPreview(false, true);
});

document.getElementById("mOrderType").addEventListener("change", () => {
  document.getElementById("mLimitPrice").disabled =
    document.getElementById("mOrderType").value === "market";
  setConfirmStep(false);
  if (activeSignal) renderDeskImpact(activeSignal);
});

document.getElementById("mProductType").addEventListener("change", () => {
  setConfirmStep(false);
  requestBackendPreview(false);
});

document.getElementById("mLimitPrice").addEventListener("input", () => {
  setConfirmStep(false);
  if (!activeSignal) return;
  const legs = getOrderedSelectedLegs();
  if (legs.length === 1) {
    legs[0].limitPrice = Number(document.getElementById("mLimitPrice").value) || legs[0].limitPrice;
    legs[0].customPrice = true;
  }
  renderDeskImpact(activeSignal);
});

["mLotsInput", "mSlPct", "mTgtPct"].forEach((id) => {
  document.getElementById(id).addEventListener("input", () => {
    setConfirmStep(false);
    if (!activeSignal) return;
    if (id === "mLotsInput") {
      const lots = Math.max(1, Number(document.getElementById("mLotsInput").value) || 1);
      for (const leg of selectedLegs.values()) {
        leg.lots = lots;
      }
    }
    renderDeskImpact(activeSignal);
  });
});

document.getElementById("mDismissBtn").onclick = async () => {
  if (!activeSignal) return;
  await api(`/api/signals/${encodeURIComponent(activeSignal.id)}/dismiss`, "POST");
  showToast(`Dismissed alert for ${activeSignal.symbol}.`, "warn");
};

document.getElementById("mReviewBtn").onclick = () => {
  if (!activeSignal) return;
  const legs = getOrderedSelectedLegs();
  if (legs.length === 0) return;
  document.getElementById("mOrderError").classList.add("hidden");
  const otype = document.getElementById("mOrderType").value === "market" ? "Market" : "Limit";
  const prod = document.getElementById("mProductType").value === "NRML" ? "NRML" : "MIS";
  const side = activeSignal.option_type === "CE" ? "Call" : "Put";

  if (legs.length === 1) {
    const leg = legs[0];
    const lots = Math.max(1, Number(document.getElementById("mLotsInput").value) || leg.lots || 1);
    const px = Number(document.getElementById("mLimitPrice").value) || leg.limitPrice || activeSignal.entry_premium;
    const priceText = otype === "Market" ? "at Market Price" : `@ \u20B9${px.toFixed(2)} Limit`;
    document.getElementById("mFinalSummaryText").textContent =
      `SELL ${lots} lot(s) ${activeSignal.symbol} ${fmtStrike(leg.strike)} ${side} (${leg.label}) ${priceText} · ${prod}. This places a real Kite order.`;
  } else {
    const parts = legs.map((l) => {
      const px = Number(l.limitPrice || 0.5).toFixed(2);
      const pxTxt = otype === "Market" ? "Market" : `@ \u20B9${px}`;
      return `${l.lots}x ${fmtStrike(l.strike)} ${side} (${l.label}) ${pxTxt}`;
    });
    document.getElementById("mFinalSummaryText").textContent =
      `SELL ${legs.length} strikes on ${activeSignal.symbol} [${prod}]: ${parts.join(" | ")}. Sends ${legs.length} real Kite orders.`;
  }
  setConfirmStep(true);
};

document.getElementById("mBackBtn").onclick = () => setConfirmStep(false);

document.getElementById("mConfirmBtn").onclick = async () => {
  if (!activeSignal) return;
  const legs = getOrderedSelectedLegs();
  if (legs.length === 0) return;

  const btn = document.getElementById("mConfirmBtn");
  const errEl = document.getElementById("mOrderError");
  errEl.classList.add("hidden");
  btn.disabled = true;
  btn.textContent = legs.length > 1 ? `Sending ${legs.length} Orders...` : "Sending to Kite...";

  try {
    const orderType = document.getElementById("mOrderType").value;
    const productType = document.getElementById("mProductType").value;
    const slPct = Number(document.getElementById("mSlPct").value) || 35;
    const targetPct = Number(document.getElementById("mTgtPct").value) || 60;

    if (legs.length === 1) {
      const leg = legs[0];
      const limitPrice = orderType === "limit" ? Number(document.getElementById("mLimitPrice").value) : null;
      const res = await api(`/api/signals/${encodeURIComponent(activeSignal.id)}/confirm`, "POST", {
        lots: Math.max(1, Number(document.getElementById("mLotsInput").value) || leg.lots || 1),
        option_type: activeSignal.option_type,
        strike: leg.strike,
        strike_offset_steps: leg.step,
        limit_price: limitPrice,
        sl_pct: slPct,
        target_pct: targetPct,
        order_type: orderType,
        product_type: productType,
      });
      setConfirmStep(false);
      showToast(`Order placed on Kite (Order ${res.order_id}).`, "pos");
      await selectScannerSymbol(activeSignal.symbol, activeSignal.option_type);
    } else {
      const payloadLegs = legs.map((l) => ({
        lots: Math.max(1, Number(l.lots) || 1),
        option_type: activeSignal.option_type,
        strike: l.strike,
        strike_offset_steps: l.step,
        limit_price: orderType === "limit" ? Number(l.limitPrice) : null,
        sl_pct: slPct,
        target_pct: targetPct,
        order_type: orderType,
        product_type: productType,
      }));
      const res = await api(`/api/signals/${encodeURIComponent(activeSignal.id)}/confirm_batch`, "POST", {
        legs: payloadLegs,
      });
      const placed = Array.isArray(res.placed) ? res.placed : [];
      if (res.partial) {
        const placedStrikes = new Set(placed.map((p) => Number(p.strike)));
        for (const [st, leg] of selectedLegs.entries()) {
          if (placedStrikes.has(Number(leg.strike))) {
            selectedLegs.delete(st);
          }
        }
        renderStrikeGrid(activeSignal);
        renderDeskImpact(activeSignal);
        errEl.textContent = `Placed ${placed.length} order(s), but some failed: ${res.error}`;
        errEl.classList.remove("hidden");
        setConfirmStep(false);
        showToast(`Placed ${placed.length} strike(s); check failed leg.`, "warn");
      } else {
        setConfirmStep(false);
        showToast(`Placed ${placed.length} orders on Kite.`, "pos");
        await selectScannerSymbol(activeSignal.symbol, activeSignal.option_type);
      }
    }
  } catch (err) {
    errEl.textContent = `${err.message} (Make sure you are signed in to Kite in the top bar.)`;
    errEl.classList.remove("hidden");
    setConfirmStep(false);
  } finally {
    btn.disabled = false;
    const count = selectedLegs.size;
    btn.textContent = count > 1 ? `Yes, Send ${count} Orders to Kite` : "Yes, Send Order to Kite";
  }
};

// Screener Interactions
document.getElementById("scannerSearch").addEventListener("input", (e) => {
  currentSearch = e.target.value || "";
  renderSnapshot();
});
document.getElementById("scannerFilters").addEventListener("click", (e) => {
  const btn = e.target.closest(".pill-btn");
  if (!btn) return;
  userPickedFilter = true;
  document.querySelectorAll("#scannerFilters .pill-btn").forEach((b) => b.classList.remove("active"));
  btn.classList.add("active");
  currentFilter = btn.dataset.filter || "all";
  renderSnapshot();
});

["scannerPosBody", "scannerNegBody"].forEach((tbodyId) => {
  document.getElementById(tbodyId).addEventListener("click", async (e) => {
    const ignoreBtn = e.target.closest(".js-ignore");
    if (ignoreBtn) {
      e.stopPropagation();
      await api(`/api/scanner/${encodeURIComponent(ignoreBtn.dataset.symbol)}/ignore`, "POST");
      return;
    }
    const row = e.target.closest("tr[data-symbol]");
    if (row) {
      const side = tbodyId === "scannerPosBody" ? "PE" : "CE";
      selectScannerSymbol(row.dataset.symbol, side);
    }
  });
});

document.getElementById("signalAlertChips").addEventListener("click", (e) => {
  const chip = e.target.closest(".js-load-alert");
  if (chip) {
    selectScannerSymbol(chip.dataset.symbol);
  }
});

// Add Stock Search (inline inside Screener)
document.getElementById("toggleAddStockBtn").onclick = () => {
  document.getElementById("addStockBox").classList.toggle("hidden");
  document.getElementById("nfoSearchInput").focus();
};

async function runStockSearch() {
  const q = document.getElementById("nfoSearchInput").value.trim();
  const box = document.getElementById("nfoSearchResults");
  if (!q) {
    box.classList.add("hidden");
    return;
  }
  const res = await api(`/api/instruments/search?q=${encodeURIComponent(q)}`);
  const hits = res.results || [];
  if (hits.length === 0) {
    box.innerHTML = `<div class="search-hit"><span class="muted">No NSE F&amp;O stock found for "${esc(q)}".</span></div>`;
  } else {
    box.innerHTML = hits
      .map(
        (h) => `<div class="search-hit">
        <div>
          <strong class="mono">${esc(h.symbol)}</strong>
          <span class="muted"> — ${esc(h.company_name)}</span>
          <span class="badge badge-neutral" style="margin-left:6px;">Lot ${h.lot_size} · Step ${h.strike_step}</span>
        </div>
        <button type="button" class="btn btn-sm btn-accent js-add-hit"
          data-symbol="${esc(h.symbol)}"
          data-name="${esc(h.company_name)}"
          data-lot="${h.lot_size}"
          data-step="${h.strike_step}"
          data-kite="${h.kite_eq_token}">+ Add</button>
      </div>`
      )
      .join("");
  }
  box.classList.remove("hidden");
}

document.getElementById("nfoSearchInput").addEventListener("input", runStockSearch);
document.getElementById("nfoSearchResults").addEventListener("click", async (e) => {
  const btn = e.target.closest(".js-add-hit");
  if (!btn || !config) return;
  const sym = btn.dataset.symbol;
  if (config.watchlist.some((w) => w.symbol === sym)) {
    showToast(`${sym} is already in your stock list.`, "warn");
    return;
  }
  config.watchlist.push({
    symbol: sym,
    lot_size: Number(btn.dataset.lot) || 100,
    strike_step: Number(btn.dataset.step) || 10,
    kite_token: Number(btn.dataset.kite) || 0,
    base_price: 0,
    enabled: true,
    notes: btn.dataset.name || "NSE F&O",
  });
  await saveFullConfig("Added stock to screener.");
  document.getElementById("nfoSearchInput").value = "";
  document.getElementById("nfoSearchResults").classList.add("hidden");
  document.getElementById("addStockBox").classList.add("hidden");
});

// Open Sold Trades Cover (2-step inline confirm) & Flatten
document.getElementById("positionsBody").addEventListener("click", async (e) => {
  const btn = e.target.closest(".js-cover");
  if (!btn || btn.disabled) return;
  const posId = btn.dataset.posId;
  if (armedCoverId !== posId) {
    armedCoverId = posId;
    if (armedCoverTimer) clearTimeout(armedCoverTimer);
    armedCoverTimer = setTimeout(() => {
      armedCoverId = null;
      renderSnapshot();
    }, 5000);
    renderSnapshot();
    return;
  }
  armedCoverId = null;
  if (armedCoverTimer) clearTimeout(armedCoverTimer);
  btn.disabled = true;
  btn.textContent = "Closing...";
  try {
    const res = await api(`/api/positions/${encodeURIComponent(posId)}/cover`, "POST");
    if (res.pending) {
      showToast(`Close order ${res.order_id} is open on Kite — sync once filled.`, "warn");
    } else {
      showToast(`Closed trade on Kite (Order ${res.order_id}).`, "pos");
    }
  } catch (err) {
    showToast(err.message, "neg");
  } finally {
    btn.disabled = false;
  }
});

document.getElementById("flattenAllBtn").onclick = () =>
  document.getElementById("flattenConfirmBar").classList.remove("hidden");
document.getElementById("flattenCancelBtn").onclick = () =>
  document.getElementById("flattenConfirmBar").classList.add("hidden");
document.getElementById("flattenConfirmBtn").onclick = async () => {
  document.getElementById("flattenConfirmBar").classList.add("hidden");
  try {
    const res = await api("/api/flatten", "POST");
    if (res.pending > 0) {
      showToast(`Close orders sent; ${res.pending} limit order(s) remain open on Kite.`, "warn");
    } else {
      showToast("Closed all open trades on Kite.", "pos");
    }
  } catch (err) {
    showToast(err.message, "neg");
  }
};

// Config Loading, Setup Modal & Saving
function renderWatchlist() {
  if (!config?.watchlist) return;
  document.getElementById("watchlistBody").innerHTML = config.watchlist
    .map(
      (w, i) => `<tr>
      <td><input class="js-wl-chk" data-idx="${i}" type="checkbox" ${w.enabled ? "checked" : ""} /></td>
      <td><strong class="mono">${esc(w.symbol)}</strong></td>
      <td class="num">${w.lot_size}</td>
      <td class="num">${w.strike_step}</td>
      <td class="num"><button type="button" class="btn btn-sm js-wl-del" data-idx="${i}">Remove</button></td>
    </tr>`
    )
    .join("");
}

document.getElementById("watchlistBody").addEventListener("change", (e) => {
  const el = e.target;
  const idx = Number(el.dataset.idx);
  if (el.classList.contains("js-wl-chk") && config?.watchlist[idx]) {
    config.watchlist[idx].enabled = el.checked;
  }
});
document.getElementById("watchlistBody").addEventListener("click", (e) => {
  const del = e.target.closest(".js-wl-del");
  if (!del || !config?.watchlist) return;
  config.watchlist.splice(Number(del.dataset.idx), 1);
  renderWatchlist();
});

function gatherBrokerPayload() {
  return {
    active_feed: "kite_ws",
    persist_secrets: document.getElementById("brPersistSecrets").checked,
    auto_open_kite_login: document.getElementById("kiteAutoOpenChk").checked,
    kite_api_key: document.getElementById("kiteKey").value.trim(),
    kite_api_secret: document.getElementById("kiteSecret").value.trim(),
    kite_access_token: document.getElementById("kiteAccessToken").value.trim(),
  };
}

async function loadConfig() {
  config = await api("/api/config");
  const s = config.strategy;
  document.getElementById("cfgCurrExp").value = s.current_expiry;
  document.getElementById("cfgNextExp").value = s.next_expiry;

  const b = config.broker;
  document.getElementById("brPersistSecrets").checked = b.persist_secrets;
  document.getElementById("kiteAutoOpenChk").checked = Boolean(b.auto_open_kite_login);
  document.getElementById("kiteKey").value = b.kite_api_key || "";
  document.getElementById("kiteSecret").value = "";
  document.getElementById("kiteSecret").placeholder = b.has_kite_secret ? "Saved (leave blank)" : "Kite API Secret";
  document.getElementById("kiteAccessToken").value = "";
  document.getElementById("kiteAccessToken").placeholder = b.has_kite_access_token ? "Active today" : "Auto-filled on Sign In";

  if (bootstrap?.redirect_url) {
    document.getElementById("kiteRedirectHint").textContent = `Redirect URL: ${bootstrap.redirect_url}`;
  }

  if (snapshot?.active_dte_rule) {
    const idx = config.strategy.dte_rules.findIndex((r) => r.id === snapshot.active_dte_rule.id);
    if (idx >= 0) selectedRuleIdx = idx;
  }
  renderInlineRulesBar();
  renderWatchlist();
}

async function saveFullConfig(successMsg = "Saved your choices.") {
  config.strategy.current_expiry = document.getElementById("cfgCurrExp").value;
  config.strategy.next_expiry = document.getElementById("cfgNextExp").value;
  config.broker = gatherBrokerPayload();
  try {
    await api("/api/config", "PUT", config);
    await loadConfig();
    showToast(successMsg, "pos");
    if (selectedSymbol) {
      await selectScannerSymbol(selectedSymbol, activeSignal?.option_type || null);
    }
  } catch (err) {
    showToast(err.message, "neg");
  }
}

document.getElementById("saveRulesBtn").onclick = () => saveFullConfig("Saved expiry & strike choices.");
document.getElementById("saveWatchlistBtn").onclick = () => saveFullConfig("Saved stock list & setup.");
document.getElementById("kiteAutoOpenChk").addEventListener("change", () => saveFullConfig("Saved Kite setting."));

document.getElementById("toggleRulesEditBtn").onclick = () => {
  const drawer = document.getElementById("rulesEditorDrawer");
  const btn = document.getElementById("toggleRulesEditBtn");
  const isNowHidden = drawer.classList.toggle("hidden");
  btn.setAttribute("aria-expanded", String(!isNowHidden));
  btn.textContent = isNowHidden ? "Edit rules" : "Hide rules";
};

document.getElementById("setupBtn").onclick = () =>
  document.getElementById("setupModalBackdrop").classList.remove("hidden");
document.getElementById("setupCloseBtn").onclick = () =>
  document.getElementById("setupModalBackdrop").classList.add("hidden");
document.getElementById("setupModalBackdrop").addEventListener("click", (e) => {
  if (e.target.id === "setupModalBackdrop") {
    document.getElementById("setupModalBackdrop").classList.add("hidden");
  }
});
document.addEventListener("keydown", (e) => {
  if (e.key === "Escape") {
    document.getElementById("setupModalBackdrop").classList.add("hidden");
  }
});

document.getElementById("screenerToggleBtn").onclick = () => api("/api/screener/toggle", "POST");
document.getElementById("resetDayBtn").onclick = () => api("/api/screener/reset_day", "POST");

document.getElementById("refreshQuotesBtn").onclick = async () => {
  const btn = document.getElementById("refreshQuotesBtn");
  btn.disabled = true;
  btn.textContent = "Refreshing...";
  try {
    const res = await api("/api/quotes/refresh", "POST");
    showToast(`Refreshed live Kite prices for ${res.count} F&O stocks.`, "pos");
  } catch (err) {
    showToast(err.message, "neg");
  } finally {
    btn.disabled = false;
    btn.textContent = "Refresh";
  }
};

const loadAllFnoHandler = async (btn) => {
  const orig = btn.textContent;
  btn.disabled = true;
  btn.textContent = "Loading...";
  try {
    const res = await api("/api/watchlist/load_all_fno", "POST");
    await loadConfig();
    showToast(`Screener now tracks ${res.total} NSE F&O stocks (+${res.added} added).`, "pos");
  } catch (err) {
    showToast(err.message, "neg");
  } finally {
    btn.disabled = false;
    btn.textContent = orig;
  }
};
const loadAllFnoBtnEl = document.getElementById("loadAllFnoBtn");
if (loadAllFnoBtnEl) loadAllFnoBtnEl.onclick = (e) => loadAllFnoHandler(e.currentTarget);
document.getElementById("loadAllFnoSetupBtn").onclick = (e) => loadAllFnoHandler(e.currentTarget);

document.getElementById("syncNfoBtn").onclick = async () => {
  const btn = document.getElementById("syncNfoBtn");
  btn.disabled = true;
  btn.textContent = "Syncing NSE...";
  try {
    const res = await api("/api/instruments/sync", "POST");
    await loadConfig();
    showToast(`Synced ${res.stocks} NSE F&O entries (${res.updated_watchlist} stocks in screener).`, "pos");
  } catch (err) {
    showToast(err.message, "neg");
  } finally {
    btn.disabled = false;
    btn.textContent = "Sync NSE Contracts";
  }
};

document.getElementById("connectFeedBtn").onclick = async () => {
  const broker = gatherBrokerPayload();
  try {
    await api("/api/feed/connect", "POST", { provider: "kite_ws", broker });
    showToast("Connecting Kite live WebSocket...", "pos");
  } catch (err) {
    showToast(err.message, "neg");
  }
};
document.getElementById("disconnectFeedBtn").onclick = async () => {
  await api("/api/feed/disconnect", "POST");
  showToast("Kite live WebSocket disconnected.", "warn");
};
document.getElementById("kiteExchangeBtn").onclick = async () => {
  try {
    const res = await api("/api/broker/kite/session", "POST", {
      api_key: document.getElementById("kiteKey").value.trim(),
      api_secret: document.getElementById("kiteSecret").value.trim(),
      request_token: document.getElementById("kiteReqToken").value.trim(),
    });
    await loadConfig();
    showToast(`Signed in to Kite as ${res.user_name || "User"}!`, "pos");
  } catch (err) {
    showToast(err.message, "neg");
  }
};
document.getElementById("kiteMarginBtn2").onclick = async () => {
  try {
    const res = await api("/api/broker/kite/margins", "POST");
    await loadConfig();
    showToast(`Synced Kite cash: ${fmtInr(res.available_margin_inr)}`, "pos");
  } catch (err) {
    showToast(err.message, "neg");
  }
};
document.getElementById("syncPosBtn").onclick = async () => {
  try {
    const res = await api("/api/broker/kite/positions", "POST");
    showToast(`Synced ${res.count} open sold trade(s) from Kite.`, "pos");
  } catch (err) {
    showToast(err.message, "neg");
  }
};

(async () => {
  const params = new URLSearchParams(location.search);
  bootstrap = await api("/api/bootstrap");

  if (params.get("kite_connected")) {
    sessionStorage.removeItem("kite_auto_login_tried");
  }

  if (
    !params.get("kite_error") &&
    bootstrap.kite_configured &&
    !bootstrap.kite_logged_in &&
    bootstrap.kite_auto_open_login &&
    !sessionStorage.getItem("kite_auto_login_tried")
  ) {
    sessionStorage.setItem("kite_auto_login_tried", "1");
    window.location.href = "/kite/login";
    return;
  }

  snapshot = await api("/api/state");
  await loadConfig();
  renderSnapshot();
  connectWs();

  if (params.get("kite_connected")) {
    showToast("Signed in to Kite for today's trading session!", "pos");
    history.replaceState({}, "", "/");
  } else if (params.get("kite_error")) {
    showToast(params.get("kite_error"), "neg");
    history.replaceState({}, "", "/");
  }
})();
