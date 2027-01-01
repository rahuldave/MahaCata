'use strict';

const el = (id) => document.getElementById(id);
let bearerToken = '';
let sessionId = null;
let lastRunId = null;
let provuiBase = 'http://127.0.0.1:8765';
let archMode = 'v1';
let uiCfg = {
  app_uri: 'app://acme/benefits/staging/navigator/web',
  app_v2_uri: 'app://acme/benefits/staging/navigator/web-v2',
  code_pkg_v1: 'code+pkg://acme/benefits/staging/benefits-v1',
  code_pkg_v2: 'code+pkg://acme/benefits/staging/benefits-v2',
};
let busy = false;
let activeWait = null;
let waitStreamAbort = null;

function setArchMode(nextMode) {
  archMode = nextMode === 'v2' ? 'v2' : 'v1';
  el('mode-v1').classList.toggle('active', archMode === 'v1');
  el('mode-v2').classList.toggle('active', archMode === 'v2');
  el('app-uri').textContent = archMode === 'v2' ? uiCfg.app_v2_uri : uiCfg.app_uri;
  el('code-uri').textContent = archMode === 'v2' ? uiCfg.code_pkg_v2 : uiCfg.code_pkg_v1;
}

function setStatus(text, isError = false) {
  el('status').textContent = text;
  el('status').className = isError ? 'small error' : 'small';
}

async function loadConfig() {
  try {
    const resp = await fetch('/ui-config');
    const cfg = await resp.json();
    if (cfg.provui_url) {
      provuiBase = cfg.provui_url;
      el('provui-link').href = cfg.provui_url;
    }
    if (cfg.app_uri) uiCfg.app_uri = cfg.app_uri;
    if (cfg.app_v2_uri) uiCfg.app_v2_uri = cfg.app_v2_uri;
    if (cfg.code_pkg_v1) uiCfg.code_pkg_v1 = cfg.code_pkg_v1;
    if (cfg.code_pkg_v2) uiCfg.code_pkg_v2 = cfg.code_pkg_v2;
    setArchMode(archMode);
    if (cfg.experiment_uri) el('exp-uri').textContent = cfg.experiment_uri;
    const holder = el('scenarios');
    holder.replaceChildren();
    for (const sc of cfg.scenarios || []) {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'secondary';
      btn.textContent = sc.label;
      btn.addEventListener('click', () => {
        el('member').value = sc.member_id;
        el('provider').value = sc.provider_id;
        el('as-of').value = sc.as_of_date;
        el('question').value = sc.question;
        el('override-threshold').value = sc.override_threshold_usd != null ? String(sc.override_threshold_usd) : '';
        if (sc.arch_mode) setArchMode(sc.arch_mode);
      });
      holder.append(btn);
    }
  } catch {
    // Keep defaults rendered in HTML.
  }
}

async function readResponseJson(resp) {
  const text = await resp.text();
  if (!text) return {};
  try {
    return JSON.parse(text);
  } catch {
    return { detail: text.slice(0, 300) || ('HTTP ' + resp.status) };
  }
}

async function handleLogin(event) {
  event.preventDefault();
  el('login-btn').disabled = true;
  el('auth-status').textContent = 'Signing in...';
  try {
    const resp = await fetch('/api/login', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        username: el('username').value.trim(),
        password: el('password').value,
      }),
    });
    const data = await readResponseJson(resp);
    if (!resp.ok) {
      throw new Error(data.detail || ('Sign-in failed (HTTP ' + resp.status + ')'));
    }
    bearerToken = data.access_token;
    const actor = (data.principal && data.principal.actor) || el('username').value.trim();
    el('auth-status').textContent = 'Signed in as ' + actor;
  } catch (err) {
    bearerToken = '';
    el('auth-status').textContent = 'Error: ' + err.message;
  } finally {
    el('login-btn').disabled = false;
  }
}

async function refreshSessionHistory() {
  const list = el('history');
  if (!bearerToken || !sessionId) {
    list.replaceChildren();
    const li = document.createElement('li');
    li.className = 'small';
    li.textContent = 'No runs yet in this session.';
    list.append(li);
    return;
  }
  try {
    const resp = await fetch('/api/sessions/' + encodeURIComponent(sessionId) + '/runs', {
      headers: { Authorization: 'Bearer ' + bearerToken },
    });
    if (!resp.ok) return;
    const data = await resp.json();
    list.replaceChildren();
    for (const r of data.runs || []) {
      const li = document.createElement('li');
      const link = document.createElement('a');
      link.href = provuiBase + '/runs/' + encodeURIComponent(r.run_id);
      link.target = '_blank';
      link.rel = 'noopener';
      link.textContent = r.run_id;
      li.append(link, document.createTextNode(' (' + (r.status || 'unknown') + ')'));
      list.append(li);
    }
  } catch {
    // Non-fatal history refresh error.
  }
}

function renderResult(res) {
  const out = res.output || {};
  el('empty').hidden = true;
  el('result').hidden = false;

  const archBadge = el('arch-badge');
  const resMode = res.arch_mode || out.architecture_mode || 'v1';
  archBadge.textContent = resMode === 'v2' ? 'v2: NodeBlobCache + provcat-ro + MCP' : 'v1: Upfront /input/ (9 files)';

  const cov = out.coverage || 'unknown';
  const covBadge = el('coverage-badge');
  covBadge.textContent = 'Coverage: ' + cov;
  covBadge.className = cov === 'conditional' ? 'badge ok' : cov === 'not_covered' ? 'badge warn' : 'badge err';

  const verBadge = el('verify-badge');
  verBadge.textContent = res.verified ? 'Bundle verified' : 'Verification failed';
  verBadge.className = res.verified ? 'badge ok' : 'badge err';

  el('run-link').href = res.provui_run_url;
  el('answer').textContent = out.answer || 'No answer recorded.';

  if (out.estimate) {
    const fmt = new Intl.NumberFormat('en-US', { style: 'currency', currency: out.estimate.currency });
    el('estimate').textContent = fmt.format(Number(out.estimate.amount));
    el('basis').textContent = out.estimate.basis.replaceAll('_', ' ') + '; conditional estimate.';
  } else {
    el('estimate').textContent = 'No dollar estimate';
    el('basis').textContent = '';
  }

  const spec2Box = el('spec2-box');
  if (resMode === 'v2') {
    spec2Box.hidden = false;
    el('staged-summary').textContent =
      'Upfront /input/ staged: ' + (out.staged_input_count ?? 5) + ' CSV tables (0 plan docs copied upfront).';
    el('paged-plan').textContent = out.paged_plan_path
      ? 'Demand-paged plan (role="paged"): ' + out.paged_plan_path + ' (' + (out.paged_plan_uri || '') + ')'
      : 'No plan document paged.';
    const clinics = out.nearby_clinics || [];
    el('clinic-summary').textContent =
      'Host-brokered MCP (' +
      (out.clinic_mcp_server || 'provider-lookup') +
      '): ' +
      clinics.length +
      ' clinics returned' +
      (out.clinics_truncated ? ' (capped by mcp.yaml max_rows=2, host-injected auth)' : '') +
      ':';
    const clBox = el('clinics');
    clBox.replaceChildren();
    for (const c of clinics) {
      const li = document.createElement('li');
      li.textContent = c.name + ' (' + c.clinic_id + ', ' + c.region + ')';
      clBox.append(li);
    }
  } else {
    spec2Box.hidden = true;
  }

  const stepsBox = el('steps');
  stepsBox.replaceChildren();
  const steps = res.steps || [];
  if (!steps.length) {
    stepsBox.textContent = 'none';
  } else {
    for (const s of steps) {
      const sp = document.createElement('span');
      const conf = s.confidence || 'parsed';
      sp.className = conf === 'observed' ? 'badge obs' : 'badge parsed';
      sp.textContent = s.tool + ' [' + conf + ']';
      stepsBox.append(sp);
    }
  }

  const citBox = el('citations');
  citBox.replaceChildren();
  for (const c of out.citations || []) {
    const det = document.createElement('details');
    const sum = document.createElement('summary');
    const p = document.createElement('p');
    sum.textContent = c.document + ' / ' + c.section;
    p.textContent = c.text || '';
    det.append(sum, p);
    citBox.append(det);
  }
  if (!(out.citations || []).length) citBox.textContent = 'No citations.';

  const limBox = el('limitations');
  limBox.replaceChildren();
  for (const item of out.limitations || []) {
    const li = document.createElement('li');
    li.textContent = item;
    limBox.append(li);
  }

  el('issues').textContent = out.escalation_recommended
    ? 'Escalation recommended: ' + (out.issues || []).join(', ')
    : 'No escalation raised.';
  el('bundle-uri').textContent = 'Pinned bundle: ' + (res.pinned_bundle || 'none');
  el('raw').textContent = JSON.stringify(res, null, 2);
}

let pollingExecutionId = null;
let waitGen = 0;

function safeHttpUrl(raw, fallback) {
  if (typeof raw === 'string' && /^https?:\/\//i.test(raw.trim())) {
    return raw.trim();
  }
  return fallback;
}

function stopWaitStream() {
  if (waitStreamAbort) {
    waitStreamAbort.abort();
    waitStreamAbort = null;
  }
}

function clearWaitState() {
  waitGen += 1;
  stopWaitStream();
  activeWait = null;
  pollingExecutionId = null;
  el('wait-card').hidden = true;
}

async function pollResumedResult(executionId, gen = waitGen) {
  if (gen !== waitGen) return;
  if (pollingExecutionId === executionId) return;
  pollingExecutionId = executionId;
  try {
    setStatus('Wait resolved; waiting for resumed execution ' + executionId + ' to complete and verify...');
    const resp = await fetch('/api/executions/' + encodeURIComponent(executionId) + '/result', {
      headers: { Authorization: 'Bearer ' + bearerToken },
    });
    if (gen !== waitGen) return;
    const data = await readResponseJson(resp);
    if (gen !== waitGen) return;
    if (!resp.ok) {
      throw new Error(typeof data.detail === 'string' ? data.detail : JSON.stringify(data.detail));
    }
    if (data.status === 'waiting_human' || data.status === 'paused') {
      if (data.wait_id) {
        renderWaitCard(data);
        setStatus('Execution parked again on wait ' + data.wait_id + '. Approve here or in provui /waits.');
      } else {
        clearWaitState();
        setStatus('Execution parked again (' + data.status + ').');
      }
      return;
    }
    activeWait = null;
    el('wait-card').hidden = true;
    lastRunId = data.run_id;
    renderResult(data);
    setStatus(
      data.verified
        ? 'Resumed, completed, and verified run ' + data.run_id
        : 'Resumed run ' + data.run_id + ' (bundle verification failed)',
      !data.verified
    );
    await refreshSessionHistory();
  } finally {
    if (pollingExecutionId === executionId) {
      pollingExecutionId = null;
    }
  }
}

function startWaitEventStream(executionId, waitId, gen) {
  stopWaitStream();
  const ctrl = new AbortController();
  waitStreamAbort = ctrl;
  (async () => {
    try {
      const resp = await fetch('/api/waits/events?execution_id=' + encodeURIComponent(executionId), {
        headers: { Accept: 'text/event-stream', Authorization: 'Bearer ' + bearerToken },
        signal: ctrl.signal,
      });
      if (!resp.ok || !resp.body || ctrl.signal.aborted || gen !== waitGen) return;
      const reader = resp.body.getReader();
      const dec = new TextDecoder();
      let buf = '';
      while (true) {
        const { value, done } = await reader.read();
        if (done || ctrl.signal.aborted || gen !== waitGen) break;
        buf = (buf + dec.decode(value, { stream: true })).replace(/\r\n/g, '\n');
        let idx = buf.indexOf('\n\n');
        while (idx >= 0) {
          const block = buf.slice(0, idx);
          buf = buf.slice(idx + 2);
          let evName = '';
          const dataLines = [];
          for (const line of block.split('\n')) {
            if (line.startsWith('event:')) evName = line.slice(6).trim();
            else if (line.startsWith('data:')) dataLines.push(line.slice(5).trimStart());
          }
          if (dataLines.length && (evName === 'wait_resolved' || evName === 'wait_expired')) {
            let parsed = null;
            try {
              parsed = JSON.parse(dataLines.join('\n'));
            } catch {
              parsed = null;
            }
            if (
              parsed &&
              parsed.wait_id === waitId &&
              !ctrl.signal.aborted &&
              gen === waitGen &&
              activeWait &&
              activeWait.wait_id === waitId
            ) {
              el('wait-submit').disabled = true;
              stopWaitStream();
              if (evName === 'wait_expired') {
                el('wait-status').textContent = 'Wait ' + waitId + ' expired before a decision was recorded.';
                setStatus('Wait ' + waitId + ' expired.', true);
                return;
              }
              el('wait-status').textContent = 'Wait ' + waitId + ' settled live (' + evName + '). Fetching resumed run...';
              try {
                await pollResumedResult(executionId, gen);
              } catch (pollErr) {
                if (gen === waitGen) {
                  el('wait-status').textContent = 'Error loading resumed run: ' + pollErr.message;
                  setStatus('Error loading resumed run: ' + pollErr.message, true);
                }
              }
              return;
            }
          }
          idx = buf.indexOf('\n\n');
        }
      }
    } catch {
      // ignore abort or transient SSE close
    }
  })();
}

function renderWaitCard(data) {
  waitGen += 1;
  const gen = waitGen;
  activeWait = { wait_id: data.wait_id, execution_id: data.execution_id };
  pollingExecutionId = null;
  el('empty').hidden = true;
  el('result').hidden = true;
  el('wait-card').hidden = false;
  el('wait-submit').disabled = false;
  el('wait-status').textContent = '';
  const w = data.wait || {};
  el('wait-title').textContent = 'Reviewer Override Required (' + (data.wait_id || '') + ')';
  el('wait-provui-link').href = safeHttpUrl(data.provui_wait_url, safeHttpUrl(provuiBase + '/waits', '#'));
  el('wait-prompt').textContent = w.prompt_text || 'A human reviewer decision is required to resume this run.';
  const wrap = el('wait-table-wrap');
  wrap.replaceChildren();
  const rows = (w.context && Array.isArray(w.context.cost_breakdown)) ? w.context.cost_breakdown : [];
  if (rows.length > 0) {
    const tbl = document.createElement('table');
    tbl.className = 'wait-table';
    const cols = ['member_id', 'plan_id', 'estimated_copay_usd', 'threshold_usd', 'escalation'];
    const thead = document.createElement('thead');
    const hr = document.createElement('tr');
    for (const c of cols) {
      const th = document.createElement('th');
      th.textContent = c;
      hr.append(th);
    }
    thead.append(hr);
    const tbody = document.createElement('tbody');
    for (const r of rows) {
      const tr = document.createElement('tr');
      for (const c of cols) {
        const td = document.createElement('td');
        td.textContent = r[c] == null ? '' : String(r[c]);
        tr.append(td);
      }
      tbody.append(tr);
    }
    tbl.append(thead, tbody);
    wrap.append(tbl);
  }
  startWaitEventStream(data.execution_id, data.wait_id, gen);
}

async function handleWaitResolve(event) {
  event.preventDefault();
  const gen = waitGen;
  const currentWait = activeWait;
  if (!currentWait || !bearerToken) return;
  el('wait-submit').disabled = true;
  el('wait-status').textContent = 'Submitting reviewer decision...';
  try {
    const rawCopay = el('wait-copay').value.trim();
    const responsePayload = {
      decision: el('wait-decision').value,
      approved_copay_usd: rawCopay === '' ? null : Number(rawCopay),
      reviewer_notes: el('wait-notes').value.trim(),
    };
    const resp = await fetch('/api/waits/' + encodeURIComponent(currentWait.wait_id) + '/resolve', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: 'Bearer ' + bearerToken,
      },
      body: JSON.stringify({ decision: 'answered', response: responsePayload, resume: true }),
    });
    if (gen !== waitGen) return;
    const data = await readResponseJson(resp);
    if (gen !== waitGen) return;
    if (resp.status === 409) {
      el('wait-status').textContent = 'Wait already resolved elsewhere. Loading resumed result...';
      stopWaitStream();
      await pollResumedResult(currentWait.execution_id, gen);
      return;
    }
    if (!resp.ok) {
      throw new Error(typeof data.detail === 'string' ? data.detail : JSON.stringify(data.detail));
    }
    stopWaitStream();
    if (data.resumed === false) {
      const msg = data.resume_error
        ? 'Wait resolved, but automatic resume failed: ' + data.resume_error
        : 'Wait resolved; resume did not start automatically.';
      el('wait-status').textContent = msg;
      setStatus(msg, true);
      return;
    }
    await pollResumedResult(currentWait.execution_id, gen);
  } catch (err) {
    if (gen !== waitGen) return;
    el('wait-status').textContent = 'Error: ' + err.message;
    el('wait-submit').disabled = false;
  }
}

async function handleSubmit(event) {
  event.preventDefault();
  if (busy) return;
  if (!bearerToken) {
    setStatus('Please sign in first.', true);
    return;
  }
  busy = true;
  clearWaitState();
  el('submit').disabled = true;
  el('new-session').disabled = true;
  setStatus(
    archMode === 'v2'
      ? 'Running benefits-v2 (NodeBlobCache + provcat-ro + BrokerGateway MCP) and verifying bundle...'
      : 'Running benefits-v1 (upfront 9-file /input/) in strict staging mode and verifying bundle...'
  );
  try {
    const rawThreshold = el('override-threshold').value.trim();
    const inputsPayload = {
      member_id: el('member').value,
      provider_id: el('provider').value,
      as_of_date: el('as-of').value,
      service_category: 'Physical Therapy',
    };
    if (rawThreshold !== '') {
      inputsPayload.override_threshold_usd = Number(rawThreshold);
    }
    const body = {
      question: el('question').value,
      inputs: inputsPayload,
      session_id: sessionId,
      parent_run: lastRunId,
      arch_mode: archMode,
    };
    const resp = await fetch('/api/check', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: 'Bearer ' + bearerToken,
      },
      body: JSON.stringify(body),
    });
    const data = await readResponseJson(resp);
    if (!resp.ok) {
      throw new Error(typeof data.detail === 'string' ? data.detail : JSON.stringify(data.detail));
    }
    sessionId = data.session_id;
    el('session-label').textContent = sessionId;
    if (resp.status === 202 || data.status === 'waiting_human' || data.status === 'paused') {
      lastRunId = data.run_id || lastRunId;
      renderWaitCard(data);
      setStatus(
        'Run parked on HITL wait ' +
          (data.wait_id || '') +
          ' (attempt 1 sealed' +
          (data.verified ? ' & verified' : '') +
          '). Approve here or in provui /waits.'
      );
      await refreshSessionHistory();
      return;
    }
    lastRunId = data.run_id;
    renderResult(data);
    setStatus(
      data.verified
        ? 'Completed and verified run ' + data.run_id
        : 'Completed run ' + data.run_id + ' (bundle verification failed)',
      !data.verified
    );
    await refreshSessionHistory();
  } catch (err) {
    setStatus('Error: ' + err.message, true);
  } finally {
    busy = false;
    el('submit').disabled = false;
    el('new-session').disabled = false;
  }
}

el('mode-v1').addEventListener('click', () => setArchMode('v1'));
el('mode-v2').addEventListener('click', () => setArchMode('v2'));
el('login-form').addEventListener('submit', handleLogin);
el('benefit-form').addEventListener('submit', handleSubmit);
el('wait-form').addEventListener('submit', handleWaitResolve);
el('new-session').addEventListener('click', () => {
  if (busy) return;
  clearWaitState();
  sessionId = null;
  lastRunId = null;
  el('session-label').textContent = 'new';
  el('result').hidden = true;
  el('empty').hidden = false;
  refreshSessionHistory();
});
loadConfig();
