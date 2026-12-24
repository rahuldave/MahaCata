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

async function handleSubmit(event) {
  event.preventDefault();
  if (busy) return;
  if (!bearerToken) {
    setStatus('Please sign in first.', true);
    return;
  }
  busy = true;
  el('submit').disabled = true;
  el('new-session').disabled = true;
  setStatus(
    archMode === 'v2'
      ? 'Running benefits-v2 (NodeBlobCache + provcat-ro + BrokerGateway MCP) and verifying bundle...'
      : 'Running benefits-v1 (upfront 9-file /input/) in strict staging mode and verifying bundle...'
  );
  try {
    const body = {
      question: el('question').value,
      inputs: {
        member_id: el('member').value,
        provider_id: el('provider').value,
        as_of_date: el('as-of').value,
        service_category: 'Physical Therapy',
      },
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
    lastRunId = data.run_id;
    el('session-label').textContent = sessionId;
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
el('new-session').addEventListener('click', () => {
  if (busy) return;
  sessionId = null;
  lastRunId = null;
  el('session-label').textContent = 'new';
  el('result').hidden = true;
  el('empty').hidden = false;
  refreshSessionHistory();
});
loadConfig();
