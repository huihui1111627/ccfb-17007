// staleconnlab 前端：纯原生 JS，定时轮询 /api/snapshot 渲染。
const state = { snap: null, phase: 'A', upstream: null };

const $ = (sel) => document.querySelector(sel);
const pct = (x) => (x == null ? '-' : (x * 100).toFixed(3) + '%');
const ms = (x) => (x == null ? '-' : x + 'ms');
const esc = (s) => String(s).replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));

document.querySelectorAll('input[name=phase]').forEach(r =>
  r.addEventListener('change', () => { state.phase = r.value; render(); }));

async function poll() {
  try {
    const r = await fetch('/api/snapshot');
    state.snap = await r.json();
    const st = $('#run-status');
    if (state.snap.running) {
      st.textContent = '实验运行中：阶段 ' + state.snap.currentPhase;
      st.className = 'status running';
    } else {
      st.textContent = '实验完成（浏览历史数据）';
      st.className = 'status done';
    }
    render();
  } catch (e) {
    $('#run-status').textContent = '无法连接后端: ' + e;
  }
}

function phaseData() {
  const all = state.snap.stats || {};
  return all[state.phase] || {};
}

function render() {
  if (!state.snap) return;
  renderOverview();
  if (!state.upstream) {
    const rows = Object.values(phaseData().stats || {});
    if (rows.length) state.upstream = rows[0].upstream;
  }
  renderHistograms();
  renderScatter();
  renderConfusion();
  renderPostSafety();
  renderReco();
}

function renderOverview() {
  const stats = (phaseData().stats) || {};
  const topo = Object.fromEntries((state.snap.topology || []).map(t => [t.name, t]));
  const rows = Object.values(stats).sort((a, b) => b.errorRate - a.errorRate);
  const tb = $('#overview-table tbody');
  tb.innerHTML = rows.map(s => {
    const t = topo[s.upstream] || {};
    const errCls = s.errorRate > 0.001 ? 'bad' : 'good';
    const predCls = Math.abs(s.errorRate - s.predErrorRate) > 0.02 ? 'warn' : 'good';
    return `<tr data-up="${esc(s.upstream)}" class="${state.upstream === s.upstream ? 'selected' : ''}">
      <td>${esc(s.upstream)}</td><td>${esc(t.profile || '')}</td>
      <td>${esc(t.mbMode || '-')}</td><td>${esc(t.trafficKind || '-')}</td>
      <td>${s.requests}</td><td class="${s.failed ? 'bad' : ''}">${s.failed}</td>
      <td class="${errCls}">${pct(s.errorRate)}</td>
      <td class="${predCls}">${pct(s.predErrorRate)}</td>
      <td>${pct(s.staleRate)}</td><td class="muted">${pct(s.predStaleRate)}</td>
      <td>${pct(s.timeoutRate)}</td><td class="muted">${pct(s.predTimeoutRate)}</td>
      <td>${ms(s.latencyP50MS)}</td><td>${ms(s.latencyP95MS)}</td>
      <td>${s.totalConns}</td><td>${(s.poolReuseRate * 100).toFixed(1)}%</td>
    </tr>`;
  }).join('');
  tb.querySelectorAll('tr').forEach(tr => tr.addEventListener('click', () => {
    state.upstream = tr.dataset.up;
    render();
  }));
}

function renderHistograms() {
  const stats = (phaseData().stats || {})[state.upstream];
  $('#life-title').textContent = state.upstream || '';
  $('#idle-title').textContent = state.upstream || '';
  drawHist('#life-hist', stats ? stats.lifeHist : null);
  drawHist('#idle-hist', stats ? stats.idleAtErrHist : null);
}

function drawHist(sel, h) {
  const el = $(sel);
  if (!h || !h.counts.some(n => n > 0)) {
    el.innerHTML = '<div class="muted" style="align-self:center">暂无数据</div>';
    return;
  }
  const max = Math.max(...h.counts);
  el.innerHTML = h.counts.map((n, i) => `
    <div class="bar" title="${esc(h.labels[i])}: ${n}">
      <div class="n">${n}</div>
      <div class="col" style="height:${(n / max) * 160}px"></div>
      <div class="l">${esc(h.labels[i])}</div>
    </div>`).join('');
}

function renderScatter() {
  const cv = $('#scatter');
  const ctx = cv.getContext('2d');
  const W = cv.width, H = cv.height, pad = 46;
  ctx.clearRect(0, 0, W, H);
  const stats = (phaseData().stats || {})[state.upstream];
  const points = (stats && stats.errorScatters) || [];

  // 坐标范围
  const maxT = Math.max(1000, ...points.map(p => p.sincePhaseMS));
  const maxI = Math.max(100, ...points.map(p => p.idleMS));
  const colorOf = (t) => ({
    truth_stale: '#ff7b72', truth_stale_suspected: '#ff9d6b',
    truth_blackhole: '#c792ea',
    truth_upstream_slow: '#f0b45c', truth_upstream_5xx: '#7fd1ff',
  }[t] || '#7e8ca3');

  // 轴
  ctx.strokeStyle = '#2a3850'; ctx.fillStyle = '#7e8ca3'; ctx.font = '11px sans-serif';
  ctx.beginPath(); ctx.moveTo(pad, 10); ctx.lineTo(pad, H - 30); ctx.lineTo(W - 10, H - 30); ctx.stroke();
  for (let i = 0; i <= 4; i++) {
    const y = 10 + (H - 40) * i / 4;
    const val = Math.round(maxI * (1 - i / 4));
    ctx.fillText(val + 'ms', 4, y + 4);
    ctx.strokeStyle = '#1d283a';
    ctx.beginPath(); ctx.moveTo(pad, y); ctx.lineTo(W - 10, y); ctx.stroke();
  }
  for (let i = 0; i <= 5; i++) {
    const x = pad + (W - pad - 10) * i / 5;
    ctx.fillStyle = '#7e8ca3';
    ctx.fillText(Math.round(maxT * i / 5 / 1000) + 's', x - 10, H - 12);
  }
  ctx.fillText('阶段内时间 →', W - 90, H - 12);
  ctx.save(); ctx.translate(14, H / 2); ctx.rotate(-Math.PI / 2);
  ctx.fillText('连接已空闲时长 →', 0, 0); ctx.restore();

  points.forEach(p => {
    const x = pad + (W - pad - 10) * p.sincePhaseMS / maxT;
    const y = 10 + (H - 40) * (1 - p.idleMS / maxI);
    ctx.beginPath(); ctx.arc(x, y, 4.5, 0, Math.PI * 2);
    ctx.fillStyle = colorOf(p.truth); ctx.fill();
  });
  if (!points.length) {
    ctx.fillStyle = '#7e8ca3'; ctx.font = '13px sans-serif';
    ctx.fillText('该上游在本阶段没有错误 —— 这正是建议配置想达到的效果。', pad + 20, H / 2);
  }
}

function renderConfusion() {
  const rows = phaseData().confusion || [];
  if (!rows.length) { $('#confusion').innerHTML = '<div class="muted">暂无数据</div>'; return; }
  const gwClasses = new Set();
  rows.forEach(r => Object.keys(r.gw).forEach(k => gwClasses.add(k)));
  const classes = [...gwClasses].sort();
  const head = '<tr><th>真值 ＼ 网关分类</th>' + classes.map(c => `<th>${esc(c)}</th>`).join('') + '<th>合计</th></tr>';
  const body = rows.map(r => {
    const tds = classes.map(c => {
      const n = r.gw[c] || 0;
      // 对角口径：stale 类与多个连接错误分类相容，这里只做颜色提示
      const compatible = r.truth.includes(c.replace('gw_', '').replace('stale_conn_reuse', 'stale'))
        || (r.truth === 'truth_ok' && c === 'ok');
      const cls = n === 0 ? 'cf-zero' : (compatible ? 'cf-hit' : 'cf-miss');
      return `<td class="${cls}">${n}</td>`;
    }).join('');
    return `<tr><td>${esc(r.truth)}</td>${tds}<td>${r.total}</td></tr>`;
  }).join('');
  $('#confusion').innerHTML = `<table class="cf-table">${head}${body}</table>`;
}

function renderPostSafety() {
  const posts = phaseData().postSafety || {};
  const agg = Object.values(posts).reduce((a, p) => {
    ['totalPOST', 'deliveredPOST', 'failedPOST', 'staleUndelivered', 'retriedPOST'].forEach(k => a[k] += p[k] || 0);
    return a;
  }, { totalPOST: 0, deliveredPOST: 0, failedPOST: 0, staleUndelivered: 0, retriedPOST: 0 });
  $('#post-safety').innerHTML = `
    <table>
      <tr><td>POST 总数</td><td>${agg.totalPOST}</td></tr>
      <tr><td>上游真实收到</td><td>${agg.deliveredPOST}</td></tr>
      <tr><td>失败</td><td class="${agg.failedPOST ? 'warn' : ''}">${agg.failedPOST}</td></tr>
      <tr><td>撞车且<em>未</em>送达（本可安全重试）</td><td>${agg.staleUndelivered}</td></tr>
      <tr><td>被自动重试的 POST（必须为 0）</td><td class="${agg.retriedPOST ? 'bad' : 'good'}">${agg.retriedPOST}</td></tr>
    </table>`;
}

function renderReco() {
  const recs = state.snap.recommendations || {};
  const names = Object.keys(recs).sort();
  const shown = state.upstream ? [state.upstream] : names.slice(0, 6);
  $('#reco').innerHTML = shown.map(n => {
    const r = recs[n];
    if (!r) return '';
    return `<div class="reco-item">
      <div class="name">${esc(n)} <span class="muted">（杀手: ${esc(r.idleKiller)} = ${esc(r.idleKill)}）</span></div>
      <div class="cfg">poolIdle=${esc(r.poolIdle)} maxLife=${esc(r.poolMaxLife)} preCheck=${r.preCheck} keepAlive=${r.keepAlive}${r.keepAlive ? '(' + esc(r.keepAliveIdle) + ')' : ''}</div>
      <ul>${(r.reasons || []).map(x => `<li>${esc(x)}</li>`).join('')}</ul>
    </div>`;
  }).join('');
}

poll();
setInterval(poll, 2000);
