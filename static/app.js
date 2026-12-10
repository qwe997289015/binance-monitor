(function () {
  'use strict';
  const $ = (id) => document.getElementById(id);
  // 写入中文原文并即时翻译（避免动态文本残留中文）
  const setTxt = (el, zh) => { if (window.I18N && I18N.setText) I18N.setText(el, zh); else if (el) el.textContent = zh; };

  // ============ 付费访问：访客标识 + 统一请求封装 ============
  const CID_KEY = 'binance_monitor_cid_v1';
  function getClientId() {
    let cid = null;
    try { cid = localStorage.getItem(CID_KEY); } catch (e) {}
    if (!cid) {
      cid = 'c' + Date.now() + '_' + Math.random().toString(36).slice(2, 10);
      try { localStorage.setItem(CID_KEY, cid); } catch (e) {}
    }
    return cid;
  }
  const cid = getClientId();

  // 轻量设备指纹：同一台手机在清缓存 / 换浏览器后仍能尽量识别为同一设备
  let _fpCache = null;
  function getDeviceFp() {
    if (_fpCache) return _fpCache;
    try {
      const nav = navigator || {};
      const scr = window.screen || {};
      _fpCache = [
        nav.userAgent || '',
        nav.language || '',
        (scr.width || 0) + 'x' + (scr.height || 0),
        window.devicePixelRatio || 1,
        new Date().getTimezoneOffset(),
        nav.hardwareConcurrency || 0,
        nav.platform || '',
      ].join('|').slice(0, 240);
    } catch (e) {
      _fpCache = '';
    }
    return _fpCache;
  }
  const pay = { remaining: 7 * 60, unlocked: false, locked: false, info: null, checking: false, nextCheck: 0 };

  // 统一 fetch：自动附带 cid；网络中断或网关 5xx 时自动重试一次。
  async function requestWithRetry(url, opts, attempt) {
    attempt = attempt || 0;
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 15000);
    let res;
    try {
      res = await fetch(url, Object.assign({}, opts, { signal: controller.signal }));
    } catch (e) {
      if (attempt < 1) {
        await new Promise((resolve) => setTimeout(resolve, 800));
        return requestWithRetry(url, opts, attempt + 1);
      }
      throw new Error('网络连接中断，正在等待下次自动重连');
    } finally {
      clearTimeout(timer);
    }
    if (res.status >= 500 && attempt < 1) {
      await new Promise((resolve) => setTimeout(resolve, 800));
      return requestWithRetry(url, opts, attempt + 1);
    }
    return res;
  }

  // 统一 fetch：自动附带 cid 与设备指纹；检测到 402（试用到期未付款）时锁屏
  async function apiFetch(url, opts) {
    const sep = url.indexOf('?') >= 0 ? '&' : '?';
    const fp = getDeviceFp();
    const res = await requestWithRetry(
      url + sep + 'cid=' + encodeURIComponent(cid) + (fp ? '&fp=' + encodeURIComponent(fp) : ''),
      opts || {}
    );
    if (res.status === 402) {
      lockScreen();
      let body = null;
      try { body = await res.json(); } catch (e) {}
      throw new Error((body && body.message) || '试用已结束');
    }
    return res;
  }

  const state = {
    tickers: [], query: '', sort: 'vol', filter: 'all', scope: 'futures', scopeCounts: null,
    seconds: 15, remaining: 15, timer: null,
    selected: null, klineIv: '15m', drawerMode: 'chart', dayBaseDate: '', klineTimer: null,
    hmRange: '24h', hmFilter: 'all', drawerSeq: 0,
    hmView: { x0: 0, y0: 0, x1: 1, y1: 1 },
    hmPick: null,
    view: 'market', alertType: 'distribution', alerts: null, alertSort: 'vol',
    livePrices: {}, prevPrices: {}, liveOk: false,
    holdings: [], holdingAlerts: {}, majors: null, distNotifySeen: {},
    flows: {}, flowNotifySeen: {},
    accum: null, accumSet: {}, accFilter: 'all', accNotifySeen: {},
    pumpNotifySeen: {}, pumpNotifyQueue: [], pumpNotifyActive: false,
  };

  // 当日涨幅：优先用后端的 dayChange（0点基准），无基准时回退 24h 涨跌
  const dayChg = (x) => (x && x.dayChange != null ? x.dayChange : (x ? x.change : 0));
  // 统计卡片使用每秒推送的最低价、成交额与当日涨幅，而不是 15 秒前的快照。
  const liveInfo = (x) => (x ? (state.livePrices[x.symbol] || x) : null);
  const statDayChg = (x) => {
    const info = liveInfo(x);
    if (!info) return 0;
    const v = info.dayChange != null ? info.dayChange : (info.chg != null ? info.chg : info.change);
    return Number.isFinite(Number(v)) ? Number(v) : 0;
  };

  const fmtPrice = (v) => {
    if (!Number.isFinite(Number(v))) return '--';
    v = Number(v);
    const a = Math.abs(v);
    if (a >= 1000) return v.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    if (a >= 1) return v.toFixed(4);
    if (a >= 0.01) return v.toFixed(5);
    return v.toFixed(8);
  };
  const fmtVol = (v) => {
    v = Number(v) || 0;
    if (v >= 1e9) return (v / 1e9).toFixed(2) + 'B';
    if (v >= 1e6) return (v / 1e6).toFixed(2) + 'M';
    if (v >= 1e3) return (v / 1e3).toFixed(2) + 'K';
    return v.toFixed(0);
  };
  const fmtPct = (v) => Number.isFinite(Number(v)) ? (v >= 0 ? '+' : '') + Number(v).toFixed(2) + '%' : '--';
  const dirCls = (v) => (v >= 0 ? 'up' : 'down');

  async function load() {
    try {
      const res = await apiFetch('/api/tickers?scope=' + state.scope, { cache: 'no-store' });
      const j = await res.json();
      if (j.error) throw new Error(j.error);
      // 兜底：已停止交易的旧代码一律不进列表（后端已过滤，这里防旧缓存/竞态）
      state.tickers = (j.data || []).filter((x) => x.tradable !== false);
      state.scopeCounts = j.counts || null;
      state.dayBaseDate = j.dayBaseDate || '';
      render();
      setTxt($('statusText'), '数据已连接');
      $('statusDot').className = 'dot ok';
      $('lastUpdate').textContent = new Date(j.serverTime).toLocaleTimeString('zh-CN', { hour12: false });
      state.remaining = state.seconds;
    } catch (e) {
      if (pay.locked) return;
      setTxt($('statusText'), state.tickers.length ? '实时行情重连中…' : '连接中断，正在自动重试…');
      $('statusDot').className = 'dot err';
    }
  }

  function render() {
    renderStats();
    renderTable();
    if (window.I18N) I18N.apply();
  }

  function renderStats() {
    const t = state.tickers;
    $('statTotal').textContent = t.length;
    const c = state.scopeCounts || {};
    let scopeText;
    if (state.scope === 'futures') scopeText = 'U 本位合约 · ' + (c.futures || t.length) + ' 个';
    else if (state.scope === 'spot') scopeText = '纯现货（无合约）· ' + (c.spot || t.length) + ' 个';
    else scopeText = '合约 ' + (c.futures || 0) + ' · 现货 ' + (c.spot || 0);
    $('statScopeFoot').textContent = window.I18N ? I18N.t(scopeText) : scopeText;
    const up = t.filter((x) => statDayChg(x) > 0).length;
    const down = t.filter((x) => statDayChg(x) < 0).length;
    $('statUp').textContent = up;
    $('statDown').textContent = down;
    const avg = t.length ? t.reduce((s, x) => s + statDayChg(x), 0) / t.length : 0;
    $('statAvg').textContent = fmtPct(avg);
    $('statAvg').className = 'stat-value ' + dirCls(avg);
    const vol = t.reduce((s, x) => s + ((liveInfo(x) || {}).vol || 0), 0);
    $('statVol').textContent = fmtVol(vol);
    const top = t.reduce((m, x) => (!m || statDayChg(x) > statDayChg(m) ? x : m), null);
    state.topSym = top ? top.symbol : null;
    if (top) {
      $('statTop').textContent = top.base + '/USDT';
      $('statTopChg').textContent = fmtPct(statDayChg(top));
      $('statTopChg').className = 'stat-foot ' + dirCls(statDayChg(top));
    }
    $('footerCount').textContent = t.length;
  }

  function visibleRows() {
    let arr = state.tickers.slice();
    const q = state.query.trim().toUpperCase();
    if (q) arr = arr.filter((x) => x.symbol.includes(q) || (x.aliases || []).some((a) => a.includes(q)));
    if (state.filter === 'up') arr = arr.filter((x) => dayChg(x) > 0);
    if (state.filter === 'down') arr = arr.filter((x) => dayChg(x) < 0);
    const s = state.sort;
    if (s === 'vol') arr.sort((a, b) => b.vol - a.vol);
    else if (s === 'changeDesc') arr.sort((a, b) => dayChg(b) - dayChg(a));
    else if (s === 'changeAsc') arr.sort((a, b) => dayChg(a) - dayChg(b));
    else if (s === 'price') arr.sort((a, b) => b.price - a.price);
    else if (s === 'priceAsc') arr.sort((a, b) => a.price - b.price);
    else if (s === 'name') arr.sort((a, b) => a.base.localeCompare(b.base));
    return arr;
  }

  // ============ 资金流统计窗口的时间口径 ============
  var FLOW_WIN_MIN = 15;
  function hhmm(ms) {
    const d = new Date(ms);
    return ('0' + d.getHours()).slice(-2) + ':' + ('0' + d.getMinutes()).slice(-2);
  }
  // 结束时刻往前推 win 分钟，返回 04:15–04:30
  function flowWinText(winMin, endMs) {
    const w = (Number(winMin) || FLOW_WIN_MIN) * 60000;
    const end = Math.floor((Number(endMs) || Date.now()) / 60000) * 60000;
    return hhmm(end - w) + '–' + hhmm(end);
  }
  // 最近一次全市场资金流扫描的完成时刻（毫秒）
  function flowEndMs() {
    return state.flowTs || Date.now();
  }
  // 数据新鲜度：12 秒前 / 3 分钟前
  function fmtAgo(ms) {
    const n = Number(ms) || 0;
    if (!n) return '--';
    const d = Math.max(0, Date.now() - n);
    const zh = !window.I18N || I18N.getLang() === 'zh';
    if (d < 60000) {
      const s = Math.max(1, Math.round(d / 1000));
      return zh ? s + ' 秒前' : s + 's ago';
    }
    if (d < 3600000) {
      const m = Math.round(d / 60000);
      return zh ? m + ' 分钟前' : m + 'm ago';
    }
    const h = Math.round(d / 3600000);
    return zh ? h + ' 小时前' : h + 'h ago';
  }
  // 悬停说明：统计区间 + 检测时间
  function flowTitle(winMin, endMs, ts) {
    const w = Number(winMin) || FLOW_WIN_MIN;
    return '统计区间 ' + flowWinText(w, endMs) + '，' + fmtAgo(ts || endMs) +
      '检测（近 ' + w + ' 分钟主动买入 − 主动卖出）';
  }
  // 表头小字：这批资金是什么时候扫出来的
  function updateFlowWinLabel() {
    const el = $('flowWinLabel');
    if (!el) return;
    const ts = flowEndMs();
    el.textContent = fmtAgo(ts);
    el.title = flowTitle(FLOW_WIN_MIN, ts, ts);
  }

  // 资金流单元格：净额为正显示绿色 +，为负显示红色 -
  function flowCell(x) {
    const f = state.flows[x.symbol];
    if (!f) return '<td class="num mono dim" data-flow-sym="' + x.symbol + '">--</td>';
    const n = Number(f.net) || 0;
    const cls = n >= 0 ? 'up' : 'down';
    const txt = (n >= 0 ? '+' : '-') + fmtVol(Math.abs(n));
    return '<td class="num mono flow-net ' + cls + '" data-flow-sym="' + x.symbol + '" title="' +
      flowTitle(FLOW_WIN_MIN, f.ts || flowEndMs(), f.ts) + '">' + txt + '</td>';
  }

  // 币种图标：服务端代理缓存，加载失败退回首字母色块
  function coinLogo(base, cls) {
    const b = String(base || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 16);
    if (!b) return '';
    let h = 0;
    for (let i = 0; i < b.length; i++) h = (h * 33 + b.charCodeAt(i)) % 360;
    return '<span class="coin-logo' + (cls ? ' ' + cls : '') + '" data-l="' + b.slice(0, 2) +
      '" style="--lc:hsl(' + h + ',46%,36%)">' +
      '<img src="/coinicon/' + b + '.png" alt="" loading="lazy" decoding="async" onerror="this.remove()">' +
      '</span>';
  }

  // 表头「最新价 / 今日涨跌」排序：点一次按该列降序，再点切换升序
  var SORT_COL = {
    price: { desc: 'price', asc: 'priceAsc' },
    change: { desc: 'changeDesc', asc: 'changeAsc' },
  };
  function syncSortUI() {
    document.querySelectorAll('.th-sort').forEach(function (btn) {
      const c = SORT_COL[btn.dataset.sort];
      const on = !!c && (state.sort === c.desc || state.sort === c.asc);
      btn.classList.toggle('on', on);
      const ar = btn.querySelector('.sort-ar');
      if (ar) ar.textContent = on ? (state.sort === c.asc ? '▲' : '▼') : '⇅';
      btn.setAttribute('aria-sort', !on ? 'none' : (state.sort === c.asc ? 'ascending' : 'descending'));
    });
    const sel = $('sortSelect');
    if (sel && sel.value !== state.sort && Array.prototype.some.call(sel.options, function (o) { return o.value === state.sort; })) {
      sel.value = state.sort;
    }
  }

  function renderTable() {
    const arr = visibleRows();
    const body = $('tableBody');
    if (!arr.length) {
      body.innerHTML = '<tr><td colspan="10" class="loading">没有匹配的币种</td></tr>';
      return;
    }
    body.innerHTML = arr.map((x, i) => {
      const pos = x.high > x.low ? Math.max(0, Math.min(100, (x.price - x.low) / (x.high - x.low) * 100)) : 50;
      return '<tr data-sym="' + x.symbol + '">' +
        '<td class="col-rank">' + (i + 1) + '</td>' +
        '<td class="col-sym">' + coinLogo(x.base) +
          '<span class="coin-name">' + x.base + '</span><span class="coin-quote">/USDT</span>' +
          '<span class="mk ' + (x.futures ? 'mk-fut' : 'mk-spot') + '">' + (x.futures ? '合约' : '现货') + '</span>' +
          '<span class="sym-vol">' + (x.futures ? '合约' : '现货') + ' · 24h ' + fmtVol(x.vol) + '</span></td>' +
        '<td class="num mono live-price" data-sym="' + x.symbol + '">' + fmtPrice(x.price) + '</td>' +
        '<td class="num mono live-chg ' + dirCls(dayChg(x)) + '" data-sym="' + x.symbol + '" data-day="1">' + fmtPct(dayChg(x)) + '</td>' +
        '<td class="num mono dim">' + fmtVol(x.vol) + '</td>' +
        flowCell(x) +
        '<td class="num mono dim">' + fmtPrice(x.high) + '</td>' +
        '<td class="num mono dim">' + fmtPrice(x.low) + '</td>' +
        '<td class="col-range"><div class="range"><div class="range-fill ' + dirCls(x.change) + '" style="left:' + pos + '%"></div></div></td>' +
        '<td class="col-act"><button class="link-btn" data-sym="' + x.symbol + '">K线</button></td>' +
        '</tr>';
    }).join('');
    body.querySelectorAll('tr[data-sym]').forEach((tr) => {
      tr.addEventListener('click', () => openDrawer(tr.dataset.sym));
    });
    markAccumDots();
  }

  // 只刷新资金流单元格，避免整表重绘导致滚动跳位
  function refreshFlowCells() {
    const body = $('tableBody');
    if (!body) return;
    body.querySelectorAll('td[data-flow-sym]').forEach((td) => {
      const sym = td.getAttribute('data-flow-sym');
      const f = state.flows[sym];
      if (!f) { td.className = 'num mono dim'; td.textContent = '--'; return; }
      const n = Number(f.net) || 0;
      td.className = 'num mono flow-net ' + (n >= 0 ? 'up' : 'down');
      td.textContent = (n >= 0 ? '+' : '-') + fmtVol(Math.abs(n));
      td.title = flowTitle(FLOW_WIN_MIN, f.ts || flowEndMs(), f.ts);
    });
  }

  // ============ 资金流向：主力买入 / 卖出 USDT 金额 ============
  var FLOW_ALERT_MIN = 1000000;  // 净额绝对值达到 100 万 USDT 才提示
  var FLOW_ALERT_RATIO = 0.15;   // 且占该窗口主动成交额 15% 以上

  async function loadFlows() {
    try {
      const res = await apiFetch('/api/flows', { cache: 'no-store' });
      if (!res.ok) return;
      const j = await res.json();
      if (!j.data) return;
      state.flows = j.data;
      state.flowTs = (j.meta && j.meta.ts ? j.meta.ts * 1000 : 0) || j.ts || Date.now();
      updateFlowWinLabel();
      refreshFlowCells();
      processFlowAlerts();
      if (state.majors) renderMajors();
    } catch (e) { /* 网络波动时保留上次结果 */ }
  }

  function processFlowAlerts() {
    if (pay.locked) return;
    const now = Date.now();
    const hits = [];
    Object.keys(state.flows).forEach((sym) => {
      const f = state.flows[sym];
      const net = Number(f.net) || 0;
      const total = Number(f.total) || 0;
      if (Math.abs(net) < FLOW_ALERT_MIN) return;
      if (!total || Math.abs(net) / total < FLOW_ALERT_RATIO) return;
      if (now - (state.flowNotifySeen[sym] || 0) < 10 * 60 * 1000) return;
      hits.push({ sym: sym, f: f, net: net });
    });
    if (!hits.length) return;
    hits.sort((a, b) => Math.abs(b.net) - Math.abs(a.net));
    hits.slice(0, 2).forEach((h) => {
      state.flowNotifySeen[h.sym] = now;
      const isIn = h.net > 0;
      const amt = fmtVol(Math.abs(h.net)) + ' USDT';
      pushToast({
        type: isIn ? 'inflow' : 'outflow',
        base: h.sym.replace('USDT', ''),
        symbol: h.sym,
        amount: (isIn ? '+' : '-') + amt,
        desc: '近 ' + (h.f.win || 15) + ' 分钟主动' + (isIn ? '买入' : '卖出') +
          ' ' + fmtVol(isIn ? h.f.buy : h.f.sell) + ' USDT，净' +
          (isIn ? '流入' : '流出') + ' ' + amt,
      });
    });
  }

  async function loadDrawerFlow(sym) {
    const box = $('flowPanel');
    if (!box) return;
    box.innerHTML = '<div class="flow-loading">加载资金流向…</div>';
    try {
      const res = await apiFetch('/api/flow?symbol=' + encodeURIComponent(sym), { cache: 'no-store' });
      if (state.selected !== sym) return;
      if (!res.ok) { box.innerHTML = '<div class="flow-loading">该币种暂无资金流数据</div>'; return; }
      const j = await res.json();
      if (state.selected !== sym) return;
      renderFlowPanel(j);
    } catch (e) {
      if (state.selected === sym) box.innerHTML = '<div class="flow-loading">资金流加载失败，稍后重试</div>';
    }
  }

  function renderFlowPanel(j) {
    const box = $('flowPanel');
    if (!box) return;
    const f = j.flow || {};
    const b = j.book;
    const cell = (label, val, cls) =>
      '<div class="flow-cell"><span>' + label + '</span><b class="' + (cls || '') + '">' + val + '</b></div>';
    const net = Number(f.net) || 0;
    const netCls = net >= 0 ? 'up' : 'down';
    const fwinMin = f.win || 15;
    let html = '<div class="flow-head"><b>资金流向</b><em title="统计区间 ' +
      flowWinText(fwinMin, f.ts || j.ts) + '"><span>主动成交额</span> · ' + fwinMin + 'm · ' +
      fmtAgo(f.ts || j.ts) + '</em></div>' +
      cell('主动买入', fmtVol(f.buy) + ' USDT', 'up') +
      cell('主动卖出', fmtVol(f.sell) + ' USDT', 'down') +
      cell('主力净流入', (net >= 0 ? '+' : '-') + fmtVol(Math.abs(net)) + ' USDT', netCls);
    if (b) {
      const ratio = b.ratio;
      html += cell('卖单挂单 · 前100档', fmtVol(b.askUsd) + ' USDT', '') +
        cell('买单挂单 · 前100档', fmtVol(b.bidUsd) + ' USDT', '') +
        cell('卖买比', ratio == null ? '--' : ratio.toFixed(2) + ' <span>' + (ratio >= 1 ? '卖压重' : '买盘厚') + '</span>',
          ratio == null ? '' : (ratio >= 1 ? 'down' : 'up'));
    }
    html += '<div class="flow-note">主动买入/卖出按 1 分钟 K 线的主动成交额统计，反映这段时间吃单方向；挂单金额为当前订单簿前 100 档合计，属于未成交的委托。两者均为估算口径，不构成投资建议。</div>';
    box.innerHTML = html;
    if (window.I18N) I18N.apply();
  }

  async function openDrawer(sym) {
    state.selected = sym;
    $('drawer').classList.remove('blocked-mode');
    const x = state.tickers.find((t) => t.symbol === sym);
    const dBase = x ? x.base : sym.replace('USDT', '');
    // 标题右侧标出这个币属于哪个市场：有 U 本位合约的标「合约」，纯现货标「现货」
    const isFut = x ? !!x.futures : (state.scope !== 'spot');
    const mkTxt = window.I18N && I18N.t ? I18N.t(isFut ? '合约' : '现货') : (isFut ? '合约' : '现货');
    $('drawerTitle').innerHTML = coinLogo(dBase, 'lg') + '<span>' + dBase + '/USDT</span>' +
      '<span class="mk mk-lg ' + (isFut ? 'mk-fut' : 'mk-spot') + '">' + mkTxt + '</span>';
    $('drawerSub').textContent = 'Binance · 公开行情';
    const dInfo = state.livePrices[sym];
    $('drawerPrice').textContent = dInfo ? fmtPrice(dInfo.price) : (x ? fmtPrice(x.price) : '--');
    $('drawerPrice').setAttribute('data-sym', sym);
    $('drawerPrice').className = 'dp-main live-price';
    $('drawerChange').textContent = dInfo ? fmtPct(dInfo.chg) : (x ? fmtPct(x.change) : '--');
    $('drawerChange').setAttribute('data-sym', sym);
    $('drawerChange').className = 'dp-chg live-chg ' + dirCls(dInfo ? dInfo.chg : (x ? x.change : 0));

    // 不在列表里的币（多见于持仓中的旧代码）：先确认交易状态，已下架就不发图表请求
    let blocked = null;
    if (dInfo && dInfo.tradable === false) {
      blocked = dInfo;
    } else if (!x) {
      const info = await fetchSymbolState(sym);
      if (info && info.tradable === false) blocked = info;
    }

    if (blocked) {
      const alias = blocked.aliasTradable ? blocked.aliasSymbol : null;
      $('drawerPrice').textContent = '--';
      $('drawerChange').textContent = '--';
      $('drawerChange').className = 'dp-chg live-chg';
      $('drawer').classList.add('blocked-mode');
      $('flowPanel').innerHTML = '';
      $('detailGrid').innerHTML = alias
        ? '<div class="detail-item"><span>状态</span><b>已更名为 ' + alias.replace('USDT', '') + '</b></div>'
        : '<div class="detail-item"><span>状态</span><b>币安已停止交易</b></div>';
      $('drawer').classList.add('open');
      lockBodyScroll();
      $('drawerMask').classList.add('show');
      syncDrawerMode();
      renderSymbolNotice(alias ? { renamedTo: alias } : {}, state.drawerMode);
      // 已彻底停止交易（且无更名后继续交易的新代码）：从列表/持仓/观察里清掉
      if (!alias) dropStopped(sym);
      return;
    }

    if (x) {
      const items = [
        ['24h 最高', fmtPrice(x.high)], ['24h 最低', fmtPrice(x.low)],
        ['24h 开盘', fmtPrice(x.open)], ['24h 成交额', fmtVol(x.vol) + ' USDT'],
        ['24h 交易笔数', x.trades.toLocaleString()], ['24h 涨跌额', fmtPrice(x.changeAbs)],
      ];
      $('detailGrid').innerHTML = items.map((it) =>
        '<div class="detail-item"><span>' + it[0] + '</span><b>' + it[1] + '</b></div>'
      ).join('');
    } else {
      $('detailGrid').innerHTML = '<div class="detail-item"><span>提示</span><b>该币种暂不在当前行情缓存中，K 线图仍可正常查看</b></div>';
    }
    $('drawer').classList.add('open');
    lockBodyScroll();
    $('drawerMask').classList.add('show');
    syncDrawerMode();
    loadDrawerFlow(sym);
    await loadDrawerView();
  }

  // 查询单个币种的交易状态（用于列表外的旧币/持仓）
  async function fetchSymbolState(sym) {
    try {
      const res = await apiFetch('/api/live', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ symbols: [sym] }),
        cache: 'no-store',
      });
      if (!res.ok) return null;
      const j = await res.json();
      return (j.data || {})[sym] || null;
    } catch (e) {
      return null;
    }
  }

  // 抽屉打开期间锁定背景滚动：手机上拖动时不会再被拉出橡皮筋（整页下坠变形）
  let _lockY = 0;
  function lockBodyScroll() {
    _lockY = window.scrollY || window.pageYOffset || 0;
    const b = document.body;
    b.style.position = 'fixed';
    b.style.top = (-_lockY) + 'px';
    b.style.left = '0';
    b.style.right = '0';
    b.style.width = '100%';
  }
  function unlockBodyScroll() {
    const b = document.body;
    if (b.style.position !== 'fixed') return;
    b.style.position = '';
    b.style.top = '';
    b.style.left = '';
    b.style.right = '';
    b.style.width = '';
    window.scrollTo(0, _lockY);
  }

  function closeDrawer() {
    $('drawer').classList.remove('open');
    $('drawerMask').classList.remove('show');
    unlockBodyScroll();
    stopKlineCountdown();
    if (hmObserver) { hmObserver.disconnect(); hmObserver = null; }
    stopVVListen();
    if (hmWinResize) {
      window.removeEventListener('resize', hmWinResize);
      window.removeEventListener('orientationchange', hmWinResize);
      hmWinResize = null;
    }
  }

  function syncDrawerMode() {
    document.querySelectorAll('#drawerTabs .drawer-tab').forEach((b) => {
      b.classList.toggle('active', b.dataset.mode === state.drawerMode);
    });
    const heat = state.drawerMode === 'heatmap';
    $('drawer').classList.toggle('hm-mode', heat);
    $('heatmapNote').classList.toggle('show', heat);
    $('klineTitle').textContent = heat ? '清算热力图' : 'K 线图';
    const head = document.querySelector('.kline-head');
    if (head) head.style.display = heat ? 'none' : '';
    if (heat) stopKlineCountdown();
    else if (state.selected && document.querySelector('.kline-svg')) startKlineCountdown();
  }

  function loadDrawerView() {
    // 每次切换视图递增序号：慢请求（清算热力图要算十几秒）回来时如果已经不是当前视图，直接丢弃，
    // 否则会出现「已经切回 K 线图，画面却突然变回热力图」的错乱。
    state.drawerSeq = (state.drawerSeq || 0) + 1;
    return state.drawerMode === 'heatmap'
      ? loadLiquidationHeatmap(state.drawerSeq)
      : loadKlines(false, state.drawerSeq);
  }

  async function loadLiquidationHeatmap(seq) {
    const box = $('chartBox');
    const sym = state.selected;
    const mine = seq === undefined ? ++state.drawerSeq : seq;
    const alive = () => mine === state.drawerSeq && state.drawerMode === 'heatmap' && state.selected === sym;
    box.classList.add('hm-on');
    state.hmView = { x0: 0, y0: 0, x1: 1, y1: 1 };
    state.hmPick = null;
    box.innerHTML = '<div class="chart-loading">正在计算清算热力图…</div>';
    try {
      const url = '/api/liquidation-heatmap?symbol=' + encodeURIComponent(sym) +
        '&range=' + state.hmRange;
      const res = await apiFetch(url);
      const j = await res.json();
      if (!alive()) return;
      if (res.status === 409) { renderSymbolNotice(j, 'heatmap'); return; }
      if (j.error) throw new Error(j.error);
      renderHeatmapPanel(j);
    } catch (e) {
      if (!alive()) return;
      box.innerHTML = '<div class="chart-loading">清算热力图加载失败：' + e.message + '</div>';
    }
  }

  // 已下架 / 已更名币种的统一占位提示（不再显示“加载失败”）
  function renderSymbolNotice(j, mode) {
    const box = $('chartBox');
    const drawer = $('drawer');
    if (drawer) drawer.classList.add('blocked-mode');
    const sym = state.selected || '';
    const base = sym.endsWith('USDT') ? sym.slice(0, -4) : sym;
    const renamed = j && j.renamedTo;
    const newBase = renamed ? String(renamed).replace('USDT', '') : '';
    const what = mode === 'heatmap' ? '清算热力图' : 'K 线';
    let html = '<div class="sym-block">' +
      '<div class="sym-block-title">' + (renamed
        ? base + '/USDT 已更名为 ' + newBase + '/USDT'
        : base + '/USDT 已停止交易') + '</div>' +
      '<div class="sym-block-desc">' + (renamed
        ? '币安已用新代码 ' + newBase + ' 继续交易，旧交易对不再提供 ' + what + '。'
        : '币安已下架该交易对，' + what + '和实时价格不再提供，持仓请以币安账户为准。') +
      '</div>' +
      (renamed ? '<button class="sym-block-btn" type="button" data-jump="' + renamed + '">查看 ' + newBase + '/USDT</button>' : '') +
      '</div>';
    box.classList.remove('hm-on');
    box.innerHTML = html;
    box.querySelectorAll('[data-jump]').forEach((b) => {
      b.addEventListener('click', () => openDrawer(b.dataset.jump));
    });
    $('drawerSub').textContent = renamed
      ? 'Binance · 已更名为 ' + newBase
      : 'Binance · 已停止交易';
  }

  // 热力色阶：深紫 -> 紫红 -> 粉红 -> 橙 -> 米白（贴近 Coinglass 清算地图）
  const HM_RAMP = (function () {
    const stops = [
      [0.00, [22, 7, 38]],
      [0.12, [46, 11, 66]],
      [0.26, [78, 14, 88]],
      [0.40, [116, 18, 98]],
      [0.54, [156, 22, 100]],
      [0.66, [196, 32, 96]],
      [0.76, [225, 60, 78]],
      [0.86, [247, 116, 58]],
      [0.94, [255, 178, 88]],
      [1.00, [255, 238, 178]],
    ];
    const out = [];
    for (let i = 0; i < 64; i++) {
      const t = i / 63;
      let a = stops[0], b = stops[stops.length - 1];
      for (let k = 0; k < stops.length - 1; k++) {
        if (t >= stops[k][0] && t <= stops[k + 1][0]) { a = stops[k]; b = stops[k + 1]; break; }
      }
      const f = (t - a[0]) / (b[0] - a[0] || 1);
      const rgb = a[1].map((v, idx) => Math.round(v + (b[1][idx] - v) * f));
      out.push('rgb(' + rgb.join(',') + ')');
    }
    return out;
  })();

  function hmColor(v) {
    return HM_RAMP[Math.max(0, Math.min(63, Math.round(v * 63)))];
  }

  function hmAmount(v) {
    if (!v && v !== 0) return '--';
    const n = Number(v);
    if (n >= 1e8) return (n / 1e8).toFixed(2) + '亿';
    if (n >= 1e4) return (n / 1e4).toFixed(2) + '万';
    return n.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  }

  // 按最大清算点的价位，从 amounts[] 取对应的真实爆仓金额（USDT）。
  // 不能直接用 shortMax/longMax.strength：CoinGlass/Ironflow 数据源里它是 0~1 比例。
  function hmMaxAmount(j, mx) {
    if (!mx) return 0;
    const prices = j.prices || [], amounts = j.amounts || [];
    if (!prices.length || !amounts.length) return Number(mx.strength) || 0;
    let bi = 0, bd = Infinity;
    for (let i = 0; i < prices.length; i++) {
      const d = Math.abs(prices[i] - mx.price);
      if (d < bd) { bd = d; bi = i; }
    }
    return Number(amounts[bi]) || 0;
  }

  function hmRoundRect(ctx, x, y, w, h, r) {
    r = Math.min(r, h / 2, w / 2);
    ctx.beginPath();
    ctx.moveTo(x + r, y);
    ctx.lineTo(x + w - r, y);
    ctx.quadraticCurveTo(x + w, y, x + w, y + r);
    ctx.lineTo(x + w, y + h - r);
    ctx.quadraticCurveTo(x + w, y + h, x + w - r, y + h);
    ctx.lineTo(x + r, y + h);
    ctx.quadraticCurveTo(x, y + h, x, y + h - r);
    ctx.lineTo(x, y + r);
    ctx.quadraticCurveTo(x, y, x + r, y);
    ctx.closePath();
  }

  const HM_RANGE_LABELS = { '24h': '24小时', '3d': '3天', '7d': '7天', '30d': '30天' };

  function hmPx(n) {
    const v = Number(n);
    if (!isFinite(v)) return '--';
    if (v >= 1000) return v.toFixed(0);
    if (v >= 100) return v.toFixed(2);
    if (v >= 1) return v.toFixed(3);
    return String(Number(v.toPrecision(4)));
  }

  function hmZoneRow(zones, cls, label) {
    // 按价格由近到远排列（多单在上方往下、空单在下方往上），比按强度排序更好读
    const list = (zones || []).slice(0, 3)
      .sort((a, b) => (cls === 'long' ? b.price - a.price : a.price - b.price));
    const head = '<span class="hms-zk ' + cls + '">' + label + '</span>';
    if (!list.length) {
      return '<div class="hms-zrow">' + head + '<span class="hms-zv hms-empty">暂无明显堆积</span></div>';
    }
    const cells = list.map((z) => {
      const d = Number(z.distancePct || 0);
      const ds = (d > 0 ? '+' : '') + d.toFixed(1) + '%';
      return '<span class="hms-zv">' + hmPx(z.price) +
        '<i class="hms-zd ' + (d > 0 ? 'up' : 'dn') + '">' + ds + '</i></span>';
    }).join('');
    return '<div class="hms-zrow">' + head + '<span class="hms-zlist">' + cells + '</span></div>';
  }

  // 多空爆仓点位 + 多空比例（现价上方=空单爆仓，下方=多单爆仓）
  function hmStatsHtml(j) {
    const longPct = Number.isFinite(j.longPct) ? j.longPct : 50;
    const shortPct = Number.isFinite(j.shortPct) ? j.shortPct : 100 - longPct;
    const ratio = j.ratio == null ? null : Number(j.ratio);
    const ratioStr = ratio == null ? '—' : (ratio >= 10 ? ratio.toFixed(1) : ratio.toFixed(2));
    const extreme = longPct >= 90 || shortPct >= 90;
    const topRight = extreme
      ? '<span class="hms-ratio">多 <b class="lg">' + longPct + '%</b> · 空 <b class="sh">' + shortPct + '%</b></span>'
      : '<span class="hms-ratio">多 : 空 = <b>' + ratioStr + '</b> : 1</span>';
    const hint = longPct >= 85
      ? '下方多单堆积厚重、上方空单已基本清空，回落易连环爆仓'
      : (shortPct >= 85
        ? '上方空单堆积厚重、下方多单已基本清空，拉升易连环爆仓'
        : (longPct >= 60
          ? '下方多单爆仓更密，下跌更易连环触发'
          : (shortPct >= 60 ? '上方空单爆仓更密，上涨更易连环触发' : '上下爆仓量接近，方向性磁吸不明显')));
    return '<div class="hm-stats">' +
      '<div class="hms-top">' +
        '<span class="hms-label">多空爆仓比例</span>' +
        topRight +
      '</div>' +
      '<div class="hms-bar">' +
        '<i class="hms-seg long" style="width:' + longPct + '%"></i>' +
        '<i class="hms-seg short" style="width:' + shortPct + '%"></i>' +
      '</div>' +
      '<div class="hms-legs">' +
        '<span><i class="hm-dot long"></i>多单 ' + hmAmount(j.longTotal) + '</span>' +
        '<span><i class="hm-dot short"></i>空单 ' + hmAmount(j.shortTotal) + '</span>' +
      '</div>' +
      '<div class="hms-hint">' + hint + '</div>' +
      hmZoneRow(j.longZones, 'long', '多单爆仓点位') +
      hmZoneRow(j.shortZones, 'short', '空单爆仓点位') +
    '</div>';
  }

  function renderHeatmapPanel(j) {
    const box = $('chartBox');
    box.classList.add('hm-on');
    const upd = new Date(j.ts || Date.now());
    const p2 = (n) => String(n).padStart(2, '0');
    const updStr = p2(upd.getHours()) + ':' + p2(upd.getMinutes()) + ':' + p2(upd.getSeconds());
    const amts = j.amounts || [];
    const maxAll = amts.length ? Math.max.apply(null, amts) : 0;
    const opts = ['24h', '3d', '7d', '30d'].map((k) =>
      '<option value="' + k + '"' + (state.hmRange === k ? ' selected' : '') + '>' + HM_RANGE_LABELS[k] + '</option>'
    ).join('');
    const fopts = [['all', '最大清算 全部'], ['short', '只看空单'], ['long', '只看多单']].map((it) =>
      '<option value="' + it[0] + '"' + (state.hmFilter === it[0] ? ' selected' : '') + '>' + it[1] + '</option>'
    ).join('');
    box.innerHTML =
      '<div class="hm-bar">' +
        '<select class="hm-sel" data-hm="range">' + opts + '</select>' +
        '<select class="hm-sel" data-hm="filter">' + fopts + '</select>' +
        '<span class="hm-upd">' + updStr + '</span>' +
      '</div>' +
      '<div class="hm-stage"><canvas class="hm-canvas"></canvas></div>' +
      '<div class="hm-scale">' +
        '<span class="hm-scale-lo">&gt; 0%</span>' +
        '<i class="hm-scale-bar"></i>' +
        '<span class="hm-scale-hi">&lt; 100% · 最大 ' + hmAmount(maxAll) + '</span>' +
      '</div>' +
      hmStatsHtml(j) +
      '<div class="hm-foot">' +
        '<span class="hm-tip">点价格看爆仓量 · 再点取消</span>' +
        '<span class="hm-tag">' + (j.model === 'coinglass' ? 'CoinGlass 实时'
          : j.model === 'ironflow' ? 'Hyperliquid 真实清算'
          : j.model === 'ironflow_map' ? 'Hyperliquid 清算档位'
          : j.model === 'force' ? '币安强平流'
          : j.model === 'oi' ? 'Hyperliquid OI 估算' : 'K线估算') + '</span>' +
      '</div>';
    box.querySelectorAll('.hm-sel').forEach((sel) => {
      sel.addEventListener('change', () => {
        if (sel.dataset.hm === 'range') {
          state.hmRange = sel.value;
          state.hmView = { x0: 0, y0: 0, x1: 1, y1: 1 };
          state.hmPick = null;
          loadLiquidationHeatmap();
        } else {
          state.hmFilter = sel.value;
          hmRepaint();
        }
      });
    });
    drawHeatmapCanvas(j);
  }

  let hmObserver = null;
  let hmWinResize = null;
  let hmVVResize = null;

  let hmRaf = 0;

  function hmRepaint() {
    const cv = document.querySelector('.hm-canvas');
    if (!cv || !cv._j) return;
    const j = cv._j;
    cancelAnimationFrame(hmRaf);
    hmRaf = requestAnimationFrame(() => paintHeatmap(cv, j));
  }

  // 价格命中的换算在 paintHeatmap 里写入 cv._geo.rowAt，点击时直接反查最近的价格行
  function bindHeatClick(cv) {
    if (cv._click) return;
    cv._click = true;
    const local = (e) => {
      const r = cv.getBoundingClientRect();
      return {
        x: (e.clientX - r.left) * (cv.clientWidth / (r.width || 1)),
        y: (e.clientY - r.top) * (cv.clientHeight / (r.height || 1)),
      };
    };
    let down = null;

    cv.addEventListener('pointerdown', (e) => {
      down = { x: e.clientX, y: e.clientY, t: Date.now() };
    });

    cv.addEventListener('pointerup', (e) => {
      if (!down) return;
      const moved = Math.hypot(e.clientX - down.x, e.clientY - down.y);
      const quick = Date.now() - down.t < 700;
      down = null;
      // 拖动/捏合或长按不当作点击，避免翻页时误触
      if (moved > 9 || !quick) return;
      const g = cv._geo;
      if (!g || !g.rowAt) return;
      const p = local(e);
      if (p.x < g.padL || p.x > g.plotR || p.y < g.padT || p.y > g.plotB) return;
      const row = g.rowAt(p.y);
      // 再点同一价位取消选中
      if (state.hmPick && state.hmPick.row === row) {
        state.hmPick = null;
      } else {
        state.hmPick = { row: row, x: p.x, y: p.y };
      }
      hmRepaint();
    });

    cv.addEventListener('pointercancel', () => { down = null; });
  }

  function stopVVListen() {
    if (hmVVResize && window.visualViewport) {
      window.visualViewport.removeEventListener('resize', hmVVResize);
      window.visualViewport.removeEventListener('scroll', hmVVResize);
    }
    hmVVResize = null;
  }

  function drawHeatmapCanvas(j) {
    const stage = document.querySelector('.hm-stage');
    const cv = document.querySelector('.hm-canvas');
    if (!stage || !cv) return;
    bindHeatClick(cv);
    stopVVListen();
    if (hmObserver) { hmObserver.disconnect(); hmObserver = null; }
    if (hmWinResize) { window.removeEventListener('resize', hmWinResize); hmWinResize = null; }
    let raf = 0;
    const paint = () => {
      cancelAnimationFrame(raf);
      raf = requestAnimationFrame(() => paintHeatmap(cv, j));
    };
    paint();
    // 视口高度变化（旋转屏幕、浏览器工具栏收起）时重算画布高度
    hmWinResize = () => paint();
    window.addEventListener('resize', hmWinResize);
    window.addEventListener('orientationchange', hmWinResize);
    // 手机双指放大页面时，浏览器是把画布位图直接拉伸（不重排），会糊成一片。
    // 监听 visualViewport，按当前缩放倍数重绘一张更高密度的位图，放大后依然清晰。
    if (window.visualViewport) {
      let vvTimer = 0;
      let lastScale = window.visualViewport.scale || 1;
      hmVVResize = () => {
        const s = window.visualViewport.scale || 1;
        // 只有缩放倍数真的变了才重绘；页面滚动不重画，避免拖动时掉帧
        if (Math.abs(s - lastScale) < 0.02) return;
        lastScale = s;
        clearTimeout(vvTimer);
        vvTimer = setTimeout(() => paint(), 120);
      };
      window.visualViewport.addEventListener('resize', hmVVResize);
      window.visualViewport.addEventListener('scroll', hmVVResize);
    }
    if (window.ResizeObserver) {
      hmObserver = new ResizeObserver(() => paint());
      hmObserver.observe(stage);
    }
  }

  function paintHeatmap(cv, j) {
    const stage = cv.parentElement;
    const W = Math.max(280, Math.floor(stage.clientWidth || 340));
    // 面板用 flex 铺满可视区：优先取 stage 实测高度，拿不到时按视口兜底
    const vh = window.innerHeight || 800;
    const stageH = Math.floor(stage.clientHeight || 0);
    const H = stageH > 120
      ? stageH
      : Math.round(Math.min(Math.max(W * 0.7, 210), 320, vh * 0.42));
    // 双指放大页面时浏览器只拉伸位图，按缩放倍数提升位图密度，放大后依然锐利
    const vvScale = (window.visualViewport && window.visualViewport.scale) || 1;
    const dpr = Math.max(1, Math.min((window.devicePixelRatio || 1) * Math.min(vvScale, 2.5), 6));
    cv.style.width = W + 'px';
    cv.style.height = H + 'px';
    cv.width = Math.round(W * dpr);
    cv.height = Math.round(H * dpr);
    const ctx = cv.getContext('2d');
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, W, H);

    const padL = 3, padT = 6, padB = 20;
    const axisW = 44, curveW = 38;
    const plotR = W - axisW - curveW;
    const plotB = H - padB;
    const plotW = plotR - padL;
    const plotH = plotB - padT;
    const rows = j.rows, cols = j.cols;
    const lo = j.priceMin, hi = j.priceMax;

    // 价格精度跟随数据源（CoinGlass precision=0 -> 整数刻度，和官网一致）
    const hmPrec = Number.isFinite(Number(j.precision)) ? Math.max(0, Math.min(8, Number(j.precision))) : null;
    const fmtHmPrice = (v) => {
      const n = Number(v);
      if (!Number.isFinite(n)) return '--';
      if (hmPrec != null) return n.toLocaleString('en-US', { minimumFractionDigits: hmPrec, maximumFractionDigits: hmPrec });
      return fmtPrice(n);
    };
    // 整齐刻度：用 1/2/5×10^n 的步长，生成像 48000/49000/50000 这样的整数刻度
    const hmNiceTicks = (lo, hi, maxTicks) => {
      const span = (hi - lo) || 1;
      const rawStep = span / Math.max(1, maxTicks);
      const mag = Math.pow(10, Math.floor(Math.log10(rawStep)));
      const norm = rawStep / mag;
      const step = (norm <= 1 ? 1 : norm <= 2 ? 2 : norm <= 5 ? 5 : 10) * mag;
      const out = [];
      for (let t = Math.ceil(lo / step) * step; t <= hi + step * 1e-6; t += step) {
        out.push(t);
        if (out.length > 12) break;
      }
      return out;
    };

    // 缩放视图（归一化 0~1）：支持双指捏合、滚轮、按钮缩放与拖动平移
    const vw = state.hmView;
    const zx = Math.max(0.0001, vw.x1 - vw.x0);
    const zy = Math.max(0.0001, vw.y1 - vw.y0);
    const rowH = plotH / rows / zy;
    const colW = plotW / cols / zx;
    const xCol = (c) => padL + (c / cols - vw.x0) / zx * plotW;
    const yRow = (r) => padT + ((rows - 1 - r) / rows - vw.y0) / zy * plotH;
    const yP = (p) => padT + ((hi - p) / (hi - lo || 1) - vw.y0) / zy * plotH;
    const hiV = hi - (hi - lo) * vw.y0;
    const loV = hi - (hi - lo) * vw.y1;
    const hmTicks = hmNiceTicks(loV, hiV, 5);
    const cA = Math.max(0, Math.min(cols - 1, Math.floor(vw.x0 * cols)));
    const cB = Math.max(0, Math.min(cols - 1, Math.ceil(vw.x1 * cols) - 1));
    const rowAt = (y) => {
      const f = (y - padT) / plotH * rows - 0.5;
      return Math.max(0, Math.min(rows - 1, Math.round(rows - 1 - f)));
    };
    cv._geo = { padL, padT, plotR, plotB, plotW, plotH, W, H, rows, rowAt };
    cv._j = j;

    // 背景
    ctx.fillStyle = '#0a0514';
    ctx.fillRect(0, 0, W, H);

    const onlyLong = state.hmFilter === 'long';
    const onlyShort = state.hmFilter === 'short';

    // 清算强度网格：逐行横向条带（裁剪在绘图区内，缩放时不溢出）
    ctx.save();
    ctx.beginPath();
    ctx.rect(padL, padT, plotW, plotH);
    ctx.clip();
    for (let r = 0; r < rows; r++) {
      const price = j.prices[r];
      const isLong = price < j.price;
      if (onlyLong && !isLong) continue;
      if (onlyShort && isLong) continue;
      const y = yRow(r);
      if (y > plotB + 1 || y + rowH < padT - 1) continue;
      const row = j.grid[r];
      // 格子边界对齐物理像素，避免高分屏上出现半透明缝或发虚
      const py0 = Math.round(y * dpr) / dpr;
      const py1 = Math.round((y + rowH) * dpr) / dpr;
      const hh = Math.max(1 / dpr, py1 - py0 + 0.5 / dpr);
      for (let c = 0; c < cols; c++) {
        const v = row[c] / 100;
        if (v <= 0) continue;
        const x = xCol(c);
        if (x > plotR + 1 || x + colW < padL - 1) continue;
        const px0 = Math.round(x * dpr) / dpr;
        const px1 = Math.round((x + colW) * dpr) / dpr;
        ctx.fillStyle = hmColor(v);
        ctx.fillRect(px0, py0, Math.max(1 / dpr, px1 - px0 + 0.5 / dpr), hh);
      }
    }
    ctx.restore();

    // 水平参考线
    ctx.save();
    ctx.beginPath();
    ctx.rect(padL, padT, plotW, plotH);
    ctx.clip();
    ctx.strokeStyle = 'rgba(255,255,255,0.045)';
    ctx.lineWidth = 1;
    for (let ti = 0; ti < hmTicks.length; ti++) {
      const p = hmTicks[ti];
      const y = Math.round(yP(p)) + 0.5;
      if (y < padT || y > plotB) continue;
      ctx.beginPath(); ctx.moveTo(padL, y); ctx.lineTo(plotR, y); ctx.stroke();
    }
    ctx.restore();

    // K 线路径（半透明）
    const candles = j.candles || [];
    const cw = Math.min(7, Math.max(1, colW * 0.52));
    ctx.save();
    ctx.beginPath();
    ctx.rect(padL, padT, plotW, plotH);
    ctx.clip();
    candles.forEach((k, i) => {
      const x = xCol(i) + colW / 2;
      if (x < padL - cw || x > plotR + cw) return;
      const up = k.c >= k.o;
      ctx.strokeStyle = up ? 'rgba(38,220,160,0.62)' : 'rgba(255,96,120,0.62)';
      ctx.fillStyle = up ? 'rgba(38,220,160,0.52)' : 'rgba(255,96,120,0.52)';
      ctx.lineWidth = 0.9;
      ctx.beginPath(); ctx.moveTo(x, yP(k.h)); ctx.lineTo(x, yP(k.l)); ctx.stroke();
      const y1 = yP(Math.max(k.o, k.c)), y2 = yP(Math.min(k.o, k.c));
      ctx.fillRect(x - cw / 2, y1, cw, Math.max(2, y2 - y1));
    });
    ctx.restore();

    // 右侧清算分布曲线
    const prof = j.profile || [];
    if (prof.length === rows) {
      const curRow = Math.max(0, Math.min(rows - 1, Math.floor((j.price - lo) / (hi - lo || 1) * rows)));
      const xOf = (r) => plotR + 3 + (prof[r] / 100) * (curveW - 6);
      const yOf = (r) => yRow(r) + rowH / 2;

      ctx.save();
      ctx.beginPath();
      ctx.rect(plotR, padT, W - plotR, plotH);
      ctx.clip();

      // 空单（上方）红色
      ctx.beginPath();
      ctx.moveTo(plotR + 3, yOf(rows - 1));
      for (let r = rows - 1; r >= curRow; r--) ctx.lineTo(xOf(r), yOf(r));
      ctx.lineTo(plotR + 3, yOf(curRow));
      ctx.closePath();
      const gs = ctx.createLinearGradient(plotR, 0, W, 0);
      gs.addColorStop(0, 'rgba(246,70,93,0.30)');
      gs.addColorStop(1, 'rgba(246,70,93,0.05)');
      ctx.fillStyle = gs; ctx.fill();

      ctx.beginPath();
      for (let r = rows - 1; r >= curRow; r--) {
        const x = xOf(r), y = yOf(r);
        if (r === rows - 1) ctx.moveTo(x, y); else ctx.lineTo(x, y);
      }
      ctx.strokeStyle = 'rgba(255,92,116,0.9)'; ctx.lineWidth = 1.4; ctx.stroke();

      // 多单（下方）绿色
      ctx.beginPath();
      ctx.moveTo(plotR + 3, yOf(curRow));
      for (let r = curRow; r >= 0; r--) ctx.lineTo(xOf(r), yOf(r));
      ctx.lineTo(plotR + 3, yOf(0));
      ctx.closePath();
      const gg = ctx.createLinearGradient(plotR, 0, W, 0);
      gg.addColorStop(0, 'rgba(14,203,129,0.30)');
      gg.addColorStop(1, 'rgba(14,203,129,0.05)');
      ctx.fillStyle = gg; ctx.fill();

      ctx.beginPath();
      for (let r = curRow; r >= 0; r--) {
        const x = xOf(r), y = yOf(r);
        if (r === curRow) ctx.moveTo(x, y); else ctx.lineTo(x, y);
      }
      ctx.strokeStyle = 'rgba(20,224,142,0.9)'; ctx.lineWidth = 1.4; ctx.stroke();
      ctx.restore();
    }

    // 当前价格线
    const curY = yP(j.price);
    const curVisible = curY >= padT - 1 && curY <= plotB + 1;
    if (curVisible) {
      ctx.save();
      ctx.setLineDash([3, 3]);
      ctx.strokeStyle = 'rgba(255,255,255,0.55)';
      ctx.lineWidth = 1;
      ctx.beginPath(); ctx.moveTo(padL, curY); ctx.lineTo(plotR, curY); ctx.stroke();
      ctx.restore();
    }

    // 点击选中的价位：横线 + 该价位爆仓量气泡
    const pick = state.hmPick;
    if (pick && pick.row >= 0 && pick.row < rows) {
      const pp = j.prices[pick.row];
      const py = yRow(pick.row) + rowH / 2;
      const isLong = pp < j.price;
      const col = isLong ? '#14e08e' : '#ff5c74';

      ctx.save();
      ctx.beginPath();
      ctx.rect(padL, padT, plotW, plotH);
      ctx.clip();
      ctx.setLineDash([4, 3]);
      ctx.strokeStyle = col;
      ctx.globalAlpha = 0.9;
      ctx.lineWidth = 1;
      ctx.beginPath(); ctx.moveTo(padL, py); ctx.lineTo(plotR, py); ctx.stroke();
      ctx.restore();

      const amt = (j.amounts && j.amounts[pick.row]) || 0;
      const d = (pp - j.price) / j.price * 100;
      const l1 = fmtHmPrice(pp) + '  ' + (d >= 0 ? '+' : '') + d.toFixed(2) + '%';
      const l2 = (isLong ? '多单爆仓 ' : '空单爆仓 ') + hmAmount(amt);

      ctx.font = 'bold 10px -apple-system, "SF Pro Text", Arial, sans-serif';
      const w1 = ctx.measureText(l1).width;
      ctx.font = '9.5px -apple-system, "SF Pro Text", Arial, sans-serif';
      const w2 = ctx.measureText(l2).width;
      const bw = Math.min(plotW - 6, Math.max(w1, w2) + 16);
      const bh = 30;
      let bx = pick.x + 12;
      if (bx + bw > plotR - 3) bx = pick.x - bw - 12;
      bx = Math.max(padL + 2, Math.min(bx, plotR - bw - 3));
      let by = py - bh - 7;
      if (by < padT + 2) by = py + 8;
      by = Math.max(padT + 2, Math.min(by, plotB - bh - 2));

      ctx.save();
      ctx.beginPath();
      ctx.rect(padL, padT, plotW, plotH);
      ctx.clip();
      hmRoundRect(ctx, bx, by, bw, bh, 4);
      ctx.fillStyle = 'rgba(8,4,16,.95)';
      ctx.fill();
      ctx.strokeStyle = col;
      ctx.globalAlpha = 0.6;
      ctx.lineWidth = 1;
      ctx.stroke();
      ctx.globalAlpha = 1;
      ctx.textAlign = 'left';
      ctx.textBaseline = 'alphabetic';
      ctx.font = 'bold 10px -apple-system, "SF Pro Text", Arial, sans-serif';
      ctx.fillStyle = '#f4f1ff';
      ctx.fillText(l1, bx + 8, by + 13);
      ctx.font = '9.5px -apple-system, "SF Pro Text", Arial, sans-serif';
      ctx.fillStyle = col;
      ctx.fillText(l2, bx + 8, by + 25);
      ctx.restore();
    }

    // 右侧价格刻度
    ctx.font = '9px -apple-system, "SF Pro Text", Arial, sans-serif';
    ctx.textAlign = 'right';
    ctx.textBaseline = 'middle';
    for (let ti = 0; ti < hmTicks.length; ti++) {
      const p = hmTicks[ti];
      const y = yP(p);
      if (y < padT - 2 || y > plotB + 2) continue;
      ctx.fillStyle = '#8d87a3';
      ctx.fillText(fmtHmPrice(p), W - 4, Math.max(padT + 5, Math.min(plotB - 5, y)));
    }

    // 当前价格标签（白底黑字）
    if (curVisible) {
      const label = fmtHmPrice(j.price);
      ctx.font = 'bold 10px -apple-system, "SF Pro Text", Arial, sans-serif';
      const lw = ctx.measureText(label).width + 10;
      const lx = W - lw - 2;
      hmRoundRect(ctx, lx, curY - 8, lw, 16, 3);
      ctx.fillStyle = '#f2f2f2'; ctx.fill();
      ctx.fillStyle = '#101014';
      ctx.textAlign = 'center';
      ctx.fillText(label, lx + lw / 2, curY + 0.5);
    }

    // 最大清算标注：左侧胶囊「名称 + 爆仓金额 ›」（常规字重），价格单独贴在右侧价格轴
    const pricePillW = (priceText) => {
      ctx.font = '10px -apple-system, "SF Pro Text", Arial, sans-serif';
      return ctx.measureText(priceText).width + 12;
    };
    const pricePill = (priceText, y, color) => {
      const pw = pricePillW(priceText);
      const px = W - pw - 2;
      hmRoundRect(ctx, px, y - 8, pw, 16, 3);
      ctx.fillStyle = color; ctx.fill();
      ctx.fillStyle = '#fff';
      ctx.textAlign = 'center';
      ctx.textBaseline = 'middle';
      ctx.fillText(priceText, px + pw / 2, y + 0.5);
    };
    const tag = (label, amtText, priceText, y, color, alignTop) => {
      ctx.font = '10px -apple-system, "SF Pro Text", Arial, sans-serif';
      const labelW = ctx.measureText(label).width;
      const amtW = ctx.measureText(amtText).width;
      const arrowW = ctx.measureText('›').width;
      const gap = 6, pad = 9;
      const tw = pad * 2 + labelW + gap + amtW + gap + arrowW;
      const ty = alignTop ? y - 16 : y + 1;
      // 胶囊右端到右侧价格标签的虚线指示
      ctx.save();
      ctx.setLineDash([3, 3]);
      ctx.globalAlpha = 0.55;
      ctx.strokeStyle = color;
      ctx.lineWidth = 1.2;
      ctx.beginPath();
      ctx.moveTo(padL + 2 + tw + 4, y);
      ctx.lineTo(W - pricePillW(priceText) - 8, y);
      ctx.stroke();
      ctx.restore();
      hmRoundRect(ctx, padL + 2, ty, tw, 16, 3);
      ctx.fillStyle = color; ctx.globalAlpha = 0.92; ctx.fill(); ctx.globalAlpha = 1;
      ctx.textAlign = 'left';
      ctx.textBaseline = 'middle';
      ctx.fillStyle = '#fff';
      let cx = padL + 2 + pad;
      ctx.fillText(label, cx, ty + 8); cx += labelW + gap;
      ctx.fillText(amtText, cx, ty + 8); cx += amtW + gap;
      ctx.globalAlpha = 0.85;
      ctx.fillText('›', cx, ty + 8);
      ctx.globalAlpha = 1;
      // 右侧价格轴上的价位胶囊
      pricePill(priceText, y, color);
    };

    if (!onlyLong && j.shortMax && j.shortMax.strength > 0) {
      const sy = yP(j.shortMax.price);
      if (sy >= padT + 10 && sy <= plotB - 6) {
        tag('最大空单清算', hmAmount(hmMaxAmount(j, j.shortMax)), fmtHmPrice(j.shortMax.price), sy, '#e8384f', true);
      }
    }
    if (!onlyShort && j.longMax && j.longMax.strength > 0) {
      const ly = yP(j.longMax.price);
      if (ly >= padT + 10 && ly <= plotB - 6) {
        tag('最大多单清算', hmAmount(hmMaxAmount(j, j.longMax)), fmtHmPrice(j.longMax.price), ly, '#12a56f', false);
      }
    }

    // 时间轴（跟随缩放后的可视时间段）
    ctx.font = '9px -apple-system, "SF Pro Text", Arial, sans-serif';
    ctx.fillStyle = '#8d87a3';
    ctx.textBaseline = 'alphabetic';
    const tA = candles[cA] ? candles[cA].t : j.tFrom;
    const tB = candles[cB] ? candles[cB].t : j.tTo;
    const t1 = new Date(tA), t3 = new Date(tB), t2 = new Date((tA + tB) / 2);
    const md = (d) => (d.getMonth() + 1) + '/' + d.getDate();
    const hm2 = (d) => String(d.getHours()).padStart(2, '0') + ':' + String(d.getMinutes()).padStart(2, '0');
    ctx.textAlign = 'left';
    ctx.fillText(md(t1) + ' ' + hm2(t1), padL, H - 6);
    ctx.textAlign = 'center';
    ctx.fillText(md(t2) !== md(t1) ? md(t2) + ' ' + hm2(t2) : hm2(t2), padL + plotW / 2, H - 6);
    ctx.textAlign = 'right';
    ctx.fillStyle = '#c9c3dd';
    const atEnd = vw.x1 >= 0.999;
    ctx.fillText(atEnd ? '现在' : md(t3) + ' ' + hm2(t3), plotR, H - 6);
  }

  function drawLiquidationHeatmap(j) {
    renderHeatmapPanel(j);
  }

  const KLINE_IV_SEC = { '15m': 900, '1h': 3600, '4h': 14400, '1d': 86400 };

  // 图内价格标签用：去掉尾随零，SOL 的 62.1500 显示成 62.15
  const trimZeros = (s) => (s.indexOf('.') >= 0 ? s.replace(/0+$/, '').replace(/\.$/, '') : s);
  function fmtTagPrice(v) {
    const n = Number(v);
    if (!Number.isFinite(n)) return '--';
    const a = Math.abs(n);
    if (a >= 1000) return n.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    if (a >= 1) return trimZeros(n.toFixed(2));
    if (a >= 0.1) return trimZeros(n.toFixed(4));
    if (a >= 0.01) return trimZeros(n.toFixed(5));
    return trimZeros(n.toFixed(8));
  }

  // 本根 K 线距收盘的倒计时：归零时静默刷新，保证新 K 线一出现就补上
  function stopKlineCountdown() {
    if (state.klineTimer) { clearInterval(state.klineTimer); state.klineTimer = null; }
    const cd = $('klineTagCd');
    if (cd) cd.textContent = '';
  }

  // 当前价标签跟随实时价：同步虚线位置与数字
  function moveKlineTag(p) {
    const g = state.klineY;
    if (!g || !Number.isFinite(p)) return;
    const P = Math.min(g.maxH, Math.max(g.minL, p));
    let y = g.top + (g.maxH - P) / g.range * g.priceH;
    y = Math.min(g.top + g.priceH - 15, Math.max(g.top + 15, y));
    const tag = $('klineTag');
    if (tag) tag.style.top = (y / g.H * 100).toFixed(2) + '%';
    const ln = $('klineLastLine');
    if (ln) { ln.setAttribute('y1', y); ln.setAttribute('y2', y); }
  }

  function startKlineCountdown() {
    stopKlineCountdown();
    if (!$('klineTagCd')) return;
    const p2 = (n) => String(n).padStart(2, '0');
    let lastBar = Math.floor(Date.now() / 1000 / (KLINE_IV_SEC[state.klineIv] || 900));
    const tick = () => {
      const step = KLINE_IV_SEC[state.klineIv] || 900;
      const now = Math.floor(Date.now() / 1000);
      const bar = Math.floor(now / step);
      const left = step - (now - bar * step);
      const cd = $('klineTagCd');
      if (!cd) { stopKlineCountdown(); return; }
      cd.textContent = left >= 3600
        ? p2(Math.floor(left / 3600)) + ':' + p2(Math.floor(left % 3600 / 60)) + ':' + p2(left % 60)
        : p2(Math.floor(left / 60)) + ':' + p2(left % 60);
      const tag = $('klineTag');
      if (tag) tag.classList.toggle('ending', left <= Math.max(10, step * 0.05));
      // 价格跟着实时价走，标签与虚线一起动
      const live = state.livePrices && state.livePrices[state.selected];
      if (live && live.price != null) {
        const px = Number(live.price);
        const tp = $('klineTagPrice');
        if (tp && px > 0) {
          const txt = fmtTagPrice(px);
          if (tp.textContent !== txt) { tp.textContent = txt; moveKlineTag(px); }
        }
      }
      if (bar !== lastBar) {
        lastBar = bar;
        // 新 K 线开始：静默重取，不打断当前图表
        if (state.drawerMode === 'chart' && state.selected) loadKlines(true);
      }
    };
    tick();
    state.klineTimer = setInterval(tick, 1000);
  }

  async function loadKlines(silent, seq) {
    const box = $('chartBox');
    const sym = state.selected;
    const mine = seq === undefined ? state.drawerSeq : seq;
    const alive = () => mine === state.drawerSeq && state.drawerMode === 'chart' && state.selected === sym;
    box.classList.remove('hm-on');
    // 切回 K 线时把热力图的 resize / 缩放监听也收掉，避免旧画布在后台重绘
    if (hmObserver) { hmObserver.disconnect(); hmObserver = null; }
    stopVVListen();
    if (hmWinResize) {
      window.removeEventListener('resize', hmWinResize);
      window.removeEventListener('orientationchange', hmWinResize);
      hmWinResize = null;
    }
    if (!silent) box.innerHTML = '<div class="chart-loading">加载 K 线…</div>';
    try {
      const url = '/api/klines?symbol=' + encodeURIComponent(sym) + '&interval=' + state.klineIv + '&limit=60';
      const res = await apiFetch(url);
      const j = await res.json();
      if (!alive()) return;
      if (res.status === 409) { renderSymbolNotice(j, 'chart'); return; }
      if (j.error) throw new Error(j.error);
      drawChart(j.data);
    } catch (e) {
      if (silent || !alive()) return;
      box.innerHTML = '<div class="chart-loading">K 线加载失败：' + e.message + '</div>';
      stopKlineCountdown();
    }
  }

  function drawChart(ks) {
    if (!ks || !ks.length) {
      $('chartBox').innerHTML = '<div class="chart-loading">暂无 K 线数据</div>';
      return;
    }
    // 窄屏（手机抽屉）把画布拉长一点，蜡烛更好看清；宽屏保持原来的比例
    const narrow = ($('chartBox') && $('chartBox').clientWidth || 700) <= 480;
    const W = 760, H = narrow ? 460 : 372, left = 12, top = 16,
      priceH = narrow ? 308 : 238, gap = 18;
    // 当前价：优先实时价，没有就用最后一根收盘（标签宽度要按它算，所以提前取）
    const lastK = ks[ks.length - 1];
    const lvNow = state.livePrices && state.livePrices[state.selected];
    let lastP = lvNow && lvNow.price != null ? Number(lvNow.price) : NaN;
    if (!Number.isFinite(lastP) || lastP <= 0) lastP = lastK.c;
    // 标签宽度跟着价格字符数走：0.0197 这种短价格不再套一个长框
    const boxW = ($('chartBox') && $('chartBox').clientWidth) || 700;
    const tagFs = boxW <= 420 ? 10 : 11.5;
    const tagTxt = fmtTagPrice(lastP);
    const tagW = Math.max(boxW <= 420 ? 44 : 50,
      Math.min(90, Math.round(tagTxt.length * tagFs * 0.6) + 16));
    const right = Math.min(160, Math.max(60, Math.round(tagW * (W / Math.max(240, boxW - 12))) + 8));
    const volTop = top + priceH + gap, volH = narrow ? 92 : 78;
    const plotW = W - left - right;
    const maxH = Math.max.apply(null, ks.map((k) => k.h));
    const minL = Math.min.apply(null, ks.map((k) => k.l));
    const maxV = Math.max.apply(null, ks.map((k) => k.v));
    const range = maxH - minL || 1;
    const yP = (p) => top + (maxH - p) / range * priceH;
    const step = plotW / ks.length;
    const cw = Math.max(2, step * 0.62);

    // 当前价标签：吸附到价格区内，避免贴边被截
    const clampY = (y) => Math.min(top + priceH - 15, Math.max(top + 15, y));
    const tagY = clampY(yP(Math.min(maxH, Math.max(minL, lastP))));
    const tagCls = lastK.c >= lastK.o ? 'up' : 'down';

    let svg = '<svg viewBox="0 0 ' + W + ' ' + H + '" class="kline-svg">';
    // 右侧固定价格刻度：取整齐步长（1/2/5 × 10ⁿ），不随当前价挪动，标签直接压在上面
    const rawStep = range / 5;
    const mag = Math.pow(10, Math.floor(Math.log10(rawStep || 1)));
    const nrm = rawStep / mag;
    const tickStep = (nrm < 1.5 ? 1 : nrm < 3 ? 2 : nrm < 7 ? 5 : 10) * mag;
    for (let p = Math.ceil(minL / tickStep) * tickStep; p <= maxH + tickStep * 0.001; p += tickStep) {
      const y = yP(p);
      if (y < top - 0.5 || y > top + priceH + 0.5) continue;
      svg += '<line x1="' + left + '" y1="' + y + '" x2="' + (W - right) + '" y2="' + y + '" class="grid"/>';
      svg += '<text x="' + (W - right + 6) + '" y="' + (y + 4) + '" class="axis">' + fmtTagPrice(p) + '</text>';
    }
    ks.forEach((k, i) => {
      const x = left + i * step + step / 2;
      const color = k.c >= k.o ? 'var(--up)' : 'var(--down)';
      svg += '<line x1="' + x + '" y1="' + yP(k.h) + '" x2="' + x + '" y2="' + yP(k.l) + '" stroke="' + color + '" stroke-width="1"/>';
      const yo = yP(k.o), yc = yP(k.c);
      svg += '<rect x="' + (x - cw / 2) + '" y="' + Math.min(yo, yc) + '" width="' + cw + '" height="' + Math.max(1, Math.abs(yo - yc)) + '" fill="' + color + '"/>';
      const vh = k.v / maxV * volH;
      svg += '<rect x="' + (x - cw / 2) + '" y="' + (volTop + volH - vh) + '" width="' + cw + '" height="' + vh + '" fill="' + color + '" opacity="0.45"/>';
    });
    [0, Math.floor(ks.length / 2), ks.length - 1].forEach((i) => {
      const k = ks[i];
      if (!k) return;
      const d = new Date(k.t);
      const label = (d.getMonth() + 1) + '/' + d.getDate() + ' ' + String(d.getHours()).padStart(2, '0') + ':' + String(d.getMinutes()).padStart(2, '0');
      svg += '<text x="' + (left + i * step) + '" y="' + (H - 6) + '" class="axis">' + label + '</text>';
    });
    // 最高 / 最低价标注（左上 / 左下，币安样式）
    svg += '<text x="' + (left + 2) + '" y="' + (top + 9) + '" class="kline-ext">' + fmtTagPrice(maxH) + '</text>';
    svg += '<text x="' + (left + 2) + '" y="' + (top + priceH - 4) + '" class="kline-ext">' + fmtTagPrice(minL) + '</text>';
    // 当前价虚线：从最后一根 K 线拉到右侧价格标签
    const lastX = left + (ks.length - 1) * step + step / 2;
    svg += '<line id="klineLastLine" x1="' + lastX + '" y1="' + tagY + '" x2="' + (W - right + 18) + '" y2="' + tagY +
      '" class="kline-lastline ' + tagCls + '"/>';
    svg += '</svg>';
    const tag = '<div class="kline-tag ' + tagCls + '" id="klineTag" style="top:' + (tagY / H * 100).toFixed(2) +
      '%;width:' + tagW + 'px">' +
      '<span class="kt-price" id="klineTagPrice">' + fmtTagPrice(lastP) + '</span>' +
      '<span class="kt-cd" id="klineTagCd">--:--</span>' +
      '</div>';
    $('chartBox').innerHTML = '<div class="kline-wrap">' + svg + tag + '</div>';
    state.klineY = { maxH: maxH, minL: minL, range: range, top: top, priceH: priceH, H: H };
    state.klineGeom = {
      maxH: maxH, minL: minL, range: range, top: top, priceH: priceH,
      W: W, H: H, left: left, right: right, step: step, n: ks.length, tagW: tagW, ks: ks,
      volTop: volTop, volH: volH,
    };
    clearKlinePick();
    bindKlineTap();
    startKlineCountdown();
  }

  // ============ K 线点击：十字光标 + 该价位 / 该根 K 线读数 ============
  const SVG_NS = 'http://www.w3.org/2000/svg';

  function clearKlinePick() {
    state.klinePick = null;
    const box = $('chartBox');
    if (!box) return;
    ['.kline-cross', '#klinePickTag', '#klinePickInfo'].forEach((sel) => {
      const el = box.querySelector(sel);
      if (el) el.remove();
    });
    const cur = box.querySelector('#klineTag');
    if (cur) cur.style.display = '';
  }

  function renderKlinePick(xv, yv) {
    const gm = state.klineGeom;
    const box = $('chartBox');
    if (!gm || !box) return;
    const svg = box.querySelector('.kline-svg');
    const wrap = box.querySelector('.kline-wrap');
    if (!svg || !wrap) return;

    const price = Math.min(gm.maxH, Math.max(gm.minL, gm.maxH - (yv - gm.top) / gm.priceH * gm.range));
    const py = gm.top + (gm.maxH - price) / gm.range * gm.priceH;
    const idx = Math.max(0, Math.min(gm.n - 1, Math.floor((xv - gm.left) / gm.step)));
    const cx = gm.left + idx * gm.step + gm.step / 2;
    const k = gm.ks[idx];

    let g = svg.querySelector('.kline-cross');
    if (!g) {
      g = document.createElementNS(SVG_NS, 'g');
      g.setAttribute('class', 'kline-cross');
      const lh = document.createElementNS(SVG_NS, 'line');
      lh.setAttribute('class', 'kx-h');
      const lv = document.createElementNS(SVG_NS, 'line');
      lv.setAttribute('class', 'kx-v');
      g.appendChild(lh);
      g.appendChild(lv);
      svg.appendChild(g);
    }
    const lh = g.querySelector('.kx-h');
    lh.setAttribute('x1', gm.left);
    lh.setAttribute('x2', gm.W - gm.right + 18);
    lh.setAttribute('y1', py);
    lh.setAttribute('y2', py);
    const lv = g.querySelector('.kx-v');
    lv.setAttribute('x1', cx);
    lv.setAttribute('x2', cx);
    lv.setAttribute('y1', gm.top);
    lv.setAttribute('y2', gm.volTop + gm.volH);

    // 选中价标签（灰底），暂时顶掉当前价标签，避免两个标签打架
    const cur = box.querySelector('#klineTag');
    if (cur) cur.style.display = 'none';
    let pt = box.querySelector('#klinePickTag');
    if (!pt) {
      pt = document.createElement('div');
      pt.id = 'klinePickTag';
      pt.className = 'kline-tag pick';
      wrap.appendChild(pt);
    }
    pt.style.width = gm.tagW + 'px';
    pt.style.top = (py / gm.H * 100).toFixed(2) + '%';
    const lv2 = state.livePrices && state.livePrices[state.selected];
    const last = lv2 && lv2.price != null ? Number(lv2.price) : gm.ks[gm.n - 1].c;
    const gapPct = last ? (price - last) / last * 100 : 0;
    pt.innerHTML = '<span class="kt-price">' + fmtTagPrice(price) + '</span>' +
      '<span class="kt-cd">' + (gapPct >= 0 ? '+' : '') + gapPct.toFixed(2) + '%</span>';

    // 该根 K 线读数
    let info = box.querySelector('#klinePickInfo');
    if (!info) {
      info = document.createElement('div');
      info.id = 'klinePickInfo';
      info.className = 'kline-pick-info';
      wrap.appendChild(info);
    }
    const d = new Date(k.t);
    const p2 = (n) => String(n).padStart(2, '0');
    const chg = k.o ? (k.c - k.o) / k.o * 100 : 0;
    info.innerHTML =
      '<span class="kpi-t">' + (d.getMonth() + 1) + '/' + d.getDate() + ' ' + p2(d.getHours()) + ':' + p2(d.getMinutes()) + '</span>' +
      '<span>开 <b>' + fmtTagPrice(k.o) + '</b></span>' +
      '<span>高 <b>' + fmtTagPrice(k.h) + '</b></span>' +
      '<span>低 <b>' + fmtTagPrice(k.l) + '</b></span>' +
      '<span>收 <b>' + fmtTagPrice(k.c) + '</b></span>' +
      '<span class="' + (chg >= 0 ? 'up' : 'down') + '">' + (chg >= 0 ? '+' : '') + chg.toFixed(2) + '%</span>';

    state.klinePick = { xv: xv, yv: yv };
  }

  function bindKlineTap() {
    const box = $('chartBox');
    if (!box || box._kxBound) return;
    box._kxBound = true;
    let down = null;
    box.addEventListener('pointerdown', (ev) => {
      down = { x: ev.clientX, y: ev.clientY };
    });
    box.addEventListener('pointerup', (ev) => {
      const start = down;
      down = null;
      if (!start) return;
      // 拖动 / 滚动页面不触发，避免手机上误点
      if (Math.hypot(ev.clientX - start.x, ev.clientY - start.y) > 10) return;
      if (state.drawerMode !== 'chart') return;
      const gm = state.klineGeom;
      const svg = box.querySelector('.kline-svg');
      if (!gm || !svg) return;
      const r = svg.getBoundingClientRect();
      if (!r.width || !r.height) return;
      const xv = (ev.clientX - r.left) / r.width * gm.W;
      const yv = (ev.clientY - r.top) / r.height * gm.H;
      if (yv < gm.top || yv > gm.top + gm.priceH) { clearKlinePick(); return; }
      const p = state.klinePick;
      if (p && Math.abs(p.xv - xv) < 12 && Math.abs(p.yv - yv) < 12) { clearKlinePick(); return; }
      renderKlinePick(xv, yv);
    });
  }

  // ============ 主流币独立监控：BTC / ETH / SOL ============
  const MAJOR_LABEL = { buy: '主力买进', sell: '主力出货', down: '下跌', pullback: '回调', neutral: '观望' };

  async function loadMajors() {
    try {
      const res = await apiFetch('/api/majors', { cache: 'no-store' });
      if (!res.ok) return;
      const j = await res.json();
      if (!j.data || !j.data.length) return;
      state.majors = j.data;
      renderMajors();
    } catch (e) { /* 网络波动时保留上一次结果 */ }
  }

  function renderMajors() {
    const grid = $('majorsGrid');
    if (!grid || !state.majors) return;
    const tr = (s) => (window.I18N ? I18N.t(s) : s);
    grid.innerHTML = state.majors.map((m) => {
      const live = state.livePrices[m.symbol];
      const price = live && live.price != null ? live.price : m.price;
      const chg = live && live.dayChg != null ? live.dayChg : (m.dayChg != null ? m.dayChg : m.chg || 0);
      const label = tr(MAJOR_LABEL[m.signal] || '观望');
      const mt = m.metrics || {};
      const metric = '15m ' + (mt.chg15 >= 0 ? '+' : '') + (mt.chg15 || 0) + '% · 1H ' +
        (mt.chg1h >= 0 ? '+' : '') + (mt.chg1h || 0) + '% · VOL ' + (mt.vr1h || 0) + 'x · BUY ' + (mt.buyRatio || 0) + '%';
      const reasons = (m.reasons || []).slice(0, 2).map((r) => '<span>· ' + r + '</span>').join('');
      const fl = state.flows[m.symbol];
      const fnet = fl ? Number(fl.net) || 0 : null;
      const flowLine = fl
        ? '<div class="mc-flow ' + (fnet >= 0 ? 'up' : 'down') + '" title="' + flowTitle(FLOW_WIN_MIN, flowEndMs()) +
          '">15m 净流入 ' + (fnet >= 0 ? '+' : '-') + fmtVol(Math.abs(fnet)) + ' USDT</div>'
        : '';
      return '<div class="major-card ' + m.signal + '" data-sym="' + m.symbol + '">' +
        '<div class="mc-top"><span class="mc-sym">' + coinLogo(m.base) + m.base + '<i>/USDT</i></span>' +
        '<span class="mc-badge ' + m.signal + '">' + (m.signal === 'sell' ? '<i class="mc-led"></i>' : '') + label + ' · ' + (m.strength || 0) + '</span></div>' +
        '<div class="mc-price"><b data-major-price="' + m.symbol + '">' + fmtPrice(price) + '</b>' +
        '<span class="mc-chg ' + dirCls(chg) + '" data-major-chg="' + m.symbol + '">' + fmtPct(chg) + '</span></div>' +
        '<div class="mc-metrics">' + metric + '</div>' +
        flowLine +
        '<div class="mc-bar"><i class="' + m.signal + '" style="width:' + Math.min(100, m.strength || 0) + '%"></i></div>' +
        '<div class="mc-reasons">' + reasons + '</div>' +
        '</div>';
    }).join('');
    if (window.I18N) I18N.apply();
  }

  let _polling = false;
  async function pollLive() {
    if (_polling) return;
    _polling = true;
    try {
      const needed = new Set(state.tickers.map((x) => x.symbol));
      state.holdings.forEach((h) => needed.add(h.symbol));
      if (state.selected) needed.add(state.selected);
      if (state.pumpNotifySymbol) needed.add(state.pumpNotifySymbol);
      const res = await apiFetch('/api/live', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ symbols: Array.from(needed) }),
        cache: 'no-store',
      });
      if (!res.ok) throw new Error('行情接口 HTTP ' + res.status);
      const j = await res.json();
      if (j.ok && j.data && Object.keys(j.data).length) {
        if (!state.liveOk) {
          state.liveOk = true;
          setTxt($('statusText'), '实时价格已连接');
        }
        state.livePrices = j.data;
        renderStats();  // 顶部统计卡片跟随实时行情每秒重算
        // 先按币种计算本轮涨跌方向（基于上一轮价格）
        const move = {};
        for (const sym in j.data) {
          const price = j.data[sym].price;
          const prev = state.prevPrices[sym];
          if (prev != null && price !== prev) move[sym] = price > prev ? 'up' : 'down';
          state.prevPrices[sym] = price;
        }
        // 统一更新所有位置：行情表格 / 预警列表 / K线抽屉
        document.querySelectorAll('.live-price[data-sym]').forEach((cell) => {
          const info = j.data[cell.dataset.sym];
          if (!info) return;
          if (info.tradable === false) {
            if (cell.textContent !== '--') cell.textContent = '--';
            return;
          }
          const txt = fmtPrice(info.price);
          if (cell.textContent !== txt) {
            cell.textContent = txt;
            const d = move[cell.dataset.sym];
            if (d) {
              cell.classList.remove('flash-up', 'flash-down');
              void cell.offsetWidth;  // 触发重排以重放动画
              cell.classList.add(d === 'up' ? 'flash-up' : 'flash-down');
            }
          }
        });
        document.querySelectorAll('.live-chg[data-sym]').forEach((cell) => {
          const info = j.data[cell.dataset.sym];
          if (!info) return;
          if (info.tradable === false) {
            if (cell.textContent !== '--') cell.textContent = '--';
            cell.classList.remove('up', 'down');
            return;
          }
          // 今日涨跌列用当日涨幅（0点基准），其余用 24h 涨跌
          const v = cell.dataset.day === '1'
            ? (info.dayChg != null ? info.dayChg : info.chg)
            : info.chg;
          const txt = fmtPct(v);
          if (cell.textContent !== txt) cell.textContent = txt;
          cell.classList.remove('up', 'down');
          cell.classList.add(dirCls(v));
        });
        // 持仓面板的实时现价/盈亏/距爆仓距离（DOM 有持仓行就更新，不依赖当前视图）
        if (state.holdings.length) {
          updateHoldingLive(j.data, move);
        }
        // 主流币卡片的实时价格与今日涨跌
        document.querySelectorAll('[data-major-price]').forEach((cell) => {
          const info = j.data[cell.dataset.majorPrice];
          if (!info || info.price == null) return;
          const txt = fmtPrice(info.price);
          if (cell.textContent !== txt) cell.textContent = txt;
          const chgCell = document.querySelector('[data-major-chg="' + cell.dataset.majorPrice + '"]');
          if (chgCell) {
            const v = info.dayChg != null ? info.dayChg : info.chg;
            const t2 = fmtPct(v);
            if (chgCell.textContent !== t2) chgCell.textContent = t2;
            chgCell.classList.remove('up', 'down');
            chgCell.classList.add(dirCls(v));
          }
        });
      }
    } catch (e) {
      // 轮询失败静默处理，等待下次
    } finally {
      _polling = false;
    }
  }

  function tick() {
    state.remaining -= 1;
    if (state.remaining <= 0) {
      load();
      state.remaining = state.seconds;
    }
    $('countdown').textContent = state.remaining;
  }

  let _alertTimer = null;
  async function loadAlerts(force) {
    const list = $('alertList');
    try {
      const url = '/api/alerts' + (force ? '?force=1' : '');
      const res = await apiFetch(url, { cache: 'no-store' });
      const j = await res.json();
      if (j.error) throw new Error(j.error);
      state.alerts = j;
      state.alertScanTs = j.ts || Date.now();
      processPumpNotifications(j.pump || []);
      processDistributionNotifications(j.distribution || []);
      _toastFirstScan = false;
      $('distBadge').textContent = (j.distribution || []).length;
      $('pumpBadge').textContent = (j.pump || []).length;
      const total = j.total || j.scanned;
      const deep = j.scanned < total
        ? '深度扫 ' + j.scanned + ' 个'
        : '全部深度扫描';
      const tstr = new Date(j.ts).toLocaleTimeString('zh-CN', { hour12: false });
      const narrow = window.matchMedia('(max-width: 700px)').matches;
      $('alertMeta').textContent = narrow
        ? total + ' · 扫 ' + j.scanned + ' · ' + tstr.slice(0, 5) + (j.scanning ? ' · 扫描中' : '')
        : '监控 ' + total + ' 个 · ' + deep + ' · ' + tstr + (j.scanning ? ' · 扫描中…' : '');
      renderAlerts();
      // 后台扫描中则稍后自动刷新一次
      if (j.scanning) {
        if (_alertTimer) clearTimeout(_alertTimer);
        _alertTimer = setTimeout(() => { if (state.view === 'alerts') loadAlerts(false); }, 4000);
      }
    } catch (e) {
      list.innerHTML = '<div class="alert-empty">预警加载失败：' + e.message + '</div>';
    }
  }

  // ============ 顶部横幅提醒（iOS 通知风格，非模态，不拦截页面操作） ============

  var TOAST_MAX = 2;
  var TOAST_TTL = 6500;
  var _toastFirstScan = true;
  var TOAST_ICON_PUMP = '<svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><path d="M4 17l5-5 4 3 7-8"/><path d="M14.5 7H20v5.5"/></svg>';
  var TOAST_ICON_DIST = '<svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 7.5v6"/><path d="M12 17h.01"/><circle cx="12" cy="12" r="9"/></svg>';
  var TOAST_ICON_IN = '<svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 19V5"/><path d="M6.5 10.5L12 5l5.5 5.5"/></svg>';
  var TOAST_ICON_ACC = '<svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 20c0-5 3-9 8-11-.5 7-4 11-8 11z"/><path d="M12 20c-2-5-5-8-9-9 0 6 4 9 9 9z"/></svg>';
  var TOAST_ICON_EXP = '<svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><path d="M8 12h8"/></svg>';
  var TOAST_ICON_OUT = '<svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 5v14"/><path d="M6.5 13.5L12 19l5.5-5.5"/></svg>';

  function removeToast(el) {
    if (!el || el.getAttribute('data-leaving') === '1') return;
    el.setAttribute('data-leaving', '1');
    if (el._timer) { clearTimeout(el._timer); el._timer = null; }
    el.classList.remove('show');
    el.classList.add('hide');
    setTimeout(function () {
      if (el.parentNode) el.parentNode.removeChild(el);
    }, 300);
  }

  function autoDismiss(el) {
    if (!el || el.getAttribute('data-leaving') === '1') return;
    if (el._timer) clearTimeout(el._timer);
    el._timer = setTimeout(function () { removeToast(el); }, TOAST_TTL);
  }

  function pushToast(opt) {
    var stack = $('toastStack');
    if (!stack) return;
    var alive = Array.prototype.slice.call(stack.querySelectorAll('.toast-item'))
      .filter(function (n) { return n.getAttribute('data-leaving') !== '1'; });
    if (alive.length >= TOAST_MAX) removeToast(alive[0]);

    var type = opt.type || 'pump';
    var isDist = type === 'dist';
    var isIn = type === 'inflow';
    var isOut = type === 'outflow';
    var isFlow = isIn || isOut;
    var isAcc = type === 'accum';
    var isExp = type === 'expired';
    var sym = opt.symbol || '';
    var el = document.createElement('div');
    el.className = 'toast-item' + (isDist ? ' dist' : (isFlow ? ' ' + type : (isAcc ? ' accum' : (isExp ? ' expired' : ''))));
    el.setAttribute('role', 'alert');
    if (sym) el.setAttribute('data-sym', sym);
    el.innerHTML =
      '<div class="toast-icon">' + (isFlow ? (isIn ? TOAST_ICON_IN : TOAST_ICON_OUT)
        : (isDist ? TOAST_ICON_DIST : (isAcc ? TOAST_ICON_ACC : (isExp ? TOAST_ICON_EXP : TOAST_ICON_PUMP)))) + '</div>' +
      '<div class="toast-main">' +
        '<div class="toast-top">' +
          '<span class="toast-kind"></span>' +
          '<span class="toast-sym"></span>' +
          '<span class="toast-chg"></span>' +
        '</div>' +
        '<div class="toast-desc"></div>' +
      '</div>' +
      '<button class="toast-close" type="button" aria-label="关闭">×</button>';

    setTxt(el.querySelector('.toast-kind'), opt.kind || (isDist ? '出货风险'
      : isIn ? '资金流入' : isOut ? '资金流出'
      : isAcc ? '建仓候选' : isExp ? '信号失效' : '拉升异动'));
    el.querySelector('.toast-sym').textContent = opt.base + '/USDT';
    var chgEl = el.querySelector('.toast-chg');
    if (isAcc || isExp) {
      chgEl.className = 'toast-chg mono';
      chgEl.textContent = opt.priceText || '';
    } else if (isFlow && opt.amount) {
      chgEl.className = 'toast-chg ' + (isIn ? 'up' : 'down');
      chgEl.textContent = opt.amount;
    } else {
      chgEl.className = 'toast-chg live-chg ' + dirCls(opt.chg || 0);
      chgEl.textContent = fmtPct(opt.chg || 0);
      if (sym) chgEl.setAttribute('data-sym', sym);
    }
    setTxt(el.querySelector('.toast-desc'), opt.desc || '');

    stack.appendChild(el);
    requestAnimationFrame(function () { el.classList.add('show'); });

    // 悬停 / 按住时暂停自动消失，方便看完
    el.addEventListener('mouseenter', function () {
      if (el._timer) { clearTimeout(el._timer); el._timer = null; }
    });
    el.addEventListener('touchstart', function () {
      if (el._timer) { clearTimeout(el._timer); el._timer = null; }
    }, { passive: true });
    el.addEventListener('mouseleave', function () { autoDismiss(el); });

    el.querySelector('.toast-close').addEventListener('click', function (e) {
      e.stopPropagation();
      removeToast(el);
    });
    // 点整条 = 打开该币 K 线；横幅本身可点，其余区域完全穿透，不影响别的操作
    el.addEventListener('click', function () {
      if (sym) openDrawer(sym);
      removeToast(el);
    });

    autoDismiss(el);
    if (window.I18N && I18N.getLang && I18N.getLang() !== 'zh') I18N.apply();
  }

  // 拉升异动
  function processPumpNotifications(pumps) {
    if (pay.locked || !pumps.length) return;
    var now = Date.now();
    var fresh = [];
    pumps.forEach(function (s) {
      var key = s.base + '|' + (s.level || 'pump');
      var last = state.pumpNotifySeen[key] || 0;
      state.pumpNotifySeen[key] = now;
      // 同一币种同一周期 5 分钟内只提醒一次，避免持续信号刷屏
      if (now - last > 5 * 60 * 1000) fresh.push(s);
    });
    if (!fresh.length) return;
    fresh.sort(function (a, b) { return (b.change || 0) - (a.change || 0); });
    fresh.slice(0, _toastFirstScan ? 1 : 2).forEach(function (s) {
      var live = state.livePrices[s.base + 'USDT'];
      pushToast({
        type: 'pump', base: s.base, symbol: s.base + 'USDT',
        chg: live ? live.chg : s.change, desc: s.desc || ''
      });
    });
  }

  // 出货风险
  function processDistributionNotifications(list) {
    if (pay.locked || !list.length) return;
    var now = Date.now();
    var fresh = [];
    list.forEach(function (s) {
      var key = s.base + '|' + (s.level || 'dist');
      var last = state.distNotifySeen[key] || 0;
      state.distNotifySeen[key] = now;
      // 同币同级别 8 分钟内只提醒一次
      if (now - last > 8 * 60 * 1000) fresh.push(s);
    });
    if (!fresh.length) return;
    fresh.sort(function (a, b) { return (b.change || 0) - (a.change || 0); });
    fresh.slice(0, _toastFirstScan ? 1 : 2).forEach(function (s) {
      var live = state.livePrices[s.base + 'USDT'];
      pushToast({
        type: 'dist', base: s.base, symbol: s.base + 'USDT',
        chg: live ? live.chg : s.change, desc: s.desc || ''
      });
    });
  }

  function alertMetric(base, field) {
    const sym = base + 'USDT';
    const live = state.livePrices[sym];
    if (live && live[field] != null) return live[field];
    const t = state.tickers.find((x) => x.symbol === sym);
    if (t) {
      if (field === 'vol') return t.vol;
      if (field === 'price') return t.price;
      if (field === 'chg') return t.change;
    }
    return 0;
  }

  function renderAlerts() {
    const list = $('alertList');
    let arr = ((state.alerts && state.alerts[state.alertType]) || []).slice();
    const s = state.alertSort;
    if (s === 'vol') arr.sort((a, b) => alertMetric(b.base, 'vol') - alertMetric(a.base, 'vol'));
    else if (s === 'changeDesc') arr.sort((a, b) => alertMetric(b.base, 'chg') - alertMetric(a.base, 'chg'));
    else if (s === 'changeAsc') arr.sort((a, b) => alertMetric(a.base, 'chg') - alertMetric(b.base, 'chg'));
    else if (s === 'price') arr.sort((a, b) => alertMetric(b.base, 'price') - alertMetric(a.base, 'price'));
    else if (s === 'name') arr.sort((a, b) => a.base.localeCompare(b.base));
    if (!arr.length) {
      list.innerHTML = '<div class="alert-empty">当前没有检测到 ' +
        (state.alertType === 'distribution' ? '出货风险' : '拉升异动') + ' 信号</div>';
      return;
    }
    const isDist = state.alertType === 'distribution';
    list.innerHTML = arr.map((s) => {
      const icon = isDist ? '⚠️' : '🚀';
      const volStr = s.volRatio != null ? s.volRatio.toFixed(2) + 'x' : '--';
      const chgStr = s.change != null ? (s.change >= 0 ? '+' : '') + s.change.toFixed(2) + '%' : '--';
      const chgCls = s.change >= 0 ? 'up' : 'down';
      const sym = s.base + 'USDT';
      const info = state.livePrices[sym];
      const priceStr = info ? fmtPrice(info.price) : '--';
      const liveChg = info ? info.chg : s.change;
      const f = s.flow;
      const fwin = s.flowWin || (s.level === '1h' ? '1h' : '15m');
      const fmin = fwin === '1h' ? 60 : (parseInt(fwin, 10) || 15);
      const fwhen = flowWinText(fmin, state.alertScanTs || Date.now());
      const fago = fmtAgo(state.alertScanTs || Date.now());
      const whyHtml = (f && f.vol > 0)
        ? '<div class="alert-why">' +
            '<span class="aw-k">资金</span>' +
            '<span class="aw-p">主动买 ' + Math.round(f.buyPct) + '%</span>' +
            (s.why ? '<span class="aw-j">· ' + s.why + '</span>' : '') +
          '</div>'
        : '';
      const flowCell = (f && f.vol > 0)
        ? '<div class="alert-metric"><span title="' + fwin + ' 窗口 ' + fwhen + '，' + fago + '检测">' + fwin + ' 净' +
            (f.net >= 0 ? '流入' : '流出') + '</span><b class="' +
            (f.net >= 0 ? 'up' : 'down') + '">' + (f.net >= 0 ? '+' : '-') + fmtVol(Math.abs(f.net)) + '</b></div>'
        : '';
      return '<div class="alert-card" data-sym="' + sym + '">' +
        '<div class="alert-icon ' + (isDist ? 'dist' : 'pump') + '">' + icon + '</div>' +
        '<div class="alert-body">' +
          '<div class="alert-row1">' +
            '<span class="alert-sym">' + s.base + '/USDT</span>' +
            '<span class="mk ' + (s.futures === false ? 'mk-spot' : 'mk-fut') + '">' + (s.futures === false ? '现货' : '合约') + '</span>' +
            '<span class="alert-level ' + (isDist ? 'dist' : 'pump') + '">' + s.level + '</span>' +
          '</div>' +
          '<div class="alert-desc">' + s.desc + '</div>' +
          whyHtml +
          '<div class="alert-tip">' + (isDist
            ? '量价背离风险提示 · 不是卖出指令 · ' + fago + '检测'
            : (s.level === '1h' ? '1h 窗口 ' : '15m 窗口 ') + fago + '检测 · 仅提示异动，非买入信号') + '</div>' +
        '</div>' +
        '<div class="alert-metrics">' +
          '<div class="alert-metric"><span>现价</span><b class="live-price" data-sym="' + sym + '">' + priceStr + '</b></div>' +
          '<div class="alert-metric"><span>涨跌</span><b class="live-chg ' + dirCls(liveChg) + '" data-sym="' + sym + '">' + fmtPct(liveChg) + '</b></div>' +
          '<div class="alert-metric"><span>量比</span><b>' + volStr + '</b></div>' +
          flowCell +
        '</div>' +
        '</div>';
    }).join('');
    list.querySelectorAll('.alert-card[data-sym]').forEach((card) => {
      card.addEventListener('click', () => openDrawer(card.dataset.sym));
    });
    if (window.I18N) I18N.apply();
  }

  // ============ 建仓观察：弹窗提醒开关（默认关闭） ============
  var ACC_ALERT_KEY = 'binance_monitor_acc_alert_v1';
  var accAlertOn = false;
  function paintAccToggle() {
    var btn = $('accAlertToggle');
    if (!btn) return;
    btn.classList.toggle('on', accAlertOn);
    btn.setAttribute('aria-pressed', accAlertOn ? 'true' : 'false');
    var t = btn.querySelector('span');
    if (t) t.textContent = '弹窗';
    btn.title = accAlertOn
      ? '已开启：建仓候选 / 结构失效会弹窗，点击关闭'
      : '已关闭：只在列表里提示，点击开启弹窗';
  }
  function loadAccAlertPref() {
    try { accAlertOn = localStorage.getItem(ACC_ALERT_KEY) === '1'; } catch (e) { accAlertOn = false; }
    paintAccToggle();
  }
  // 开启瞬间把当前已有信号记为“已提醒”，避免一次弹出一堆历史
  function seedAccSeen() {
    var items = (state.accum && state.accum.items) || [];
    var now = Date.now();
    items.forEach(function (it) {
      if (it.state === 'candidate' || it.state === 'expired') {
        state.accNotifySeen[it.sym + '|' + it.state] = now;
      }
    });
  }
  function toggleAccAlert() {
    accAlertOn = !accAlertOn;
    try { localStorage.setItem(ACC_ALERT_KEY, accAlertOn ? '1' : '0'); } catch (e) {}
    if (accAlertOn) seedAccSeen();
    paintAccToggle();
  }
  function processAccumNotifications(items) {
    if (!accAlertOn || pay.locked || !items.length) return;
    const now = Date.now();
    items.forEach(function (it) {
      if (it.state !== 'candidate' && it.state !== 'expired') return;
      const key = it.sym + '|' + it.state;
      const last = state.accNotifySeen[key] || 0;
      if (now - last < 24 * 3600 * 1000) return;
      state.accNotifySeen[key] = now;
      pushToast({
        type: it.state === 'candidate' ? 'accum' : 'expired',
        base: it.base, symbol: it.sym,
        priceText: accPrice(it.price),
        desc: it.state === 'candidate'
          ? '入场 ' + accPrice(it.entry[0]) + ' ~ ' + accPrice(it.entry[1]) +
            ' · 失效 ' + accPrice(it.fail) + ' · 胜率 ' + it.win + '%'
          : '跌破 ' + accPrice(it.fail) + '，结构破坏，观察结束',
      });
    });
  }

  // ============ 建仓观察（4h 结构） ============
  var ACC_TEXT = { candidate: '建仓候选', watch: '观察', expired: '已失效' };
  function accPrice(v) {
    var n = Number(v) || 0;
    if (!n) return '0';
    if (n < 0.01) return String(Number(n.toPrecision(4)));
    return fmtPrice(n);
  }
  var ACC_CHIP = { struct: '结构', vol: '量价', flow: '资金', contract: '合约' };

  async function loadAccum(force) {
    try {
      const res = await apiFetch('/api/accum' + (force ? '?force=1' : ''), { cache: 'no-store' });
      const j = await res.json();
      if (j.error) throw new Error(j.error);
      state.accum = j;
      var set = {};
      (j.items || []).forEach(function (it) { if (it.state !== 'expired') set[it.sym] = it.state; });
      state.accumSet = set;
      if (accAlertOn) processAccumNotifications(j.items || []);
      renderAccum();
      markAccumDots();
      if (j.scanning) setTimeout(function () { loadAccum(false); }, 2500);
    } catch (e) {
      const list = $('accumList');
      if (list && !state.accum) list.innerHTML = '<div class="alert-empty">建仓扫描失败：' + e.message + '</div>';
    }
  }

  function renderAccum() {
    const list = $('accumList');
    if (!list || !state.accum) return;
    const j = state.accum;
    const all = j.items || [];
    const cnt = { all: all.length, candidate: 0, watch: 0, expired: 0 };
    all.forEach(function (it) { if (cnt[it.state] != null) cnt[it.state]++; });
    $('accAllBadge').textContent = cnt.all;
    $('accCandBadge').textContent = cnt.candidate;
    $('accWatchBadge').textContent = cnt.watch;
    $('accDeadBadge').textContent = cnt.expired;
    const tabBadge = $('accumTabBadge');
    if (tabBadge) { tabBadge.hidden = cnt.candidate === 0; tabBadge.textContent = cnt.candidate; }

    // 首扫进行中：显示进度，不要显示「0 个」
    if (j.scanning) {
      const done = j.scanned || 0, total = j.total || 0;
      const pct = total ? Math.round(done / total * 100) : 0;
      const narrow = window.matchMedia('(max-width: 700px)').matches;
      $('accumMeta').textContent = total
        ? (narrow ? '扫描中 ' + done + '/' + total : '正在扫描全部币种 ' + done + ' / ' + total + '，约需二十秒…')
        : '正在获取币种列表…';
      list.innerHTML = total
        ? '<div class="loading">正在扫描建仓结构 ' + pct + '%（' + done + '/' + total + '）</div>'
        : '<div class="loading">正在准备扫描…</div>';
      return;
    }

    const updated = new Date(j.ts).toLocaleTimeString('zh-CN', { hour12: false });
    const narrowMeta = window.matchMedia('(max-width: 700px)').matches;
    $('accumMeta').textContent = narrowMeta
      ? j.scanned + ' 个 · ' + updated.slice(0, 5) + (j.hasContract ? '' : ' · 合约暂缺')
      : '扫描全部 ' + j.scanned + ' 个 · ' + updated + ' · 合约数据' + (j.hasContract ? '已接入' : '暂缺');

    const arr = all.filter(function (it) {
      return state.accFilter === 'all' || it.state === state.accFilter;
    });
    if (!arr.length) {
      list.innerHTML = '<div class="alert-empty">当前没有' +
        (state.accFilter === 'all' ? '建仓结构信号' : ACC_TEXT[state.accFilter] + '信号') + '</div>';
      return;
    }
    list.innerHTML = arr.map(accCardHtml).join('');
    list.querySelectorAll('.acc-card[data-sym]').forEach(function (el) {
      el.addEventListener('click', function () { openDrawer(el.dataset.sym); });
    });
    if (window.I18N) I18N.apply();
  }

  function accCardHtml(it) {
    const expired = it.state === 'expired';
    const cand = it.state === 'candidate';
    const cls = expired ? 'dead' : (cand ? 'cand' : 'watch');
    const head = '<div class="acc-top">' +
      '<span class="acc-sym">' + it.base + '/USDT</span>' +
      '<span class="mk ' + (it.futures === false ? 'mk-spot' : 'mk-fut') + '">' + (it.futures === false ? '现货' : '合约') + '</span>' +
      '<span class="acc-state ' + cls + '">' + ACC_TEXT[it.state] + '</span>' +
      '<b class="acc-price ' + (expired ? 'down' : dirCls(it.price)) + '">' + accPrice(it.price) + '</b>' +
      '</div>';
    if (expired) {
      return '<div class="acc-card dead" data-sym="' + it.sym + '">' + head +
        '<div class="acc-line"><span>失效价</span><b>' + accPrice(it.fail) + '</b></div>' +
        '<div class="acc-note">跌破结构低点，观察结束</div></div>';
    }
    const conds = it.conds || {};
    const chips = ['struct', 'vol', 'flow', 'contract'].map(function (k) {
      const v = conds[k];
      const na = v === null || v === undefined;
      const ok = v === true;
      return '<span class="acc-chip' + (ok ? '' : (na ? ' na' : ' off')) + '">' +
        ACC_CHIP[k] + (na ? ' —' : (ok ? ' ✓' : ' ✗')) + '</span>';
    }).join('');
    const net = Number(it.flowNet) || 0;
    const plan = cand
      ? '<div class="acc-plan">' +
          '<div><span>入场参考</span><b>' + accPrice(it.entry[0]) + ' ~ ' + accPrice(it.entry[1]) + '</b></div>' +
          '<div><span>失效价</span><b class="down">' + accPrice(it.fail) + '</b></div>' +
          '<div><span>仓位上限</span><b>' + it.pos + '%</b></div>' +
        '</div>'
      : '<div class="acc-line"><span>结构低点（失效参考）</span><b class="down">' + accPrice(it.fail) + '</b></div>';
    return '<div class="acc-card ' + cls + '" data-sym="' + it.sym + '">' + head +
      plan +
      '<div class="acc-chips">' + chips + '</div>' +
      '<div class="acc-note">' +
        (cand ? '同类 20 日胜率 ' + it.win + '% · 平均最大回撤 ' + it.maxDd + '% · ' : '条件未齐，暂不给入场价 · ') +
        '5 日净流入 ' + (net >= 0 ? '+' : '-') + fmtVol(Math.abs(net)) + '</div>' +
      '</div>';
  }

  function markAccumDots() {
    const body = $('tableBody');
    if (!body) return;
    body.querySelectorAll('tr[data-sym]').forEach(function (tr) {
      const cell = tr.querySelector('.col-sym');
      if (!cell) return;
      const has = !!(state.accumSet && state.accumSet[tr.dataset.sym]);
      const dot = cell.querySelector('.acc-dot');
      if (has && !dot) {
        const s = document.createElement('span');
        s.className = 'acc-dot';
        s.title = '建仓观察';
        cell.insertBefore(s, cell.firstChild);
      } else if (!has && dot) {
        dot.remove();
      }
    });
  }

  // ============ 我的持仓 ============
  const HOLDINGS_KEY = 'binance_monitor_holdings_v1';

  function loadHoldings() {
    try {
      const raw = localStorage.getItem(HOLDINGS_KEY);
      state.holdings = raw ? JSON.parse(raw) : [];
      if (!Array.isArray(state.holdings)) state.holdings = [];
    } catch (e) {
      state.holdings = [];
    }
  }

  function saveHoldings() {
    try {
      localStorage.setItem(HOLDINGS_KEY, JSON.stringify(state.holdings));
    } catch (e) { /* 忽略存储失败 */ }
  }

  // ============ 清理已下架/停牌的币 ============
  // 币安公开 ticker 会保留已停止交易的旧代码。旧页面缓存、本地持仓、建仓观察里
  // 都可能残留这些币（点开只有「已停止交易」，没有 K 线和价格），这里统一剔除。
  let _stoppedSet = new Set();

  function dropStopped(sym) {
    if (!sym) return;
    _stoppedSet.add(sym);
    let changed = false;
    if (state.tickers.some((x) => x.symbol === sym)) {
      state.tickers = state.tickers.filter((x) => x.symbol !== sym);
      changed = true;
    }
    if (changed) render();
    if (state.holdings.some((h) => h.symbol === sym)) {
      state.holdings = state.holdings.filter((h) => h.symbol !== sym);
      saveHoldings();
      renderHoldings();
    }
    if (state.accum && state.accum.items) {
      const kept = state.accum.items.filter((it) => it.sym !== sym);
      if (kept.length !== state.accum.items.length) { state.accum.items = kept; renderAccum(); }
    }
  }

  async function purgeStopped() {
    try {
      const res = await apiFetch('/api/stopped', { cache: 'no-store' });
      if (!res.ok) return;
      const j = await res.json();
      if (!j.loaded) return;  // 交易状态还没加载好，不做任何删除，避免误伤
      // 更名后新代码仍在交易的旧代码（如 LUNA）保留：持仓里还能看到开仓价，详情会提示新名称
      const set = new Set((j.data || [])
        .filter((x) => x.aliasTradable !== true)
        .map((x) => x.symbol));
      _stoppedSet = set;
      if (!set.size) return;

      const keptRows = state.tickers.filter((x) => !set.has(x.symbol));
      if (keptRows.length !== state.tickers.length) {
        state.tickers = keptRows;
        render();
      }
      const keptH = state.holdings.filter((h) => !set.has(h.symbol));
      if (keptH.length !== state.holdings.length) {
        const removed = state.holdings.length - keptH.length;
        state.holdings = keptH;
        saveHoldings();
        renderHoldings();
        const meta = $('holdingsMeta');
        if (meta) {
          meta.textContent = '已清理 ' + removed + ' 个已下架币 · 共 ' + keptH.length + ' 个持仓';
        }
      }
      if (state.accum && state.accum.items) {
        const keptA = state.accum.items.filter((it) => !set.has(it.sym));
        if (keptA.length !== state.accum.items.length) {
          state.accum.items = keptA;
          renderAccum();
        }
      }
    } catch (e) { /* 网络波动忽略，下次再清 */ }
  }

  function addHolding() {
    let sym = $('hSymbol').value.trim().toUpperCase();
    const entry = parseFloat($('hEntry').value);
    const stop = parseFloat($('hStop').value);
    if (!sym) { alert('请输入币种'); return; }
    if (!sym.endsWith('USDT')) sym += 'USDT';
    if (!isFinite(entry) || entry <= 0) { alert('请输入有效的开仓价'); return; }
    if (!isFinite(stop) || stop <= 0) { alert('请输入有效的爆仓/止损价'); return; }
    if (state.holdings.some((h) => h.symbol === sym)) { alert('该币种已在持仓中'); return; }
    state.holdings.push({ symbol: sym, entry, stop });
    saveHoldings();
    $('hSymbol').value = ''; $('hEntry').value = ''; $('hStop').value = '';
    renderHoldings();
    refreshHoldingAlerts();
  }

  function removeHolding(sym) {
    state.holdings = state.holdings.filter((h) => h.symbol !== sym);
    saveHoldings();
    renderHoldings();
  }

  function holdingPrice(h) {
    const live = state.livePrices[h.symbol];
    if (live && live.tradable === false) return 0;
    if (live) return live.price;
    const t = state.tickers.find((x) => x.symbol === h.symbol);
    return t ? t.price : 0;
  }

  function renderHoldings() {
    const body = $('holdingsBody');
    $('holdingsMeta').textContent = '共 ' + state.holdings.length + ' 个持仓';
    if (!state.holdings.length) {
      body.innerHTML = '<tr><td colspan="8" class="loading">暂无持仓，请在上方添加</td></tr>';
      return;
    }
    body.innerHTML = state.holdings.map((h) => {
      const price = holdingPrice(h);
      const pnl = price > 0 ? (price - h.entry) / h.entry * 100 : 0;
      const pnlCls = pnl >= 0 ? 'up' : 'down';
      const dist = price > 0 ? (price - h.stop) / price * 100 : 0;  // 距爆仓价百分比（现价高于止损为正）
      const distCls = dist <= 3 ? 'h-warn' : 'h-safe';
      const distText = price > 0 ? (dist >= 0 ? '+' : '') + dist.toFixed(2) + '%' : '--';
      const al = state.holdingAlerts[h.symbol];
      const live = state.livePrices[h.symbol];
      const unavailable = (al && al.tradable === false) || (live && live.tradable === false);
      const alias = (al && al.alias) || (live && live.aliasBase);
      const aliasTradable = al ? al.aliasTradable : (live && live.aliasTradable);
      const dCount = al && al.distribution ? al.distribution.length : 0;
      const pCount = al && al.pump ? al.pump.length : 0;
      const narrow = window.matchMedia('(max-width: 700px)').matches;
      let alertCell = '<span class="h-alert-ok">' + (narrow ? '✓ 无风险' : '✓ 暂无风险信号') + '</span>';
      if (unavailable) {
        alertCell = alias
          ? '<span class="h-alert-badge">' + h.symbol.replace('USDT', '') + ' 现名 ' + alias + (aliasTradable ? '，请查看 ' + alias + '/USDT' : '（现名也已停止交易）') + '</span>'
          : '<span class="h-alert-badge">币安已停止交易，不再更新旧价格</span>';
      }
      if (!unavailable && dCount) {
        const levels = al.distribution.slice(0, 2).map((s) => s.level).join('、');
        alertCell = '<span class="h-alert-badge">⚠ ' + levels + (dCount > 2 ? ' +' + (dCount - 2) : '') + '</span>';
      } else if (!unavailable && pCount) {
        alertCell = '<span class="h-alert-badge" style="background:rgba(22,185,121,.15);color:var(--success)">🚀 拉升异动</span>';
      }
      return '<tr data-hsym="' + h.symbol + '">' +
        '<td class="h-sym-cell" data-sym="' + h.symbol + '" title="点击查看K线"><span class="h-sym">' + h.symbol.replace('USDT', '') + '</span><span class="coin-quote">/USDT</span>' + (unavailable && alias ? '<span class="coin-quote"> → ' + alias + '</span>' : '') +
          '<span class="h-sm ' + pnlCls + '" title="开仓 ' + fmtPrice(h.entry) + '">' + (price > 0 ? fmtPct(pnl) : '--') + '</span></td>' +
        '<td class="num mono dim">' + fmtPrice(h.entry) + '</td>' +
        '<td class="num mono live-price" data-sym="' + h.symbol + '">' + (price > 0 ? fmtPrice(price) : '--') + '</td>' +
        '<td class="num mono ' + pnlCls + ' h-pnl" data-sym="' + h.symbol + '">' + (price > 0 ? fmtPct(pnl) : '--') + '</td>' +
        '<td class="num mono dim">' + fmtPrice(h.stop) + '</td>' +
        '<td class="num mono ' + distCls + ' h-dist" data-sym="' + h.symbol + '" data-entry="' + h.entry + '" data-stop="' + h.stop + '">' + distText + '</td>' +
        '<td class="h-alert-cell">' + alertCell + '</td>' +
        '<td class="col-act"><button class="h-del" data-sym="' + h.symbol + '">删除</button></td>' +
        '</tr>';
    }).join('');
    body.querySelectorAll('.h-del').forEach((btn) => {
      btn.addEventListener('click', (e) => { e.stopPropagation(); removeHolding(btn.dataset.sym); });
    });
    // 点击持仓币种名/行打开 K 线抽屉
    body.querySelectorAll('.h-sym-cell').forEach((cell) => {
      cell.addEventListener('click', () => openDrawer(cell.dataset.sym));
    });
    body.querySelectorAll('tr[data-hsym]').forEach((tr) => {
      tr.addEventListener('click', () => openDrawer(tr.dataset.hsym));
    });
    if (window.I18N) I18N.apply();
  }

  async function refreshHoldingAlerts() {
    if (!state.holdings.length) return;
    const symbols = state.holdings.map((h) => h.symbol);
    try {
      const res = await apiFetch('/api/holdings-alert', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ symbols }),
      });
      const j = await res.json();
      if (j.ok && j.data) {
        state.holdingAlerts = j.data;
        renderHoldings();
      }
    } catch (e) { /* 静默处理 */ }
  }

  // 实时价格更新时，同步刷新持仓的盈亏和距爆仓距离
  function updateHoldingLive(data, move) {
    document.querySelectorAll('#holdingsBody .live-price[data-sym]').forEach((cell) => {
      const info = data[cell.dataset.sym];
      if (!info) return;
      if (info.tradable === false) { cell.textContent = '--'; return; }
      const txt = fmtPrice(info.price);
      if (cell.textContent !== txt) {
        cell.textContent = txt;
        const d = move[cell.dataset.sym];
        if (d) {
          cell.classList.remove('flash-up', 'flash-down');
          void cell.offsetWidth;
          cell.classList.add(d === 'up' ? 'flash-up' : 'flash-down');
        }
      }
    });
    document.querySelectorAll('#holdingsBody .h-pnl[data-sym]').forEach((cell) => {
      const info = data[cell.dataset.sym];
      if (!info) return;
      const price = info.price;
      const h = state.holdings.find((x) => x.symbol === cell.dataset.sym);
      if (!h || !price) return;
      const pnl = (price - h.entry) / h.entry * 100;
      const txt = fmtPct(pnl);
      if (cell.textContent !== txt) {
        cell.textContent = txt;
        const d = move[cell.dataset.sym];
        if (d) {
          cell.classList.remove('flash-up', 'flash-down');
          void cell.offsetWidth;
          cell.classList.add(d === 'up' ? 'flash-up' : 'flash-down');
        }
      }
      cell.classList.remove('up', 'down');
      cell.classList.add(pnl >= 0 ? 'up' : 'down');
    });
    document.querySelectorAll('#holdingsBody .h-dist[data-sym]').forEach((cell) => {
      const info = data[cell.dataset.sym];
      if (!info) return;
      const price = info.price;
      const stop = parseFloat(cell.dataset.stop);
      if (!price || !stop) return;
      const dist = (price - stop) / price * 100;
      const txt = (dist >= 0 ? '+' : '') + dist.toFixed(2) + '%';
      if (cell.textContent !== txt) {
        cell.textContent = txt;
        const d = move[cell.dataset.sym];
        if (d) {
          cell.classList.remove('flash-up', 'flash-down');
          void cell.offsetWidth;
          cell.classList.add(d === 'up' ? 'flash-up' : 'flash-down');
        }
      }
      cell.classList.remove('h-warn', 'h-safe');
      cell.classList.add(dist <= 3 ? 'h-warn' : 'h-safe');
    });
  }

  function switchView(view) {
    state.view = view;
    document.querySelectorAll('.view-tab').forEach((b) => b.classList.toggle('active', b.dataset.view === view));
    $('marketToolbar').style.display = view === 'market' ? 'flex' : 'none';
    $('marketTableWrap').style.display = view === 'market' ? 'block' : 'none';
    // 统计卡与主流币卡片只在行情视图显示，避免切到预警/建仓后还要先滑过它们
    $('stats').style.display = view === 'market' ? 'grid' : 'none';
    $('majorsPanel').style.display = view === 'market' ? 'block' : 'none';
    $('alertPanel').style.display = view === 'alerts' ? 'block' : 'none';
    $('holdingsPanel').style.display = view === 'holdings' ? 'block' : 'none';
    $('accumPanel').style.display = view === 'accum' ? 'block' : 'none';
    if (view === 'alerts' && !state.alerts) loadAlerts();
    if (view === 'accum') { renderAccum(); if (!state.accum) loadAccum(false); }
    if (view === 'holdings') { renderHoldings(); refreshHoldingAlerts(); }
  }

  function bind() {
    $('majorsGrid').addEventListener('click', (e) => {
      const card = e.target.closest('.major-card[data-sym]');
      if (card) openDrawer(card.dataset.sym);
    });
    document.querySelectorAll('.view-tab').forEach((b) => {
      b.addEventListener('click', () => switchView(b.dataset.view));
    });
    document.querySelectorAll('.alert-tab').forEach((b) => {
      b.addEventListener('click', () => {
        document.querySelectorAll('.alert-tab').forEach((x) => x.classList.remove('active'));
        b.classList.add('active');
        state.alertType = b.dataset.alert;
        renderAlerts();
      });
    });
    $('alertRefreshBtn').addEventListener('click', () => loadAlerts(true));
    const adHead = $('adHead');
    if (adHead) {
      adHead.addEventListener('click', () => {
        const note = $('alertNote');
        if (note) note.classList.toggle('open');
      });
    }
    $('accumRefreshBtn').addEventListener('click', () => {
      loadAccum(true);
      // 后台会在 1 秒内醒来重扫，之后补拉两次让进度和结果都能看到
      setTimeout(() => loadAccum(false), 2500);
      setTimeout(() => loadAccum(false), 9000);
    });
    document.querySelectorAll('#accumTabs .alert-tab').forEach((b) => {
      b.addEventListener('click', () => {
        document.querySelectorAll('#accumTabs .alert-tab').forEach((x) => x.classList.remove('active'));
        b.classList.add('active');
        state.accFilter = b.dataset.acc;
        renderAccum();
      });
    });
    $('alertSortSelect').addEventListener('change', (e) => { state.alertSort = e.target.value; renderAlerts(); });
    $('hAddBtn').addEventListener('click', addHolding);
    $('hSymbol').addEventListener('keydown', (e) => { if (e.key === 'Enter') addHolding(); });
    $('hEntry').addEventListener('keydown', (e) => { if (e.key === 'Enter') addHolding(); });
    $('hStop').addEventListener('keydown', (e) => { if (e.key === 'Enter') addHolding(); });
    $('holdingsRefreshBtn').addEventListener('click', refreshHoldingAlerts);
    $('searchInput').addEventListener('input', (e) => { state.query = e.target.value; renderTable(); });
    $('sortSelect').addEventListener('change', (e) => { state.sort = e.target.value; syncSortUI(); renderTable(); });
    document.querySelectorAll('.th-sort').forEach(function (btn) {
      btn.addEventListener('click', function (e) {
        e.preventDefault();
        e.stopPropagation();
        const c = SORT_COL[btn.dataset.sort];
        if (!c) return;
        state.sort = state.sort === c.desc ? c.asc : c.desc;
        syncSortUI();
        renderTable();
      });
    });
    syncSortUI();
    window.addEventListener('i18n:change', syncSortUI);
    $('intervalSelect').addEventListener('change', (e) => { state.seconds = Number(e.target.value); state.remaining = state.seconds; });
    $('refreshBtn').addEventListener('click', () => load());
    // 涨幅榜首卡片：点开直接看这个币的 K 线
    $('statTopCard').addEventListener('click', () => {
      if (state.topSym) openDrawer(state.topSym);
    });
    $('statTopCard').addEventListener('keydown', (e) => {
      if ((e.key === 'Enter' || e.key === ' ') && state.topSym) { e.preventDefault(); openDrawer(state.topSym); }
    });
    $('scopeSeg').addEventListener('click', (e) => {
      const b = e.target.closest('.seg-btn');
      if (!b || b.classList.contains('active')) return;
      $('scopeSeg').querySelectorAll('.seg-btn').forEach((x) => x.classList.remove('active'));
      b.classList.add('active');
      state.scope = b.dataset.scope;
      state.filter = 'all';
      $('filterSeg').querySelectorAll('.seg-btn').forEach((x) => x.classList.toggle('active', x.dataset.filter === 'all'));
      renderTable();
      load();
    });
    $('filterSeg').addEventListener('click', (e) => {
      const b = e.target.closest('.seg-btn');
      if (!b) return;
      $('filterSeg').querySelectorAll('.seg-btn').forEach((x) => x.classList.remove('active'));
      b.classList.add('active');
      state.filter = b.dataset.filter;
      renderTable();
    });
    $('drawerTabs').addEventListener('click', (e) => {
      const b = e.target.closest('.drawer-tab');
      if (!b) return;
      state.drawerMode = b.dataset.mode;
      syncDrawerMode();
      if (state.selected) loadDrawerView();
    });
    $('klineSeg').addEventListener('click', (e) => {
      const b = e.target.closest('.seg-btn');
      if (!b) return;
      $('klineSeg').querySelectorAll('.seg-btn').forEach((x) => x.classList.remove('active'));
      b.classList.add('active');
      state.klineIv = b.dataset.iv;
      if (state.selected) loadDrawerView();
    });
    $('drawerClose').addEventListener('click', closeDrawer);
    $('drawerMask').addEventListener('click', closeDrawer);
    document.addEventListener('keydown', (e) => { if (e.key === 'Escape') closeDrawer(); });
  }

  // ============ 付费墙：倒计时 / 锁屏 / 链上核验 ============
  function fmtCountdown(sec) {
    const h = Math.floor(sec / 3600), m = Math.floor((sec % 3600) / 60), s = sec % 60;
    const mm = String(m).padStart(2, '0'), ss = String(s).padStart(2, '0');
    return h > 0 ? h + ':' + mm + ':' + ss : m + ':' + ss;
  }

  function renderTrialChip() {
    const chip = $('trialChip');
    if (!chip) return;
    if (pay.unlocked) {
      chip.className = 'trial-chip done';
      chip.textContent = window.I18N ? I18N.t('✓ 已永久解锁') : '✓ 已永久解锁';
      return;
    }
    var trialLabel = window.I18N ? I18N.t('免费试用') : '免费试用';
    chip.innerHTML = trialLabel + ' <b id="trialCountdown">' + fmtCountdown(pay.remaining) + '</b>';
    chip.className = 'trial-chip' + (pay.remaining <= 60 ? ' warn' : '');
  }

  async function initAccess() {
    try {
      const _fp = getDeviceFp();
      const res = await fetch('/api/access?cid=' + encodeURIComponent(cid) + (_fp ? '&fp=' + encodeURIComponent(_fp) : ''), { cache: 'no-store' });
      const j = await res.json();
      pay.info = j.pay || {};
      pay.unlocked = !!j.unlocked;
      // 用服务端时间校准剩余秒数，避免改本地时钟绕过
      pay.remaining = j.unlocked ? 0 : Math.max(0, j.remainingSec != null ? j.remainingSec : j.trialSec - Math.floor((Date.now() - j.firstSeen) / 1000));
      renderTrialChip();
      fillPayInfo();
      if (pay.unlocked) {
        unlockScreen();
      } else if (pay.remaining <= 0) {
        lockScreen();
      }
    } catch (e) {
      renderTrialChip();
    }
  }

  function fillPayInfo() {
    const info = pay.info || {};
    if ($('payAmount')) $('payAmount').textContent = info.amount || 100;
    if ($('payAmount2')) $('payAmount2').textContent = info.amount || 100;
    if ($('payAddress')) $('payAddress').textContent = info.address || '--';
  }

  function lockScreen() {
    if (pay.unlocked) return;
    pay.locked = true;
    pay.remaining = 0;
    renderTrialChip();
    $('payMask').classList.add('show');
    $('payModal').classList.add('show');
    fillPayInfo();
    startAutoVerify();
  }

  function unlockScreen() {
    pay.locked = false;
    $('payMask').classList.remove('show');
    $('payModal').classList.remove('show');
    renderTrialChip();
  }

  function setPayStatus(text, cls) {
    const el = $('payStatus');
    el.textContent = text;
    el.className = 'pay-status' + (cls ? ' ' + cls : '');
  }

  async function verifyPayment(manual) {
    if (pay.checking || pay.unlocked) return;
    pay.checking = true;
    $('payVerifyBtn').disabled = true;
    if (manual) setPayStatus('正在查询链上交易…');
    try {
      const res = await fetch('/api/pay/verify?cid=' + encodeURIComponent(cid), { cache: 'no-store' });
      const j = await res.json();
      if (!j.ok) throw new Error(j.error || '核验失败');
      pay.nextCheck = j.nextCheckSec || 10;
      if (j.unlocked) {
        setPayStatus('✓ 支付已确认，正在解锁…', 'ok');
        pay.unlocked = true;
        unlockScreen();
        load();               // 解锁后立即加载数据
        pollLive();
        return;
      }
      if (manual) setPayStatus(j.detail || '尚未检测到付款，请确认已向该地址转入 100 USDT', 'err');
    } catch (e) {
      if (manual) setPayStatus('核验失败：' + e.message, 'err');
    } finally {
      pay.checking = false;
      $('payVerifyBtn').disabled = false;
    }
  }

  let _verifyTimer = null;
  function startAutoVerify() {
    if (_verifyTimer) clearInterval(_verifyTimer);
    _verifyTimer = setInterval(() => { if (pay.locked && !pay.unlocked) verifyPayment(false); }, 10000);
  }

  function copyText(text) {
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(text).then(() => true).catch(() => false);
    } else {
      const ta = document.createElement('textarea');
      ta.value = text; ta.style.position = 'fixed'; ta.style.opacity = '0';
      document.body.appendChild(ta); ta.select();
      try { document.execCommand('copy'); } catch (e) {}
      document.body.removeChild(ta);
    }
  }

  // 四种支付方式：钱包 / Phantom / 币安 / 欧易。均转到同一 Solana 地址，仅入口与指引不同。
  const PAY_METHODS = {
    wallet:  { step: '打开 Trust，使用 Solana Pay 支付链接向下方地址转入 100 USDT；若手机未自动唤起，可复制地址在 Trust 内手动转账。', open: '使用 Trust 支付 ↗', deeplink: true },
    phantom: { step: '点击后在 Phantom 内置浏览器打开支付页，复制收款地址，在 Phantom 中选择 USDT（Solana）手动发送 100 USDT；不会自动唤起其他钱包。', open: '使用 Phantom 支付 ↗', phantomBrowse: true },
    binance: { step: '开币安 App，进入「钱包 / 提币」，选择 Solana(SOL) 网络，USDT 提币到下方地址。', open: '打开币安 App ↗', url: 'https://www.binance.com/' },
    okx:     { step: '开欧易 App，进入「资产 / 提币」，选择 Solana(SOL) 网络，USDT 提币到下方地址。', open: '打开欧易 App ↗', url: 'https://www.okx.com/' },
  };
  pay.method = 'wallet';

  function applyPayMethod(m) {
    pay.method = m;
    const cfg = PAY_METHODS[m] || PAY_METHODS.wallet;
    // 步骤文案走 i18n（I18N.t 把中文源串翻成当前语言）
    $('pmSteps').textContent = window.I18N ? I18N.t(cfg.step) : cfg.step;
    $('pmSteps').setAttribute('data-i18n', cfg.step);
    $('payOpenWallet').textContent = window.I18N ? I18N.t(cfg.open) : cfg.open;
    $('payOpenWallet').setAttribute('data-i18n', cfg.open);
    document.querySelectorAll('#payMethodTabs .pm-tab').forEach((b) => {
      b.classList.toggle('active', b.dataset.pm === m);
    });
  }

  function bindPaywall() {
    $('payCopyBtn').addEventListener('click', () => {
      copyText(pay.info.address || '');
      $('payCopyBtn').textContent = window.I18N ? I18N.t('已复制') : '已复制';
      setTimeout(() => { $('payCopyBtn').textContent = window.I18N ? I18N.t('复制') : '复制'; }, 1500);
    });
    $('payCopyLink').addEventListener('click', () => {
      copyText(pay.info.uri || '');
      $('payCopyLink').textContent = window.I18N ? I18N.t('已复制支付链接') : '已复制支付链接';
      setTimeout(() => { $('payCopyLink').textContent = window.I18N ? I18N.t('复制支付链接') : '复制支付链接'; }, 1500);
    });
    $('payOpenWallet').addEventListener('click', () => {
      const cfg = PAY_METHODS[pay.method] || PAY_METHODS.wallet;
      if (cfg.phantomBrowse) {
        // 先明确进入 Phantom 内置浏览器，再由用户在里面点击 Solana Pay 链接，
        // 避免手机把通用 solana: 链接交给默认钱包（例如 Trust）。
        const payUrl = new URL('/pay', window.location.origin);
        const share = new URLSearchParams(window.location.search).get('sharecode');
        if (share) payUrl.searchParams.set('sharecode', share);
        payUrl.searchParams.set('lang', window.I18N ? I18N.getLang() : 'zh');
        const ref = encodeURIComponent(window.location.origin);
        window.location.href = 'https://phantom.com/ul/browse/' + encodeURIComponent(payUrl.toString()) + '?ref=' + ref;
      } else if (cfg.deeplink && pay.info.uri) {
        window.location.href = pay.info.uri;          // 唤起支持 Solana Pay 的 Trust
      } else if (cfg.url) {
        window.open(cfg.url, '_blank', 'noopener');    // 打开币安/欧易官网或 App
      }
    });
    $('payVerifyBtn').addEventListener('click', () => verifyPayment(true));
    document.querySelectorAll('#payMethodTabs .pm-tab').forEach((b) => {
      b.addEventListener('click', () => applyPayMethod(b.dataset.pm));
    });
    applyPayMethod('wallet');
  }

  // 每秒递减：未解锁时递减到 0 触发锁屏
  function trialTick() {
    if (pay.unlocked || pay.locked) return;
    if (pay.remaining > 0) {
      pay.remaining -= 1;
      renderTrialChip();
      if (pay.remaining <= 0) lockScreen();
    }
  }

  // 多语言：初始化（从 localStorage 恢复），语言切换后重绘动态内容
  if (window.I18N) {
    I18N.init($('langSelect'));
    window.addEventListener('i18n:change', () => {
      renderStats(); renderTable();
      if (state.alerts) renderAlerts();
      if (state.holdings.length) renderHoldings();
      if (state.majors) renderMajors();
      if (pay.method) applyPayMethod(pay.method);
      fillPayInfo();
      I18N.apply();
    });
  }
  // 手机端双击会触发浏览器缩放（iOS 会忽略 viewport 的 user-scalable=no）。
  // 在 touchend 上识别「300ms 内同位置的第二次轻点」并抑制默认行为，只拦第二下：
  // 单击选点、上下滚动、抽屉拖动都不受影响。
  function stopDoubleTapZoom() {
    let lastTap = 0, lastX = 0, lastY = 0;
    document.addEventListener('touchend', function (e) {
      if (e.touches && e.touches.length) return;   // 还有手指按着，不是双击
      const t = e.changedTouches && e.changedTouches[0];
      if (!t) return;
      const now = Date.now();
      if (now - lastTap < 300 && Math.abs(t.clientX - lastX) < 32 && Math.abs(t.clientY - lastY) < 32) {
        e.preventDefault();                          // 吃掉第二下，浏览器就不会放大
        lastTap = 0;
        return;
      }
      lastTap = now; lastX = t.clientX; lastY = t.clientY;
    }, { passive: false });
    // Safari 专有的捏合手势事件，一并拦掉
    ['gesturestart', 'gesturechange', 'gestureend'].forEach(function (ev) {
      document.addEventListener(ev, function (e) { e.preventDefault(); }, { passive: false });
    });
  }

  bind();
  stopDoubleTapZoom();
  bindPaywall();
  loadAccAlertPref();
  var accToggleBtn = $('accAlertToggle');
  if (accToggleBtn) accToggleBtn.addEventListener('click', toggleAccAlert);
  loadHoldings();  // 读取本地持仓
  initAccess();    // 初始化付费访问状态（含倒计时基准）
  load();
  // 清掉已下架/停牌币（列表、持仓、建仓观察里的残留），之后每 5 分钟复查一次
  setTimeout(() => { if (!pay.locked) purgeStopped(); }, 4000);
  setInterval(() => { if (!pay.locked) purgeStopped(); }, 300000);
  // 等 /api/access 建立客户端记录后再请求，避免冷启动竞态触发 402
  setTimeout(() => { if (!pay.locked) loadMajors(); }, 1500);
  setInterval(() => { if (!pay.locked) loadMajors(); }, 25000);
  // 资金流向：全市场 15 分钟主动买卖金额，60 秒刷新一次（后端 3 分钟全量扫一轮）
  updateFlowWinLabel();
  setInterval(updateFlowWinLabel, 5000);   // 表头时效小字每 5 秒走一次
  setTimeout(() => { if (!pay.locked) loadFlows(); }, 3500);
  setInterval(() => { if (!pay.locked) loadFlows(); }, 60000);
  state.timer = setInterval(tick, 1000);
  setInterval(trialTick, 1000);
  setInterval(pollLive, 1000);  // 实时价格高频轮询
  pollLive();
  // 主页后台监控拉升异动：每 15 秒检查一次，有新信号才静默弹窗。
  setTimeout(() => { if (!pay.locked) loadAlerts(false); }, 6000);
  setInterval(() => { if (!pay.locked) loadAlerts(false); }, 15000);
  // 建仓观察：后端 5 分钟一轮，前端 2 分钟取一次缓存
  setTimeout(() => { if (!pay.locked) loadAccum(false); }, 9000);
  setInterval(() => { if (!pay.locked) loadAccum(false); }, 120000);
  // 持仓出货预警每 60 秒刷新（仅在持仓视图且有持仓时）
  setInterval(() => {
    if (state.view === 'holdings' && state.holdings.length) refreshHoldingAlerts();
  }, 60000);
})();
