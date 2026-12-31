'use strict';

const state = {
  me: null,
  csrf: '',
  view: 'overview',
  tables: null,
  table: null,
  tableTab: 'browse',
  structure: null,
  rows: null,
  browse: { limit: 100, offset: 0, order: '', dir: 'asc', where: '' },
  lastQuery: '',
  eventSource: null,
};

function canWrite() {
  if (!state.me) return false;
  if (state.me.can_write !== undefined) return !!state.me.can_write;
  return !state.me.read_only && state.me.role !== 'readonly';
}

function isAdmin() {
  if (!state.me) return false;
  if (state.me.can_admin !== undefined) return !!state.me.can_admin;
  return state.me.role === 'admin' || state.me.mode === 'desktop';
}

function $(sel, root = document) { return root.querySelector(sel); }

function clear(node) { while (node.firstChild) node.removeChild(node.firstChild); }

function el(tag, props, ...children) {
  const e = document.createElement(tag);
  if (props) {
    for (const [k, v] of Object.entries(props)) {
      if (v === null || v === undefined || v === false) continue;
      if (k === 'class') e.className = v;
      else if (k === 'text') e.textContent = v;
      else if (k === 'html') e.innerHTML = v;
      else if (k.startsWith('on') && typeof v === 'function') e.addEventListener(k.slice(2).toLowerCase(), v);
      else if (k === 'dataset') Object.assign(e.dataset, v);
      else if (k === 'style') e.setAttribute('style', v);
      else if (v === true) e.setAttribute(k, '');
      else e.setAttribute(k, v);
    }
  }
  const append = (c) => {
    if (c === null || c === undefined || c === false) return;
    if (Array.isArray(c)) { c.forEach(append); return; }
    e.append(c.nodeType ? c : document.createTextNode(String(c)));
  };
  children.forEach(append);
  return e;
}

function formatBytes(n) {
  n = Number(n || 0);
  if (n < 1024) return n + ' B';
  const units = ['KiB', 'MiB', 'GiB', 'TiB'];
  let i = -1;
  do { n /= 1024; i++; } while (n >= 1024 && i < units.length - 1);
  return n.toFixed(n < 10 ? 2 : 1) + ' ' + units[i];
}

function formatErr(err) {
  if (!err) return 'Unknown error';
  let s = err.message || String(err);
  if (err.code) s = 'ERROR ' + err.code + (err.state ? ' (' + err.state + ')' : '') + ': ' + s;
  return s;
}

function errorBox(err) {
  return el('div', { class: 'error-box' }, formatErr(err));
}

function showToast(msg, isErr = false) {
  const t = $('#toast');
  t.textContent = msg;
  t.className = 'toast' + (isErr ? ' err' : '');
  clearTimeout(showToast._timer);
  showToast._timer = setTimeout(() => { t.classList.add('hidden'); }, isErr ? 7000 : 3000);
}

async function api(path, opts = {}) {
  const headers = Object.assign({}, opts.headers || {});
  let body = opts.body;
  if (body !== undefined && !(body instanceof FormData)) {
    headers['Content-Type'] = 'application/json';
    body = JSON.stringify(body);
  }
  const method = (opts.method || 'GET').toUpperCase();
  if (state.csrf && method !== 'GET') headers['X-CSRF-Token'] = state.csrf;
  let res;
  try {
    res = await fetch(path, Object.assign({}, opts, { headers, body, credentials: 'same-origin' }));
  } catch (e) {
    const err = new Error('Network error: ' + e.message);
    throw err;
  }
  const ct = res.headers.get('content-type') || '';
  let data = null;
  if (ct.includes('application/json')) {
    try { data = await res.json(); } catch (e) { data = null; }
  } else {
    try { data = await res.text(); } catch (e) { data = null; }
  }
  if (!res.ok) {
    const e = (data && data.error) ? data.error : { message: (typeof data === 'string' && data) ? data : ('HTTP ' + res.status) };
    if (res.status === 401) showLogin();
    const err = new Error(e.message || 'Request failed');
    err.code = e.code;
    err.state = e.state;
    throw err;
  }
  return data;
}

function showLogin() {
  state.me = null;
  state.csrf = '';
  $('#app').classList.add('hidden');
  $('#login-screen').classList.remove('hidden');
  const sub = $('#login-sub');
  if (sub) sub.textContent = 'Sign in to manage this database.';
  const errBox = $('#login-error');
  errBox.classList.add('hidden');
  errBox.textContent = '';
  setTimeout(() => { const p = $('#login-pass'); if (p) p.focus(); }, 30);
}

function showApp() {
  $('#login-screen').classList.add('hidden');
  $('#app').classList.remove('hidden');
  const me = state.me;
  const info = $('#conn-info');
  info.textContent = (me.label || me.engine || '') + '\n' + me.engine + (me.read_only ? ' · read-only' : '') + '\n' + (me.user || '') + (me.role ? ' (' + me.role + ')' : '');
  const badges = $('#badges');
  clear(badges);
  badges.append(el('span', { class: 'badge accent' }, me.mode));
  if (me.role) badges.append(el('span', { class: 'badge accent' }, 'role: ' + me.role));
  badges.append(el('span', { class: 'badge' }, 'v' + (me.version || 'dev')));
  if (me.read_only) badges.append(el('span', { class: 'badge warn' }, 'read-only'));
  document.querySelectorAll('.admin-only').forEach(x => x.classList.toggle('hidden', !isAdmin()));
  const logout = $('#btn-logout');
  const quit = $('#btn-quit');
  if (me.mode === 'desktop') {
    logout.classList.add('hidden');
    quit.classList.remove('hidden');
  } else {
    logout.classList.remove('hidden');
    quit.classList.add('hidden');
  }
}

const VIEW_TITLES = {
  overview: 'Overview', tables: 'Tables', objects: 'Objects', search: 'Search', databases: 'Databases',
  sql: 'SQL Console', import: 'Import',
  export: 'Export', backup: 'Backup', status: 'Status', settings: 'Settings', users: 'Users', table: 'Table',
  audit: 'Audit Log', accounts: 'Admin Accounts',
};

function setView(view) {
  state.view = view;
  if (state.eventSource) { try { state.eventSource.close(); } catch (e) { } state.eventSource = null; }
  if (view !== 'table') state.table = null;
  document.querySelectorAll('.nav-btn').forEach(b => b.classList.toggle('active', b.dataset.view === view));
  let title = VIEW_TITLES[view] || view;
  if (view === 'table' && state.table) title = 'Table: ' + state.table;
  $('#view-title').textContent = title;
  const root = $('#view');
  clear(root);
  renderView(view, root).catch(err => { root.append(errorBox(err)); });
}

async function renderView(view, root) {
  switch (view) {
    case 'overview': return renderOverview(root);
    case 'tables': return renderTables(root);
    case 'table': return renderTableView(root);
    case 'objects': return renderObjects(root);
    case 'search': return renderSearch(root);
    case 'databases': return renderDatabases(root);
    case 'sql': return renderSQL(root);
    case 'import': return renderImport(root);
    case 'export': return renderExport(root);
    case 'backup': return renderBackup(root);
    case 'status': return renderStatus(root);
    case 'settings': return renderSettings(root);
    case 'users': return renderUsers(root);
    case 'audit': return renderAudit(root);
    case 'accounts': return renderAccounts(root);
    default: root.append(el('div', { class: 'info-box' }, 'Unknown view'));
  }
}

function card(title, ...children) {
  return el('section', { class: 'card' }, title ? el('h3', {}, title) : null, ...children);
}

function renderValue(v) {
  if (v === null || v === undefined) return el('span', { class: 'null' }, 'NULL');
  if (typeof v === 'object') return el('span', { class: 'mono' }, JSON.stringify(v));
  return el('span', { class: 'cell-pre' }, String(v));
}

function dataTable(columns, rows, opts = {}) {
  const tbl = el('table', { class: 'grid' });
  const thead = el('thead');
  const htr = el('tr');
  for (const c of columns) {
    const col = typeof c === 'string' ? { label: c } : c;
    const th = el('th', { class: col.className || '' }, col.label || '');
    if (col.onclick) { th.classList.add('sortable'); th.addEventListener('click', col.onclick); }
    htr.append(th);
  }
  if (opts.actions) htr.append(el('th', { class: 'actions-col' }, opts.actionsHeader || 'Actions'));
  thead.append(htr);
  tbl.append(thead);
  const tbody = el('tbody');
  if (!rows || rows.length === 0) {
    const td = el('td', { colspan: String(columns.length + (opts.actions ? 1 : 0)) }, opts.emptyText || 'No rows');
    td.style.color = 'var(--muted)';
    tbody.append(el('tr', {}, td));
  } else {
    for (const row of rows) {
      const tr = el('tr');
      for (const v of row) tr.append(el('td', {}, renderValue(v)));
      if (opts.actions) {
        const td = el('td', { class: 'actions' });
        for (const b of opts.actions(row)) td.append(b);
        tr.append(td);
      }
      tbody.append(tr);
    }
  }
  tbl.append(tbody);
  return el('div', { class: 'grid-wrap' }, tbl);
}

function modal(title, content, wide = false) {
  const root = $('#modal-root');
  clear(root);
  const close = () => clear(root);
  const overlay = el('div', {
    class: 'modal-backdrop',
    onclick: (ev) => { if (ev.target === overlay) close(); },
  });
  const box = el('div', { class: 'modal' + (wide ? ' wide' : '') },
    el('div', { class: 'row' },
      el('h3', {}, title),
      el('span', { style: 'flex:1' }),
      el('button', { class: 'btn sm ghost', type: 'button', onclick: close }, 'Close')),
    content);
  overlay.append(box);
  root.append(overlay);
  return { close, box };
}

function closeModal() { clear($('#modal-root')); }

/* ---------- Overview ---------- */

async function renderOverview(root) {
  const o = await api('/api/v1/overview');
  const stats = el('div', { class: 'stats' });
  const stat = (label, value, sub) => el('div', { class: 'stat' },
    el('div', { class: 'label' }, label),
    el('div', { class: 'value' }, value),
    sub ? el('div', { class: 'sub' }, sub) : null);
  stats.append(
    stat('Server version', o.server_version || 'unknown'),
    stat('Engine', o.engine, o.label),
    stat('Tables', String(o.table_count ?? '?')),
    stat('Views', String(o.view_count ?? '?')),
    stat('Read-only', o.read_only ? 'yes' : 'no')
  );
  root.append(stats);
  if (o.tables_error) root.append(card('Tables error', errorBox({ message: o.tables_error.message || 'error', code: o.tables_error.code })));
  if (o.disk) {
    root.append(card('Storage',
      el('div', { class: 'row' },
        el('span', {}, 'Data directory: '),
        el('span', { class: 'mono' }, o.disk.dir),
        el('span', { class: 'badge ' + (o.disk.history_disabled ? '' : 'warn') }, 'history ' + (o.disk.history_disabled ? 'disabled' : 'enabled')),
        el('span', { class: 'badge accent' }, formatBytes(o.disk.total_bytes))),
      dataTable(['File', 'Size'], (o.disk.files || []).map(f => [f.name, formatBytes(f.size)]))));
  }
  if (o.metrics) {
    const names = Object.keys(o.metrics).sort();
    root.append(card('Engine metrics', dataTable(['Metric', 'Value'], names.map(k => [k, String(o.metrics[k])]))));
  }
  if (o.capabilities) {
    const caps = o.capabilities;
    root.append(card('Capabilities', el('div', { class: 'row' },
      Object.keys(caps).map(k => el('span', { class: 'badge ' + (caps[k] ? 'accent' : '') }, k + ': ' + (caps[k] ? 'yes' : 'no'))))));
  }
}

/* ---------- Tables ---------- */

const COLUMN_TYPES = [
  'BIGINT', 'INT', 'MEDIUMINT', 'SMALLINT', 'TINYINT', 'BOOL', 'DOUBLE', 'FLOAT', 'DECIMAL',
  'CHAR', 'VARCHAR', 'NCHAR', 'NVARCHAR', 'BINARY', 'VARBINARY', 'DATE', 'DATETIME', 'TIMESTAMP', 'TIME', 'YEAR',
  'TINYTEXT', 'TEXT', 'MEDIUMTEXT', 'LONGTEXT', 'TINYBLOB', 'BLOB', 'MEDIUMBLOB', 'LONGBLOB', 'JSON',
  'ENUM', 'SET', 'GEOMETRY', 'GEOMCOLLECTION', 'GEOMETRYCOLLECTION', 'POINT', 'LINESTRING', 'POLYGON',
  'MULTIPOINT', 'MULTILINESTRING', 'MULTIPOLYGON',
];
const LENGTH_REQUIRED_TYPES = ['CHAR', 'VARCHAR', 'NCHAR', 'NVARCHAR', 'BINARY', 'VARBINARY'];
const OPTIONAL_WIDTH_TYPES = ['TINYTEXT', 'TEXT', 'MEDIUMTEXT', 'LONGTEXT', 'TINYBLOB', 'BLOB', 'MEDIUMBLOB', 'LONGBLOB', 'JSON', 'GEOMETRY', 'GEOMCOLLECTION', 'GEOMETRYCOLLECTION', 'POINT', 'LINESTRING', 'POLYGON', 'MULTIPOINT', 'MULTILINESTRING', 'MULTIPOLYGON'];

function columnTypeKind(t) {
  if (['DECIMAL', 'NUMERIC', 'FIXED'].includes(t)) return 'decimal';
  if (LENGTH_REQUIRED_TYPES.includes(t)) return 'string';
  if (OPTIONAL_WIDTH_TYPES.includes(t)) return 'width';
  if (t === 'ENUM' || t === 'SET') return 'enumset';
  return 'plain';
}

function parseListInput(str) {
  const s = String(str || '').trim();
  if (!s) return [];
  if (s.startsWith('[')) {
    try {
      const arr = JSON.parse(s);
      if (Array.isArray(arr)) return arr.map(v => String(v));
    } catch (e) { /* not JSON: fall through */ }
  }
  const vals = [];
  let cur = '', quote = '';
  for (let i = 0; i < s.length; i++) {
    const ch = s[i];
    if (quote) {
      if (ch === '\\' && i + 1 < s.length) {
        const nx = s[++i];
        cur += nx === 'n' ? '\n' : nx === 't' ? '\t' : nx === 'r' ? '\r' : nx;
        continue;
      }
      if (ch === quote) {
        if (s[i + 1] === quote) { cur += ch; i++; continue; }
        quote = '';
        continue;
      }
      cur += ch;
      continue;
    }
    if (ch === '"' || ch === "'") { quote = ch; continue; }
    if (ch === ',') { vals.push(cur.trim()); cur = ''; continue; }
    cur += ch;
  }
  vals.push(cur.trim());
  return vals;
}

function formatListInput(vals) {
  return (vals || []).map(v => /[",]/.test(String(v)) ? '"' + String(v).replace(/\\/g, '\\\\').replace(/"/g, '\\"') + '"' : String(v)).join(', ');
}

function parseTypeLabelList(args) {
  const s = String(args || '');
  const vals = [];
  let i = 0;
  while (i < s.length) {
    while (i < s.length && (s[i] === ' ' || s[i] === ',' || s[i] === '\t' || s[i] === '\n')) i++;
    if (i >= s.length) break;
    let cur = '';
    if (s[i] === "'") {
      i++;
      while (i < s.length) {
        const ch = s[i];
        if (ch === '\\' && i + 1 < s.length) { cur += s[i + 1]; i += 2; continue; }
        if (ch === "'") {
          if (s[i + 1] === "'") { cur += "'"; i += 2; continue; }
          i++;
          break;
        }
        cur += ch;
        i++;
      }
    } else {
      while (i < s.length && s[i] !== ',') { cur += s[i]; i++; }
      cur = cur.trim();
    }
    vals.push(cur);
    if (i < s.length && s[i] === ',') i++;
  }
  return vals;
}

function syncTypeInputs(typeSel, lenInput, valuesInput, reset) {
  const t = typeSel.value;
  const k = columnTypeKind(t);
  const lenOk = k === 'decimal' || k === 'string' || k === 'width';
  lenInput.disabled = !lenOk;
  valuesInput.disabled = k !== 'enumset';
  if (!lenOk) {
    lenInput.value = '';
    lenInput.placeholder = '';
  } else if (k === 'decimal') {
    lenInput.placeholder = 'p,s (default 10,0)';
    if (reset && !lenInput.value) lenInput.value = '10,2';
  } else if (k === 'string') {
    lenInput.placeholder = 'length (required)';
    if (reset && !lenInput.value) lenInput.value = '32';
  } else {
    lenInput.placeholder = t.startsWith('TINY') ? 'fixed width (default 255)' : 'fixed width (default 65535)';
    if (reset) lenInput.value = '';
  }
  if (k === 'enumset') {
    valuesInput.placeholder = t + ' values, comma-separated (e.g. red, green)';
  } else {
    valuesInput.value = '';
  }
}

function columnTypeSQL(type, len, values) {
  const t = String(type || '').toUpperCase();
  const k = columnTypeKind(t);
  const L = String(len || '').trim();
  if (k === 'enumset') {
    const vals = parseListInput(values);
    if (vals.length === 0) throw new Error(t + ' requires at least one member value');
    return t + '(' + vals.map(sqlStr).join(', ') + ')';
  }
  if (k === 'string') {
    if (!L) throw new Error(t + ' requires a length');
    if (!/^\d+$/.test(L) || +L < 1 || +L > 65535) throw new Error(t + ' length must be 1..65535');
    return t + '(' + L + ')';
  }
  if (k === 'decimal') {
    if (!L) return 'DECIMAL';
    if (!/^\d{1,2}(,\d{1,2})?$/.test(L)) throw new Error('invalid DECIMAL precision/scale (use p or p,s)');
    return t + '(' + L + ')';
  }
  if (k === 'width') {
    if (!L) return t;
    if (!/^\d+$/.test(L) || +L < 1 || +L > 16777216) throw new Error(t + ' fixed width must be 1..16777216');
    return t + '(' + L + ')';
  }
  return t;
}

function sqlIdent(s) { return '`' + String(s).replace(/`/g, '``') + '`'; }
function sqlStr(s) { return "'" + String(s).replace(/\\/g, '\\\\').replace(/'/g, "\\'") + "'"; }

async function renderTables(root) {
  if (!state.tables) state.tables = (await api('/api/v1/tables')).tables || [];
  const bar = el('div', { class: 'toolbar' },
    el('button', { class: 'btn primary', type: 'button', onclick: toggleBuilder }, 'New table'),
    el('button', { class: 'btn', type: 'button', onclick: async () => { state.tables = null; setView('tables'); } }, 'Refresh'));
  root.append(bar);
  const builderHost = el('div');
  root.append(builderHost);

  let builderOpen = false;
  function toggleBuilder() {
    builderOpen = !builderOpen;
    clear(builderHost);
    if (builderOpen) builderHost.append(buildTableBuilder(builderHost));
  }
  function buildTableBuilder(host) {
    const nameInput = el('input', { placeholder: 'table name', type: 'text' });
    const colsBox = el('div', { class: 'col' });
    const errHost = el('div');
    function addRow() {
      const nameInput2 = el('input', { placeholder: 'column name', type: 'text' });
      const typeSel = el('select');
      COLUMN_TYPES.forEach(t => typeSel.append(el('option', { value: t }, t)));
      const lenInput = el('input', { placeholder: 'length', type: 'text' });
      const valuesInput = el('input', { placeholder: 'ENUM/SET values', type: 'text' });
      valuesInput.disabled = true;
      const nullable = el('input', { type: 'checkbox' }); nullable.checked = true;
      const pk = el('input', { type: 'checkbox' });
      const ai = el('input', { type: 'checkbox' });
      const defInput = el('input', { placeholder: 'default', type: 'text' });
      const remove = el('button', { class: 'btn sm danger', type: 'button' }, '×');
      const row = el('div', { class: 'col-row' },
        nameInput2, typeSel, lenInput, valuesInput,
        el('label', { class: 'check' }, nullable, 'NULL'),
        el('label', { class: 'check' }, pk, 'PK'),
        el('label', { class: 'check' }, ai, 'AI'),
        defInput, remove);
      remove.addEventListener('click', () => row.remove());
      typeSel.addEventListener('change', () => syncTypeInputs(typeSel, lenInput, valuesInput, true));
      syncTypeInputs(typeSel, lenInput, valuesInput, false);
      row._fields = { name: nameInput2, type: typeSel, len: lenInput, values: valuesInput, nullable, pk, ai, def: defInput };
      colsBox.append(row);
    }
    addRow();
    const addBtn = el('button', { class: 'btn', type: 'button', onclick: addRow }, '+ Add column');
    const createBtn = el('button', { class: 'btn primary', type: 'button', onclick: async () => {
      clear(errHost);
      const tname = nameInput.value.trim();
      if (!tname) { errHost.append(errorBox({ message: 'Table name is required' })); return; }
      const parts = [];
      const pks = [];
      const rows = Array.from(colsBox.children);
      for (const row of rows) {
        const f = row._fields;
        const cname = f.name.value.trim();
        if (!cname) continue;
        let type;
        try {
          type = columnTypeSQL(f.type.value, f.len.disabled ? '' : f.len.value, f.values.value);
        } catch (e) {
          errHost.append(errorBox({ message: cname + ': ' + e.message }));
          return;
        }
        let def = '';
        const dv = f.def.value.trim();
        if (dv !== '') {
          if (/^null$/i.test(dv)) def = ' DEFAULT NULL';
          else if (/^-?\d+(\.\d+)?$/.test(dv) || /^current_timestamp(\(\))?$/i.test(dv)) def = ' DEFAULT ' + dv;
          else def = ' DEFAULT ' + sqlStr(dv);
        }
        parts.push(sqlIdent(cname) + ' ' + type + (f.nullable.checked ? '' : ' NOT NULL') + (f.ai.checked ? ' AUTO_INCREMENT' : '') + def);
        if (f.pk.checked) pks.push(cname);
      }
      if (parts.length === 0) { errHost.append(errorBox({ message: 'Add at least one column' })); return; }
      if (pks.length > 0) parts.push('PRIMARY KEY (' + pks.map(sqlIdent).join(', ') + ')');
      const sql = 'CREATE TABLE ' + sqlIdent(tname) + ' (\n  ' + parts.join(',\n  ') + '\n)';
      try {
        const r = await api('/api/v1/query', { method: 'POST', body: { sql } });
        if (r.error) { errHost.append(errorBox({ message: r.error.message, code: r.error.code, state: r.error.state })); return; }
        showToast('Table created');
        state.tables = null;
        setView('tables');
      } catch (e) { errHost.append(errorBox(e)); }
    } }, 'Create table');
    const bar = el('div', { class: 'toolbar' },
      el('span', { class: 'badge' }, 'Column'), el('span', { class: 'badge' }, 'Type'), el('span', { class: 'badge' }, 'Length / width'),
      el('span', { class: 'badge' }, 'Values (ENUM/SET)'), el('span', { class: 'badge' }, 'Nullable'),
      el('span', { class: 'badge' }, 'Primary'), el('span', { class: 'badge' }, 'Auto-inc'), el('span', { class: 'badge' }, 'Default'));
    const box = card('Create table',
      el('div', { class: 'field' }, 'Table name', nameInput),
      bar, colsBox,
      el('div', { class: 'toolbar' }, addBtn, el('span', { class: 'spacer', style: 'flex:1' }), createBtn),
      errHost);
    return box;
  }

  const tables = state.tables;
  const rows = tables.map(t => {
    const size = t.files ? Object.values(t.files).reduce((a, b) => a + Number(b || 0), 0) : 0;
    return [t.name, t.type, t.engine || '', String(t.rows ?? ''), t.row_width ? String(t.row_width) : '', t.files ? formatBytes(size) : ''];
  });
  root.append(dataTable(
    ['Name', 'Type', 'Engine', 'Rows', 'Row width', 'On disk'],
    rows,
    {
      emptyText: 'No tables yet. Create one with "New table".',
      actions: (row) => [
        el('button', { class: 'btn sm primary', type: 'button', onclick: () => openTable(row[0]) }, 'Open'),
      ],
      actionsHeader: '',
    }));
}

function openTable(name) {
  const info = (state.tables || []).find(t => t.name.toLowerCase() === String(name).toLowerCase());
  state.table = info ? info.name : name;
  state.tableTab = 'browse';
  state.structure = null;
  state.rows = null;
  state.browse = { limit: 100, offset: 0, order: '', dir: 'asc', where: '' };
  setView('table');
}

async function loadStructure() {
  if (!state.structure || state.structure.name.toLowerCase() !== state.table.toLowerCase()) {
    state.structure = await api('/api/v1/tables/' + encodeURIComponent(state.table) + '/structure');
  }
  return state.structure;
}

async function renderTableView(root) {
  if (!state.table) { setView('tables'); return; }
  await loadStructure();
  const st = state.structure;
  const header = el('div', { class: 'toolbar' },
    el('button', { class: 'btn', type: 'button', onclick: () => setView('tables') }, '← Tables'),
    el('strong', {}, st.name),
    el('span', { class: 'spacer', style: 'flex:1' }));
  const tabs = el('div', { class: 'tabs' });
  for (const [key, label] of [['browse', 'Browse'], ['structure', 'Structure']]) {
    tabs.append(el('button', {
      class: 'tab' + (state.tableTab === key ? ' active' : ''),
      type: 'button',
      onclick: () => { state.tableTab = key; setView('table'); },
    }, label));
  }
  root.append(header, tabs);
  const body = el('div', { class: 'col' });
  root.append(body);
  if (state.tableTab === 'structure') {
    renderStructureTab(body, st);
    return;
  }
  renderBrowseTab(body, st);
}

function parseColumnType(typeStr) {
  const s = String(typeStr || '').trim();
  const m = s.match(/^([a-zA-Z0-9_]+)\s*\(([\s\S]*)\)$/);
  if (!m) return { base: s.toUpperCase(), args: '' };
  return { base: m[1].toUpperCase(), args: m[2].trim() };
}

function columnEditorFields(initial) {
  const nameInput = el('input', { type: 'text', placeholder: 'column name' });
  const typeSel = el('select');
  COLUMN_TYPES.forEach(t => typeSel.append(el('option', { value: t }, t)));
  const lenInput = el('input', { type: 'text', placeholder: 'length / fixed width' });
  const valuesInput = el('input', { type: 'text', placeholder: 'ENUM/SET values, comma-separated' });
  const nullable = el('input', { type: 'checkbox' });
  const ai = el('input', { type: 'checkbox' });
  const defInput = el('input', { type: 'text', placeholder: 'default (leave empty for none)' });
  if (initial) {
    nameInput.value = initial.name;
    const pt = parseColumnType(initial.type);
    if (!COLUMN_TYPES.includes(pt.base)) {
      const opt = el('option', { value: pt.base }, pt.base + ' (unsupported in admin UI)');
      typeSel.prepend(opt);
    }
    typeSel.value = pt.base;
    nullable.checked = !!initial.nullable;
    ai.checked = !!initial.auto_increment;
    if (initial.default !== null && initial.default !== undefined) defInput.value = String(initial.default);
    const k = columnTypeKind(pt.base);
    syncTypeInputs(typeSel, lenInput, valuesInput, false);
    if (k === 'enumset') {
      valuesInput.value = formatListInput(parseTypeLabelList(pt.args));
    } else if (pt.args) {
      lenInput.value = pt.args;
    }
  } else {
    nullable.checked = true;
    syncTypeInputs(typeSel, lenInput, valuesInput, false);
  }
  typeSel.addEventListener('change', () => syncTypeInputs(typeSel, lenInput, valuesInput, true));
  function get() {
    const type = typeSel.value;
    if (!nameInput.value.trim()) throw new Error('Column name is required');
    if (!COLUMN_TYPES.includes(type)) throw new Error('Unsupported column type in the admin UI; use the SQL console for that column');
    const len = lenInput.disabled ? '' : lenInput.value.trim();
    const vals = valuesInput.disabled ? '' : valuesInput.value;
    columnTypeSQL(type, len, vals);
    const spec = { name: nameInput.value.trim(), type, nullable: nullable.checked, auto_increment: ai.checked };
    if (columnTypeKind(type) === 'enumset') {
      spec.values = parseListInput(vals);
    } else if (len !== '') {
      spec.length = len;
    }
    const dv = defInput.value.trim();
    if (dv !== '') spec.default = dv;
    return spec;
  }
  const node = el('div', { class: 'col' },
    el('div', { class: 'form-grid' },
      el('label', { class: 'field' }, 'Name', nameInput),
      el('label', { class: 'field' }, 'Type', typeSel),
      el('label', { class: 'field' }, 'Length / fixed width', lenInput),
      el('label', { class: 'field' }, 'ENUM/SET values', valuesInput),
      el('label', { class: 'field' }, 'Default', defInput)),
    el('div', { class: 'row' },
      el('label', { class: 'check' }, nullable, 'NULL'),
      el('label', { class: 'check' }, ai, 'AUTO_INCREMENT')));
  return { node, nameInput, get };
}

async function alterTable(tableName, body, onDone) {
  try {
    const res = await api('/api/v1/tables/' + encodeURIComponent(tableName) + '/alter', { method: 'POST', body });
    state.structure = null;
    state.tables = null;
    if (onDone) {
      onDone(res);
    } else {
      showToast('Table altered' + (res.rows_affected !== undefined ? ' (' + res.rows_affected + ' rows affected)' : ''));
      setView('table');
    }
    return true;
  } catch (e) {
    showToast(formatErr(e), true);
    return false;
  }
}

function openColumnEditor(st, mode, colName) {
  const col = colName ? st.columns.find(c => c.name.toLowerCase() === String(colName).toLowerCase()) : null;
  const f = columnEditorFields(mode === 'modify' ? col : null);
  if (mode === 'modify') f.nameInput.disabled = true;
  const afterSel = el('select');
  if (mode === 'add') {
    afterSel.append(el('option', { value: '' }, '(add at end)'));
    st.columns.forEach(c => afterSel.append(el('option', { value: c.name }, 'after ' + c.name)));
  }
  const errHost = el('div');
  const save = async () => {
    clear(errHost);
    let spec;
    try { spec = f.get(); } catch (e) { errHost.append(errorBox({ message: e.message })); return; }
    const body = mode === 'add' ? { action: 'add_column', column: spec } : { action: 'modify_column', column: spec };
    if (mode === 'add' && afterSel.value) body.after = afterSel.value;
    const ok = await alterTable(st.name, body, () => {
      showToast(mode === 'add' ? 'Column added' : 'Column modified');
      closeModal();
      setView('table');
    });
    if (ok) closeModal();
  };
  const m = modal((mode === 'add' ? 'Add column' : 'Modify column') + ' — ' + st.name,
    el('div', { class: 'col' },
      f.node,
      mode === 'add' ? el('label', { class: 'field' }, 'Position', afterSel) : null,
      errHost,
      el('div', { class: 'modal-actions' },
        el('button', { class: 'btn', type: 'button', onclick: closeModal }, 'Cancel'),
        el('button', { class: 'btn primary', type: 'button', onclick: save }, mode === 'add' ? 'Add column' : 'Save'))));
  m.box.classList.add('wide');
}

function dropColumn(st, name) {
  if (!confirm('Drop column ' + name + '? Data in this column will be lost.')) return;
  alterTable(st.name, { action: 'drop_column', name });
}

function dropIndex(st, name) {
  if (!confirm('Drop index ' + name + '?')) return;
  alterTable(st.name, { action: 'drop_index', name });
}

function renderStructureTab(root, st) {
  const readOnly = !canWrite();
  const colRows = st.columns.map(c => [c.name, c.type, c.nullable ? 'YES' : 'NO', c.key || '', c.default === null || c.default === undefined ? '' : String(c.default), c.extra || '', c.collation || '']);
  const colActions = (row) => [
    el('button', { class: 'btn sm', type: 'button', disabled: readOnly, onclick: () => openColumnEditor(st, 'modify', row[0]) }, 'Edit'),
    el('button', { class: 'btn sm danger', type: 'button', disabled: readOnly || st.columns.length <= 1, onclick: () => dropColumn(st, row[0]) }, 'Drop'),
  ];
  root.append(card('Columns',
    el('div', { class: 'toolbar' },
      el('button', { class: 'btn primary', type: 'button', disabled: readOnly, onclick: () => openColumnEditor(st, 'add', null) }, 'Add column'),
      el('span', { class: 'muted small' }, 'All types use fixed inline widths: TEXT/BLOB/JSON/geometry accept an optional fixed width; ENUM/SET derive width from member values.')),
    dataTable(['Name', 'Type', 'Nullable', 'Key', 'Default', 'Extra', 'Collation'], colRows, { actions: colActions, actionsHeader: '' })));

  const idxRows = (st.indexes || []).map(i => [i.name, i.unique ? 'YES' : 'NO', String(i.seq), i.column, i.type]);
  const idxActions = (row) => [
    el('button', { class: 'btn sm danger', type: 'button', disabled: readOnly || String(row[0]).toLowerCase() === 'primary', onclick: () => dropIndex(st, row[0]) }, 'Drop'),
  ];
  const idxName = el('input', { type: 'text', placeholder: 'index name (optional)' });
  const idxUnique = el('input', { type: 'checkbox' });
  const idxCols = el('div', { class: 'row', style: 'gap:12px' });
  st.columns.forEach(c => {
    const cb = el('input', { type: 'checkbox' });
    cb.dataset.column = c.name;
    idxCols.append(el('label', { class: 'check' }, cb, c.name));
  });
  root.append(card('Indexes',
    dataTable(['Name', 'Unique', '#', 'Column', 'Type'], idxRows, { emptyText: 'No indexes', actions: idxActions, actionsHeader: '' }),
    el('div', { class: 'toolbar' },
      idxName,
      el('label', { class: 'check' }, idxUnique, 'UNIQUE'),
      el('button', { class: 'btn', type: 'button', disabled: readOnly, onclick: () => {
        const cols = Array.from(idxCols.querySelectorAll('input[type=checkbox]')).filter(cb => cb.checked).map(cb => cb.dataset.column);
        if (cols.length === 0) { showToast('Select at least one column', true); return; }
        const body = { action: 'add_index', columns: cols, unique: idxUnique.checked };
        if (idxName.value.trim()) body.name = idxName.value.trim();
        alterTable(st.name, body);
      } }, 'Add index')),
    idxCols));

  // Foreign keys
  const fkRows = (st.foreign_keys || []).map(fk => [
    fk.name,
    (fk.columns || []).join(', '),
    fk.ref_table + ' (' + (fk.ref_columns || []).join(', ') + ')',
    fk.on_delete || 'RESTRICT/NO ACTION',
    fk.on_update || 'RESTRICT/NO ACTION',
  ]);
  const fkActions = (row) => [
    el('button', { class: 'btn sm danger', type: 'button', disabled: readOnly, onclick: () => {
      if (!confirm('Drop foreign key ' + row[0] + '?')) return;
      alterTable(st.name, { action: 'drop_foreign_key', name: row[0] });
    } }, 'Drop'),
  ];
  const fkName = el('input', { type: 'text', placeholder: 'constraint name (optional)', style: 'min-width:180px' });
  const fkRefTable = el('select');
  fkRefTable.append(el('option', { value: '' }, 'referenced table…'));
  const fkRefCols = el('input', { type: 'text', placeholder: 'ref columns (default: PK), comma-separated', style: 'min-width:220px' });
  const fkColBox = el('div', { class: 'row', style: 'gap:12px' });
  st.columns.forEach(c => {
    const cb = el('input', { type: 'checkbox' });
    cb.dataset.column = c.name;
    fkColBox.append(el('label', { class: 'check' }, cb, c.name));
  });
  const mkRuleSel = el('select');
  ['', 'RESTRICT', 'NO ACTION', 'CASCADE', 'SET NULL', 'SET DEFAULT'].forEach(r => mkRuleSel.append(el('option', { value: r }, r || 'default')));
  const fkOnUpdate = el('select');
  ['', 'RESTRICT', 'NO ACTION', 'CASCADE', 'SET NULL', 'SET DEFAULT'].forEach(r => fkOnUpdate.append(el('option', { value: r }, r || 'default')));
  const fkColsHint = el('span', { class: 'muted small' }, 'Select local FK column(s), referenced table, and optional referenced column(s) (e.g. id).');
  root.append(card('Foreign keys',
    dataTable(['Name', 'Columns', 'References', 'On delete', 'On update'], fkRows, { emptyText: 'No foreign keys', actions: fkActions, actionsHeader: '' }),
    el('div', { class: 'form-grid' },
      el('label', { class: 'field' }, 'Constraint name', fkName),
      el('label', { class: 'field' }, 'Referenced table', fkRefTable),
      el('label', { class: 'field' }, 'Referenced columns', fkRefCols),
      el('label', { class: 'field' }, 'ON DELETE', mkRuleSel),
      el('label', { class: 'field' }, 'ON UPDATE', fkOnUpdate)),
    fkColBox,
    el('div', { class: 'toolbar' }, fkColsHint, el('span', { style: 'flex:1' }),
      el('button', { class: 'btn', type: 'button', disabled: readOnly, onclick: () => {
        const cols = Array.from(fkColBox.querySelectorAll('input[type=checkbox]')).filter(cb => cb.checked).map(cb => cb.dataset.column);
        if (cols.length === 0) { showToast('Select at least one local column', true); return; }
        if (!fkRefTable.value) { showToast('Select a referenced table', true); return; }
        const body = {
          action: 'add_foreign_key', columns: cols, ref_table: fkRefTable.value,
          on_delete: mkRuleSel.value, on_update: fkOnUpdate.value,
        };
        if (fkName.value.trim()) body.name = fkName.value.trim();
        if (fkRefCols.value.trim()) body.ref_columns = fkRefCols.value.split(',').map(x => x.trim()).filter(Boolean);
        alterTable(st.name, body);
      } }, 'Add foreign key'))));
  api('/api/v1/tables').then(r => {
    (r.tables || []).filter(t => t.type !== 'VIEW').forEach(t => {
      if (t.name.toLowerCase() !== st.name.toLowerCase()) fkRefTable.append(el('option', { value: t.name }, t.name));
    });
  }).catch(() => {});

  // Table comment
  const commentInput = el('input', { type: 'text', placeholder: 'table comment', value: st.comment || '', style: 'min-width:280px;flex:1' });
  root.append(card('Table options',
    el('div', { class: 'toolbar' },
      commentInput,
      el('button', { class: 'btn', type: 'button', disabled: readOnly, onclick: () => {
        alterTable(st.name, { action: 'set_table_comment', comment: commentInput.value });
      } }, 'Save comment'))));

  const bfSel = el('select');
  bfSel.append(el('option', { value: 'inherit' }, 'Inherit global (' + (st.backfill_global ? 'ON' : 'OFF') + ')'));
  bfSel.append(el('option', { value: 'on' }, 'On'));
  bfSel.append(el('option', { value: 'off' }, 'Off'));
  bfSel.value = st.backfill_row === true ? 'on' : st.backfill_row === false ? 'off' : 'inherit';
  const tsKids = [
    el('div', { class: 'toolbar' },
      el('label', { class: 'field' }, 'BACKFILL_ROW',
        el('div', { class: 'row' }, bfSel,
          el('button', { class: 'btn', type: 'button', disabled: readOnly, onclick: () => {
            alterTable(st.name, { action: 'set_backfill_row', value: bfSel.value }, () => {
              showToast('Table settings updated');
              setView('table');
            });
          } }, 'Save'))),
      el('span', { class: 'muted small' }, 'When on, INSERT reuses the lowest deleted/empty row slot instead of appending. Rowid auto-increment IDs may be reused.')),
  ];
  if (st.has_slot_stats) {
    tsKids.push(el('div', { class: 'row' },
      el('span', { class: 'badge' }, 'slots: ' + st.slots),
      el('span', { class: 'badge' }, 'live: ' + st.live_rows),
      el('span', { class: 'badge' }, 'deleted: ' + st.deleted_slots),
      el('span', { class: 'badge' }, 'empty: ' + st.empty_slots),
      el('span', { class: 'badge' }, 'free: ' + st.free_slots),
      el('span', { class: 'badge accent' }, '.fdb: ' + formatBytes(st.data_bytes))));
  }
  root.append(card('Table settings', ...tsKids));

  const renameTableInput = el('input', { type: 'text', placeholder: 'new table name' });
  const renameColOld = el('select');
  st.columns.forEach(c => renameColOld.append(el('option', { value: c.name }, c.name)));
  const renameColNew = el('input', { type: 'text', placeholder: 'new column name' });
  root.append(card('Table actions',
    el('div', { class: 'form-grid' },
      el('label', { class: 'field' }, 'Rename table',
        el('div', { class: 'row' }, renameTableInput,
          el('button', { class: 'btn', type: 'button', disabled: readOnly, onclick: () => {
            const nn = renameTableInput.value.trim();
            if (!nn) { showToast('Enter a new table name', true); return; }
            if (!confirm('Rename table ' + st.name + ' to ' + nn + '?')) return;
            alterTable(st.name, { action: 'rename_table', new_name: nn }, () => {
              state.table = nn;
              state.tableTab = 'structure';
              showToast('Table renamed');
              setView('table');
            });
          } }, 'Rename'))),
      el('label', { class: 'field' }, 'Rename column',
        el('div', { class: 'row' }, renameColOld, renameColNew,
          el('button', { class: 'btn', type: 'button', disabled: readOnly, onclick: () => {
            const nn = renameColNew.value.trim();
            if (!nn) { showToast('Enter a new column name', true); return; }
            if (!confirm('Rename column ' + renameColOld.value + ' to ' + nn + '?')) return;
            alterTable(st.name, { action: 'rename_column', old_name: renameColOld.value, new_name: nn });
          } }, 'Rename')))),
    el('div', { class: 'toolbar' },
      el('button', { class: 'btn', type: 'button', disabled: readOnly, onclick: () => {
        if (!confirm('Truncate table ' + st.name + '? All rows will be removed.')) return;
        alterTable(st.name, { action: 'truncate' });
      } }, 'Truncate table'),
      el('button', { class: 'btn', type: 'button', disabled: readOnly, onclick: async () => {
        if (!confirm('TRUNCATEROW ' + st.name + '? Live rows are packed into contiguous slots; rowid primary keys are renumbered 1..N and referencing foreign keys are updated.')) return;
        try {
          const r = await api('/api/v1/tables/' + encodeURIComponent(st.name) + '/truncaterow', { method: 'POST', body: {} });
          const msg = r.message ? r.message : ('Compacted: ' + (r.reclaimed_slots ?? 0) + ' slot(s) reclaimed, ' + formatBytes(r.bytes_freed ?? 0) + ' freed');
          showToast(msg);
          state.structure = null;
          state.tables = null;
          setView('table');
        } catch (e) { showToast(formatErr(e), true); }
      } }, 'TRUNCATEROW'))));
  if (st.create_sql) root.append(card('Create SQL', el('pre', { class: 'code' }, st.create_sql)));
}

function renderBrowseTab(root, st) {
  const b = state.browse;
  const whereInput = el('input', { type: 'text', placeholder: 'WHERE e.g. id > 10 AND name LIKE \'a%\'', value: b.where, style: 'min-width:240px;flex:1' });
  const limitSel = el('select');
  for (const n of [25, 50, 100, 250, 500, 1000]) {
    const opt = el('option', { value: String(n) }, n + ' rows');
    if (n === b.limit) opt.selected = true;
    limitSel.append(opt);
  }
  const apply = () => {
    b.where = whereInput.value.trim();
    b.limit = parseInt(limitSel.value, 10) || 100;
    b.offset = 0;
    setView('table');
  };
  whereInput.addEventListener('keydown', (ev) => { if (ev.key === 'Enter') apply(); });
  const readOnly = !canWrite();
  const toolbar = el('div', { class: 'toolbar' },
    whereInput, limitSel,
    el('button', { class: 'btn primary', type: 'button', onclick: apply }, 'Apply'),
    el('button', { class: 'btn', type: 'button', onclick: () => setView('table') }, 'Refresh'),
    el('button', { class: 'btn', type: 'button', disabled: readOnly, onclick: () => openRowEditor('insert', null) }, 'Insert row'),
    el('a', { class: 'btn', href: '/api/v1/export?format=csv&table=' + encodeURIComponent(st.name), download: '' }, 'Export CSV'),
    el('a', { class: 'btn', href: '/api/v1/export?format=sql&table=' + encodeURIComponent(st.name), download: '' }, 'Export SQL'),
    el('span', { class: 'spacer', style: 'flex:1' }),
    el('button', { class: 'btn danger', type: 'button', disabled: readOnly, onclick: dropTable }, 'Drop table'));
  root.append(toolbar);

  const rowsHost = el('div');
  root.append(rowsHost);

  function dropTable() {
    if (!confirm('Drop table ' + st.name + '? This cannot be undone.')) return;
    api('/api/v1/query', { method: 'POST', body: { sql: 'DROP TABLE ' + sqlIdent(st.name) } }).then(r => {
      if (r.error) { showToast(formatErr(r.error), true); return; }
      showToast('Table dropped');
      state.tables = null;
      setView('tables');
    }).catch(e => showToast(formatErr(e), true));
  }

  async function loadRows() {
    const params = new URLSearchParams();
    params.set('limit', String(b.limit));
    params.set('offset', String(b.offset));
    if (b.order) { params.set('order', b.order); params.set('dir', b.dir); }
    if (b.where) params.set('where', b.where);
    const res = await api('/api/v1/tables/' + encodeURIComponent(st.name) + '/rows?' + params.toString());
    state.rows = res;
    renderRows(res);
  }

  function renderRows(res) {
    clear(rowsHost);
    const cols = res.columns || st.columns.map(c => c.name);
    const colsSpec = cols.map(name => ({
      label: name + (b.order && b.order.toLowerCase() === name.toLowerCase() ? (b.dir === 'desc' ? ' ▼' : ' ▲') : ''),
      onclick: () => {
        if (b.order && b.order.toLowerCase() === name.toLowerCase()) {
          b.dir = b.dir === 'asc' ? 'desc' : 'asc';
        } else {
          b.order = name; b.dir = 'asc';
        }
        b.offset = 0;
        setView('table');
      },
    }));
    const actionsFn = (row) => {
      const pkMap = {};
      st.primary_key.forEach(pk => {
        const idx = st.columns.findIndex(c => c.name.toLowerCase() === pk.toLowerCase());
        if (idx >= 0) pkMap[st.columns[idx].name] = row[idx];
      });
      const hasPK = st.primary_key.length > 0;
      return [
        el('button', { class: 'btn sm', type: 'button', disabled: readOnly || !hasPK, onclick: () => openRowEditor('edit', row) }, 'Edit'),
        el('button', { class: 'btn sm danger', type: 'button', disabled: readOnly || !hasPK, onclick: () => deleteRow(row) }, 'Delete'),
      ];
    };
    rowsHost.append(dataTable(colsSpec, res.rows || [], {
      actions: actionsFn,
      actionsHeader: '',
      emptyText: 'No rows',
    }));
    const count = (res.rows || []).length;
    const footer = el('div', { class: 'toolbar' },
      el('span', { class: 'muted small' }, count === 0 ? 'No rows' : 'Rows ' + (b.offset + 1) + '–' + (b.offset + count) + (res.total !== undefined ? ' of ' + res.total : '')),
      el('span', { class: 'spacer', style: 'flex:1' }),
      el('button', { class: 'btn sm', type: 'button', disabled: b.offset <= 0, onclick: () => { b.offset = Math.max(0, b.offset - b.limit); setView('table'); } }, '← Prev'),
      el('button', { class: 'btn sm', type: 'button', disabled: !res.has_more, onclick: () => { b.offset += b.limit; setView('table'); } }, 'Next →'));
    rowsHost.append(footer);
  }

  async function deleteRow(row) {
    const where = {};
    for (const pk of st.primary_key) {
      const idx = st.columns.findIndex(c => c.name.toLowerCase() === pk.toLowerCase());
      if (idx >= 0) where[st.columns[idx].name] = row[idx];
    }
    if (!confirm('Delete this row?')) return;
    try {
      const r = await api('/api/v1/tables/' + encodeURIComponent(st.name) + '/row', { method: 'DELETE', body: { where } });
      showToast('Deleted (' + (r.rows_affected ?? 0) + ' row)');
      setView('table');
    } catch (e) { showToast(formatErr(e), true); }
  }

  function openRowEditor(mode, row) {
    const colBox = el('div', { class: 'col' });
    const fields = [];
    st.columns.forEach((c, idx) => {
      if (mode === 'insert' && c.auto_increment) return;
      const isPK = c.primary || st.primary_key.some(pk => pk.toLowerCase() === c.name.toLowerCase());
      if (mode === 'edit' && isPK) return;
      const input = el('input', { type: 'text', placeholder: c.type });
      let nullBox = null;
      if (c.nullable) nullBox = el('input', { type: 'checkbox' });
      if (mode === 'edit' && row) {
        const v = row[idx];
        if (v === null || v === undefined) {
          if (nullBox) nullBox.checked = true;
        } else {
          input.value = typeof v === 'object' ? JSON.stringify(v) : String(v);
        }
      }
      fields.push({ col: c, input, nullBox });
      colBox.append(el('div', { class: 'field' },
        el('span', {}, c.name + '  (' + c.type + ')' + (isPK ? ' PK' : '')),
        el('div', { class: 'row' }, input, nullBox ? el('label', { class: 'check' }, nullBox, 'NULL') : null)));
    });
    const errHost = el('div');
    const save = async () => {
      clear(errHost);
      const values = {};
      for (const f of fields) {
        if (f.nullBox && f.nullBox.checked) { values[f.col.name] = null; continue; }
        if (f.input.value === '') {
          if (mode === 'insert') continue;
          values[f.col.name] = '';
          continue;
        }
        values[f.col.name] = f.input.value;
      }
      if (mode === 'insert' && Object.keys(values).length === 0) {
        errHost.append(errorBox({ message: 'Enter at least one value' }));
        return;
      }
      try {
        if (mode === 'insert') {
          await api('/api/v1/tables/' + encodeURIComponent(st.name) + '/rows', { method: 'POST', body: { values } });
          showToast('Row inserted');
        } else {
          const where = {};
          for (const pk of st.primary_key) {
            const idx = st.columns.findIndex(c => c.name.toLowerCase() === pk.toLowerCase());
            if (idx >= 0) where[st.columns[idx].name] = row[idx];
          }
          await api('/api/v1/tables/' + encodeURIComponent(st.name) + '/row', { method: 'PATCH', body: { where, values } });
          showToast('Row updated');
        }
        closeModal();
        setView('table');
      } catch (e) { errHost.append(errorBox(e)); }
    };
    const m = modal((mode === 'insert' ? 'Insert row' : 'Edit row') + ' — ' + st.name,
      el('div', { class: 'col' },
        colBox,
        errHost,
        el('div', { class: 'modal-actions' },
          el('button', { class: 'btn', type: 'button', onclick: closeModal }, 'Cancel'),
          el('button', { class: 'btn primary', type: 'button', onclick: save }, mode === 'insert' ? 'Insert' : 'Save'))));
    m.box.classList.add('wide');
  }

  loadRows().catch(e => { clear(rowsHost); rowsHost.append(errorBox(e)); });
}

/* ---------- Objects (views / triggers / routines / events) ---------- */

async function renderObjects(root) {
  const readOnly = !canWrite();
  let data = await api('/api/v1/objects');
  let active = 'views';
  const tabs = el('div', { class: 'tabs' });
  const tabDefs = [['views', 'Views'], ['triggers', 'Triggers'], ['routines', 'Stored Routines'], ['events', 'Events']];
  const listHost = el('div', { class: 'col' });
  const errHost = el('div');
  const typeSel = el('select');
  const templates = {
    view: "CREATE VIEW v_name AS\nSELECT id, name\nFROM users\nWHERE 1 = 1",
    trigger: "CREATE TRIGGER trg_name BEFORE INSERT ON users\nFOR EACH ROW\nSET NEW.name = NEW.name",
    procedure: "CREATE PROCEDURE proc_name()\nBEGIN\n  SELECT 1;\nEND",
    function: "CREATE FUNCTION fn_name(x INT) RETURNS INT DETERMINISTIC\nRETURN x + 1",
    event: "CREATE EVENT ev_name\nON SCHEDULE EVERY 1 DAY\nDO SELECT 1",
  };
  [['view', 'VIEW'], ['trigger', 'TRIGGER'], ['procedure', 'PROCEDURE'], ['function', 'FUNCTION'], ['event', 'EVENT']].forEach(([v, l]) => typeSel.append(el('option', { value: v }, l)));
  const sqlTa = el('textarea', { rows: '8', spellcheck: 'false' });
  sqlTa.value = templates.view;
  typeSel.addEventListener('change', () => { sqlTa.value = templates[typeSel.value] || ''; });
  const execBtn = el('button', { class: 'btn primary', type: 'button', disabled: readOnly }, 'Execute SQL');
  async function runObjectSQL(sql) {
    clear(errHost);
    if (!sql.trim()) { errHost.append(errorBox({ message: 'SQL is required' })); return; }
    try {
      const r = await api('/api/v1/query', { method: 'POST', body: { sql } });
      if (r.error) { errHost.append(errorBox({ message: r.error.message, code: r.error.code, state: r.error.state })); return; }
      showToast('Object SQL executed');
      data = await api('/api/v1/objects');
      renderList();
    } catch (e) { errHost.append(errorBox(e)); }
  }
  function renderList() {
    clear(listHost);
    tabDefs.forEach(([k, label]) => tabs.querySelector('button[data-tab="' + k + '"]').classList.toggle('active', k === active));
    const items = data[active] || [];
    const errs = data.errors || {};
    if (errs[active]) listHost.append(el('div', { class: 'info-box' }, 'Could not list ' + active + ': ' + errs[active]));
    if (items.length === 0) {
      listHost.append(card(tabDefs.find(t => t[0] === active)[1], el('div', { class: 'muted' }, 'None found.')));
      return;
    }
    let cols, rows, actions;
    if (active === 'views') {
      cols = ['Name', 'Definer', 'Security'];
      rows = items.map(v => [v.name, v.definer || '', v.security || '']);
      actions = (row) => [
        el('button', { class: 'btn sm', type: 'button', onclick: () => {
          const v = items.find(x => x.name === row[0]);
          sqlTa.value = v.create_sql || ('CREATE VIEW ' + row[0] + ' AS SELECT ...');
          typeSel.value = 'view';
        } }, 'Load SQL'),
        el('button', { class: 'btn sm danger', type: 'button', disabled: readOnly, onclick: () => {
          if (!confirm('Drop view ' + row[0] + '?')) return;
          runObjectSQL('DROP VIEW ' + sqlIdent(row[0]));
        } }, 'Drop'),
      ];
    } else if (active === 'triggers') {
      cols = ['Name', 'Timing', 'Event', 'Table', 'Statement'];
      rows = items.map(v => [v.name, v.timing || '', v.event || '', v.table || '', v.statement || '']);
      actions = (row) => [
        el('button', { class: 'btn sm', type: 'button', onclick: () => {
          const v = items.find(x => x.name === row[0]);
          sqlTa.value = v.create_sql || '';
          typeSel.value = 'trigger';
        } }, 'Load SQL'),
        el('button', { class: 'btn sm danger', type: 'button', disabled: readOnly, onclick: () => {
          if (!confirm('Drop trigger ' + row[0] + '?')) return;
          runObjectSQL('DROP TRIGGER ' + sqlIdent(row[0]));
        } }, 'Drop'),
      ];
    } else if (active === 'routines') {
      cols = ['Name', 'Type', 'Data type', 'Definer'];
      rows = items.map(v => [v.name, v.type || '', v.data_type || '', v.definer || '']);
      actions = (row) => [
        el('button', { class: 'btn sm', type: 'button', onclick: () => {
          const v = items.find(x => x.name === row[0]);
          sqlTa.value = v.create_sql || '';
          typeSel.value = (v.type || '').toLowerCase() === 'function' ? 'function' : 'procedure';
        } }, 'Load SQL'),
        el('button', { class: 'btn sm danger', type: 'button', disabled: readOnly, onclick: () => {
          const v = items.find(x => x.name === row[0]);
          if (!confirm('Drop ' + v.type + ' ' + v.name + '?')) return;
          runObjectSQL('DROP ' + (v.type || 'PROCEDURE') + ' ' + sqlIdent(v.name));
        } }, 'Drop'),
      ];
    } else {
      cols = ['Name', 'Type', 'Interval', 'Status', 'Definer'];
      rows = items.map(v => [v.name, v.type || '', ((v.interval_value || '') + ' ' + (v.interval_field || '')).trim(), v.status || '', v.definer || '']);
      actions = (row) => [
        el('button', { class: 'btn sm', type: 'button', onclick: () => {
          const v = items.find(x => x.name === row[0]);
          sqlTa.value = v.create_sql || '';
          typeSel.value = 'event';
        } }, 'Load SQL'),
        el('button', { class: 'btn sm danger', type: 'button', disabled: readOnly, onclick: () => {
          if (!confirm('Drop event ' + row[0] + '?')) return;
          runObjectSQL('DROP EVENT ' + sqlIdent(row[0]));
        } }, 'Drop'),
      ];
    }
    listHost.append(card(tabDefs.find(t => t[0] === active)[1], dataTable(cols, rows, { emptyText: 'None found', actions, actionsHeader: '' })));
  }
  tabDefs.forEach(([k, label]) => {
    tabs.append(el('button', { class: 'tab', type: 'button', dataset: { tab: k }, onclick: () => { active = k; renderList(); } }, label));
  });
  execBtn.addEventListener('click', () => {
    if (!confirm('Execute this object SQL? It may create or modify database objects.')) return;
    runObjectSQL(sqlTa.value);
  });
  root.append(tabs, listHost, card('Create / edit object SQL',
    el('div', { class: 'form-grid' }, el('label', { class: 'field' }, 'Template type', typeSel)),
    sqlTa,
    el('div', { class: 'toolbar' }, execBtn,
      el('span', { class: 'muted small' }, 'Templates are starting points. Use Load SQL from an existing object to edit/drop it; CREATE OR REPLACE VIEW is supported for views where the engine allows it.')),
    errHost));
  renderList();
}

/* ---------- Global search ---------- */

async function renderSearch(root) {
  const input = el('input', { type: 'text', placeholder: 'Search text across all tables…', style: 'min-width:280px;flex:1' });
  const btn = el('button', { class: 'btn primary', type: 'button' }, 'Search');
  const out = el('div', { class: 'col' });
  async function doSearch() {
    const q = input.value.trim();
    if (!q) return;
    clear(out);
    out.append(el('div', { class: 'info-box' }, 'Searching…'));
    try {
      const r = await api('/api/v1/search?q=' + encodeURIComponent(q));
      clear(out);
      if (!r.matches || r.matches.length === 0) {
        out.append(card('Search results', el('div', { class: 'muted' }, 'No matches for "' + q + '".')));
        return;
      }
      out.append(el('div', { class: 'info-box' }, 'Found ' + r.total + ' matching row(s) in ' + r.matches.length + ' table(s).'));
      r.matches.forEach(m => {
        out.append(card('Table: ' + m.table,
          el('div', { class: 'toolbar' }, el('button', { class: 'btn sm', type: 'button', onclick: () => openTable(m.table) }, 'Open table')),
          dataTable(m.columns || [], m.rows || [], { emptyText: 'No rows' })));
      });
    } catch (e) { clear(out); out.append(errorBox(e)); }
  }
  btn.addEventListener('click', doSearch);
  input.addEventListener('keydown', e => { if (e.key === 'Enter') doSearch(); });
  root.append(card('Global search', el('div', { class: 'toolbar' }, input, btn),
    el('div', { class: 'muted small' }, 'Searches every table column (text/number coercion) for the substring. Results are grouped by table.')));
  root.append(out);
}

/* ---------- Databases ---------- */

async function renderDatabases(root) {
  const readOnly = !canWrite();
  const out = el('div', { class: 'col' });
  const nameInput = el('input', { type: 'text', placeholder: 'database name' });
  async function load() {
    clear(out);
    try {
      const r = await api('/api/v1/databases');
      const rows = (r.databases || []).map(d => [d.name, d.system ? 'system' : '', d.current ? 'current' : '']);
      const actions = (row) => [el('button', { class: 'btn sm danger', type: 'button', disabled: readOnly, onclick: async () => {
        if (!confirm('Drop database ' + row[0] + '?')) return;
        try { await api('/api/v1/databases', { method: 'POST', body: { action: 'drop', name: row[0] } }); showToast('Database dropped'); load(); }
        catch (e) { showToast(formatErr(e), true); }
      } }, 'Drop')];
      out.append(card('Databases',
        el('div', { class: 'info-box' }, 'Connected database: ' + (r.current || '(none)') + '. On mkddb (single data directory) CREATE DATABASE is accepted as a no-op; wire MySQL/MariaDB servers support multiple databases.'),
        dataTable(['Name', 'System', 'Current'], rows, { emptyText: 'No databases', actions, actionsHeader: '' })));
    } catch (e) { out.append(errorBox(e)); }
  }
  root.append(card('Create database',
    el('div', { class: 'toolbar' }, nameInput,
      el('button', { class: 'btn primary', type: 'button', disabled: readOnly, onclick: async () => {
        const name = nameInput.value.trim();
        if (!name) { showToast('Enter a database name', true); return; }
        try {
          const r = await api('/api/v1/databases', { method: 'POST', body: { action: 'create', name } });
          showToast(r.message || 'Database created'); nameInput.value = ''; load();
        } catch (e) { showToast(formatErr(e), true); }
      } }, 'Create database'))));
  root.append(out);
  await load();
}

/* ---------- SQL console ---------- */

const SQL_KEYWORDS = ['SELECT','FROM','WHERE','AND','OR','NOT','NULL','IS','IN','LIKE','ORDER','BY','GROUP','HAVING','LIMIT','OFFSET','INSERT','INTO','VALUES','UPDATE','SET','DELETE','CREATE','TABLE','VIEW','INDEX','ALTER','DROP','TRUNCATE','JOIN','LEFT','RIGHT','INNER','OUTER','ON','AS','DISTINCT','COUNT','SUM','AVG','MIN','MAX','COALESCE','CASE','WHEN','THEN','ELSE','END','EXISTS','UNION','ALL','DESCRIBE','SHOW','EXPLAIN','BEGIN','COMMIT','ROLLBACK','PRIMARY','KEY','UNIQUE','FOREIGN','REFERENCES','CONSTRAINT','DEFAULT','AUTO_INCREMENT','NOT NULL','IF EXISTS','IF NOT EXISTS'];

function sqlHistory() {
  try { const v = JSON.parse(localStorage.getItem('mkadmin_sql_history') || '[]'); return Array.isArray(v) ? v : []; } catch (e) { return []; }
}
function saveSqlHistory(sql) {
  let h = sqlHistory().filter(x => x !== sql);
  h.unshift(sql);
  if (h.length > 50) h = h.slice(0, 50);
  try { localStorage.setItem('mkadmin_sql_history', JSON.stringify(h)); } catch (e) { }
  return h;
}
function sqlSnippets() {
  try { const v = JSON.parse(localStorage.getItem('mkadmin_sql_snippets') || '[]'); return Array.isArray(v) ? v : []; } catch (e) { return []; }
}
function saveSqlSnippets(list) {
  try { localStorage.setItem('mkadmin_sql_snippets', JSON.stringify(list)); } catch (e) { }
}

function formatSQL(sql) {
  let out = '';
  let i = 0, n = sql.length;
  let buf = '';
  const flushWord = () => {
    if (!buf) return;
    const up = buf.toUpperCase();
    if (SQL_KEYWORDS.includes(up)) {
      const prev = out.trimEnd();
      const newlineBefore = ['SELECT','FROM','WHERE','GROUP','ORDER','HAVING','LIMIT','OFFSET','INSERT','INTO','VALUES','UPDATE','SET','DELETE','CREATE','ALTER','DROP','TRUNCATE','JOIN','LEFT','RIGHT','INNER','OUTER','UNION'].includes(up);
      if (newlineBefore && prev && !/[\(,.]$/.test(prev) && !/\b(SELECT|FROM|WHERE|AND|OR|JOIN|ON|SET|VALUES|INTO)$/i.test(prev)) out = out.replace(/[ \t]+$/, '') + '\n';
      out += up;
    } else out += buf;
    buf = '';
  };
  while (i < n) {
    const c = sql[i];
    if (c === "'" || c === '"' || c === '`') {
      flushWord();
      const q = c;
      out += c; i++;
      while (i < n) {
        out += sql[i];
        if (sql[i] === '\\' && i + 1 < n) { out += sql[i + 1]; i += 2; continue; }
        if (sql[i] === q) { if (sql[i + 1] === q) { out += sql[i + 1]; i += 2; continue; } i++; break; }
        i++;
      }
      continue;
    }
    if (c === '-' && sql[i + 1] === '-' ) {
      flushWord();
      while (i < n && sql[i] !== '\n') { out += sql[i]; i++; }
      continue;
    }
    if (/[A-Za-z0-9_]/.test(c)) { buf += c; i++; continue; }
    flushWord();
    if (c === ',' ) { out += ','; i++; if (sql[i] !== ' ' && sql[i] !== '\n') out += ' '; continue; }
    if (c === ';') { out = out.replace(/[ \t]+$/, '') + ';\n'; i++; while (i < n && /[ \t]/.test(sql[i])) i++; continue; }
    out += c; i++;
  }
  flushWord();
  return out.replace(/[ \t]+\n/g, '\n').replace(/\n{3,}/g, '\n\n').trim();
}

function renderResultChart(columns, rows) {
  if (!columns || !rows || rows.length < 2) return null;
  if (rows.length > 40) rows = rows.slice(0, 40);
  let numIdx = -1;
  for (let c = 1; c < columns.length; c++) {
    if (rows.every(r => r[c] !== null && r[c] !== '' && !isNaN(Number(r[c])))) { numIdx = c; break; }
  }
  if (numIdx < 0) {
    for (let c = 0; c < columns.length; c++) {
      if (rows.every(r => r[c] !== null && r[c] !== '' && !isNaN(Number(r[c])))) { numIdx = c; break; }
    }
  }
  if (numIdx < 0) return null;
  const labelIdx = numIdx === 0 && columns.length > 1 ? 1 : 0;
  const vals = rows.map(r => Number(r[numIdx]));
  const max = Math.max(...vals.map(v => Math.abs(v))) || 1;
  const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  const width = 640, rowH = 22, pad = 8;
  const height = rows.length * rowH + pad * 2;
  svg.setAttribute('viewBox', '0 0 ' + width + ' ' + height);
  svg.setAttribute('class', 'chart-svg');
  const maxBar = 360;
  rows.forEach((r, i) => {
    const y = pad + i * rowH;
    const label = document.createElementNS('http://www.w3.org/2000/svg', 'text');
    label.setAttribute('x', 0); label.setAttribute('y', y + 15);
    label.setAttribute('class', 'chart-label');
    let lt = String(r[labelIdx] ?? '');
    if (lt.length > 18) lt = lt.slice(0, 17) + '…';
    label.textContent = lt;
    svg.append(label);
    const v = vals[i];
    const w = Math.max(1, Math.abs(v) / max * maxBar);
    const rect = document.createElementNS('http://www.w3.org/2000/svg', 'rect');
    rect.setAttribute('x', 140); rect.setAttribute('y', y + 3);
    rect.setAttribute('width', w); rect.setAttribute('height', rowH - 7);
    rect.setAttribute('class', v < 0 ? 'chart-bar neg' : 'chart-bar');
    svg.append(rect);
    const val = document.createElementNS('http://www.w3.org/2000/svg', 'text');
    val.setAttribute('x', 146 + w); val.setAttribute('y', y + 15);
    val.setAttribute('class', 'chart-value');
    val.textContent = String(r[numIdx]);
    svg.append(val);
  });
  return el('div', { class: 'chart-wrap' }, el('div', { class: 'muted small' }, 'Chart: ' + columns[labelIdx] + ' vs ' + columns[numIdx]), svg);
}

function renderQueryResult(res, idx) {
  const title = 'Result ' + idx + ' — ' + (res.read ? 'query' : 'OK') + ' (' + (res.duration_ms !== undefined ? res.duration_ms.toFixed(2) : '?') + ' ms)';
  if (!res.read) {
    const parts = [];
    if (res.rows_affected !== undefined) parts.push('rows affected: ' + res.rows_affected);
    if (res.last_insert_id) parts.push('last insert id: ' + res.last_insert_id);
    if (res.message) parts.push(res.message);
    return card(title, el('div', {}, parts.join(' · ') || 'OK'));
  }
  const cols = res.columns || [];
  const rows = res.rows || [];
  const shown = rows.slice(0, 500);
  const notes = [];
  if (rows.length > 500) notes.push('Showing first 500 of ' + rows.length + ' rows');
  if (res.truncated) notes.push('Result truncated by max rows');
  const kids = [];
  if (notes.length) kids.push(el('div', { class: 'info-box small' }, notes.join(' · ')));
  kids.push(dataTable(cols, shown, { emptyText: '0 rows' }));
  const chart = renderResultChart(cols, rows);
  if (chart) kids.push(chart);
  return card(title, ...kids);
}

async function renderSQL(root) {
  const wrap = el('div', { class: 'sql-layout' });
  const schemaPane = el('aside', { class: 'card schema-pane' });
  const mainCol = el('div', { class: 'col', style: 'min-width:0' });
  wrap.append(schemaPane, mainCol);
  root.append(wrap);

  const ta = el('textarea', { rows: '12', spellcheck: 'false', placeholder: 'SELECT * FROM ...;  — Ctrl/⌘+Space for autocomplete' });
  ta.value = state.lastQuery || '';
  const maxRows = el('input', { type: 'number', min: '1', max: '100000', value: '500', style: 'width:90px' });
  const timeoutMs = el('input', { type: 'number', min: '100', max: '300000', value: '30000', style: 'width:100px' });
  const txnChk = el('input', { type: 'checkbox' });
  const out = el('div', { class: 'col' });
  const runBtn = el('button', { class: 'btn primary', type: 'button' }, 'Run');
  const explainBtn = el('button', { class: 'btn', type: 'button' }, 'Explain');
  const formatBtn = el('button', { class: 'btn', type: 'button' }, 'Format');
  const saveSnippetBtn = el('button', { class: 'btn', type: 'button' }, 'Save snippet');
  const acPopup = el('div', { class: 'ac-popup hidden' });
  const editorWrap = el('div', { class: 'sql-editor-wrap' });
  editorWrap.append(ta, acPopup);

  let schema = { tables: [], columns: {}, loaded: {} };

  function insertAtCursor(text) {
    const start = ta.selectionStart || 0, end = ta.selectionEnd || 0;
    ta.value = ta.value.slice(0, start) + text + ta.value.slice(end);
    const pos = start + text.length;
    ta.focus();
    ta.setSelectionRange(pos, pos);
  }

  async function loadSchema() {
    clear(schemaPane);
    schemaPane.append(el('div', { class: 'row' }, el('strong', {}, 'Schema'), el('span', { style: 'flex:1' }),
      el('button', { class: 'btn sm', type: 'button', onclick: () => loadSchema() }, '↻')));
    try {
      const r = await api('/api/v1/tables');
      schema.tables = r.tables || [];
      schema.columns = {};
      schema.loaded = {};
      const list = el('div', { class: 'schema-tree' });
      if (schema.tables.length === 0) list.append(el('div', { class: 'muted small' }, 'No tables'));
      schema.tables.forEach(t => {
        const row = el('div', { class: 'schema-table' });
        const expBtn = el('button', { class: 'schema-expand', type: 'button', title: 'Show columns' }, '▸');
        const nameBtn = el('button', { class: 'schema-name', type: 'button', title: 'Insert into editor' }, t.name);
        const typeBadge = t.type === 'VIEW' ? el('span', { class: 'badge' }, 'view') : null;
        nameBtn.addEventListener('click', () => insertAtCursor(t.name));
        const colsBox = el('div', { class: 'schema-cols hidden' });
        expBtn.addEventListener('click', async () => {
          if (colsBox.classList.contains('hidden')) {
            if (!schema.loaded[t.name]) {
              try {
                const st = await api('/api/v1/tables/' + encodeURIComponent(t.name) + '/structure');
                schema.columns[t.name] = (st.columns || []).map(c => c.name);
                schema.loaded[t.name] = true;
              } catch (e) { schema.columns[t.name] = []; }
            }
            clear(colsBox);
            (schema.columns[t.name] || []).forEach(cn => {
              colsBox.append(el('button', { class: 'schema-col', type: 'button', onclick: () => insertAtCursor(cn) }, cn));
            });
            colsBox.classList.remove('hidden');
            expBtn.textContent = '▾';
          } else {
            colsBox.classList.add('hidden');
            expBtn.textContent = '▸';
          }
        });
        row.append(expBtn, nameBtn, typeBadge || el('span'));
        row.append(colsBox);
        list.append(row);
        // Load columns in background for autocomplete.
        api('/api/v1/tables/' + encodeURIComponent(t.name) + '/structure').then(st => {
          schema.columns[t.name] = (st.columns || []).map(c => c.name);
          schema.loaded[t.name] = true;
        }).catch(() => {});
      });
      schemaPane.append(list);
    } catch (e) { schemaPane.append(errorBox(e)); }
  }

  function showAutocomplete() {
    const pos = ta.selectionStart || 0;
    const before = ta.value.slice(0, pos);
    const m = before.match(/[A-Za-z0-9_$.]+$/);
    const prefix = m ? m[0] : '';
    const low = prefix.toLowerCase();
    let words = SQL_KEYWORDS.slice();
    schema.tables.forEach(t => words.push(t.name));
    Object.values(schema.columns).forEach(cols => cols.forEach(c => words.push(c)));
    words = Array.from(new Set(words));
    if (prefix) words = words.filter(w => w.toLowerCase().startsWith(low));
    words = words.slice(0, 12);
    clear(acPopup);
    if (words.length === 0) { acPopup.classList.add('hidden'); return; }
    words.forEach(w => {
      acPopup.append(el('button', { class: 'ac-item', type: 'button', onclick: (ev) => {
        ev.preventDefault();
        ta.value = ta.value.slice(0, pos - prefix.length) + w + ta.value.slice(pos);
        const np = pos - prefix.length + w.length;
        ta.focus(); ta.setSelectionRange(np, np);
        acPopup.classList.add('hidden');
      } }, w));
    });
    acPopup.classList.remove('hidden');
  }

  function currentPrefix() {
    const pos = ta.selectionStart || 0;
    const m = ta.value.slice(0, pos).match(/[A-Za-z0-9_$.]+$/);
    return { pos, prefix: m ? m[0] : '' };
  }
  function acceptAutocomplete() {
    const items = Array.from(acPopup.querySelectorAll('.ac-item'));
    if (items.length === 0) return false;
    const { pos, prefix } = currentPrefix();
    const first = items[0];
    const w = first.textContent;
    ta.value = ta.value.slice(0, pos - prefix.length) + w + ta.value.slice(pos);
    const np = pos - prefix.length + w.length;
    ta.focus(); ta.setSelectionRange(np, np);
    acPopup.classList.add('hidden');
    return true;
  }

  async function run(explainMode) {
    let sql = ta.value.trim();
    if (!sql) return;
    const original = sql;
    if (explainMode) {
      const m = sql.match(/^\s*([\s\S]*?)(?:;|$)/);
      sql = 'EXPLAIN ' + (m ? m[1].trim() : sql);
    }
    state.lastQuery = original;
    const hist = saveSqlHistory(original);
    renderHistory();
    clear(out);
    runBtn.disabled = true; explainBtn.disabled = true;
    out.append(el('div', { class: 'info-box' }, explainMode ? 'Explaining…' : 'Running…'));
    try {
      const body = {
        sql,
        max_rows: parseInt(maxRows.value, 10) || 500,
        timeout_ms: parseInt(timeoutMs.value, 10) || 30000,
        transaction: txnChk.checked && !explainMode,
      };
      const r = await api('/api/v1/query', { method: 'POST', body });
      clear(out);
      if (r.transaction) out.append(el('div', { class: 'info-box small' }, 'Ran inside a transaction.'));
      (r.results || []).forEach((res, i) => out.append(renderQueryResult(res, i + 1)));
      if (r.error) out.append(errorBox({ message: r.error.message, code: r.error.code, state: r.error.state }));
    } catch (e) {
      clear(out);
      out.append(errorBox(e));
    } finally {
      runBtn.disabled = false; explainBtn.disabled = false;
    }
  }
  runBtn.addEventListener('click', () => run(false));
  explainBtn.addEventListener('click', () => run(true));
  formatBtn.addEventListener('click', () => { ta.value = formatSQL(ta.value); });
  saveSnippetBtn.addEventListener('click', () => {
    const sql = ta.value.trim();
    if (!sql) { showToast('Nothing to save', true); return; }
    const nameInput = el('input', { type: 'text', placeholder: 'Snippet name' });
    const m = modal('Save snippet', el('div', { class: 'col' },
      el('label', { class: 'field' }, 'Name', nameInput),
      el('div', { class: 'modal-actions' },
        el('button', { class: 'btn', type: 'button', onclick: closeModal }, 'Cancel'),
        el('button', { class: 'btn primary', type: 'button', onclick: () => {
          const name = nameInput.value.trim() || ('Snippet ' + (sqlSnippets().length + 1));
          const list = sqlSnippets().filter(s => s.name !== name);
          list.unshift({ name, sql });
          saveSqlSnippets(list.slice(0, 100));
          closeModal(); renderSnippets(); showToast('Snippet saved');
        } }, 'Save'))));
    m.box.classList.add('wide');
  });
  ta.addEventListener('keydown', (ev) => {
    if ((ev.ctrlKey || ev.metaKey) && ev.key === 'Enter') { ev.preventDefault(); run(false); return; }
    if ((ev.ctrlKey || ev.metaKey) && ev.key === ' ') { ev.preventDefault(); showAutocomplete(); return; }
    if (!acPopup.classList.contains('hidden')) {
      if (ev.key === 'Tab' || ev.key === 'Enter') { if (acceptAutocomplete()) ev.preventDefault(); return; }
      if (ev.key === 'Escape') { acPopup.classList.add('hidden'); return; }
      if (ev.key === 'ArrowDown') { ev.preventDefault(); const f = acPopup.querySelector('.ac-item'); if (f) f.focus(); return; }
    }
  });
  ta.addEventListener('input', () => acPopup.classList.add('hidden'));
  acPopup.addEventListener('keydown', (ev) => {
    if (ev.key === 'Escape') { acPopup.classList.add('hidden'); ta.focus(); }
    else if (ev.key === 'Enter') { ev.preventDefault(); if (ev.target.classList.contains('ac-item')) ev.target.click(); }
  });

  const samples = ['SHOW TABLES', 'SHOW DATABASES', 'SELECT VERSION()', 'SHOW STATUS', 'SHOW VARIABLES', 'EXPLAIN SELECT * FROM users WHERE id = 1'];
  const sampleSel = el('select');
  samples.forEach((s, i) => sampleSel.append(el('option', { value: s }, i === 0 ? 'Sample SQL…' : s)));
  sampleSel.addEventListener('change', () => { if (sampleSel.value) { ta.value = sampleSel.value; sampleSel.selectedIndex = 0; } });

  const historyCard = card('Query history');
  const snippetsCard = card('Saved snippets');
  function renderHistory() {
    const h = sqlHistory();
    clear(historyCard);
    historyCard.append(el('div', { class: 'row' }, el('h3', { style: 'margin:0' }, 'Query history'), el('span', { style: 'flex:1' }),
      el('button', { class: 'btn sm', type: 'button', onclick: () => { localStorage.removeItem('mkadmin_sql_history'); renderHistory(); } }, 'Clear')));
    if (h.length === 0) { historyCard.append(el('div', { class: 'muted small' }, 'No queries yet')); return; }
    const list = el('div', { class: 'history-list' });
    h.forEach(q => {
      list.append(el('button', { class: 'history-item', type: 'button', title: q, onclick: () => { ta.value = q; ta.focus(); } }, q.length > 140 ? q.slice(0, 140) + '…' : q));
    });
    historyCard.append(list);
  }
  function renderSnippets() {
    const list = sqlSnippets();
    clear(snippetsCard);
    snippetsCard.append(el('h3', {}, 'Saved snippets'));
    if (list.length === 0) { snippetsCard.append(el('div', { class: 'muted small' }, 'No saved snippets')); return; }
    const box = el('div', { class: 'history-list' });
    list.forEach((sn, idx) => {
      box.append(el('div', { class: 'snippet-row' },
        el('button', { class: 'history-item', type: 'button', title: sn.sql, onclick: () => { ta.value = sn.sql; ta.focus(); } }, sn.name),
        el('button', { class: 'btn sm danger', type: 'button', onclick: () => {
          const all = sqlSnippets(); all.splice(idx, 1); saveSqlSnippets(all); renderSnippets();
        } }, '×')));
    });
    snippetsCard.append(box);
  }

  mainCol.append(card('SQL editor',
    editorWrap,
    el('div', { class: 'toolbar' },
      runBtn, explainBtn, formatBtn,
      el('label', { class: 'check' }, txnChk, 'Run in transaction'),
      sampleSel,
      el('label', { class: 'check' }, 'Max rows', maxRows),
      el('label', { class: 'check' }, 'Timeout ms', timeoutMs),
      el('span', { style: 'flex:1' }),
      saveSnippetBtn),
    el('div', { class: 'muted small' }, 'Ctrl/⌘+Enter to run · Ctrl/⌘+Space or Tab for autocomplete · statements separated by semicolons')));
  mainCol.append(el('div', { class: 'sql-lower' }, historyCard, snippetsCard));
  mainCol.append(out);
  renderHistory();
  renderSnippets();
  await loadSchema();
}

/* ---------- Import ---------- */

async function renderImport(root) {
  const readOnly = !canWrite();
  const tables = (await api('/api/v1/tables')).tables || [];
  const modeSel = el('select');
  [['csv', 'CSV data (into one table)'], ['sql', 'SQL dump / script']].forEach(([v, l]) => modeSel.append(el('option', { value: v }, l)));
  const tableSel = el('select');
  tables.filter(t => t.type !== 'VIEW').forEach(t => tableSel.append(el('option', { value: t.name }, t.name)));
  const fileInput = el('input', { type: 'file', accept: '.csv,text/csv,.sql,text/plain,application/sql' });
  const previewBtn = el('button', { class: 'btn', type: 'button' }, 'Preview');
  const importBtn = el('button', { class: 'btn primary', type: 'button', disabled: readOnly }, 'Import');
  const out = el('div', { class: 'col' });
  const csvHint = 'First CSV row must be a header of column names matching the table. The import runs in one transaction and rolls back on any bad row.';
  const sqlHint = 'Upload a .sql dump or script (CREATE/INSERT/ALTER/etc.). Statements are previewed before import and executed in an all-or-nothing transaction unless the script already contains BEGIN/COMMIT. SQL imports work in both local and wire modes and can restore a SQL dump exported here.';
  const hintBox = el('div', { class: 'info-box' }, csvHint);
  const tableField = el('label', { class: 'field' }, 'Target table', tableSel);
  modeSel.addEventListener('change', () => {
    const sqlMode = modeSel.value === 'sql';
    tableField.classList.toggle('hidden', sqlMode);
    hintBox.textContent = sqlMode ? sqlHint : csvHint;
  });
  async function submit(dry) {
    const sqlMode = modeSel.value === 'sql';
    if (!fileInput.files || !fileInput.files.length) {
      clear(out); out.append(errorBox({ message: 'Choose a file' })); return;
    }
    if (!sqlMode && !tableSel.value) {
      clear(out); out.append(errorBox({ message: 'Create and select a table first' })); return;
    }
    clear(out);
    const fd = new FormData();
    if (!sqlMode) fd.append('table', tableSel.value);
    fd.append('file', fileInput.files[0]);
    if (dry) fd.append('dry_run', '1');
    try {
      out.append(el('div', { class: 'info-box' }, dry ? 'Reading preview…' : 'Importing…'));
      const url = sqlMode ? '/api/v1/import/sql' : '/api/v1/import/csv';
      const r = await api(url, { method: 'POST', body: fd });
      clear(out);
      if (dry && sqlMode) {
        out.append(card('SQL preview',
          el('div', { class: 'row' },
            el('span', { class: 'badge accent' }, r.statement_count + ' statements'),
            el('span', { class: 'badge' }, r.read_statements + ' read'),
            el('span', { class: 'badge' }, r.write_statements + ' write')),
          el('pre', { class: 'code' }, (r.preview || []).join(';\n\n'))));
      } else if (dry) {
        out.append(card('CSV preview',
          el('div', { class: 'row' }, el('span', { class: 'badge accent' }, 'table ' + r.table), el('span', { class: 'badge' }, r.columns.length + ' columns')),
          dataTable(r.columns || [], r.preview || [], { emptyText: 'No data rows in preview' })));
      } else if (sqlMode) {
        out.append(card('SQL import complete',
          el('div', { class: 'ok-text' }, 'Executed ' + r.statements_executed + ' statement(s); rows affected: ' + (r.rows_affected || 0) + ' (' + Number(r.duration_ms || 0).toFixed(2) + ' ms)')));
        showToast('Imported ' + r.statements_executed + ' statement(s)');
        state.tables = null;
      } else {
        out.append(card('Import complete', el('div', { class: 'ok-text' }, 'Imported ' + r.rows_affected + ' row(s) into ' + r.table)));
        showToast('Imported ' + r.rows_affected + ' row(s)');
        state.tables = null;
      }
    } catch (e) { clear(out); out.append(errorBox(e)); }
  }
  previewBtn.addEventListener('click', () => submit(true));
  importBtn.addEventListener('click', () => {
    const sqlMode = modeSel.value === 'sql';
    const target = sqlMode ? 'the current database' : tableSel.value;
    if (!confirm('Import this ' + (sqlMode ? 'SQL script' : 'CSV') + ' into ' + target + '?')) return;
    submit(false);
  });
  root.append(card('Import',
    hintBox,
    el('div', { class: 'form-grid' },
      el('label', { class: 'field' }, 'Import type', modeSel),
      tableField,
      el('label', { class: 'field' }, 'File', fileInput)),
    el('div', { class: 'toolbar' }, previewBtn, importBtn)));
  root.append(out);
}

/* ---------- Export ---------- */

async function renderExport(root) {
  const tables = (await api('/api/v1/tables')).tables || [];
  const formatSel = el('select');
  for (const [v, label] of [
    ['csv', 'CSV'], ['tsv', 'TSV'], ['json', 'JSON'], ['ndjson', 'NDJSON (JSON Lines)'],
    ['xml', 'XML'], ['html', 'HTML table'], ['md', 'Markdown table'], ['xlsx', 'Excel (.xlsx)'],
    ['sql', 'SQL dump'],
  ]) formatSel.append(el('option', { value: v }, label));
  const tableSel = el('select');
  const gzipChk = el('input', { type: 'checkbox' });
  const gzipLabel = el('label', { class: 'check' }, gzipChk, 'Gzip compress (.gz)');
  function fillTables() {
    clear(tableSel);
    if (formatSel.value === 'sql') {
      tableSel.append(el('option', { value: '' }, 'All tables (schema + data)'));
    }
    tables.forEach(t => tableSel.append(el('option', { value: t.name }, t.name)));
    if (formatSel.value !== 'sql' && tables.length) tableSel.value = tables[0].name;
    gzipLabel.classList.toggle('hidden', formatSel.value === 'xlsx');
  }
  fillTables();
  formatSel.addEventListener('change', fillTables);
  const dl = el('button', { class: 'btn primary', type: 'button' }, 'Download');
  dl.addEventListener('click', () => {
    const fmt = formatSel.value;
    if (fmt !== 'sql' && !tableSel.value) { showToast('Select a table', true); return; }
    const params = new URLSearchParams();
    params.set('format', fmt);
    if (tableSel.value) params.set('table', tableSel.value);
    if (gzipChk.checked && fmt !== 'xlsx') params.set('compress', 'gzip');
    const url = '/api/v1/export?' + params.toString();
    const a = el('a', { href: url, download: '' });
    document.body.append(a);
    a.click();
    a.remove();
  });
  root.append(card('Export',
    el('div', { class: 'info-box' }, 'Single-table exports support CSV, TSV, JSON, NDJSON, XML, HTML, Markdown, Excel (.xlsx), and SQL dump. SQL dump exports schema + batched INSERT statements for one table or the entire database. Optional gzip compression is available for text formats.'),
    el('div', { class: 'form-grid' },
      el('label', { class: 'field' }, 'Format', formatSel),
      el('label', { class: 'field' }, 'Table', tableSel)),
    el('div', { class: 'toolbar' }, dl, gzipLabel)));
}

/* ---------- Backup ---------- */

function renderBackup(root) {
  const caps = (state.me && state.me.capabilities) || {};
  if (!isAdmin()) {
    root.append(card('Backup', el('div', { class: 'info-box' }, 'Backup, restore and compact require the admin role.')));
    return;
  }
  if (!caps.backup || (state.me && state.me.engine !== 'local')) {
    root.append(card('Backup',
      el('div', { class: 'info-box' }, 'Native backup/restore requires a local data-directory connection. On a wire connection, use Export → SQL dump as a logical backup (and Import → SQL is not available; use SQL console or mysql client for restore).'),
      el('button', { class: 'btn primary', type: 'button', onclick: () => setView('export') }, 'Go to Export')));
    return;
  }
  const out = el('div', { class: 'col' });
  root.append(out);
  (async () => {
    const data = await api('/api/v1/backups');
    const backups = data.backups || [];
    const pathInput = el('input', { type: 'text', placeholder: 'optional target folder name under backup root (leave empty for auto)' });
    async function createBackup() {
      try {
        const r = await api('/api/v1/backup', { method: 'POST', body: { path: pathInput.value.trim() } });
        showToast('Backup written: ' + r.path);
        setView('backup');
      } catch (e) { showToast(formatErr(e), true); }
    }
    const backupsCard = card('Backups — ' + (data.backup_root || ''),
      el('div', { class: 'toolbar' },
        pathInput,
        el('button', { class: 'btn primary', type: 'button', onclick: createBackup }, 'Create backup')),
      dataTable(['Name', 'Created', 'Tables', 'Size'], backups.map(b => [b.name, b.created_at || '', (b.tables || []).join(', ') || '—', formatBytes(b.bytes)]), { emptyText: 'No backups yet' }));
    const fromSel = el('select');
    backups.forEach(b => fromSel.append(el('option', { value: b.name }, b.name)));
    const toInput = el('input', { type: 'text', placeholder: 'new directory name, e.g. app-restored' });
    async function restore() {
      const from = fromSel.value;
      const to = toInput.value.trim();
      if (!from || !to) { showToast('Choose a backup and enter a target directory name', true); return; }
      if (!confirm('Restore backup ' + from + ' into ' + to + '? The target must not already contain a database.')) return;
      try {
        const r = await api('/api/v1/restore', { method: 'POST', body: { from, to } });
        showToast('Restored into ' + r.path);
        out.prepend(card('Restore complete', el('div', { class: 'ok-text' }, 'Restored into ' + r.path + '. Point mkddb --db at that directory to use it.')));
      } catch (e) { showToast(formatErr(e), true); }
    }
    const restoreCard = card('Restore',
      el('div', { class: 'info-box' }, 'Restores a backup directory into a new data directory (never over the active database).'),
      el('div', { class: 'form-grid' },
        el('label', { class: 'field' }, 'Backup', fromSel),
        el('label', { class: 'field' }, 'Target directory name', toInput)),
      el('div', { class: 'toolbar' }, el('button', { class: 'btn', type: 'button', onclick: restore }, 'Restore')));
    const resetChk = el('input', { type: 'checkbox' });
    async function compact() {
      if (!confirm('Compact database (checkpoint WAL, clear MVCC history' + (resetChk.checked ? ', reset binlog' : '') + ')?')) return;
      try {
        const r = await api('/api/v1/compact', { method: 'POST', body: { reset_binlog: resetChk.checked } });
        showToast('Compacted: freed ' + formatBytes(r.freed_bytes));
        setView('backup');
      } catch (e) { showToast(formatErr(e), true); }
    }
    const compactCard = card('Maintenance',
      el('div', { class: 'info-box' }, 'Checkpoints WALs and removes persisted MVC pre-image history (.hist). Use reset binlog only if you do not need replication/binlog state.'),
      el('div', { class: 'toolbar' },
        el('label', { class: 'check' }, resetChk, 'Reset binlog'),
        el('button', { class: 'btn', type: 'button', onclick: compact }, 'Compact now')));
    clear(out);
    out.append(el('div', { class: 'toolbar' }, el('button', { class: 'btn', type: 'button', onclick: () => setView('backup') }, 'Refresh')));
    out.append(backupsCard, restoreCard, compactCard);
  })().catch(e => out.append(errorBox(e)));
}

/* ---------- Status ---------- */

function statusCard(title, map) {
  const keys = Object.keys(map || {}).sort();
  return card(title, dataTable(['Name', 'Value'], keys.map(k => [k, String(map[k])]), { emptyText: 'No data' }));
}

const PREFERRED_LIVE_METRICS = ['questions_total', 'active_transactions', 'query_cache_hits_total', 'query_cache_misses_total', 'tables', 'Questions', 'Queries', 'Threads_connected', 'Uptime', 'Com_select'];

function sparkline(values) {
  const width = 180, height = 44;
  const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  svg.setAttribute('viewBox', '0 0 ' + width + ' ' + height);
  svg.setAttribute('class', 'spark');
  if (!values || values.length < 2) return svg;
  const min = Math.min(...values), max = Math.max(...values);
  const span = (max - min) || 1;
  const pts = values.map((v, i) => {
    const x = (i / (values.length - 1)) * width;
    const y = height - 4 - ((v - min) / span) * (height - 8);
    return x.toFixed(1) + ',' + y.toFixed(1);
  }).join(' ');
  const poly = document.createElementNS('http://www.w3.org/2000/svg', 'polyline');
  poly.setAttribute('points', pts);
  poly.setAttribute('fill', 'none');
  poly.setAttribute('stroke', 'currentColor');
  poly.setAttribute('stroke-width', '2');
  svg.append(poly);
  return svg;
}

function replicationSection(label, sec) {
  if (!sec) return null;
  if (sec.error) {
    return el('div', { class: 'info-box' }, label + ' unavailable: ' + (sec.error.message || JSON.stringify(sec.error)));
  }
  return el('div', { class: 'col' },
    el('strong', { class: 'small' }, label),
    dataTable(sec.columns || [], sec.rows || [], { emptyText: 'No rows' }));
}

async function renderStatus(root) {
  const [st, pl, slow, repl] = await Promise.all([
    api('/api/v1/status'),
    api('/api/v1/processlist').catch(e => ({ columns: [], rows: [], error: e })),
    api('/api/v1/slowlog?limit=100').catch(e => ({ enabled: false, entries: [], error: e })),
    api('/api/v1/replication').catch(e => ({ error: e })),
  ]);
  const liveBadge = el('span', { class: 'badge' }, 'live: off');
  const liveBtn = el('button', { class: 'btn', type: 'button' }, 'Start live stream');
  root.append(el('div', { class: 'toolbar' },
    el('button', { class: 'btn', type: 'button', onclick: () => setView('status') }, 'Refresh'),
    liveBtn, liveBadge));

  const liveCharts = el('div', { class: 'col' });
  liveCharts.append(card('Live metrics', el('div', { class: 'info-box' }, 'Start the live stream to chart engine metrics and auto-refresh the process list (SSE, 2s interval).')));
  root.append(liveCharts);
  const processHost = el('div');
  let liveOn = false;
  const history = {};
  function stopLive() {
    if (state.eventSource) { try { state.eventSource.close(); } catch (e) { } state.eventSource = null; }
    liveOn = false;
    liveBtn.textContent = 'Start live stream';
    liveBtn.classList.remove('primary');
    liveBadge.textContent = 'live: off';
  }
  function startLive() {
    if (state.eventSource) { try { state.eventSource.close(); } catch (e) { } }
    const es = new EventSource('/api/v1/status/stream?interval_ms=2000');
    state.eventSource = es;
    liveOn = true;
    liveBtn.textContent = 'Stop live stream';
    liveBtn.classList.add('primary');
    liveBadge.textContent = 'live: connecting…';
    es.addEventListener('snapshot', (ev) => {
      let snap;
      try { snap = JSON.parse(ev.data); } catch (e) { return; }
      liveBadge.textContent = '● live ' + new Date().toLocaleTimeString();
      const metrics = snap.metrics || {};
      let keys = PREFERRED_LIVE_METRICS.filter(k => typeof metrics[k] === 'number');
      if (keys.length === 0) keys = Object.keys(metrics).filter(k => typeof metrics[k] === 'number').sort().slice(0, 4);
      keys = keys.slice(0, 4);
      keys.forEach(k => {
        if (!history[k]) history[k] = [];
        history[k].push(metrics[k]);
        if (history[k].length > 60) history[k].shift();
      });
      clear(liveCharts);
      if (keys.length === 0) {
        liveCharts.append(card('Live metrics', el('div', { class: 'info-box' }, 'No numeric metrics in snapshot')));
      } else {
        const grid = el('div', { class: 'stats' });
        keys.forEach(k => {
          const vals = history[k];
          grid.append(el('div', { class: 'stat' },
            el('div', { class: 'label' }, k),
            el('div', { class: 'value' }, String(vals[vals.length - 1])),
            sparkline(vals)));
        });
        liveCharts.append(card('Live metrics — last 60 samples', grid));
      }
      if (snap.processlist) {
        clear(processHost);
        processHost.append(dataTable(snap.processlist.columns || [], snap.processlist.rows || [], { emptyText: 'No processes' }));
      }
    });
    es.onerror = () => { liveBadge.textContent = 'live: error / reconnecting…'; };
  }
  liveBtn.addEventListener('click', () => { if (liveOn) stopLive(); else startLive(); });

  if (st.kind === 'local') {
    const stats = el('div', { class: 'stats' });
    stats.append(
      el('div', { class: 'stat' }, el('div', { class: 'label' }, 'Server version'), el('div', { class: 'value' }, st.server_version || 'unknown')),
      el('div', { class: 'stat' }, el('div', { class: 'label' }, 'Data directory'), el('div', { class: 'value', style: 'font-size:13px;word-break:break-all' }, st.dir)),
      el('div', { class: 'stat' }, el('div', { class: 'label' }, 'History file'), el('div', { class: 'value' }, st.history_disabled ? 'disabled' : 'enabled')),
      el('div', { class: 'stat' }, el('div', { class: 'label' }, 'Total disk'), el('div', { class: 'value' }, formatBytes(st.disk ? st.disk.total_bytes : 0)))
    );
    root.append(stats);
    if (st.metrics) root.append(statusCard('Engine metrics', st.metrics));
    if (st.tables) {
      root.append(card('Tables', dataTable(['Name', 'Type', 'Rows', 'Columns', 'Row width', 'FDB', 'Hist', 'WAL'],
        (st.tables || []).map(t => {
          const f = t.files || {};
          return [t.name, t.type, String(t.rows ?? ''), t.columns ? String(t.columns) : '', t.row_width ? String(t.row_width) : '', formatBytes(f['.fdb'] || 0), formatBytes(f['.hist'] || 0), formatBytes(f['.wal'] || 0)];
        }), { emptyText: 'No tables' })));
    }
    if (st.disk) root.append(card('Data directory files', dataTable(['File', 'Size'], (st.disk.files || []).map(f => [f.name, formatBytes(f.size)]))));
  } else {
    root.append(card('Server', el('div', { class: 'row' },
      el('span', { class: 'badge accent' }, 'wire'),
      el('span', { class: 'mono' }, st.label || ''),
      el('span', { class: 'badge' }, 'version ' + (st.server_version || 'unknown')))));
    root.append(statusCard('SHOW STATUS', st.status));
    root.append(statusCard('SHOW VARIABLES', st.variables));
  }
  if (!pl.error) {
    processHost.append(dataTable(pl.columns || [], pl.rows || [], { emptyText: 'No processes' }));
  } else {
    processHost.append(errorBox(pl.error));
  }
  root.append(card('Process list', processHost));

  const slowKids = [];
  if (!slow.enabled) {
    slowKids.push(el('div', { class: 'info-box' }, 'Slow query log viewer is disabled. Start mkadmin with --slow-query-log FILE (the same path as mkddb --slow-query-log).'));
  } else {
    if (slow.error) slowKids.push(errorBox({ message: slow.error }));
    slowKids.push(el('div', { class: 'muted small mono' }, slow.path || ''));
    const slowRows = (slow.entries || []).map(e => [
      e.time || '',
      e.query_time !== undefined ? Number(e.query_time).toFixed(3) + ' s' : '',
      e.rows_sent !== undefined ? String(e.rows_sent) : '',
      e.sql || '',
    ]);
    slowKids.push(dataTable(['Time', 'Query time', 'Rows sent', 'SQL'], slowRows, { emptyText: 'No slow queries logged' }));
  }
  root.append(card('Slow query log', ...slowKids));

  const replKids = [];
  if (repl.error) {
    replKids.push(errorBox(repl.error));
  } else {
    replKids.push(replicationSection('Master status (SHOW MASTER STATUS)', repl.master_status));
    replKids.push(replicationSection('Binary logs (SHOW BINARY LOGS)', repl.binary_logs));
    replKids.push(replicationSection('Binlog events (SHOW BINLOG EVENTS LIMIT 100)', repl.binlog_events));
    replKids.push(replicationSection('Replica status (SHOW REPLICA STATUS / SHOW SLAVE STATUS)', repl.replica_status));
  }
  root.append(card('Replication & binlog', ...replKids));

  // Replication setup helper (state-changing SQL).
  const canConfigure = canWrite();
  const srcHost = el('input', { type: 'text', placeholder: 'source host, e.g. 127.0.0.1' });
  const srcPort = el('input', { type: 'text', placeholder: '3306', value: '3306' });
  const srcUser = el('input', { type: 'text', placeholder: 'replication user' });
  const srcPass = el('input', { type: 'password', placeholder: 'replication password' });
  const srcAuto = el('input', { type: 'checkbox' }); srcAuto.checked = true;
  const replOut = el('div');
  const replSql = () => {
    const parts = [
      "SOURCE_HOST='" + String(srcHost.value).replace(/'/g, "\\'") + "'",
      'SOURCE_PORT=' + (parseInt(srcPort.value, 10) || 3306),
      "SOURCE_USER='" + String(srcUser.value).replace(/'/g, "\\'") + "'",
      "SOURCE_PASSWORD='" + String(srcPass.value).replace(/'/g, "\\'") + "'",
    ];
    if (srcAuto.checked) parts.push('SOURCE_AUTO_POSITION=1');
    return 'CHANGE REPLICATION SOURCE TO ' + parts.join(', ') + '; START REPLICA;';
  };
  async function runRepl(sql) {
    clear(replOut);
    try {
      const r = await api('/api/v1/query', { method: 'POST', body: { sql } });
      if (r.error) { replOut.append(errorBox({ message: r.error.message, code: r.error.code, state: r.error.state })); return; }
      replOut.append(el('div', { class: 'ok-text' }, 'Replication command executed'));
      showToast('Replication command executed');
    } catch (e) { replOut.append(errorBox(e)); }
  }
  root.append(card('Replication setup',
    el('div', { class: 'info-box' }, 'Configure a replica source and start replication using MySQL-compatible syntax. Use only on a server where replication is desired.'),
    el('div', { class: 'form-grid' },
      el('label', { class: 'field' }, 'Source host', srcHost),
      el('label', { class: 'field' }, 'Source port', srcPort),
      el('label', { class: 'field' }, 'Source user', srcUser),
      el('label', { class: 'field' }, 'Source password', srcPass)),
    el('div', { class: 'toolbar' },
      el('label', { class: 'check' }, srcAuto, 'SOURCE_AUTO_POSITION'),
      el('button', { class: 'btn primary', type: 'button', disabled: !canConfigure, onclick: () => {
        if (!srcHost.value.trim() || !srcUser.value.trim()) { showToast('Source host and user are required', true); return; }
        if (!confirm('Run CHANGE REPLICATION SOURCE and START REPLICA?')) return;
        runRepl(replSql());
      } }, 'Configure & start replica'),
      el('button', { class: 'btn', type: 'button', disabled: !canConfigure, onclick: () => {
        if (!confirm('STOP REPLICA?')) return;
        runRepl('STOP REPLICA');
      } }, 'Stop replica'),
      el('button', { class: 'btn', type: 'button', disabled: !canConfigure, onclick: () => {
        if (!confirm('RESET REPLICA ALL?')) return;
        runRepl('RESET REPLICA ALL');
      } }, 'Reset replica')),
    replOut));
}

/* ---------- Settings ---------- */

async function renderSettings(root) {
  const data = await api('/api/v1/settings');
  const fields = {};
  (data.fields || []).forEach(f => { fields[f.name] = f; });
  const settings = data.settings || {};
  const admin = isAdmin();
  const readOnly = !canWrite() || !admin;
  const controls = {};
  function settingRow(name, fallbackLabel, fallbackDesc) {
    const f = fields[name] || { name, label: fallbackLabel, description: fallbackDesc, value: settings[name] };
    const cb = el('input', { type: 'checkbox' });
    cb.checked = !!(f.value !== undefined ? f.value : settings[name]);
    cb.disabled = readOnly;
    controls[name] = cb;
    return el('div', { class: 'field' },
      el('div', { class: 'row' }, cb, el('strong', {}, f.label || name)),
      el('span', { class: 'muted small' }, f.description || ''));
  }
  const persist = el('input', { type: 'checkbox' });
  persist.disabled = readOnly;
  async function save() {
    try {
      const body = { persist: persist.checked };
      if (controls.backfill_row) body.backfill_row = controls.backfill_row.checked;
      if (controls.truncaterow_on_compact) body.truncaterow_on_compact = controls.truncaterow_on_compact.checked;
      await api('/api/v1/settings', { method: 'POST', body });
      showToast('Settings saved' + (persist.checked ? ' (persisted)' : ''));
      setView('settings');
    } catch (e) { showToast(formatErr(e), true); }
  }
  root.append(card('Global settings',
    admin ? null : el('div', { class: 'info-box' }, 'Changing global settings requires the admin role.'),
    el('div', { class: 'col' },
      settingRow('backfill_row', 'Backfill rows', 'Reuse deleted/empty row slots on INSERT instead of appending.'),
      settingRow('truncaterow_on_compact', 'TRUNCATEROW on compact', 'Run TRUNCATEROW on every table during COMPACT.')),
    el('div', { class: 'toolbar' },
      el('label', { class: 'check' }, persist, 'Persist across restarts (SET PERSIST)'),
      el('button', { class: 'btn primary', type: 'button', disabled: readOnly, onclick: save }, 'Save settings')),
    el('div', { class: 'info-box' }, 'Equivalent SQL: SET GLOBAL backfill_row = 1; SET GLOBAL truncaterow_on_compact = 1; use SET PERSIST to save in mysqld-auto.json. Per-table overrides live in Structure → Table settings (BACKFILL_ROW).')));

  // Server variables editor (SHOW VARIABLES / SET GLOBAL/PERSIST).
  const varCard = card('Server variables');
  const filterInput = el('input', { type: 'text', placeholder: 'Filter variables…', style: 'min-width:240px' });
  const varHost = el('div', { class: 'col' });
  const varErr = el('div');
  let variables = [];
  function renderVars() {
    clear(varHost);
    const f = filterInput.value.trim().toLowerCase();
    const rows = variables.filter(v => !f || v.name.toLowerCase().includes(f)).slice(0, 200);
    const dataRows = rows.map(v => {
      const inp = el('input', { type: 'text', value: v.value, style: 'min-width:180px' });
      return [v.name, inp, el('div', { class: 'row' },
        el('button', { class: 'btn sm', type: 'button', disabled: readOnly, onclick: () => setVar(v.name, inp.value, false) }, 'SET GLOBAL'),
        el('button', { class: 'btn sm', type: 'button', disabled: readOnly, onclick: () => setVar(v.name, inp.value, true) }, 'SET PERSIST'))];
    });
    if (dataRows.length === 0) { varHost.append(el('div', { class: 'muted small' }, 'No matching variables')); return; }
    // dataTable renders raw values; build a custom table for editable inputs.
    const tbl = el('table', { class: 'grid' });
    const thead = el('thead', {}, el('tr', {}, el('th', {}, 'Variable'), el('th', {}, 'Value'), el('th', {}, 'Apply')));
    const tbody = el('tbody');
    dataRows.forEach(([name, inp, acts]) => {
      tbody.append(el('tr', {}, el('td', { class: 'mono' }, name), el('td', {}, inp), el('td', {}, acts)));
    });
    tbl.append(thead, tbody);
    varHost.append(el('div', { class: 'grid-wrap' }, tbl));
  }
  async function setVar(name, value, persist) {
    clear(varErr);
    try {
      const r = await api('/api/v1/variables', { method: 'POST', body: { name, value, persist } });
      const old = variables.find(v => v.name === name);
      if (old) old.value = value;
      showToast('Applied: ' + (r.sql || name));
    } catch (e) { varErr.append(errorBox(e)); }
  }
  try {
    const vr = await api('/api/v1/variables');
    variables = vr.variables || [];
  } catch (e) { varErr.append(errorBox(e)); }
  filterInput.addEventListener('input', renderVars);
  varCard.append(
    admin ? null : el('div', { class: 'info-box' }, 'Changing server variables requires the admin role.'),
    el('div', { class: 'toolbar' }, filterInput, el('span', { class: 'muted small' }, 'Showing up to 200 matching variables; edit value then SET GLOBAL or SET PERSIST.')),
    varErr, varHost);
  root.append(varCard);
  renderVars();
}

/* ---------- Users ---------- */

async function renderUsers(root) {
  const data = await api('/api/v1/users');
  const users = data.users || [];
  const grantsHost = el('div');
  async function showGrants(u) {
    clear(grantsHost);
    try {
      const r = await api('/api/v1/users/grants?user=' + encodeURIComponent(u.user) + '&host=' + encodeURIComponent(u.host));
      grantsHost.append(card('Grants for ' + u.user + '@' + u.host, el('pre', { class: 'code' }, (r.grants || []).join('\n') || '(none)')));
    } catch (e) { grantsHost.append(errorBox(e)); }
  }
  const readOnly = !canWrite();
  const usersHost = el('div');
  function renderUsersTable() {
    clear(usersHost);
    usersHost.append(card('Accounts',
      dataTable(['User', 'Host', 'Plugin', 'Locked'], users.map(u => [u.user, u.host, u.plugin || '', u.locked || '']), {
        emptyText: 'No accounts',
        actions: (row) => {
          const u = { user: row[0], host: row[1] };
          return [
            el('button', { class: 'btn sm', type: 'button', onclick: () => showGrants(u) }, 'Grants'),
            el('button', { class: 'btn sm', type: 'button', disabled: readOnly, onclick: () => editUser(u) }, 'Alter'),
            el('button', { class: 'btn sm danger', type: 'button', disabled: readOnly, onclick: () => {
              if (!confirm('Drop user ' + u.user + '@' + u.host + '?')) return;
              runSQL('DROP USER ' + sqlStr(u.user) + '@' + sqlStr(u.host), usersHost);
            } }, 'Drop'),
          ];
        },
        actionsHeader: '',
      })));
  }
  const errHost = el('div');
  async function runSQL(sql, out) {
    clear(errHost);
    clear(out);
    try {
      const r = await api('/api/v1/query', { method: 'POST', body: { sql } });
      if (r.error) { out.append(errorBox({ message: r.error.message, code: r.error.code, state: r.error.state })); return; }
      const res = (r.results || [])[0];
      out.append(el('div', { class: 'ok-text' }, res ? ('rows affected: ' + (res.rows_affected || 0)) : 'OK'));
      showToast('User SQL executed');
      // Refresh account list.
      try {
        const fresh = await api('/api/v1/users');
        users.length = 0;
        (fresh.users || []).forEach(u => users.push(u));
        renderUsersTable();
      } catch (e) { }
    } catch (e) { out.append(errorBox(e)); }
  }
  function editUser(u) {
    const pw = el('input', { type: 'password', placeholder: 'new password (leave blank to keep)' });
    const lock = el('select');
    lock.append(el('option', { value: '' }, 'keep lock state'));
    lock.append(el('option', { value: 'LOCK' }, 'LOCK account'));
    lock.append(el('option', { value: 'UNLOCK' }, 'UNLOCK account'));
    const out = el('div');
    const m = modal('Alter user — ' + u.user + '@' + u.host,
      el('div', { class: 'col' },
        el('div', { class: 'form-grid' },
          el('label', { class: 'field' }, 'Password', pw),
          el('label', { class: 'field' }, 'Account lock', lock)),
        errHost, out,
        el('div', { class: 'modal-actions' },
          el('button', { class: 'btn', type: 'button', onclick: closeModal }, 'Cancel'),
          el('button', { class: 'btn primary', type: 'button', onclick: async () => {
            const stmts = [];
            const target = sqlStr(u.user) + '@' + sqlStr(u.host);
            if (pw.value) stmts.push('ALTER USER ' + target + ' IDENTIFIED BY ' + sqlStr(pw.value));
            if (lock.value) stmts.push('ALTER USER ' + target + ' ACCOUNT ' + lock.value);
            if (stmts.length === 0) { showToast('Nothing to change', true); return; }
            try {
              const r = await api('/api/v1/query', { method: 'POST', body: { sql: stmts.join('; ') } });
              if (r.error) { clear(out); out.append(errorBox({ message: r.error.message, code: r.error.code, state: r.error.state })); return; }
              closeModal(); showToast('User altered');
              const fresh = await api('/api/v1/users');
              users.length = 0; (fresh.users || []).forEach(x => users.push(x));
              renderUsersTable();
            } catch (e) { clear(out); out.append(errorBox(e)); }
          } }, 'Save'))));
    m.box.classList.add('wide');
  }
  renderUsersTable();
  root.append(usersHost, grantsHost);

  const cuUser = el('input', { type: 'text', placeholder: 'username' });
  const cuHost = el('input', { type: 'text', value: 'localhost' });
  const cuPass = el('input', { type: 'password', placeholder: 'password' });
  const cuPlugin = el('input', { type: 'text', placeholder: 'auth plugin (optional)' });
  const cuOut = el('div');
  root.append(card('Create user',
    el('div', { class: 'form-grid' },
      el('label', { class: 'field' }, 'User', cuUser),
      el('label', { class: 'field' }, 'Host', cuHost),
      el('label', { class: 'field' }, 'Password', cuPass),
      el('label', { class: 'field' }, 'Auth plugin (optional)', cuPlugin)),
    el('div', { class: 'toolbar' },
      el('button', { class: 'btn primary', type: 'button', disabled: readOnly, onclick: () => {
        const u = cuUser.value.trim(), h = cuHost.value.trim() || 'localhost', p = cuPass.value;
        if (!u) { showToast('Enter a username', true); return; }
        let sql = 'CREATE USER ' + sqlStr(u) + '@' + sqlStr(h) + ' IDENTIFIED BY ' + sqlStr(p);
        if (cuPlugin.value.trim()) sql = 'CREATE USER ' + sqlStr(u) + '@' + sqlStr(h) + ' IDENTIFIED WITH ' + cuPlugin.value.trim() + ' BY ' + sqlStr(p);
        runSQL(sql, cuOut);
      } }, 'Create user')),
    cuOut));

  const privileges = ['ALL PRIVILEGES', 'SELECT', 'INSERT', 'UPDATE', 'DELETE', 'CREATE', 'DROP', 'ALTER', 'INDEX', 'REFERENCES', 'CREATE VIEW', 'SHOW VIEW', 'TRIGGER', 'EXECUTE', 'EVENT', 'CREATE ROUTINE', 'ALTER ROUTINE', 'GRANT OPTION'];
  function privSelect() {
    const sel = el('select');
    privileges.forEach(p => sel.append(el('option', { value: p }, p)));
    return sel;
  }
  const gPriv = privSelect();
  const gCols = el('input', { type: 'text', placeholder: 'column list (optional), e.g. name, email' });
  const gScope = el('input', { type: 'text', value: '*.*' });
  const gUser = el('input', { type: 'text', placeholder: 'username' });
  const gHost = el('input', { type: 'text', value: 'localhost' });
  const gOut = el('div');
  root.append(card('Grant privileges',
    el('div', { class: 'form-grid' },
      el('label', { class: 'field' }, 'Privileges', gPriv),
      el('label', { class: 'field' }, 'Scope (db.table or *.*)', gScope),
      el('label', { class: 'field' }, 'Columns (optional)', gCols),
      el('label', { class: 'field' }, 'User', gUser),
      el('label', { class: 'field' }, 'Host', gHost)),
    el('div', { class: 'toolbar' },
      el('button', { class: 'btn primary', type: 'button', disabled: readOnly, onclick: () => {
        const u = gUser.value.trim(), h = gHost.value.trim() || 'localhost';
        if (!u) { showToast('Enter a username', true); return; }
        let cols = '';
        if (gCols.value.trim()) {
          const names = gCols.value.split(',').map(x => x.trim()).filter(Boolean).map(x => sqlIdent(x));
          if (names.length) cols = ' (' + names.join(', ') + ')';
        }
        const sql = 'GRANT ' + gPriv.value + cols + ' ON ' + gScope.value.trim() + ' TO ' + sqlStr(u) + '@' + sqlStr(h);
        if (!confirm('Run ' + sql + '?')) return;
        runSQL(sql, gOut);
      } }, 'Grant')),
    gOut));

  const rPriv = privSelect();
  const rScope = el('input', { type: 'text', value: '*.*' });
  const rUser = el('input', { type: 'text', placeholder: 'username' });
  const rHost = el('input', { type: 'text', value: 'localhost' });
  const rOut = el('div');
  root.append(card('Revoke privileges',
    el('div', { class: 'form-grid' },
      el('label', { class: 'field' }, 'Privileges', rPriv),
      el('label', { class: 'field' }, 'Scope (db.table or *.*)', rScope),
      el('label', { class: 'field' }, 'User', rUser),
      el('label', { class: 'field' }, 'Host', rHost)),
    el('div', { class: 'toolbar' },
      el('button', { class: 'btn danger', type: 'button', disabled: readOnly, onclick: () => {
        const u = rUser.value.trim(), h = rHost.value.trim() || 'localhost';
        if (!u) { showToast('Enter a username', true); return; }
        const sql = 'REVOKE ' + rPriv.value + ' ON ' + rScope.value.trim() + ' FROM ' + sqlStr(u) + '@' + sqlStr(h);
        if (!confirm('Run ' + sql + '?')) return;
        runSQL(sql, rOut);
      } }, 'Revoke')),
    rOut));
}

/* ---------- Audit log ---------- */

async function renderAudit(root) {
  if (!isAdmin()) {
    root.append(card('Audit Log', el('div', { class: 'info-box' }, 'Admin role required.')));
    return;
  }
  const out = el('div', { class: 'col' });
  root.append(out);
  let entries = [];
  let offset = 0;
  let hasMore = false;
  async function load(reset) {
    if (reset) { entries = []; offset = 0; }
    const r = await api('/api/v1/audit?limit=200&offset=' + offset);
    entries = entries.concat(r.entries || []);
    offset = entries.length;
    hasMore = !!r.has_more;
    render(r);
  }
  function render(r) {
    clear(out);
    if (!r.enabled) {
      out.append(card('Audit log', el('div', { class: 'info-box' }, 'Audit logging is disabled. Start mkadmin with --audit-log FILE.')));
      return;
    }
    const toolbar = el('div', { class: 'toolbar' },
      el('button', { class: 'btn', type: 'button', onclick: () => load(true) }, 'Refresh'),
      el('button', { class: 'btn danger', type: 'button', onclick: async () => {
        if (!confirm('Rotate audit log to ' + r.path + '.1?')) return;
        try { await api('/api/v1/audit/rotate', { method: 'POST', body: {} }); showToast('Audit log rotated'); load(true); } catch (e) { showToast(formatErr(e), true); }
      } }, 'Rotate now'));
    const meta = el('div', { class: 'row' },
      el('span', { class: 'mono small' }, r.path || ''),
      el('span', { class: 'badge' }, formatBytes(r.size_bytes)),
      r.max_bytes ? el('span', { class: 'badge' }, 'rotate at ' + formatBytes(r.max_bytes)) : el('span', { class: 'badge' }, 'rotation off'),
      r.rotated_file ? el('span', { class: 'badge' }, 'previous: .1') : null);
    const rows = entries.map(e => [e.time || '', e.user || '', e.method || '', e.path || '', String(e.status ?? ''), e.ok ? 'yes' : 'no', e.detail || '', e.remote || '']);
    out.append(card('Audit log', toolbar, meta,
      dataTable(['Time', 'User', 'Method', 'Path', 'Status', 'OK', 'Detail', 'Remote'], rows, { emptyText: 'No audit entries' })));
    if (hasMore) {
      out.append(el('div', { class: 'toolbar' },
        el('button', { class: 'btn', type: 'button', onclick: () => load(false) }, 'Load older entries')));
    }
  }
  await load(true);
}

/* ---------- Admin accounts ---------- */

async function renderAccounts(root) {
  if (!isAdmin()) {
    root.append(card('Admin Accounts', el('div', { class: 'info-box' }, 'Admin role required.')));
    return;
  }
  const out = el('div', { class: 'col' });
  root.append(out);
  async function load() {
    const data = await api('/api/v1/admin/accounts');
    clear(out);
    state.accountsCache = data.accounts || [];
    const accounts = state.accountsCache;
    if (!data.multi_user) {
      out.append(el('div', { class: 'info-box' }, 'Single-admin mode. Start mkadmin with --users-file FILE to manage multiple admin accounts (CLI: mkadmin account add --users-file FILE --username NAME --role admin).'));
    }
    const actions = data.multi_user ? (row) => [
      el('button', { class: 'btn sm', type: 'button', onclick: () => editAccount(row[0]) }, 'Edit'),
      el('button', { class: 'btn sm danger', type: 'button', onclick: () => removeAccount(row[0]) }, 'Delete'),
    ] : null;
    out.append(card('Admin accounts',
      dataTable(['Username', 'Role', 'Disabled', 'Updated'], accounts.map(a => [a.username, a.role, a.disabled ? 'yes' : 'no', a.updated_at || '']), {
        emptyText: 'No accounts',
        actions: actions,
        actionsHeader: '',
      })));
    if (data.multi_user) {
      const u = el('input', { type: 'text', placeholder: 'username' });
      const p = el('input', { type: 'password', placeholder: 'password' });
      const r = el('select');
      ['admin', 'editor', 'readonly'].forEach(x => r.append(el('option', { value: x }, x)));
      const errHost = el('div');
      out.append(card('Create account',
        el('div', { class: 'form-grid' },
          el('label', { class: 'field' }, 'Username', u),
          el('label', { class: 'field' }, 'Password', p),
          el('label', { class: 'field' }, 'Role', r)),
        el('div', { class: 'toolbar' },
          el('button', { class: 'btn primary', type: 'button', onclick: async () => {
            clear(errHost);
            try {
              await api('/api/v1/admin/accounts', { method: 'POST', body: { username: u.value.trim(), password: p.value, role: r.value } });
              showToast('Account created');
              load();
            } catch (e) { errHost.append(errorBox(e)); }
          } }, 'Create account')),
        errHost));
    }
  }
  function editAccount(username) {
    const acc = ((state.accountsCache || []).find(a => a.username === username)) || { username, role: 'editor', disabled: false };
    const roleSel = el('select');
    ['admin', 'editor', 'readonly'].forEach(x => roleSel.append(el('option', { value: x }, x)));
    roleSel.value = acc.role;
    const dis = el('input', { type: 'checkbox' });
    dis.checked = !!acc.disabled;
    const pw = el('input', { type: 'password', placeholder: 'leave blank to keep current password' });
    const errHost = el('div');
    const m = modal('Edit account — ' + username,
      el('div', { class: 'col' },
        el('div', { class: 'form-grid' },
          el('label', { class: 'field' }, 'Role', roleSel),
          el('label', { class: 'field' }, 'New password (optional)', pw),
          el('label', { class: 'check' }, dis, 'Disabled')),
        errHost,
        el('div', { class: 'modal-actions' },
          el('button', { class: 'btn', type: 'button', onclick: closeModal }, 'Cancel'),
          el('button', { class: 'btn primary', type: 'button', onclick: async () => {
            const body = { role: roleSel.value, disabled: dis.checked };
            if (pw.value) body.password = pw.value;
            try {
              await api('/api/v1/admin/accounts/' + encodeURIComponent(username), { method: 'PUT', body });
              closeModal();
              showToast('Account updated');
              load();
            } catch (e) { errHost.append(errorBox(e)); }
          } }, 'Save'))));
    m.box.classList.add('wide');
  }
  async function removeAccount(username) {
    if (!confirm('Delete admin account ' + username + '?')) return;
    try {
      await api('/api/v1/admin/accounts/' + encodeURIComponent(username), { method: 'DELETE' });
      showToast('Account deleted');
      load();
    } catch (e) { showToast(formatErr(e), true); }
  }
  await load();
}

/* ---------- Boot ---------- */

function initEventHandlers() {
  document.querySelectorAll('.nav-btn').forEach(b => {
    b.addEventListener('click', () => setView(b.dataset.view));
  });
  $('#login-form').addEventListener('submit', async (ev) => {
    ev.preventDefault();
    const errBox = $('#login-error');
    errBox.classList.add('hidden');
    const username = $('#login-user').value.trim();
    const password = $('#login-pass').value;
    try {
      const me = await api('/api/v1/login', { method: 'POST', body: { username, password } });
      state.me = me;
      state.csrf = me.csrf || '';
      $('#login-pass').value = '';
      showApp();
      setView('overview');
    } catch (e) {
      errBox.textContent = formatErr(e);
      errBox.classList.remove('hidden');
    }
  });
  $('#btn-logout').addEventListener('click', async () => {
    try { await api('/api/v1/logout', { method: 'POST', body: {} }); } catch (e) { }
    showLogin();
  });
  $('#btn-quit').addEventListener('click', async () => {
    if (!confirm('Quit mkddb admin?')) return;
    try { await api('/api/v1/shutdown', { method: 'POST', body: {} }); } catch (e) { }
    document.body.replaceChildren(el('div', { class: 'login-screen' },
      el('div', { class: 'login-card' }, el('div', { class: 'brand' }, 'mkddb ', el('span', {}, 'admin')), el('p', { class: 'muted' }, 'Application stopped. You can close this window.'))));
  });
  document.addEventListener('keydown', (ev) => {
    if (ev.key === 'Escape') closeModal();
  });
}

async function boot() {
  initEventHandlers();
  try {
    const me = await api('/api/v1/me');
    if (me.authenticated) {
      state.me = me;
      state.csrf = me.csrf || '';
      showApp();
      setView('overview');
    } else {
      showLogin();
    }
  } catch (e) {
    showLogin();
  }
}

boot();
