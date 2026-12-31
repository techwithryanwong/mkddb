import { el, clear, renderJSON, jsonTextarea, field, table, parseJSONField } from './dom.js';
import { ApiClient } from './api.js';

const api = new ApiClient();

const PAGES = {
  collections: { title: 'Collections & Documents' },
  indexes: { title: 'Indexes' },
  aggregation: { title: 'Aggregation & Explain' },
  changes: { title: 'Change Stream' },
  cluster: { title: 'Cluster' },
  profiler: { title: 'Query Profiler' },
  backup: { title: 'Backup & Restore' },
  advisor: { title: 'Advisor' },
  audit: { title: 'Audit' },
  metrics: { title: 'Stats & Metrics' },
};

const state = {
  user: null,
  page: 'collections',
  selectedCollection: '',
  changeController: null,
};

const loginView = document.getElementById('login-view');
const appView = document.getElementById('app-view');
const statusEl = document.getElementById('status');
const contentEl = document.getElementById('content');
const pageTitleEl = document.getElementById('page-title');
const navEl = document.getElementById('nav');
const userNameEl = document.getElementById('user-name');

function setStatus(message, isError = false) {
  statusEl.textContent = message || '';
  statusEl.className = 'status' + (isError ? ' error' : '');
}

function setLoginError(message) {
  document.getElementById('login-error').textContent = message || '';
}

function showLogin() {
  appView.hidden = true;
  loginView.hidden = false;
  setLoginError('');
  document.getElementById('login-password').value = '';
  document.getElementById('login-token').value = '';
}

function showApp() {
  loginView.hidden = true;
  appView.hidden = false;
}

function userLabel(user) {
  if (!user) return '';
  const roles = Array.isArray(user.roles) && user.roles.length > 0 ? ` (${user.roles.join(', ')})` : '';
  return `${user.name || 'admin'}${roles}`;
}

function updateActiveNav() {
  for (const btn of navEl.querySelectorAll('button[data-page]')) {
    btn.classList.toggle('active', btn.dataset.page === state.page);
  }
}

function renderPage() {
  const def = PAGES[state.page] || { title: state.page };
  pageTitleEl.textContent = def.title;
  updateActiveNav();
  clear(contentEl);
  setStatus('');
  const renderer = PAGE_RENDERERS[state.page];
  if (renderer) renderer(contentEl);
}

function actionButton(label, output, fn, attrs = {}) {
  const btn = el('button', { type: 'button', ...attrs }, label);
  btn.addEventListener('click', async () => {
    btn.disabled = true;
    setStatus('working...');
    try {
      const result = await fn();
      setStatus('done');
      if (output) renderJSON(output, result, attrs.resultTitle || 'result');
      return result;
    } catch (err) {
      setStatus(err?.message || String(err), true);
      if (output) {
        renderJSON(output, {
          error: err?.message || String(err),
          code: err?.code || undefined,
          details: err?.data?.error || undefined,
        }, 'error');
      }
      return undefined;
    } finally {
      btn.disabled = false;
    }
  });
  return btn;
}

function panel(children) {
  return el('section', { class: 'panel' }, children);
}

function collectionInput(value = '') {
  return el('input', {
    type: 'text',
    value: value || state.selectedCollection || '',
    placeholder: 'database.collection',
    spellcheck: false,
  });
}

function checkbox(labelText) {
  const input = el('input', { type: 'checkbox' });
  return { input, node: el('label', { class: 'checkbox' }, input, labelText) };
}

// --- pages ---

function renderCollectionsPage(mount) {
  const listEl = el('div', { class: 'list' });
  const selectedEl = el('span', { class: 'muted' }, 'none');
  const collInput = collectionInput();
  const filterEl = jsonTextarea('{}', 4);
  const projectionEl = jsonTextarea('', 2);
  const sortEl = jsonTextarea('', 2);
  const limitEl = el('input', { type: 'number', value: '25', min: '1', max: '1000' });
  const docListEl = el('div', { class: 'doc-list' });
  const docOutput = el('div', { class: 'output' });
  const moreBtn = el('button', { type: 'button', hidden: true }, 'Load more');
  let nextCursor = '';
  let docs = [];

  function renderDocs() {
    clear(docListEl);
    for (const doc of docs) {
      let summaryText = JSON.stringify(doc && typeof doc === 'object' ? doc._id : doc);
      if (summaryText === undefined) summaryText = '(document)';
      docListEl.appendChild(el('details', { class: 'doc-item' },
        el('summary', {}, summaryText),
        el('pre', { class: 'json' }, JSON.stringify(doc, null, 2))));
    }
    moreBtn.hidden = !nextCursor;
  }

  async function loadDocuments(cursor) {
    const coll = collInput.value.trim();
    if (!coll) throw new Error('collection is required');
    const params = new URLSearchParams();
    const limit = Math.max(1, Math.min(1000, Number(limitEl.value) || 25));
    params.set('limit', String(limit));
    if (cursor) params.set('cursor', cursor);
    const filterText = filterEl.value.trim();
    if (filterText && filterText !== '{}') params.set('filter', filterText);
    const projText = projectionEl.value.trim();
    if (projText) params.set('projection', projText);
    const sortText = sortEl.value.trim();
    if (sortText) params.set('sort', sortText);
    const data = await api.request('GET', `/api/v1/collections/${encodeURIComponent(coll)}/documents?${params.toString()}`);
    const incoming = Array.isArray(data?.documents) ? data.documents : [];
    docs = cursor ? docs.concat(incoming) : incoming;
    nextCursor = data?.nextCursor || '';
    renderDocs();
    renderJSON(docOutput, { count: incoming.length, nextCursor: data?.nextCursor || null }, 'query');
  }

  const refreshBtn = actionButton('Query documents', docOutput, () => loadDocuments(''));
  moreBtn.addEventListener('click', async () => {
    moreBtn.disabled = true;
    try {
      await loadDocuments(nextCursor);
      setStatus('done');
    } catch (err) {
      setStatus(err?.message || String(err), true);
    } finally {
      moreBtn.disabled = false;
    }
  });

  const loadCollectionsBtn = actionButton('Refresh collections', docOutput, async () => {
    const data = await api.request('GET', '/api/v1/collections?limit=500');
    const cols = Array.isArray(data?.collections) ? data.collections : [];
    clear(listEl);
    for (const c of cols) {
      const name = c.database ? `${c.database}.${c.name}` : c.name;
      const btn = el('button', { type: 'button' }, name);
      btn.addEventListener('click', async () => {
        state.selectedCollection = name;
        collInput.value = name;
        selectedEl.textContent = name;
        for (const other of listEl.querySelectorAll('button')) other.classList.remove('selected');
        btn.classList.add('selected');
        setStatus('loading documents...');
        try {
          await loadDocuments('');
          setStatus('done');
        } catch (err) {
          setStatus(err?.message || String(err), true);
          renderJSON(docOutput, { error: err.message }, 'error');
        }
      });
      listEl.appendChild(btn);
    }
    return { collections: cols.length };
  });

  collInput.addEventListener('change', () => {
    state.selectedCollection = collInput.value.trim();
    selectedEl.textContent = state.selectedCollection || 'none';
  });

  const insertDocEl = jsonTextarea('{"_id":"example","value":1}', 5);
  const insertOutput = el('div', { class: 'output' });
  const insertBtn = actionButton('Insert', insertOutput, async () => {
    const coll = collInput.value.trim();
    if (!coll) throw new Error('collection is required');
    const parsed = parseJSONField(insertDocEl.value, 'document');
    const body = Array.isArray(parsed)
      ? { action: 'insert', documents: parsed }
      : { action: 'insert', document: parsed };
    const res = await api.request('POST', `/api/v1/collections/${encodeURIComponent(coll)}/documents`, body);
    await loadDocuments('');
    return res;
  });

  const updFilterEl = jsonTextarea('{"_id":"example"}', 3);
  const updDocEl = jsonTextarea('{"$set":{"value":2}}', 3);
  const updMulti = checkbox('multi');
  const updateOutput = el('div', { class: 'output' });
  const updateBtn = actionButton('Update', updateOutput, async () => {
    const coll = collInput.value.trim();
    if (!coll) throw new Error('collection is required');
    const filter = parseJSONField(updFilterEl.value, 'filter');
    const update = parseJSONField(updDocEl.value, 'update');
    const res = await api.request('POST', `/api/v1/collections/${encodeURIComponent(coll)}/documents`, {
      action: 'update', filter, update, multi: updMulti.input.checked, upsert: false,
    });
    await loadDocuments('');
    return res;
  });

  const delFilterEl = jsonTextarea('{"_id":"example"}', 3);
  const delMulti = checkbox('multi');
  const deleteOutput = el('div', { class: 'output' });
  const deleteBtn = actionButton('Delete', deleteOutput, async () => {
    const coll = collInput.value.trim();
    if (!coll) throw new Error('collection is required');
    const filter = parseJSONField(delFilterEl.value, 'filter');
    const res = await api.request('POST', `/api/v1/collections/${encodeURIComponent(coll)}/documents`, {
      action: 'delete', filter, multi: delMulti.input.checked,
    });
    await loadDocuments('');
    return res;
  });

  mount.appendChild(panel([
    el('h2', {}, 'Collections'),
    el('div', { class: 'panel-row' }, loadCollectionsBtn, el('span', { class: 'muted' }, 'selected: '), selectedEl),
    listEl,
  ]));
  mount.appendChild(panel([
    el('h2', {}, 'Documents browser'),
    el('div', { class: 'panel-row' },
      field('Collection', collInput),
      field('Limit', limitEl),
    ),
    el('div', { class: 'grid-2' },
      field('Filter (MQL JSON)', filterEl),
      field('Projection (JSON)', projectionEl),
      field('Sort (JSON)', sortEl),
    ),
    el('div', { class: 'actions-row' }, refreshBtn, moreBtn),
    docListEl,
    docOutput,
  ]));
  mount.appendChild(panel([
    el('h2', {}, 'Insert document'),
    field('Document JSON (object or array)', insertDocEl),
    el('div', { class: 'actions-row' }, insertBtn),
    insertOutput,
  ]));
  mount.appendChild(panel([
    el('h2', {}, 'Update documents'),
    el('div', { class: 'grid-2' },
      field('Filter JSON', updFilterEl),
      field('Update JSON (e.g. $set)', updDocEl),
    ),
    updMulti.node,
    el('div', { class: 'actions-row' }, updateBtn),
    updateOutput,
  ]));
  mount.appendChild(panel([
    el('h2', {}, 'Delete documents'),
    field('Filter JSON', delFilterEl),
    delMulti.node,
    el('div', { class: 'actions-row' }, deleteBtn),
    deleteOutput,
  ]));

  if (state.selectedCollection) {
    collInput.value = state.selectedCollection;
    selectedEl.textContent = state.selectedCollection;
  }
}

function renderIndexesPage(mount) {
  const collInput = collectionInput();
  const listOutput = el('div', { class: 'output' });
  const createEl = jsonTextarea('{"name":"status_1","key":{"status":1},"unique":false}', 7);
  const createOutput = el('div', { class: 'output' });
  const dropNameEl = el('input', { type: 'text', placeholder: 'index name', spellcheck: false });
  const dropOutput = el('div', { class: 'output' });

  const tableHost = el('div', {});
  const loadBtn = actionButton('Load indexes', listOutput, async () => {
    const coll = collInput.value.trim();
    if (!coll) throw new Error('collection is required');
    const data = await api.request('GET', `/api/v1/collections/${encodeURIComponent(coll)}/indexes?limit=1000`);
    const idxs = Array.isArray(data?.indexes) ? data.indexes : [];
    clear(tableHost);
    if (idxs.length > 0) {
      tableHost.appendChild(table(
        ['name', 'definition'],
        idxs.map((idx) => [String(idx?.name ?? ''), JSON.stringify(idx)]),
      ));
    }
    return data;
  });

  const createBtn = actionButton('Create index', createOutput, async () => {
    const coll = collInput.value.trim();
    if (!coll) throw new Error('collection is required');
    const spec = parseJSONField(createEl.value, 'index spec');
    return api.request('POST', `/api/v1/collections/${encodeURIComponent(coll)}/indexes`, spec);
  });
  const dropBtn = actionButton('Drop index', dropOutput, async () => {
    const coll = collInput.value.trim();
    if (!coll) throw new Error('collection is required');
    const name = dropNameEl.value.trim();
    if (!name) throw new Error('index name is required');
    return api.request('DELETE', `/api/v1/collections/${encodeURIComponent(coll)}/indexes?name=${encodeURIComponent(name)}`);
  });

  mount.appendChild(panel([
    el('h2', {}, 'Index manager'),
    el('div', { class: 'panel-row' }, field('Collection', collInput), loadBtn),
    listOutput,
    tableHost,
  ]));
  mount.appendChild(panel([
    el('h2', {}, 'Create index'),
    field('Index spec JSON', createEl),
    el('div', { class: 'actions-row' }, createBtn),
    createOutput,
  ]));
  mount.appendChild(panel([
    el('h2', {}, 'Drop index'),
    el('div', { class: 'panel-row' }, field('Index name', dropNameEl), dropBtn),
    dropOutput,
  ]));
}

function renderAggregationPage(mount) {
  const collInput = collectionInput();
  const pipelineEl = jsonTextarea('[{"$match":{}},{"$limit":10}]', 7);
  const filterEl = jsonTextarea('{}', 4);
  const runOutput = el('div', { class: 'output' });
  const explainOutput = el('div', { class: 'output' });

  const runBtn = actionButton('Run aggregate', runOutput, async () => {
    const coll = collInput.value.trim();
    if (!coll) throw new Error('collection is required');
    const pipeline = parseJSONField(pipelineEl.value, 'pipeline');
    if (!Array.isArray(pipeline)) throw new Error('pipeline must be a JSON array');
    return api.request('POST', `/api/v1/collections/${encodeURIComponent(coll)}/aggregate`, { pipeline });
  });
  const explainFilterBtn = actionButton('Explain filter', explainOutput, async () => {
    const coll = collInput.value.trim();
    if (!coll) throw new Error('collection is required');
    const filter = parseJSONField(filterEl.value, 'filter');
    return api.request('POST', `/api/v1/collections/${encodeURIComponent(coll)}/explain`, {
      filter, verbosity: 'queryPlanner',
    });
  });
  const explainPipeBtn = actionButton('Explain pipeline', explainOutput, async () => {
    const coll = collInput.value.trim();
    if (!coll) throw new Error('collection is required');
    const pipeline = parseJSONField(pipelineEl.value, 'pipeline');
    return api.request('POST', `/api/v1/collections/${encodeURIComponent(coll)}/explain`, {
      pipeline, verbosity: 'queryPlanner',
    });
  });

  mount.appendChild(panel([
    el('h2', {}, 'Aggregation runner'),
    field('Collection', collInput),
    field('Pipeline JSON array', pipelineEl),
    el('div', { class: 'actions-row' }, runBtn),
    runOutput,
  ]));
  mount.appendChild(panel([
    el('h2', {}, 'EXPLAIN'),
    field('Filter JSON (for explain)', filterEl),
    el('div', { class: 'actions-row' }, explainFilterBtn, explainPipeBtn),
    explainOutput,
  ]));
}

function renderChangesPage(mount) {
  const collInput = collectionInput();
  const sinceInput = el('input', { type: 'text', placeholder: 'resume token / since', spellcheck: false });
  const eventsEl = el('div', { class: 'events' });
  const statusLine = el('span', { class: 'muted' }, 'stopped');
  const startBtn = el('button', { type: 'button', class: 'primary' }, 'Start tail');
  const stopBtn = el('button', { type: 'button', disabled: true }, 'Stop');
  let since = '';

  function appendEvent(event) {
    const payload = event.data === null || event.data === undefined
      ? ''
      : (typeof event.data === 'string' ? event.data : JSON.stringify(event.data, null, 2));
    const node = el('div', { class: 'event' },
      el('div', { class: 'event-meta' },
        `event=${event.event || 'message'} id=${event.id || '-'} ts=${new Date().toLocaleTimeString()}`),
      el('pre', { class: 'json' }, payload));
    eventsEl.appendChild(node);
    while (eventsEl.children.length > 300) {
      eventsEl.removeChild(eventsEl.firstChild);
    }
    eventsEl.scrollTop = eventsEl.scrollHeight;
  }

  function stopStream() {
    if (state.changeController) {
      state.changeController.abort();
      state.changeController = null;
    }
    startBtn.disabled = false;
    stopBtn.disabled = true;
    statusLine.textContent = 'stopped';
  }

  startBtn.addEventListener('click', async () => {
    stopStream();
    const params = new URLSearchParams();
    const coll = collInput.value.trim();
    if (coll) params.set('collection', coll);
    const sinceVal = sinceInput.value.trim() || since;
    if (sinceVal) params.set('since', sinceVal);
    const controller = new AbortController();
    state.changeController = controller;
    startBtn.disabled = true;
    stopBtn.disabled = false;
    statusLine.textContent = 'streaming...';
    clear(eventsEl);
    try {
      await api.stream(`/api/v1/changes?${params.toString()}`, {
        signal: controller.signal,
        onEvent: (event) => {
          if (event.id) {
            since = event.id;
            sinceInput.value = event.id;
          }
          appendEvent(event);
        },
      });
      if (state.changeController === controller) {
        statusLine.textContent = 'stream ended';
      }
    } catch (err) {
      if (err?.name !== 'AbortError') {
        statusLine.textContent = 'error';
        setStatus(err?.message || String(err), true);
        appendEvent({ event: 'error', data: { error: err?.message || String(err) } });
      }
    } finally {
      if (state.changeController === controller) stopStream();
    }
  });
  stopBtn.addEventListener('click', stopStream);

  mount.appendChild(panel([
    el('h2', {}, 'Change stream tail (SSE)'),
    el('div', { class: 'panel-row' },
      field('Collection (optional)', collInput),
      field('Since (optional)', sinceInput),
    ),
    el('div', { class: 'actions-row' }, startBtn, stopBtn, statusLine),
    eventsEl,
  ]));
}

function renderClusterPage(mount) {
  const statusOutput = el('div', { class: 'output' });
  const actionEl = el('input', { type: 'text', value: 'stepdown', spellcheck: false });
  const bodyEl = jsonTextarea('{}', 4);
  const actionOutput = el('div', { class: 'output' });

  const loadBtn = actionButton('Refresh cluster status', statusOutput, async () => {
    const data = await api.request('GET', '/api/v1/cluster');
    return data?.cluster ?? data;
  });
  const actionBtn = actionButton('Run cluster action', actionOutput, async () => {
    const action = actionEl.value.trim();
    if (!action) throw new Error('action is required');
    const body = parseJSONField(bodyEl.value, 'action body');
    return api.request('POST', `/api/v1/cluster/${encodeURIComponent(action)}`, body);
  });

  mount.appendChild(panel([
    el('h2', {}, 'Cluster status'),
    el('div', { class: 'actions-row' }, loadBtn),
    statusOutput,
  ]));
  mount.appendChild(panel([
    el('h2', {}, 'Cluster action'),
    el('div', { class: 'panel-row' }, field('Action', actionEl)),
    field('Body JSON', bodyEl),
    el('div', { class: 'actions-row' }, actionBtn),
    actionOutput,
  ]));
}

function renderProfilerPage(mount) {
  const filterEl = el('input', { type: 'text', placeholder: 'namespace or plan filter', spellcheck: false });
  const limitEl = el('input', { type: 'number', value: '50', min: '1', max: '1000' });
  const output = el('div', { class: 'output' });
  const tableHost = el('div', {});

  const loadBtn = actionButton('Load slow queries', output, async () => {
    const params = new URLSearchParams();
    params.set('limit', String(Math.max(1, Math.min(1000, Number(limitEl.value) || 50))));
    if (filterEl.value.trim()) params.set('filter', filterEl.value.trim());
    const data = await api.request('GET', `/api/v1/profile?${params.toString()}`);
    const entries = Array.isArray(data?.entries) ? data.entries : [];
    clear(tableHost);
    if (entries.length > 0) {
      tableHost.appendChild(table(
        ['shape_hash', 'namespace', 'duration_ms', 'rows_examined', 'rows_returned', 'plan_summary'],
        entries.map((e) => [
          String(e.shape_hash ?? ''), String(e.namespace ?? ''), String(e.duration_ms ?? ''),
          String(e.rows_examined ?? ''), String(e.rows_returned ?? ''), String(e.plan_summary ?? ''),
        ]),
      ));
    }
    return data;
  });

  mount.appendChild(panel([
    el('h2', {}, 'Query profiler / slow log'),
    el('div', { class: 'panel-row' }, field('Filter', filterEl), field('Limit', limitEl), loadBtn),
    tableHost,
    output,
  ]));
}

function renderBackupPage(mount) {
  const backupDirEl = el('input', { type: 'text', placeholder: '/backups/backup-1', spellcheck: false });
  const includeIdx = checkbox('includeIndexes');
  const backupOutput = el('div', { class: 'output' });
  const backupBtn = actionButton('Run backup', backupOutput, async () => {
    const backupDir = backupDirEl.value.trim();
    if (!backupDir) throw new Error('backupDir is required');
    return api.request('POST', '/api/v1/backup', {
      backupDir, includeIndexes: includeIdx.input.checked,
    });
  });

  const restoreBackupEl = el('input', { type: 'text', placeholder: '/backups/backup-1', spellcheck: false });
  const restoreTargetEl = el('input', { type: 'text', placeholder: '/data target (optional)', spellcheck: false });
  const pointInTimeEl = el('input', { type: 'text', placeholder: 'target cluster time ms (optional)', spellcheck: false });
  const restoreOutput = el('div', { class: 'output' });
  const restoreBtn = actionButton('Run restore', restoreOutput, async () => {
    const backupDir = restoreBackupEl.value.trim();
    if (!backupDir) throw new Error('backupDir is required');
    const body = { backupDir };
    if (restoreTargetEl.value.trim()) body.targetDir = restoreTargetEl.value.trim();
    if (pointInTimeEl.value.trim()) body.pointInTime = Number(pointInTimeEl.value.trim());
    return api.request('POST', '/api/v1/restore', body);
  });

  mount.appendChild(panel([
    el('h2', {}, 'Backup'),
    el('div', { class: 'panel-row' }, field('Backup directory', backupDirEl), includeIdx.node),
    el('div', { class: 'actions-row' }, backupBtn),
    backupOutput,
  ]));
  mount.appendChild(panel([
    el('h2', {}, 'Restore / PITR'),
    el('div', { class: 'grid-2' },
      field('Backup directory', restoreBackupEl),
      field('Target data dir (optional)', restoreTargetEl),
      field('Point-in-time cluster time (optional)', pointInTimeEl),
    ),
    el('div', { class: 'actions-row' }, restoreBtn),
    restoreOutput,
  ]));
}

function renderAdvisorPage(mount) {
  const listOutput = el('div', { class: 'output' });
  const recHost = el('div', {});
  const applyCollEl = el('input', { type: 'text', placeholder: 'database.collection', spellcheck: false });
  const applyActionEl = el('input', { type: 'text', value: 'create_index', spellcheck: false });
  const applySpecEl = jsonTextarea('{"name":"adv_idx","key":{"field":1}}', 5);
  const applyOutput = el('div', { class: 'output' });

  const loadBtn = actionButton('Load recommendations', listOutput, async () => {
    const data = await api.request('GET', '/api/v1/advisor');
    const recs = Array.isArray(data?.recommendations) ? data.recommendations : [];
    clear(recHost);
    if (recs.length > 0) {
      recHost.appendChild(table(
        ['collection', 'action', 'improvement %', 'rationale', ''],
        recs.map((r) => [
          String(r.collection ?? ''), String(r.action ?? ''),
          String(r.estimated_improvement_pct ?? ''), String(r.rationale ?? ''),
          el('button', {
            type: 'button', class: 'small',
            onClick: () => {
              applyCollEl.value = String(r.collection ?? '');
              applyActionEl.value = String(r.action ?? 'create_index');
            },
          }, 'Prefill'),
        ]),
      ));
    }
    return data;
  });
  const applyBtn = actionButton('Apply recommendation', applyOutput, async () => {
    const collection = applyCollEl.value.trim();
    if (!collection) throw new Error('collection is required');
    const spec = parseJSONField(applySpecEl.value, 'index spec');
    return api.request('POST', '/api/v1/advisor/apply', {
      collection, action: applyActionEl.value.trim() || 'create_index', spec,
    });
  });

  mount.appendChild(panel([
    el('h2', {}, 'Index advisor'),
    el('div', { class: 'actions-row' }, loadBtn),
    recHost,
    listOutput,
  ]));
  mount.appendChild(panel([
    el('h2', {}, 'Apply / reject recommendation'),
    el('div', { class: 'grid-2' },
      field('Collection', applyCollEl),
      field('Action', applyActionEl),
      field('Index spec JSON', applySpecEl),
    ),
    el('div', { class: 'actions-row' }, applyBtn),
    applyOutput,
  ]));
}

function renderAuditPage(mount) {
  const principalEl = el('input', { type: 'text', placeholder: 'principal', spellcheck: false });
  const actionEl = el('input', { type: 'text', placeholder: 'action', spellcheck: false });
  const resourceEl = el('input', { type: 'text', placeholder: 'resource', spellcheck: false });
  const outcomeEl = el('input', { type: 'text', placeholder: 'success/failure/...', spellcheck: false });
  const limitEl = el('input', { type: 'number', value: '100', min: '1', max: '1000' });
  const output = el('div', { class: 'output' });
  const verifyOutput = el('div', { class: 'output' });

  const queryBtn = actionButton('Search audit log', output, async () => {
    const params = new URLSearchParams();
    params.set('limit', String(Math.max(1, Math.min(1000, Number(limitEl.value) || 100))));
    if (principalEl.value.trim()) params.set('principal', principalEl.value.trim());
    if (actionEl.value.trim()) params.set('action', actionEl.value.trim());
    if (resourceEl.value.trim()) params.set('resource', resourceEl.value.trim());
    if (outcomeEl.value.trim()) params.set('outcome', outcomeEl.value.trim());
    return api.request('GET', `/api/v1/audit?${params.toString()}`);
  });
  const verifyBtn = actionButton('Verify audit chain', verifyOutput, async () => {
    const data = await api.request('POST', '/api/v1/audit/verify', {});
    return { valid: data?.valid, status: data?.valid ? 'valid' : 'INVALID' };
  });

  mount.appendChild(panel([
    el('h2', {}, 'Audit search'),
    el('div', { class: 'grid-2' },
      field('Principal', principalEl),
      field('Action', actionEl),
      field('Resource', resourceEl),
      field('Outcome', outcomeEl),
      field('Limit', limitEl),
    ),
    el('div', { class: 'actions-row' }, queryBtn, verifyBtn),
    output,
    verifyOutput,
  ]));
}

function renderMetricsPage(mount) {
  const statsOutput = el('div', { class: 'output' });
  const metricsOutput = el('div', { class: 'output' });
  const statsBtn = actionButton('Load stats', statsOutput, async () => api.request('GET', '/api/v1/stats'));
  const metricsBtn = actionButton('Load Prometheus metrics', metricsOutput, async () => {
    const text = await api.request('GET', '/api/v1/metrics', undefined, { accept: 'text/plain' });
    return typeof text === 'string' ? text : JSON.stringify(text, null, 2);
  });

  mount.appendChild(panel([
    el('h2', {}, 'Stats & metrics'),
    el('div', { class: 'actions-row' }, statsBtn, metricsBtn),
    statsOutput,
    metricsOutput,
  ]));
}

const PAGE_RENDERERS = {
  collections: renderCollectionsPage,
  indexes: renderIndexesPage,
  aggregation: renderAggregationPage,
  changes: renderChangesPage,
  cluster: renderClusterPage,
  profiler: renderProfilerPage,
  backup: renderBackupPage,
  advisor: renderAdvisorPage,
  audit: renderAuditPage,
  metrics: renderMetricsPage,
};

// --- shell wiring ---

navEl.addEventListener('click', (event) => {
  const btn = event.target.closest('button[data-page]');
  if (!btn) return;
  if (state.changeController) {
    state.changeController.abort();
    state.changeController = null;
  }
  state.page = btn.dataset.page;
  renderPage();
});

document.getElementById('login-form').addEventListener('submit', async (event) => {
  event.preventDefault();
  setLoginError('');
  const username = document.getElementById('login-username').value.trim();
  const password = document.getElementById('login-password').value;
  const token = document.getElementById('login-token').value.trim();
  try {
    if (token) {
      api.setToken(token);
      const info = await api.sessionInfo();
      state.user = info?.user || { name: 'token' };
    } else {
      if (!username || !password) throw new Error('username and password are required');
      const data = await api.login(username, password);
      state.user = data?.user || { name: username };
    }
    showApp();
    userNameEl.textContent = userLabel(state.user);
    renderPage();
  } catch (err) {
    api.clearToken();
    setLoginError(err?.message || String(err));
  }
});

document.getElementById('logout-btn').addEventListener('click', async () => {
  try {
    await api.logout();
  } catch (err) {
    setStatus(err?.message || String(err), true);
  }
  state.user = null;
  if (state.changeController) {
    state.changeController.abort();
    state.changeController = null;
  }
  showLogin();
});

async function bootstrap() {
  try {
    const info = await api.sessionInfo();
    if (info && info.user) {
      state.user = info.user;
      showApp();
      userNameEl.textContent = userLabel(state.user);
      renderPage();
      return;
    }
  } catch {
    // 401/unconfigured -> show login form.
  }
  showLogin();
}

bootstrap();
