import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const uiDir = path.resolve(here, '..');

class FakeNode {
  constructor(tag, text = '') {
    this.nodeType = tag === '#text' ? 3 : 1;
    this.tagName = String(tag).toUpperCase();
    this.children = [];
    this.attributes = {};
    this.listeners = [];
    this._text = String(text);
    this.className = '';
    this.dataset = {};
    this.value = '';
  }
  set textContent(value) {
    this._text = String(value);
    this.children = [];
  }
  get textContent() {
    if (this.children.length === 0) return this._text;
    return this.children.map((c) => c.textContent).join('');
  }
  appendChild(child) {
    this.children.push(child);
    return child;
  }
  removeChild(child) {
    const idx = this.children.indexOf(child);
    if (idx >= 0) this.children.splice(idx, 1);
    return child;
  }
  get firstChild() {
    return this.children[0] || null;
  }
  setAttribute(key, value) {
    this.attributes[key] = String(value);
  }
  addEventListener(name, fn) {
    this.listeners.push([name, fn]);
  }
}

globalThis.document = {
  cookie: '',
  createElement(tag) {
    return new FakeNode(tag);
  },
  createTextNode(text) {
    return new FakeNode('#text', text);
  },
};

const dom = await import('../dom.js');
const { ApiClient } = await import('../api.js');

test('DOM builder inserts untrusted content as text, never HTML', () => {
  const payload = '<img src=x onerror="alert(1)"><script>window.pwned=1</script>';
  const node = dom.el('pre', { class: 'json' }, payload);
  assert.equal(node.tagName, 'PRE');
  assert.equal(node.textContent, payload);
  assert.equal(node.children.length, 1);
  assert.equal(node.children[0].nodeType, 3);
  assert.equal(node.className, 'json');
  assert.deepEqual(node.attributes, {}, 'no attributes created from payload');

  const host = dom.el('div', {});
  dom.renderJSON(host, { _id: 'x', payload, nested: { html: '<b>bold</b>' } }, 'doc');
  assert.equal(host.children[0].tagName, 'H3');
  const pre = host.children[1];
  assert.equal(pre.tagName, 'PRE');
  assert.ok(pre.textContent.includes(payload.replaceAll('"', '\\"')));
  assert.ok(pre.textContent.includes('<img src=x onerror='));
  assert.ok(pre.textContent.includes('<script>'));
  assert.ok(pre.textContent.includes('<b>bold</b>'));
  assert.equal(pre.children[0].nodeType, 3);
  assert.equal(pre.children.some((c) => c.tagName === 'SCRIPT' || c.tagName === 'IMG'), false);
});

test('DOM builder rejects unsafe tags and handles nested children/events', () => {
  assert.throws(() => dom.el('script', {}, 'x'), /unsupported element/);
  assert.throws(() => dom.el('iframe', { src: 'https://example.com' }), /unsupported element/);
  let clicked = 0;
  const btn = dom.el('button', { type: 'button', onClick: () => { clicked += 1; } }, 'Click');
  const handlers = btn.listeners.filter(([name]) => name === 'click');
  assert.equal(handlers.length, 1);
  handlers[0][1]();
  assert.equal(clicked, 1);
  const nested = dom.el('div', {}, [dom.el('span', {}, 'a'), false, null, 'b', ['c']]);
  assert.equal(nested.textContent, 'abc');
  const cleared = dom.clear(nested);
  assert.equal(cleared, nested);
  assert.equal(nested.firstChild, null);
});

test('parseJSONField validates input and reports labels', () => {
  assert.deepEqual(dom.parseJSONField('', 'filter'), {});
  assert.deepEqual(dom.parseJSONField('{"a":1}', 'filter'), { a: 1 });
  assert.throws(() => dom.parseJSONField('{bad', 'filter'), /Invalid JSON in filter/);
});

test('static assets avoid HTML sinks and external runtime dependencies', () => {
  const files = ['index.html', 'styles.css', 'dom.js', 'api.js', 'app.js'];
  const banned = [
    /innerHTML/i,
    /outerHTML/i,
    /insertAdjacentHTML/i,
    /document\.write/i,
    /\beval\s*\(/,
    /new\s+Function\s*\(/,
    /javascript:/i,
  ];
  for (const file of files) {
    const text = readFileSync(path.join(uiDir, file), 'utf8');
    for (const re of banned) {
      assert.ok(!re.test(text), `${file} contains banned sink ${re}`);
    }
  }
  const html = readFileSync(path.join(uiDir, 'index.html'), 'utf8');
  assert.match(html, /Content-Security-Policy/);
  assert.match(html, /script-src 'self'/);
  assert.match(html, /connect-src 'self'/);
  assert.match(html, /<script type="module" src="\.\/app\.js"><\/script>/);
  const scripts = [...html.matchAll(/<script[^>]*>/g)].map((m) => m[0]);
  assert.equal(scripts.length, 1);
  assert.ok(scripts[0].includes('src='));
  assert.ok(!/style\s*=/.test(html), 'index.html must not use inline styles');
  assert.ok(!/<style\b/i.test(html), 'index.html must not use inline style blocks');
  for (const file of ['dom.js', 'api.js', 'app.js', 'styles.css']) {
    const text = readFileSync(path.join(uiDir, file), 'utf8');
    assert.ok(!/https?:\/\//.test(text), `${file} references an external URL/CDN`);
  }
});

test('ApiClient sends CSRF for cookie mutations, bearer for tokens, and parses errors', async () => {
  const calls = [];
  const fetchImpl = async (url, init) => {
    calls.push({ url, init });
    if (url === '/api/v1/session' && init.method === 'POST') {
      return {
        status: 200,
        ok: true,
        text: async () => JSON.stringify({ ok: true, user: { name: 'alice' }, csrfToken: 'csrf-1' }),
      };
    }
    if (url === '/api/v1/collections') {
      return {
        status: 403,
        ok: false,
        statusText: 'Forbidden',
        text: async () => JSON.stringify({ error: { code: 'csrf_failed', message: 'bad csrf' } }),
      };
    }
    return { status: 204, ok: true, text: async () => '' };
  };
  const api = new ApiClient(fetchImpl);
  const login = await api.login('alice', 'pw');
  assert.equal(login.csrfToken, 'csrf-1');
  await api.request('POST', '/api/v1/backup', { backupDir: 'x' });
  assert.equal(calls[1].init.headers['X-CSRF-Token'], 'csrf-1');
  assert.equal(calls[1].init.headers.Authorization, undefined);
  await assert.rejects(() => api.request('GET', '/api/v1/collections'), (err) => {
    assert.equal(err.status, 403);
    assert.equal(err.code, 'csrf_failed');
    assert.equal(err.message, 'bad csrf');
    return true;
  });
  api.setToken('tok-123');
  await api.request('POST', '/api/v1/backup', { backupDir: 'x' });
  const tokenCall = calls[calls.length - 1];
  assert.equal(tokenCall.init.headers.Authorization, 'Bearer tok-123');
  assert.equal(tokenCall.init.headers['X-CSRF-Token'], undefined);
});

test('ApiClient SSE parser emits parsed change events', async () => {
  const encoder = new TextEncoder();
  const chunks = [
    'event: change\nid: 7\ndata: {"_id":"a","op":"insert"}\n\n',
    ': heartbeat\n\n',
    'event: change\ndata: not-json\n\n',
  ];
  const fetchImpl = async () => ({
    status: 200,
    ok: true,
    body: {
      getReader() {
        let i = 0;
        return {
          async read() {
            if (i >= chunks.length) return { value: undefined, done: true };
            return { value: encoder.encode(chunks[i++]), done: false };
          },
        };
      },
    },
  });
  const api = new ApiClient(fetchImpl);
  const events = [];
  await api.stream('/api/v1/changes', { onEvent: (ev) => events.push(ev) });
  assert.equal(events.length, 2);
  assert.equal(events[0].event, 'change');
  assert.equal(events[0].id, '7');
  assert.deepEqual(events[0].data, { _id: 'a', op: 'insert' });
  assert.equal(events[1].data, 'not-json');
});
