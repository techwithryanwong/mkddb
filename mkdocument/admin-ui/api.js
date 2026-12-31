/**
 * Thin admin API client. Uses same-origin session cookies + double-submit CSRF
 * header by default, or an optional in-memory bearer token for API clients.
 * Tokens are never persisted to localStorage/sessionStorage.
 */
export class ApiClient {
  constructor(fetchImpl = globalThis.fetch?.bind(globalThis)) {
    this.fetchImpl = fetchImpl;
    this.token = '';
    this.csrfFallback = '';
  }

  setToken(token) {
    this.token = String(token || '').trim();
  }

  clearToken() {
    this.token = '';
  }

  setCSRFToken(token) {
    this.csrfFallback = String(token || '');
  }

  csrfToken() {
    if (this.csrfFallback) return this.csrfFallback;
    const cookies = String(globalThis.document?.cookie || '').split(';');
    for (const part of cookies) {
      const idx = part.indexOf('=');
      if (idx < 0) continue;
      const name = part.slice(0, idx).trim();
      if (name === 'mkdocument_admin_csrf') {
        return decodeURIComponent(part.slice(idx + 1).trim());
      }
    }
    return '';
  }

  async request(method, path, body, options = {}) {
    const upper = String(method || 'GET').toUpperCase();
    const headers = { Accept: options.accept || 'application/json', ...(options.headers || {}) };
    if (body !== undefined) headers['Content-Type'] = 'application/json';
    if (this.token) {
      headers.Authorization = 'Bearer ' + this.token;
    } else if (upper !== 'GET' && upper !== 'HEAD') {
      const csrf = this.csrfToken();
      if (csrf) headers['X-CSRF-Token'] = csrf;
    }
    const init = {
      method: upper,
      headers,
      credentials: 'same-origin',
      body: body === undefined ? undefined : JSON.stringify(body),
    };
    if (options.signal) init.signal = options.signal;
    const res = await this.fetchImpl(path, init);
    if (res.status === 204) return null;
    const text = await res.text();
    let data = null;
    if (text) {
      try {
        data = JSON.parse(text);
      } catch {
        data = text;
      }
    }
    if (!res.ok) {
      const message = data && typeof data === 'object' && data.error && data.error.message
        ? data.error.message
        : (typeof data === 'string' && data) || res.statusText || `HTTP ${res.status}`;
      const err = new Error(message);
      err.status = res.status;
      err.code = data && typeof data === 'object' && data.error ? data.error.code : '';
      err.data = data;
      throw err;
    }
    return data;
  }

  async login(username, password) {
    const data = await this.request('POST', '/api/v1/session', { username, password });
    if (data && data.csrfToken) this.setCSRFToken(data.csrfToken);
    return data;
  }

  async sessionInfo() {
    return this.request('GET', '/api/v1/session');
  }

  async logout() {
    try {
      await this.request('DELETE', '/api/v1/session');
    } finally {
      this.token = '';
      this.csrfFallback = '';
    }
  }

  /**
   * Consume an SSE endpoint using fetch (works with bearer tokens too, unlike
   * EventSource). Invokes onEvent({event, data, id}) for each SSE frame.
   */
  async stream(path, { signal, onEvent, onOpen } = {}) {
    const headers = { Accept: 'text/event-stream' };
    if (this.token) headers.Authorization = 'Bearer ' + this.token;
    const res = await this.fetchImpl(path, { headers, credentials: 'same-origin', signal });
    if (!res.ok || !res.body) {
      const text = await res.text().catch(() => '');
      let message = text || res.statusText || `HTTP ${res.status}`;
      try {
        const data = JSON.parse(text);
        if (data?.error?.message) message = data.error.message;
      } catch { /* ignore */ }
      throw new Error(message);
    }
    if (onOpen) onOpen(res);
    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      let idx;
      while ((idx = buffer.indexOf('\n\n')) >= 0) {
        const frame = buffer.slice(0, idx);
        buffer = buffer.slice(idx + 2);
        const event = { event: 'message', id: '', data: null };
        const dataLines = [];
        for (const rawLine of frame.split('\n')) {
          const line = rawLine.replace(/\r$/, '');
          if (!line || line.startsWith(':')) continue;
          const sep = line.indexOf(':');
          const name = sep < 0 ? line : line.slice(0, sep);
          const valuePart = sep < 0 ? '' : line.slice(sep + 1).replace(/^ /, '');
          if (name === 'event') event.event = valuePart;
          else if (name === 'id') event.id = valuePart;
          else if (name === 'data') dataLines.push(valuePart);
        }
        if (dataLines.length === 0) continue;
        const joined = dataLines.join('\n');
        try {
          event.data = JSON.parse(joined);
        } catch {
          event.data = joined;
        }
        if (onEvent) onEvent(event);
      }
    }
  }
}
