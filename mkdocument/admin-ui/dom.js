const SAFE_TAGS = new Set([
  'a', 'article', 'aside', 'button', 'code', 'details', 'div', 'em', 'footer', 'form', 'h1', 'h2', 'h3',
  'header', 'hr', 'input', 'label', 'li', 'main', 'nav', 'ol', 'option', 'p', 'pre', 'section', 'select',
  'small', 'span', 'strong', 'summary', 'table', 'tbody', 'td', 'textarea', 'th', 'thead', 'tr', 'ul',
]);

const BOOLEAN_PROPS = new Set(['disabled', 'checked', 'hidden', 'selected', 'readOnly', 'multiple', 'required']);

function appendChildren(node, children) {
  for (const child of children) {
    if (child === null || child === undefined || child === false) continue;
    if (Array.isArray(child)) {
      appendChildren(node, child);
      continue;
    }
    if (isNode(child)) {
      node.appendChild(child);
    } else {
      node.appendChild(document.createTextNode(String(child)));
    }
  }
}

function isNode(value) {
  return value !== null && typeof value === 'object' && typeof value.appendChild === 'function' && typeof value.nodeType === 'number';
}

function applyAttribute(node, key, value) {
  if (value === undefined || value === null || value === false) return;
  if (key === 'text') {
    node.textContent = String(value);
    return;
  }
  if (key === 'class' || key === 'className') {
    node.className = String(value);
    return;
  }
  if (key === 'dataset') {
    for (const [dk, dv] of Object.entries(value || {})) {
      node.dataset[dk] = String(dv);
    }
    return;
  }
  if (key === 'value') {
    node.value = String(value);
    return;
  }
  if (BOOLEAN_PROPS.has(key)) {
    node[key] = Boolean(value);
    return;
  }
  if ((key.startsWith('on') || key.startsWith('aria')) && typeof value === 'function') {
    throw new Error('event handlers and aria callbacks must be functions via addEventListener');
  }
  if (key.startsWith('on') && typeof value === 'function') {
    node.addEventListener(key.slice(2).toLowerCase(), value);
    return;
  }
  node.setAttribute(key, String(value));
}

/**
 * Build a DOM node safely. All child content (including strings and strings
 * from API responses) is inserted via textContent/createTextNode, never as
 * HTML, so document content cannot inject markup or scripts.
 */
export function el(tag, attrs = {}, ...children) {
  const name = String(tag).toLowerCase();
  if (!SAFE_TAGS.has(name)) {
    throw new Error(`unsupported element ${name}`);
  }
  const node = document.createElement(name);
  for (const [key, value] of Object.entries(attrs || {})) {
    if (key.startsWith('on') && typeof value === 'function') {
      node.addEventListener(key.slice(2).toLowerCase(), value);
      continue;
    }
    applyAttribute(node, key, value);
  }
  appendChildren(node, children);
  return node;
}

export function clear(node) {
  while (node.firstChild) {
    node.removeChild(node.firstChild);
  }
  return node;
}

export function setText(node, value) {
  node.textContent = value === null || value === undefined ? '' : String(value);
  return node;
}

export function renderJSON(parent, value, title) {
  clear(parent);
  if (title) parent.appendChild(el('h3', {}, title));
  let text;
  if (typeof value === 'string') {
    text = value;
  } else {
    try {
      text = JSON.stringify(value, null, 2);
    } catch {
      text = String(value);
    }
  }
  parent.appendChild(el('pre', { class: 'json' }, text));
  return parent;
}

export function jsonTextarea(value, rows = 8) {
  return el('textarea', { class: 'code', rows, spellcheck: false }, value);
}

export function field(labelText, input) {
  return el('label', { class: 'field' }, el('span', { class: 'field-label' }, labelText), input);
}

export function button(label, onClick, attrs = {}) {
  return el('button', { type: 'button', onClick, ...attrs }, label);
}

export function table(headers, rows) {
  const head = el('thead', {}, el('tr', {}, headers.map((h) => el('th', {}, String(h)))));
  const body = el('tbody', {}, rows.map((row) =>
    el('tr', {}, row.map((cell) => el('td', {}, isNode(cell) ? cell : String(cell ?? ''))))));
  return el('table', { class: 'table' }, head, body);
}

export function parseJSONField(text, label) {
  const trimmed = String(text ?? '').trim();
  if (trimmed === '') return {};
  try {
    return JSON.parse(trimmed);
  } catch (err) {
    throw new Error(`Invalid JSON in ${label}: ${err.message}`);
  }
}
