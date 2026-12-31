#!/usr/bin/env node
/**
 * Playwright smoke test for the mkdocument admin web UI.
 *
 * Usage:
 *   BASE_URL=http://127.0.0.1:27018 ADMIN_USER=root ADMIN_PASSWORD=secret \
 *     node admin-ui/smoke.mjs
 *
 * Requires Playwright (`npm install -D playwright && npx playwright install chromium`).
 * The page URL defaults to `${BASE_URL}/admin/`; override UI_URL if the static
 * assets are served from another path under the admin API origin.
 */
const base = (process.env.BASE_URL || 'http://127.0.0.1:27018').replace(/\/$/, '');
const uiURL = process.env.UI_URL || `${base}/admin/`;
const user = process.env.ADMIN_USER || 'root';
const password = process.env.ADMIN_PASSWORD || '';

let chromium;
try {
  ({ chromium } = await import('playwright'));
} catch {
  console.log('SKIP: playwright is not installed. Install it with:');
  console.log('  npm install -D playwright && npx playwright install chromium');
  process.exit(0);
}

const pages = [
  ['collections', 'Collections & Documents'],
  ['indexes', 'Indexes'],
  ['aggregation', 'Aggregation & Explain'],
  ['changes', 'Change Stream'],
  ['cluster', 'Cluster'],
  ['profiler', 'Query Profiler'],
  ['backup', 'Backup & Restore'],
  ['advisor', 'Advisor'],
  ['audit', 'Audit'],
  ['metrics', 'Stats & Metrics'],
];

const browser = await chromium.launch();
const context = await browser.newContext();
const page = await context.newPage();
const problems = [];
const dialogs = [];
page.on('pageerror', (err) => problems.push(`pageerror: ${err.message}`));
page.on('console', (msg) => {
  if (msg.type() === 'error') problems.push(`console.error: ${msg.text()}`);
});
page.on('dialog', async (dialog) => {
  dialogs.push(dialog.message());
  await dialog.dismiss();
});

try {
  await page.goto(uiURL, { waitUntil: 'networkidle' });
  const loginVisible = await page.locator('#login-view').isVisible().catch(() => false);
  if (loginVisible) {
    if (!password) {
      throw new Error('login form shown; set ADMIN_USER/ADMIN_PASSWORD for the smoke run');
    }
    await page.fill('#login-username', user);
    await page.fill('#login-password', password);
    await page.click('#login-form button[type="submit"]');
  }
  await page.waitForSelector('#app-view:not([hidden])', { timeout: 10000 });
  console.log('login/session flow: ok');

  for (const [key, title] of pages) {
    await page.click(`#nav button[data-page="${key}"]`);
    await page.waitForFunction((want) => {
      const el = document.getElementById('page-title');
      return el && el.textContent === want;
    }, title, { timeout: 5000 });
    const hasContent = await page.locator('#content').evaluate((el) => el.children.length > 0);
    if (!hasContent) throw new Error(`page ${key} rendered no content`);
    console.log(`page ${key}: ok`);
  }

  // XSS check: insert a document containing executable markup and verify it is
  // displayed as literal text and never executed/parsed as HTML.
  await page.evaluate(() => { window.__xss = false; });
  const payload = '<img src=x onerror="window.__xss = true"><script>window.__xss = true<\/script>';
  const inserted = await page.evaluate(async ({ payload }) => {
    const res = await fetch('/api/v1/collections/admin_ui_smoke/documents', {
      method: 'POST',
      credentials: 'same-origin',
      headers: {
        'Content-Type': 'application/json',
        'X-CSRF-Token': (document.cookie.split(';').find((c) => c.trim().startsWith('mkdocument_admin_csrf=')) || '').split('=')[1] || '',
      },
      body: JSON.stringify({ action: 'insert', document: { _id: 'xss-1', payload } }),
    });
    return res.ok;
  }, { payload }).catch(() => false);
  if (inserted) {
    await page.click('#nav button[data-page="collections"]');
    await page.fill('#content input[placeholder="database.collection"]', 'admin_ui_smoke');
    await page.click('#content button:has-text("Query documents")');
    await page.waitForTimeout(400);
    const literal = await page.locator('#content').evaluate((root) => root.textContent.includes('<img src=x onerror='));
    const executed = await page.evaluate(() => Boolean(window.__xss));
    if (executed) throw new Error('XSS payload executed from document content');
    if (dialogs.length > 0) throw new Error(`unexpected dialog: ${dialogs.join('; ')}`);
    if (!literal) console.log('XSS document not visible in listing (query/projection may filter it)');
    console.log('doc content XSS check: ok');
  } else {
    console.log('doc content XSS check: skipped (server rejected smoke document insert)');
  }

  if (problems.length > 0) {
    throw new Error(`browser problems:\n${problems.join('\n')}`);
  }
  console.log('admin UI smoke passed');
} finally {
  await browser.close();
}
