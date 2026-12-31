# mkdocument admin web UI

Static, zero-build SPA over the mkdocument admin HTTP API (`/api/v1`, OPERATIONS §5).
It uses plain HTML/CSS/ES modules with **no external CDN or runtime dependency**
and can be served entirely offline by the admin API (or any static file server on
the same origin as `/api/v1`).

## Pages

| Page | Admin API endpoints |
|---|---|
| Collections & Documents browser | `GET /api/v1/collections`, `GET/POST /api/v1/collections/{c}/documents` (query/insert/update/delete actions) |
| Index manager | `GET/POST/DELETE /api/v1/collections/{c}/indexes` |
| Aggregation & Explain runner | `POST /api/v1/collections/{c}/aggregate`, `POST /api/v1/collections/{c}/explain` |
| Change stream tail (SSE) | `GET /api/v1/changes?collection=&since=` (`event: change`, `id:` resume tokens) |
| Cluster / replica / shard status | `GET /api/v1/cluster`, `POST /api/v1/cluster/{action}` |
| Query profiler / slow log | `GET /api/v1/profile?limit=&filter=` |
| Backup & restore / PITR | `POST /api/v1/backup`, `POST /api/v1/restore` |
| Index advisor | `GET /api/v1/advisor`, `POST /api/v1/advisor/apply` |
| Audit search / verification | `GET /api/v1/audit?principal=&action=&resource=&outcome=&limit=`, `POST /api/v1/audit/verify` |
| Stats & Prometheus metrics | `GET /api/v1/stats`, `GET /api/v1/metrics` |

## Serving

The admin API and UI share one origin; the API uses `/api/v1/...` and the UI files
use relative `./app.js`, `./api.js`, `./dom.js`, `./styles.css` paths, so they
work under any mount prefix (for example `/admin/` or `/`).

- Serve the contents of `admin-ui/` from the admin HTTP server (embedded or via
  `--admin-dir`), mapping the SPA root page to `index.html` and preserving
  `/api/v1/*` API routes.
- For a local loopback preview you can serve this directory with any static
  server (for example `python3 -m http.server` inside `admin-ui/`) while
  reverse-proxying `/api/v1` to `mkdocumentd` on the same origin. Browsers require a
  same-origin API for session cookies and the CSP `connect-src 'self'`.

## Authentication & session flow

1. On load the SPA calls `GET /api/v1/session`. A valid session cookie (or
   bearer token) enters the admin shell; otherwise the login view is shown.
2. Sign in with username/password: `POST /api/v1/session` returns
   `{ok, user, csrfToken, expiresIn}` and sets the `HttpOnly; Secure;
   SameSite=Strict` session cookie plus the readable CSRF cookie
   (`mkdocument_admin_csrf`).
3. Mutating requests authenticated by cookie send the double-submit
   `X-CSRF-Token` header (taken from the login response or the CSRF cookie).
4. Alternatively paste a bearer token (`Authorization: Bearer ...`). Tokens are
   kept in memory only — never written to `localStorage`/`sessionStorage`.
5. Sign out calls `DELETE /api/v1/session` and clears in-memory credentials.

## Security / XSS

- **No HTML sinks for data:** all dynamic DOM is built with `dom.js` using
  `document.createElement` + `textContent`/`createTextNode`. Document content,
  query results, audit details, change-stream events and error strings are
  inserted as text nodes, never via `innerHTML`/`outerHTML` or inline handlers.
- **Strict CSP** in `index.html`: `default-src 'self'; script-src 'self';
  style-src 'self'; connect-src 'self'; img-src 'self' data:; object-src 'none';
  base-uri 'none'; form-action 'self'; frame-ancestors 'none'` — no inline
  scripts/styles, no external CDN, no frame embedding.
- URL path segments are encoded with `encodeURIComponent`; URL values are built
  with `URLSearchParams`.
- The app never evaluates strings or uses `eval`/`new Function`; JSON is parsed
  defensively and rendered as text.
- `admin-ui/test/dom.test.mjs` verifies that markup embedded in document content
  stays literal text, that unsafe tags are rejected, and that the static assets
  contain no banned HTML sinks or external runtime URLs.

## Local tests

From the repository `mkdocument/` directory:

```bash
node --test admin-ui/test/*.test.mjs
node --check admin-ui/app.js
node --check admin-ui/api.js
node --check admin-ui/dom.js
node --check admin-ui/smoke.mjs
```

## Playwright / manual smoke

The smoke script logs in, opens every page, and inserts a document containing
executable markup to confirm it is rendered literally (no script/onerror
execution, no dialogs).

```bash
npm install -D playwright && npx playwright install chromium
BASE_URL=http://127.0.0.1:27018 UI_URL=http://127.0.0.1:27018/admin/ \
  ADMIN_USER=root ADMIN_PASSWORD=secret \
  node admin-ui/smoke.mjs
```

If Playwright is not installed the script prints installation instructions and
exits 0 (skip). `UI_URL` defaults to `${BASE_URL}/admin/`.

Manual checklist against a running server:

1. Log in (and log out) -> session cookie set/cleared; CSRF header accepted.
2. Collections & Documents: list collections, query, insert, update, delete a doc.
3. Indexes: list, create, drop an index.
4. Aggregation & Explain: run a pipeline and EXPLAIN it.
5. Change Stream: start tail, perform a write, observe `event: change`, stop.
6. Cluster / Profile / Stats & Metrics: status, slow log, stats and Prometheus text load.
7. Backup & Restore and Advisor: run hooks and see JSON results/errors.
8. Audit: search entries and verify the hash chain.
9. Insert a document containing `<img src=x onerror=alert(1)>`; the literal text
   appears in the documents browser and no dialog/script runs.

## File layout

- `index.html` — shell, login view, navigation, CSP meta.
- `app.js` — page renderers and session/navigation wiring.
- `api.js` — same-origin API client (cookie+CSRF / bearer, JSON errors, SSE).
- `dom.js` — safe DOM builder (`el`, `renderJSON`, `table`, JSON helpers).
- `styles.css` — responsive light/dark styling, system fonts only.
- `smoke.mjs` — Playwright smoke script.
- `test/dom.test.mjs` — Node test suite (DOM safety, static sink scan, API client).
