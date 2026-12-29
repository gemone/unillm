# unillm Console — Web UI Design Spec

`unillm Console` is a zero-build, embedded control-plane SPA served directly from `unillm-proxy`
at `/ui` (with `GET /` redirecting to `/ui`). It requires no Node build pipeline, no external CDN
dependencies, and zero secrets embedded in client assets.

## 1. Visual Identity

- **Aesthetic**: Obsidian technical control plane — calm, high-contrast, precision data density.
- **Surfaces**:
  - Canvas: `#090b10` with subtle dual radial indigo/cyan ambiance and 24px micro-dot grid.
  - Cards: `#10141d` translucent glass panels with `1px solid rgba(255,255,255,0.08)` hairlines.
  - Light Mode: crisp `#f5f7fb` canvas with `#ffffff` cards and slate hairlines, persisted via `localStorage`.
- **Accents & Status**:
  - Primary: Indigo `#6366f1` · Secondary: Cyan `#22d3ee`
  - Healthy / Closed / Active: Emerald `#10b981`
  - Half-Open / Warning / Fail-Open: Amber `#f59e0b`
  - Open / Cooldown / Error / Fail-Closed: Rose `#f43f5e`
- **Typography**: System humanist sans for UI chrome, crisp monospace stack (`JetBrains Mono`,
  `ui-monospace`) for masked keys, weights, latencies, request IDs, and JSON wire payloads.
- **Motion**: GPU-composited `transform`/`opacity` view transitions and modal entrances, honoring
  `prefers-reduced-motion: reduce`.

## 2. Layout & Information Architecture

```text
┌─────────────────────────────────────────────────────────────────────────┐
│ Sidebar (248px)         │ Topbar (60px)                                 │
│  ◆ unillm Console       │  View Title · Health/Ready pills              │
│  ─────────────────────  │  Theme toggle · Refresh · Admin Token badge   │
│  • Overview             ├───────────────────────────────────────────────┤
│  • Playground           │                                               │
│  • Provider Keys        │  Active View Workspace (max-width 1440px)     │
│  • Proto Plugins        │                                               │
│  • Routes & Models      │                                               │
│  • Virtual Keys         │                                               │
│  • Logs, Usage & Cache  │                                               │
│  ─────────────────────  │                                               │
│  OpenAPI /docs          │                                               │
│  Prometheus /metrics    │                                               │
└─────────────────────────────────────────────────────────────────────────┘
```

## 3. Views & API Mapping

| View | Endpoints | Key Capabilities |
|---|---|---|
| **Overview** | `GET /health`, `GET /ready`, `GET /admin/usage`, `GET /admin/logs`, `GET /admin/provider-keys`, `GET /admin/plugins/runtime` | 4 KPI cards, pool health strip, usage bar chart (`model`/`provider`/`day`), recent logs feed |
| **Playground** | `POST /v1/chat/completions`, `/v1/messages`, `/unillm/v1/responses` | Cross-dialect inbound/outbound selector, SSE streaming with reasoning/thinking panel, response header badges (`X-Unillm-Cache`, `X-Unillm-Request-Id`, rate-limit headers), raw JSON wire inspector |
| **Providers** | `GET/POST/PATCH/DELETE /admin/providers`, `POST/PATCH/DELETE /admin/providers/{name}/keys`, `.../reset-health` | Two-level hierarchy: **Provider** (protocol, shared `base_url`, retries, timeout, enabled toggle) owning multiple nested weighted **Keys** with traffic distribution bar, `0% BACKUP` badges, circuit breaker state + cooldown timer, and masked secrets |
| **Proto Plugins** | `GET/POST/PATCH/DELETE /admin/plugins`, `GET /admin/plugins/runtime` | Priority-ordered pipeline strip, inline enable/disable toggle, hook & failure-mode badges, env/file runtime-only visibility, JSON config editor |
| **Routes & Models** | `GET/POST/DELETE /admin/routes`, `GET/POST/DELETE /admin/models` | Alias → Primary → Fallback chain cards, dynamic fallback row editor, model catalog with pricing & enabled status |
| **Virtual Keys** | `GET/POST/PATCH/DELETE /admin/keys` | Scopes, allowlists, RPM/TPM/budget/concurrency limits, one-time secret reveal + copy banner, revoke |
| **Logs, Usage & Cache** | `GET /admin/usage`, `GET /admin/logs`, `POST /admin/cache/invalidate` | Grouping selector, paginated request log viewer with key filter, full or scoped cache invalidation |

## 4. Security Model

- Admin bearer token is stored **only in `sessionStorage`** (never `localStorage`, never hardcoded).
- Data-plane Playground virtual key is also kept **only in `sessionStorage`**.
- All server-returned strings are rendered via strict HTML escaping (`escapeHtml`) to prevent XSS.
- Upstream provider keys are returned masked by the backend (`sk-p...9a2f`).
