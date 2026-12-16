// Dev-only mock server for the Hubsync console (never shipped in the Go binary).
// Implements the /console/api endpoint table with realistic sample data.
import { createServer } from "node:http"
import { createHash, randomBytes } from "node:crypto"
import {
  baseConfig,
  buildConfigState,
  buildConflicts,
  buildErrors,
  buildInstallSnippets,
  buildMe,
  buildOverview,
  buildPerformance,
  buildSettings,
  buildSpokeDetail,
  buildSpokesPage,
  cloneConfig,
  matchFilter,
  parseConfigYaml,
  planConfig,
} from "./data.mjs"

const PORT = Number(process.env.PORT ?? 8787)
const HOST = process.env.HOST ?? "127.0.0.1"
const SESSION_COOKIE = "hubsync_console"
const MAX_FAILURES = 5
const THROTTLE_WINDOW_MS = 5 * 60 * 1000

const state = {
  username: "admin",
  password: "admin-dev-password",
  mustChange: false,
  environment: "prod",
  sessions: new Map(),
  attempts: new Map(),
  liveConfig: cloneConfig({ channels: baseConfig.channels, tables: baseConfig.tables, routes: baseConfig.routes }),
  configVersion: 42,
  appliedBy: "rina",
  appliedAt: new Date(Date.now() - 3 * 86400_000),
  removed: new Set(),
  overrides: new Map(), // id -> { state, state_detail }
  rotated: new Map(), // id -> { token, previous_valid_until }
  skippedBatches: new Set(),
  created: [], // { row, detailBase }
}

function nowISO(deltaMs = 0) {
  return new Date(Date.now() + deltaMs).toISOString()
}

function json(res, status, body, headers = {}) {
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store",
    ...headers,
  })
  res.end(JSON.stringify(body))
}

function noContent(res, headers = {}) {
  res.writeHead(204, { "Cache-Control": "no-store", ...headers })
  res.end()
}

function error(res, status, code, message, headers = {}) {
  json(res, status, { error: { code, message } }, headers)
}

function parseCookies(req) {
  const out = {}
  const header = req.headers.cookie ?? ""
  for (const part of header.split(";")) {
    const idx = part.indexOf("=")
    if (idx === -1) continue
    out[part.slice(0, idx).trim()] = decodeURIComponent(part.slice(idx + 1).trim())
  }
  return out
}

function currentSession(req) {
  const cookies = parseCookies(req)
  const token = cookies[SESSION_COOKIE]
  if (!token) return null
  const session = state.sessions.get(token)
  if (!session) return null
  return { token, ...session }
}

function setSessionCookie(token) {
  return {
    "Set-Cookie": `${SESSION_COOKIE}=${token}; Path=/console; HttpOnly; SameSite=Strict; Max-Age=43200`,
  }
}

function clearSessionCookie() {
  return {
    "Set-Cookie": `${SESSION_COOKIE}=; Path=/console; HttpOnly; SameSite=Strict; Max-Age=0`,
  }
}

function newSessionToken() {
  return randomBytes(24).toString("hex")
}

async function readJSON(req) {
  const chunks = []
  let size = 0
  for await (const chunk of req) {
    size += chunk.length
    if (size > 2 * 1024 * 1024) throw new Error("body too large")
    chunks.push(chunk)
  }
  if (chunks.length === 0) return {}
  const text = Buffer.concat(chunks).toString("utf8")
  if (!text.trim()) return {}
  return JSON.parse(text)
}

function requireSession(req, res) {
  const session = currentSession(req)
  if (!session) {
    error(res, 401, "unauthorized", "not logged in")
    return null
  }
  return session
}

function clientIP(req) {
  return req.headers["x-forwarded-for"]?.split(",")[0]?.trim() || req.socket.remoteAddress || "local"
}

function throttleKey(req, username) {
  return clientIP(req) + "|" + username
}

function throttleState(req, username) {
  const key = throttleKey(req, username)
  const entry = state.attempts.get(key)
  if (!entry) return { blocked: false, remainingSeconds: 0 }
  const elapsed = Date.now() - entry.firstAt
  if (elapsed > THROTTLE_WINDOW_MS) {
    state.attempts.delete(key)
    return { blocked: false, remainingSeconds: 0 }
  }
  if (entry.count >= MAX_FAILURES) {
    return { blocked: true, remainingSeconds: Math.max(1, Math.ceil((THROTTLE_WINDOW_MS - elapsed) / 1000)) }
  }
  return { blocked: false, remainingSeconds: 0 }
}

function recordFailure(req, username) {
  const key = throttleKey(req, username)
  const entry = state.attempts.get(key)
  if (!entry || Date.now() - entry.firstAt > THROTTLE_WINDOW_MS) {
    state.attempts.set(key, { count: 1, firstAt: Date.now() })
  } else {
    entry.count += 1
  }
}

function publicURL(req) {
  if (process.env.HUBSYNC_PUBLIC_URL) return process.env.HUBSYNC_PUBLIC_URL
  const proto = req.headers["x-forwarded-proto"] || "http"
  const host = req.headers.host || `localhost:${PORT}`
  return `${proto}://${host}`
}

function applyRowState(row) {
  const ov = state.overrides.get(row.id)
  if (!ov) return row
  return { ...row, state: ov.state, state_detail: ov.state_detail }
}

function applyPageOverrides(page, params) {
  const originalTotal = page.total
  let removedHere = 0
  let rows = page.rows.filter((r) => {
    if (state.removed.has(r.id)) {
      removedHere++
      return false
    }
    return true
  })
  rows = rows.map(applyRowState)
  const q = String(params.q ?? "").trim().toLowerCase()
  const matchesQuery = (row) =>
    !q || row.id.toLowerCase().includes(q) || row.zone.toLowerCase().includes(q) || row.tags.some((t) => t.toLowerCase().includes(q))
  let createdMatching = 0
  for (const item of state.created) {
    if (state.removed.has(item.row.id)) continue
    if (!matchFilter(item.row, params.filter || "all")) continue
    if (params.zone && item.row.zone !== params.zone) continue
    if (!matchesQuery(item.row)) continue
    createdMatching++
    rows.push(applyRowState(item.row))
  }
  rows.sort((a, b) => b.lag_seconds - a.lag_seconds || a.id.localeCompare(b.id))
  const limit = Math.min(Math.max(Number(params.limit) || 50, 1), 500)
  const offset = Math.max(Number(params.offset) || 0, 0)
  const total = Math.max(0, originalTotal - removedHere + createdMatching)
  const counts = { ...page.counts }
  counts.all = Math.max(0, counts.all - state.removed.size + state.created.filter((c) => !state.removed.has(c.row.id)).length)
  return {
    ...page,
    total,
    counts,
    rows: rows.slice(offset, offset + limit),
  }
}

function handleLogin(req, res, body) {
  const username = typeof body.username === "string" ? body.username : ""
  const password = typeof body.password === "string" ? body.password : ""
  const throttle = throttleState(req, username)
  if (throttle.blocked) {
    error(res, 429, "busy", "too many attempts", { "Retry-After": String(throttle.remainingSeconds) })
    return
  }
  const ok = timingSafeEqual(username, state.username) && timingSafeEqual(password, state.password)
  if (!ok) {
    recordFailure(req, username)
    error(res, 401, "unauthorized", "wrong username or password")
    return
  }
  state.attempts.delete(throttleKey(req, username))
  const token = newSessionToken()
  state.sessions.set(token, { username: state.username })
  noContent(res, setSessionCookie(token))
}

function timingSafeEqual(a, b) {
  const ha = createHash("sha256").update(String(a)).digest()
  const hb = createHash("sha256").update(String(b)).digest()
  return ha.equals(hb)
}

function handleCredentials(req, res, body) {
  const session = currentSession(req)
  if (!session) return error(res, 401, "unauthorized", "not logged in")
  const current = typeof body.current_password === "string" ? body.current_password : ""
  const nextPassword = typeof body.new_password === "string" ? body.new_password : ""
  const nextUsernameRaw = typeof body.new_username === "string" ? body.new_username.trim() : ""
  if (!timingSafeEqual(current, state.password)) {
    return error(res, 400, "bad_request", "current password is incorrect")
  }
  if (nextPassword.length < 12) {
    return error(res, 400, "bad_request", "new password must be at least 12 characters")
  }
  const effectiveUsername = nextUsernameRaw || state.username
  if (nextPassword === effectiveUsername) {
    return error(res, 400, "bad_request", "new password must not equal the username")
  }
  if (nextPassword === current) {
    return error(res, 400, "bad_request", "new password must be different from the current password")
  }
  state.password = nextPassword
  if (nextUsernameRaw) state.username = nextUsernameRaw
  state.mustChange = false
  state.sessions.delete(session.token)
  const token = newSessionToken()
  state.sessions.set(token, { username: state.username })
  for (const [, s] of state.sessions) {
    if (s.username === state.username) s.username = state.username
  }
  noContent(res, setSessionCookie(token))
}

function handleConfigPlan(body, apply, session) {
  const yaml = typeof body.yaml === "string" ? body.yaml : ""
  const confirm = body.confirm === true
  const currentWithKnown = { ...state.liveConfig, known: baseConfig.known }
  const parsed = parseConfigYaml(yaml, currentWithKnown)
  if (!parsed) {
    return {
      valid: false,
      error: "sync.yaml did not parse: check channels, tables and routes syntax",
      changes: [],
      checks: [],
      blocked: true,
      needs_confirm: false,
      backfills: [],
      hash: "",
      new_version: 0,
      applied: false,
    }
  }
  const result = planConfig(parsed, state.liveConfig, state.configVersion, confirm)
  delete result._version
  if (apply) {
    if (result.blocked || result.needs_confirm || result.changes.length === 0) {
      result.applied = false
      result.new_version = 0
      return result
    }
    state.liveConfig = parsed
    state.configVersion += 1
    state.appliedBy = session.username
    state.appliedAt = new Date()
    result.applied = true
    result.new_version = state.configVersion
    result.needs_confirm = false
    return result
  }
  result.applied = false
  result.new_version = 0
  return result
}

async function route(req, res) {
  const url = new URL(req.url, `http://${req.headers.host ?? "localhost"}`)
  const path = url.pathname
  if (!path.startsWith("/console/api")) {
    error(res, 404, "not_found", "not found")
    return
  }
  const apiPath = path.slice("/console/api".length) || "/"
  const method = req.method ?? "GET"

  // CSRF guard for state-changing methods.
  if (method !== "GET" && method !== "HEAD" && req.headers["x-hubsync-console"] !== "1") {
    error(res, 403, "forbidden", "missing X-Hubsync-Console header")
    return
  }

  let body = {}
  if (method === "POST" || method === "PUT" || method === "PATCH" || method === "DELETE") {
    try {
      body = await readJSON(req)
    } catch {
      error(res, 400, "bad_request", "invalid JSON body")
      return
    }
  }

  if (apiPath === "/login" && method === "POST") {
    handleLogin(req, res, body)
    return
  }
  if (apiPath === "/logout" && method === "POST") {
    const session = currentSession(req)
    if (session) state.sessions.delete(session.token)
    noContent(res, clearSessionCookie())
    return
  }

  const session = requireSession(req, res)
  if (!session) return

  if (apiPath === "/me" && method === "GET") {
    json(
      res,
      200,
      buildMe({
        username: state.username,
        mustChange: state.mustChange,
        configVersion: state.configVersion,
        environment: state.environment,
      }),
    )
    return
  }
  if (apiPath === "/credentials" && method === "POST") {
    handleCredentials(req, res, body)
    return
  }
  if (apiPath === "/overview" && method === "GET") {
    const range = url.searchParams.get("range") ?? "24h"
    const payload = buildOverview(["1h", "6h", "24h", "7d"].includes(range) ? range : "24h", state.configVersion)
    payload.failing = payload.failing.filter((f) => !(f.batch_id && state.skippedBatches.has(f.batch_id)))
    payload.topology = payload.topology.filter((s) => !state.removed.has(s.id)).map((s) => {
      const ov = state.overrides.get(s.id)
      return ov ? { ...s, state: ov.state } : s
    })
    payload.furthest_behind = payload.furthest_behind
      .filter((r) => !state.removed.has(r.id))
      .map(applyRowState)
    json(res, 200, payload)
    return
  }
  if (apiPath === "/performance" && method === "GET") {
    const range = url.searchParams.get("range") ?? "24h"
    json(res, 200, buildPerformance(["1h", "6h", "24h", "7d"].includes(range) ? range : "24h"))
    return
  }
  if (apiPath === "/spokes" && method === "GET") {
    const params = {
      filter: url.searchParams.get("filter") ?? "all",
      q: url.searchParams.get("q") ?? "",
      zone: url.searchParams.get("zone") ?? "",
      limit: url.searchParams.get("limit") ?? "50",
      offset: url.searchParams.get("offset") ?? "0",
    }
    const page = buildSpokesPage({ ...params, limit: 500, offset: 0 }, state.configVersion)
    page.fleet.config.version = state.configVersion
    json(res, 200, applyPageOverrides(page, { ...params, limit: Number(params.limit), offset: Number(params.offset) }))
    return
  }
  if (apiPath === "/spokes" && method === "POST") {
    const id = typeof body.id === "string" ? body.id.trim() : ""
    const zone = typeof body.zone === "string" ? body.zone.trim() : ""
    const tags = Array.isArray(body.tags) ? body.tags.filter((t) => typeof t === "string").map((t) => t.trim()).filter(Boolean) : []
    if (!/^[a-z0-9][a-z0-9-]*$/.test(id)) {
      error(res, 400, "bad_request", "spoke id must use lowercase letters, digits and dashes")
      return
    }
    if (!zone) {
      error(res, 400, "bad_request", "zone is required")
      return
    }
    const existing = buildSpokesPage({ filter: "all", limit: 500 }, state.configVersion).rows.some((r) => r.id === id)
    if (existing || state.created.some((c) => c.row.id === id) || state.removed.has(id)) {
      error(res, 409, "conflict", "spoke id already exists")
      return
    }
    const token = "hs_" + randomBytes(20).toString("hex")
    const version = "0.4.0"
    const hubURL = publicURL(req)
    const result = {
      id,
      token,
      install: buildInstallSnippets(id, token, hubURL, version),
      checklist: [
        "waiting for agent to connect",
        "schema matches hub (v13)",
        "initial copy from hub",
        "live changes flowing both ways",
      ],
    }
    const now = Date.now()
    const row = {
      id,
      zone,
      tags,
      state: "needs_load",
      state_detail: "waiting for agent to connect",
      lag_seconds: 0,
      lag_series: Array.from({ length: 8 }, (_, i) => ({ t: Math.floor((now - (7 - i) * 45 * 60 * 1000) / 1000), v: 0 })),
      waiting_to_hub: 0,
      waiting_to_spoke: 0,
      last_seen: null,
      last_seen_seconds: null,
      agent_version: version,
      schema_version: 13,
    }
    state.created.push({ row })
    json(res, 201, result)
    return
  }
  const spokeMatch = apiPath.match(/^\/spokes\/([^/]+)$/)
  if (spokeMatch && method === "GET") {
    const id = decodeURIComponent(spokeMatch[1])
    if (state.removed.has(id)) {
      error(res, 404, "not_found", "spoke not found")
      return
    }
    let detail = null
    const created = state.created.find((c) => c.row.id === id)
    if (created) {
      detail = buildCreatedDetail(created.row)
    } else {
      detail = buildSpokeDetail(id)
    }
    if (!detail) {
      error(res, 404, "not_found", "spoke not found")
      return
    }
    detail.row = applyRowState(detail.row)
    if (detail.failing && state.skippedBatches.has(detail.failing.batch_id)) {
      detail.failing = null
    }
    const rotated = state.rotated.get(id)
    if (rotated) {
      detail.token = { previous_valid_until: rotated.previous_valid_until, grace_seconds: detail.token.grace_seconds }
    }
    json(res, 200, detail)
    return
  }
  const actionMatch = apiPath.match(/^\/spokes\/([^/]+)\/(pause|resume|reload|rotate-token)$/)
  if (actionMatch && method === "POST") {
    const id = decodeURIComponent(actionMatch[1])
    const action = actionMatch[2]
    if (state.removed.has(id)) {
      error(res, 404, "not_found", "spoke not found")
      return
    }
    const exists = buildSpokeDetail(id) || state.created.some((c) => c.row.id === id)
    if (!exists) {
      error(res, 404, "not_found", "spoke not found")
      return
    }
    if (action === "pause") {
      state.overrides.set(id, { state: "disabled", state_detail: "disabled" })
      noContent(res)
      return
    }
    if (action === "resume") {
      state.overrides.set(id, { state: "in_sync", state_detail: "" })
      noContent(res)
      return
    }
    if (action === "reload") {
      noContent(res)
      return
    }
    if (action === "rotate-token") {
      const token = "hs_" + randomBytes(20).toString("hex")
      const previousValidUntil = nowISO(86400_000)
      state.rotated.set(id, { token, previous_valid_until: previousValidUntil })
      json(res, 200, { token, previous_valid_until: previousValidUntil })
      return
    }
  }
  if (spokeMatch && method === "DELETE") {
    const id = decodeURIComponent(spokeMatch[1])
    if (url.searchParams.get("confirm") !== "1") {
      error(res, 409, "conflict", "confirm")
      return
    }
    const createdIdx = state.created.findIndex((c) => c.row.id === id)
    const exists = createdIdx !== -1 || Boolean(buildSpokeDetail(id))
    if (!exists && !state.removed.has(id)) {
      error(res, 404, "not_found", "spoke not found")
      return
    }
    if (createdIdx !== -1) state.created.splice(createdIdx, 1)
    else state.removed.add(id)
    noContent(res)
    return
  }
  const batchMatch = apiPath.match(/^\/batches\/([^/]+)\/(retry|skip)$/)
  if (batchMatch && method === "POST") {
    const batchID = decodeURIComponent(batchMatch[1])
    const action = batchMatch[2]
    if (action === "retry") {
      noContent(res)
      return
    }
    if (body.confirm !== true) {
      error(res, 409, "conflict", "confirm")
      return
    }
    state.skippedBatches.add(batchID)
    noContent(res)
    return
  }
  if (apiPath === "/errors" && method === "GET") {
    const payload = buildErrors()
    payload.groups = payload.groups.map((g) => ({
      ...g,
      batches: g.batches.filter((b) => !state.skippedBatches.has(b)),
    }))
    json(res, 200, payload)
    return
  }
  if (apiPath === "/conflicts" && method === "GET") {
    const table = url.searchParams.get("table") ?? ""
    const origin = url.searchParams.get("origin") ?? ""
    const limit = Number(url.searchParams.get("limit") ?? "50")
    const before = Number(url.searchParams.get("before") ?? "0")
    json(res, 200, buildConflicts({ table, origin, limit, before }))
    return
  }
  if (apiPath === "/config" && method === "GET") {
    json(
      res,
      200,
      buildConfigState(state.liveConfig, state.configVersion, state.appliedBy, state.appliedAt, baseConfig.known),
    )
    return
  }
  if (apiPath === "/config/plan" && method === "POST") {
    json(res, 200, handleConfigPlan(body, false, session))
    return
  }
  if (apiPath === "/config/apply" && method === "POST") {
    json(res, 200, handleConfigPlan(body, true, session))
    return
  }
  if (apiPath === "/settings" && method === "GET") {
    json(res, 200, buildSettings(state.configVersion, state.environment))
    return
  }
  error(res, 404, "not_found", "not found")
}

function buildCreatedDetail(row) {
  return {
    row,
    lag_since: null,
    lag_trend: "flat",
    rtt_ms: null,
    clock_offset_seconds: null,
    clock_limit_seconds: 2,
    changes_sent_today: 0,
    changes_received_today: 0,
    failing: null,
    agent: {
      uptime_seconds: null,
      disk_free_bytes: null,
      disk_total_bytes: null,
      outbox_rows: null,
      outbox_days_kept: null,
      capture_p99_ms: null,
      memory_bytes: null,
      compression: "",
      oldest_open_txn_seconds: null,
    },
    lag_send: [],
    lag_receive: [],
    queues: [
      { channel: "default", direction: "both", behind: 0, state: "idle" },
      { channel: "priority", direction: "to hub", behind: 0, state: "idle" },
      { channel: "reference", direction: "from hub", behind: 0, state: "idle" },
      { channel: "bulk", direction: "to hub", behind: 0, state: "idle" },
    ],
    queue_note: "waiting for agent to connect",
    events: [{ t: nowISO(), level: "inf", message: "spoke registered; waiting for first hello" }],
    token: { previous_valid_until: null, grace_seconds: 86400 },
  }
}

const server = createServer((req, res) => {
  route(req, res).catch((err) => {
    console.error("mock server error:", err)
    if (!res.headersSent) error(res, 500, "internal", "mock server error")
    else res.end()
  })
})

server.listen(PORT, HOST, () => {
  console.log(`hubsync mock console API on http://${HOST}:${PORT}/console/api (login admin / admin-dev-password)`)
})
