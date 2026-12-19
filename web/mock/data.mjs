// Dev-only sample data for the Hubsync console mock server. Shapes mirror
// internal/console/dto/dto.go. No dependencies; plain Node.

export const baseConfig = {
  channels: [
    { name: "priority", priority: 10, max_rows: 5000, max_bytes: 64 * 1024 * 1024, reserved_workers: 2, enabled: true },
    { name: "default", priority: 20, max_rows: 20000, max_bytes: 128 * 1024 * 1024, reserved_workers: 8, enabled: true },
    { name: "reference", priority: 30, max_rows: 20000, max_bytes: 128 * 1024 * 1024, reserved_workers: 1, enabled: true },
    { name: "bulk", priority: 90, max_rows: 20000, max_bytes: 256 * 1024 * 1024, reserved_workers: 0, enabled: true },
  ],
  tables: [
    { name: "customer", channel: "default", capture: "row", key: ["id"], sync: true },
    { name: "loyalty_card", channel: "default", capture: "row", key: ["id"], sync: true },
    { name: "invoice", channel: "default", capture: "row", key: ["id"], sync: true },
    { name: "invoice_line", channel: "default", capture: "row", key: ["tenant_id", "invoice_id", "line_no"], sync: true },
    { name: "payment", channel: "default", capture: "row", key: ["id"], sync: true },
    { name: "session", channel: "priority", capture: "row", key: ["id"], sync: true },
    { name: "inventory_movement", channel: "bulk", capture: "row", key: ["id"], sync: true },
    { name: "product_price", channel: "reference", capture: "row", key: ["sku", "spoke"], sync: true },
    { name: "audit_log", channel: "bulk", capture: "row", key: ["id"], sync: true },
  ],
  routes: [
    { tables: ["product_price"], from: "hub", to: "store", filter: "row.spoke_id = :target", lww: false },
    {
      tables: ["invoice", "invoice_line", "payment", "session", "inventory_movement", "audit_log"],
      from: "store",
      to: "hub",
      filter: "",
      lww: false,
    },
    { tables: ["customer", "loyalty_card"], from: "store", to: "hub", filter: "", lww: true },
    { tables: ["customer", "loyalty_card"], from: "hub", to: "store", filter: "", lww: true },
    { tables: ["customer", "loyalty_card"], from: "store", to: "store", filter: "", lww: true },
  ],
  known: [
    { name: "warehouse_stock", key: ["id"] },
    { name: "promo_code", key: ["code"] },
  ],
}

export function cloneConfig(cfg) {
  return JSON.parse(JSON.stringify(cfg))
}

export function draftConfig() {
  const d = cloneConfig(baseConfig)
  d.tables.find((t) => t.name === "inventory_movement").capture = "statement"
  d.channels.find((c) => c.name === "bulk").max_rows = 50000
  return d
}

// Same output as hsYaml in the design's ConfigV2.dc.html.
export function configYamlLines(cfg) {
  const L = []
  const add = (key, text) => L.push({ key, text })
  add("h0", "# sync.yaml, applied with hubsync admin apply")
  add("h1", "version: 1")
  add("h2", "channels:")
  cfg.channels.forEach((c) =>
    add(
      "c." + c.name,
      "  " + c.name + ": { priority: " + c.priority + ", batch: " + c.max_rows + ", workers: " + c.reserved_workers + " }",
    ),
  )
  add("h3", "tables:")
  cfg.tables.forEach((t) =>
    add(
      "t." + t.name,
      t.sync
        ? "  " + t.name + ": { channel: " + t.channel + ", capture: " + t.capture + " }"
        : "  # " + t.name + ": not synced",
    ),
  )
  add("h4", "routes:")
  const groups = new Map()
  for (const r of cfg.routes) {
    for (const t of r.tables) {
      const k = t + "|" + (r.filter || "") + "|" + !!r.lww
      const e = groups.get(k) || { table: t, flows: [], filter: r.filter || "", lww: !!r.lww }
      const f = r.from + "->" + r.to
      if (!e.flows.includes(f)) e.flows.push(f)
      groups.set(k, e)
    }
  }
  const merged = new Map()
  for (const e of groups.values()) {
    const k = e.flows.join(",") + "|" + e.filter + "|" + e.lww
    const g = merged.get(k) || { tables: [], flows: e.flows, filter: e.filter, lww: e.lww }
    g.tables.push(e.table)
    merged.set(k, g)
  }
  let ri = 0
  for (const g of merged.values()) {
    add("r" + ri + ".t", "  - tables: [" + g.tables.join(", ") + "]")
    add("r" + ri + ".f", "    flows: [" + g.flows.join(", ") + "]")
    if (g.filter) add("r" + ri + ".fi", '    filter: "' + g.filter + '"')
    if (g.lww) add("r" + ri + ".l", "    lww: true")
    ri++
  }
  return L
}

export function configYaml(cfg) {
  return configYamlLines(cfg)
    .map((l) => l.text)
    .join("\n")
}

// Lenient parser for the sync.yaml shape this editor generates. Returns null on
// syntax/shape errors.
export function parseConfigYaml(text, currentConfig) {
  const lines = String(text ?? "").split(/\r?\n/)
  const cfg = cloneConfig(currentConfig)
  const channelsByYaml = []
  const tablesByYaml = []
  const routesByYaml = []
  const unknownTables = []
  let section = ""
  let currentRoute = null
  let versionSeen = false
  for (const raw of lines) {
    const line = raw.replace(/\s+$/, "")
    const trimmed = line.trim()
    if (!trimmed || trimmed.startsWith("# ")) {
      const m = trimmed.match(/^#\s+([A-Za-z0-9_]+):\s*not synced$/)
      if (m && section === "tables") unknownTables.push(m[1])
      continue
    }
    if (trimmed === "# sync.yaml, applied with hubsync admin apply") continue
    if (trimmed === "version: 1") {
      versionSeen = true
      continue
    }
    if (trimmed === "channels:") {
      section = "channels"
      continue
    }
    if (trimmed === "tables:") {
      section = "tables"
      continue
    }
    if (trimmed === "routes:") {
      section = "routes"
      continue
    }
    if (section === "channels") {
      const m = trimmed.match(/^([A-Za-z0-9_-]+):\s*\{\s*priority:\s*(-?\d+),\s*batch:\s*(-?\d+),\s*workers:\s*(-?\d+)\s*\}$/)
      if (!m) return null
      channelsByYaml.push({
        name: m[1],
        priority: Number(m[2]),
        max_rows: Number(m[3]),
        reserved_workers: Number(m[4]),
      })
      continue
    }
    if (section === "tables") {
      const m = trimmed.match(/^([A-Za-z0-9_]+):\s*\{\s*channel:\s*([A-Za-z0-9_-]+),\s*capture:\s*(row|statement)\s*\}$/)
      if (!m) return null
      tablesByYaml.push({ name: m[1], channel: m[2], capture: m[3], sync: true })
      continue
    }
    if (section === "routes") {
      if (trimmed.startsWith("- tables:")) {
        const m = trimmed.match(/^- tables:\s*\[(.*)\]$/)
        if (!m) return null
        const tables = m[1]
          .split(",")
          .map((s) => s.trim())
          .filter(Boolean)
        currentRoute = { tables, flows: [], filter: "", lww: false }
        routesByYaml.push(currentRoute)
        continue
      }
      if (!currentRoute) return null
      if (trimmed.startsWith("flows:")) {
        const m = trimmed.match(/^flows:\s*\[(.*)\]$/)
        if (!m) return null
        currentRoute.flows = m[1].split(",").map((x) => x.trim()).filter(Boolean)
        continue
      }
      if (trimmed.startsWith("filter:")) {
        let v = trimmed.slice(7).trim()
        if (v.startsWith('"') && v.endsWith('"')) v = v.slice(1, -1)
        currentRoute.filter = v
        continue
      }
      if (trimmed === "lww: true") {
        currentRoute.lww = true
        continue
      }
      return null
    }
    return null
  }
  if (!versionSeen || !channelsByYaml.length || !tablesByYaml.length) return null
  if (routesByYaml.some((r) => !r.flows.length)) return null
  const knownChannels = new Set(channelsByYaml.map((c) => c.name))
  if (channelsByYaml.some((c) => c.priority < 0 || c.max_rows <= 0 || c.reserved_workers < 0)) return null
  if (tablesByYaml.some((t) => !knownChannels.has(t.channel))) return null
  const knownList = currentConfig.known ?? baseConfig.known
  cfg.known = knownList
  const existingTables = currentConfig.tables
  const allowedTables = new Set([...existingTables.map((t) => t.name), ...knownList.map((k) => k.name)])
  for (const t of tablesByYaml) {
    if (!allowedTables.has(t.name)) return null
    if (!knownChannels.has(t.channel)) return null
  }
  cfg.channels = channelsByYaml.map((c) => {
    const old = currentConfig.channels.find((x) => x.name === c.name)
    return {
      ...c,
      max_bytes: old?.max_bytes ?? 128 * 1024 * 1024,
      enabled: old?.enabled ?? true,
    }
  })
  cfg.tables = tablesByYaml.map((t) => {
    const old = existingTables.find((x) => x.name === t.name)
    const known = knownList.find((k) => k.name === t.name)
    return { ...t, key: old?.key ?? known?.key ?? [] }
  })
  for (const name of unknownTables) {
    if (cfg.tables.some((t) => t.name === name)) continue
    const old = existingTables.find((t) => t.name === name)
    if (old) cfg.tables.push({ ...old, sync: false })
  }
  const allowedRouteTables = new Set(cfg.tables.map((t) => t.name))
  for (const r of routesByYaml) {
    if (r.tables.some((name) => !allowedRouteTables.has(name))) return null
  }
  cfg.routes = routesByYaml.flatMap((r) =>
    r.flows.map((f) => {
      const [from, to] = f.split("->")
      return { tables: r.tables, from, to, filter: r.filter, lww: r.lww }
    }),
  )
  return cfg
}

const FRESH_WORKERS = 16
const FK = [
  ["invoice_line", "invoice"],
  ["payment", "invoice"],
  ["loyalty_card", "customer"],
]

export function planConfig(cfg, currentConfig, version, confirm = false) {
  const changes = []
  const checks = []
  const baseT = (n) => currentConfig.tables.find((t) => t.name === n)
  const baseC = (n) => currentConfig.channels.find((c) => c.name === n)
  const fmtN = (n) => Number(n).toLocaleString("en-US")
  for (const t of cfg.tables) {
    const b = baseT(t.name)
    if (!b) {
      changes.push({
        verb: "add",
        object: "table",
        key: t.name,
        text: t.sync
          ? t.name + " starts syncing; existing rows need a backfill."
          : t.name + " is added but not synced.",
        risky: true,
      })
      continue
    }
    if (b.sync !== t.sync) {
      changes.push({
        verb: t.sync ? "add" : "remove",
        object: "table",
        key: t.name,
        text: t.sync
          ? t.name + " starts syncing; existing rows need a backfill."
          : t.name + " stops syncing; triggers are removed on 500 spokes.",
        risky: true,
      })
    }
    if (b.channel !== t.channel) {
      changes.push({
        verb: "set",
        object: "table",
        key: t.name,
        text: t.name + " moves from " + b.channel + " to " + t.channel + ". Both channels drain first, then the switch happens.",
        risky: true,
      })
    }
    if (b.capture !== t.capture) {
      changes.push({
        verb: "set",
        object: "table",
        key: t.name,
        text: t.name + " capture changes to per " + t.capture + "; triggers are reinstalled on 500 spokes.",
        risky: false,
      })
    }
  }
  for (const t of currentConfig.tables) {
    if (!cfg.tables.some((x) => x.name === t.name)) {
      changes.push({
        verb: "remove",
        object: "table",
        key: t.name,
        text: t.name + " is removed from sync; triggers are removed on 500 spokes.",
        risky: true,
      })
    }
  }
  for (const c of cfg.channels) {
    const b = baseC(c.name)
    if (!b) {
      changes.push({
        verb: "add",
        object: "channel",
        key: c.name,
        text: "channel " + c.name + " is added.",
        risky: false,
      })
      continue
    }
    if (b.priority !== c.priority) {
      changes.push({ verb: "set", object: "channel", key: c.name, text: c.name + " priority " + b.priority + " to " + c.priority + ".", risky: false })
    }
    if (b.max_rows !== c.max_rows) {
      changes.push({
        verb: "set",
        object: "channel",
        key: c.name,
        text: c.name + " batch size " + fmtN(b.max_rows) + " to " + fmtN(c.max_rows) + " rows.",
        risky: false,
      })
    }
    if (b.reserved_workers !== c.reserved_workers) {
      changes.push({
        verb: "set",
        object: "channel",
        key: c.name,
        text: c.name + " reserved workers " + b.reserved_workers + " to " + c.reserved_workers + ".",
        risky: false,
      })
    }
  }
  for (const c of currentConfig.channels) {
    if (!cfg.channels.some((x) => x.name === c.name)) {
      changes.push({ verb: "remove", object: "channel", key: c.name, text: "channel " + c.name + " is removed.", risky: true })
    }
  }
  cfg.routes.forEach((r, i) => {
    const b = currentConfig.routes[i]
    const what = r.tables.join(", ")
    if (!b) {
      changes.push({
        verb: "add",
        object: "route",
        key: "route-" + i,
        text: what + " now flow " + r.from + " to " + r.to + ".",
        risky: true,
      })
      return
    }
    if (b.from !== r.from || b.to !== r.to) {
      changes.push({
        verb: "set",
        object: "route",
        key: "route-" + i,
        text: what + " now flow " + r.from + " to " + r.to + ".",
        risky: true,
      })
    }
    if (b.filter !== r.filter) {
      changes.push({
        verb: "set",
        object: "route",
        key: "route-" + i,
        text: what + " filter " + (r.filter ? "set to " + r.filter : "removed; every spoke gets every row") + ".",
        risky: true,
      })
    }
    if (b.lww !== r.lww) {
      changes.push({
        verb: "set",
        object: "route",
        key: "route-" + i,
        text: r.lww
          ? what + ": several nodes may now edit the same rows; newest wins."
          : what + ": last write wins off; concurrent edits will fail instead.",
        risky: !r.lww,
      })
    }
  })
  if (currentConfig.routes.length > cfg.routes.length) {
    changes.push({ verb: "remove", object: "route", key: "route-" + cfg.routes.length, text: "removed routes past index " + (cfg.routes.length + 1) + ".", risky: true })
  }

  const check = (severity, code, table, text) => checks.push({ severity, code, table, text })
  const wSum = cfg.channels.reduce((a, c) => a + c.reserved_workers, 0)
  if (wSum <= FRESH_WORKERS) {
    check("pass", "workers_fit", "", "Reserved workers fit the hub: " + wSum + " of " + FRESH_WORKERS + ".")
  } else {
    check("error", "workers_exceed", "", "Reserved workers " + wSum + " exceed the hub's " + FRESH_WORKERS + ". Lower one channel.")
  }
  let fkError = false
  FK.forEach(([child, parent]) => {
    const a = cfg.tables.find((t) => t.name === child)
    const b = cfg.tables.find((t) => t.name === parent)
    if (a && b && a.sync && b.sync && a.channel !== b.channel) {
      fkError = true
      check("error", "fk_channel_mismatch", child, child + " references " + parent + "; keep both in the same channel (" + b.channel + ").")
    }
  })
  if (!fkError) check("pass", "fk_same_channel", "", "Related tables share a channel.")
  const stmt = cfg.tables.filter((t) => t.sync && t.capture === "statement").map((t) => t.name)
  if (stmt.length) {
    const noKey = stmt.filter((n) => {
      const t = cfg.tables.find((x) => x.name === n)
      return !t || !t.key || t.key.length === 0
    })
    if (noKey.length) {
      check("error", "statement_needs_key", noKey[0], "Per statement capture needs a fixed primary key: " + noKey.join(", ") + " missing.")
    } else {
      check("pass", "statement_key", stmt[0], "Per statement capture needs a fixed primary key: " + stmt.join(", ") + " ok.")
    }
  }
  const routed = new Set()
  cfg.routes.forEach((r) => r.tables.forEach((x) => routed.add(x)))
  cfg.tables
    .filter((t) => t.sync && !routed.has(t.name))
    .forEach((t) => check("warning", "table_no_route", t.name, t.name + " is synced but no route sends it anywhere."))
  cfg.routes.forEach((r) => {
    if (r.from === "store" && r.to === "store" && !r.lww) {
      check("warning", "everyone_no_lww", r.tables[0] ?? "", r.tables.join(", ") + " accept writes everywhere without last write wins; conflicts will block spokes.")
    }
    if (r.from === "hub" && r.to === "hub") {
      check("error", "route_same_ends", r.tables[0] ?? "", r.tables.join(", ") + " route goes from " + r.from + " to " + r.from + ".")
    }
  })
  check("pass", "primary_keys", "", "Every table has a primary key.")

  const blocked = checks.some((k) => k.severity === "error")
  const risky = changes.some((c) => c.risky)
  const hash = simpleHash(configYaml(cfg))
  return {
    valid: true,
    error: "",
    changes,
    checks,
    blocked,
    needs_confirm: !blocked && changes.length > 0 && risky && !confirm,
    backfills: changes.filter((c) => c.verb === "add" && c.object === "table").map((c) => c.key),
    hash,
    new_version: 0,
    applied: false,
    _version: version,
  }
}

function simpleHash(s) {
  let h = 0
  for (let i = 0; i < s.length; i++) h = (h * 31 + s.charCodeAt(i)) >>> 0
  return h.toString(16).padStart(8, "0")
}

export function buildConfigState(cfg, version, appliedBy = "rina", appliedAt = new Date(Date.now() - 3 * 86400_000), known = baseConfig.known) {
  return {
    version,
    yaml: configYaml(cfg),
    applied_by: appliedBy,
    applied_at: appliedAt.toISOString(),
    tables: cfg.tables,
    channels: cfg.channels,
    routes: cfg.routes,
    known,
  }
}

export function buildMe({ username = "admin", mustChange = false, configVersion = 42, environment = "prod" } = {}) {
  return {
    username,
    must_change: mustChange,
    build: {
      version: "0.4.0",
      commit: "a1b2c3d",
      config_version: configVersion,
      schema_version: 13,
      environment,
    },
    health: { hub: "ok", database: "ok" },
  }
}

export function buildSettings(configVersion = 42, environment = "prod") {
  return {
    build: {
      version: "0.4.0",
      commit: "a1b2c3d",
      config_version: configVersion,
      schema_version: 13,
      environment,
    },
    listen: "0.0.0.0:7432",
    console_listen: "127.0.0.1:9090",
    tls: false,
    apply_workers: 16,
    on_row_error: "hold",
    max_outbox_age_seconds: 7 * 86400,
    token_grace_seconds: 86400,
    lag_target_seconds: 30,
    security: [
      {
        severity: "warning",
        code: "console_plain_http",
        text: "Console listens on 127.0.0.1:9090 without TLS. Keep it on localhost or a private interface, or enable hub.tls_cert_file.",
      },
      {
        severity: "warning",
        code: "hub_plain_http",
        text: "hub.listen is not TLS; spokes must connect over a trusted private network or a TLS terminator.",
      },
    ],
  }
}

// ---- Spoke fleet ----------------------------------------------------------

const ZONE_LETTERS = ["a", "b", "c", "d", "e", "f", "g", "h"]

function seriesAround(base, points, now, jitterSeed = 0) {
  const out = []
  for (let i = 0; i < points; i++) {
    const frac = i / (points - 1)
    const t = Math.floor((now - (1 - frac) * 6 * 3600 * 1000) / 1000)
    const wobble = 0.85 + ((jitterSeed * 7 + i * 13) % 29) / 100
    const v = Math.max(0, base * wobble * (0.55 + frac * 0.45))
    out.push({ t, v: Number(v.toFixed(2)) })
  }
  return out
}

function makeSpecialSpokes(now) {
  const iso = (deltaSec) => new Date(now - deltaSec * 1000).toISOString()
  const row = (id, zone, state, detail, lag, seriesValues, toHub, toSpoke, seenSec, agent, schema, tags = []) => {
    const max = Math.max(...seriesValues, 1)
    const lag_series = seriesValues.map((v, i) => ({
      t: Math.floor((now - (1 - i / (seriesValues.length - 1)) * 6 * 3600 * 1000) / 1000),
      v: Number(v.toFixed(2)),
    }))
    void max
    return {
      id,
      zone,
      tags,
      state,
      state_detail: detail,
      lag_seconds: lag,
      lag_series,
      waiting_to_hub: id === "spoke-064" ? null : toHub,
      waiting_to_spoke: toSpoke,
      last_seen: iso(seenSec),
      last_seen_seconds: seenSec,
      agent_version: agent,
      schema_version: schema,
    }
  }
  return [
    row("spoke-064", "zone-f", "disconnected", "disconnected", 187200, [1, 1, 1, 1, 1, 1, 1, 1], 41200, 9812, 187200, "0.4.0", 13),
    row("spoke-017", "zone-b", "paced", "", 2460, [2, 3, 8, 20, 35, 41, 40, 41], 88400, 0, 2, "0.4.0", 13),
    row("spoke-102", "zone-e", "failing", "can't apply 3 changes", 840, [1, 1, 1, 1, 2, 8, 12, 14], 0, 3, 8, "0.4.0", 13, ["pilot", "ssd"]),
    row("spoke-441", "zone-g", "schema_behind", "", 2280, [1, 1, 1, 9, 20, 28, 34, 38], 0, 212, 4, "0.4.0", 12),
    row("spoke-442", "zone-g", "schema_behind", "", 420, [1, 1, 1, 2, 4, 5, 6, 7], 0, 12, 5, "0.4.0", 12),
    row("spoke-388", "zone-h", "slow_link", "slow link, rtt 3.4s", 130, [40, 60, 90, 110, 130, 120, 125, 130], 6120, 1904, 1, "0.4.0", 13),
    row("spoke-213", "zone-c", "behind", "clock off 3.4s", 12, [8, 9, 12, 10, 11, 13, 12, 12], 120, 41, 2, "0.4.0", 13),
    row("spoke-226", "zone-a", "in_sync", "", 34, [20, 25, 30, 28, 34, 31, 33, 34], 512, 88, 3, "0.3.2", 13),
    row("spoke-149", "zone-d", "in_sync", "", 0.9, [1, 1, 2, 1, 1, 1, 1, 1], 14, 0, 1, "0.4.0", 13),
    row("spoke-077", "zone-c", "in_sync", "", 0.7, [1, 1, 1, 1, 1, 2, 1, 1], 9, 2, 1, "0.4.0", 13),
    row("spoke-301", "zone-c", "in_sync", "", 0.6, [1, 1, 1, 1, 1, 1, 1, 1], 4, 0, 0, "0.4.0", 13),
    row("spoke-207", "zone-b", "failing", "can't apply 2 changes", 96, [1, 1, 2, 3, 4, 6, 7, 8], 0, 2, 3, "0.4.0", 13),
    row("spoke-318", "zone-d", "failing", "can't apply 1 change", 72, [1, 1, 1, 2, 2, 3, 4, 5], 0, 1, 2, "0.4.0", 13),
    row("spoke-455", "zone-a", "failing", "can't apply 1 change", 61, [1, 1, 1, 1, 2, 2, 3, 4], 0, 1, 4, "0.4.0", 13),
  ]
}

function generateSpokes(now) {
  const special = makeSpecialSpokes(now)
  const byId = new Map(special.map((r) => [r.id, r]))
  const behindExtraCount = 14
  let behindExtra = 0
  let disconnectedExtra = 0
  let oldAgentExtra = 0
  const rows = []
  const specialIds = new Set(["spoke-064", "spoke-017", "spoke-102", "spoke-441", "spoke-442", "spoke-388", "spoke-226"])
  // old agents needed: 23 total; spoke-226 already one old. Other specials are 0.4.0.
  for (let i = 1; i <= 500; i++) {
    const id = "spoke-" + String(i).padStart(3, "0")
    if (specialIds.has(id)) {
      rows.push(byId.get(id))
      continue
    }
    if (byId.has(id)) {
      rows.push(byId.get(id))
      continue
    }
    const zone = "zone-" + ZONE_LETTERS[(i * 7 + 3) % 8]
    let state = "in_sync"
    let detail = ""
    let lag = Number(((i * 37) % 45) / 10 + 0.3)
    if (i % 12 === 0) lag = 5 + ((i * 7) % 250) / 10
    let toHub = (i * 13) % 400
    let toSpoke = (i * 7) % 60
    let seen = (i * 3) % 12
    let agent = "0.4.0"
    if (behindExtra < behindExtraCount) {
      state = behindExtra % 5 === 0 ? "paced" : behindExtra % 7 === 0 ? "slow_link" : "behind"
      detail = state === "behind" ? (behindExtra % 2 === 0 ? "clock off 0.9s" : "") : ""
      lag = 45 + behindExtra * 19
      toHub = 5000 + behindExtra * 311
      behindExtra++
    } else if (disconnectedExtra < 8) {
      state = "disconnected"
      detail = "disconnected"
      lag = 3600 * (disconnectedExtra + 1)
      toHub = 900 + disconnectedExtra * 400
      toSpoke = 80 + disconnectedExtra * 20
      seen = 3600 * (disconnectedExtra + 1)
      disconnectedExtra++
    } else if (oldAgentExtra < 22) {
      agent = "0.3.2"
      oldAgentExtra++
    }
    rows.push({
      id,
      zone,
      tags: (i % 11 === 0 ? ["ssd"] : []).concat(i % 17 === 0 ? ["pilot"] : []),
      state,
      state_detail: detail,
      lag_seconds: Number(lag.toFixed(2)),
      lag_series: seriesAround(Math.max(lag, 0.6), 8, now, i),
      waiting_to_hub: state === "disconnected" || i % 17 === 0 ? null : toHub,
      waiting_to_spoke: toSpoke,
      last_seen: new Date(now - seen * 1000).toISOString(),
      last_seen_seconds: seen,
      agent_version: agent,
      schema_version: 13,
    })
  }
  return rows
}


export function fleetCounts(rows) {
  const latestAgent = "0.4.0"
  const failingStates = new Set(["failing", "schema_behind", "blocked"])
  const behindStates = new Set(["behind", "paced", "slow_link"])
  return {
    all: rows.length,
    failing: rows.filter((r) => failingStates.has(r.state)).length,
    behind: rows.filter((r) => behindStates.has(r.state)).length,
    disconnected: rows.filter((r) => r.state === "disconnected").length,
    old_agent: rows.filter((r) => r.agent_version !== latestAgent).length,
  }
}

export function matchFilter(row, filter) {
  const failingStates = new Set(["failing", "schema_behind", "blocked"])
  const behindStates = new Set(["behind", "paced", "slow_link"])
  if (filter === "failing") return failingStates.has(row.state)
  if (filter === "behind") return behindStates.has(row.state)
  if (filter === "disconnected") return row.state === "disconnected"
  if (filter === "old_agent") return row.agent_version !== "0.4.0"
  return true
}

function buildFleet(rows) {
  const agentCounts = new Map()
  const schemaCounts = new Map()
  for (const r of rows) {
    agentCounts.set(r.agent_version, (agentCounts.get(r.agent_version) ?? 0) + 1)
    const sv = "v" + r.schema_version
    schemaCounts.set(sv, (schemaCounts.get(sv) ?? 0) + 1)
  }
  const agent_versions = [...agentCounts.entries()].sort((a, b) => b[1] - a[1]).map(([label, count]) => ({ label, count }))
  const schema_versions = [...schemaCounts.entries()].sort((a, b) => b[1] - a[1]).map(([label, count]) => ({ label, count }))
  return {
    agent_versions,
    latest_agent: "0.4.0",
    schema_versions,
    latest_schema: 13,
    config: { version: 42, applied: rows.length - 2, waiting: 2, applied_at: new Date(Date.now() - 3 * 86400_000).toISOString() },
  }
}

export function buildSpokesPage({ filter = "all", q = "", zone = "", limit = 50, offset = 0 } = {}, configVersion = 42) {
  const now = Date.now()
  const rows = generateSpokes(now)
  const counts = fleetCounts(rows)
  const zones = ZONE_LETTERS.map((l) => "zone-" + l)
  const query = String(q ?? "").trim().toLowerCase()
  let filtered = rows.filter((r) => matchFilter(r, filter))
  if (zone) filtered = filtered.filter((r) => r.zone === zone)
  if (query) {
    filtered = filtered.filter(
      (r) =>
        r.id.toLowerCase().includes(query) ||
        r.zone.toLowerCase().includes(query) ||
        r.tags.some((t) => t.toLowerCase().includes(query)),
    )
  }
  filtered = filtered.sort((a, b) => b.lag_seconds - a.lag_seconds || a.id.localeCompare(b.id))
  const lim = Math.min(Math.max(Number(limit) || 50, 1), 500)
  const off = Math.max(Number(offset) || 0, 0)
  const fleet = buildFleet(rows)
  fleet.config.version = configVersion
  return {
    total: filtered.length,
    counts,
    fleet,
    zones,
    rows: filtered.slice(off, off + lim),
  }
}

export function buildOverview(range = "24h", configVersion = 42) {
  const now = Date.now()
  const rows = generateSpokes(now)
  const counts = fleetCounts(rows)
  const rangeSeconds = range === "1h" ? 3600 : range === "6h" ? 6 * 3600 : range === "24h" ? 86400 : 7 * 86400
  const start = now - rangeSeconds * 1000
  const pointCount = range === "7d" ? 28 : range === "1h" ? 12 : 24
  const tAt = (i) => Math.floor((start + ((now - start) * i) / (pointCount - 1)) / 1000)
  const medianValues = [0.6, 0.6, 0.7, 0.7, 0.8, 0.8, 0.9, 1.0, 1.4, 1.8, 1.6, 1.1, 0.8, 0.7, 0.6, 0.6, 0.6, 0.7, 0.7, 0.8, 0.8, 0.8, 0.8, 0.8]
  const p99Values = [12, 13, 14, 15, 16, 18, 22, 27, 35, 41, 38, 31, 24, 18, 14, 12, 11, 12, 13, 15, 18, 22, 27, 34]
  const pick = (arr, n) => {
    if (arr.length === n) return arr
    return Array.from({ length: n }, (_, i) => arr[Math.round((i * (arr.length - 1)) / (n - 1))])
  }
  const median = pick(medianValues, pointCount).map((v, i) => ({ t: tAt(i), v }))
  const p99 = pick(p99Values, pointCount).map((v, i) => ({ t: tAt(i), v }))
  const historySince = range === "24h" || range === "7d" ? now - 6 * 3600 * 1000 : start
  const annotations = [
    { t: Math.floor((start + (now - start) * 0.36) / 1000), label: "hub pacing spokes", kind: "pacing" },
    { t: Math.floor((start + (now - start) * 0.82) / 1000), label: "config v" + configVersion, kind: "config" },
    { t: Math.floor((now - 8 * 60 * 1000) / 1000), label: "spoke-102 failing", kind: "failing" },
  ]
  const inR = [375, 394, 383, 361, 347, 364, 456, 556, 542, 506, 389, 264, 172, 94, 56, 42, 50, 97, 194, 283, 333, 356, 369, 361]
  const inSeries = pick(inR, pointCount).map((v, i) => ({ t: tAt(i), v }))
  const outSeries = pick(inR, pointCount).map((v, i) => ({ t: tAt(i), v: Math.round(v * 13.2 * (0.85 + (i % 5) * 0.04)) }))
  const failingRows = rows.filter((r) => ["failing", "schema_behind", "blocked"].includes(r.state))
  const disconnectedRows = rows.filter((r) => r.state === "disconnected")
  const behindRows = rows.filter((r) => ["behind", "paced", "slow_link"].includes(r.state))
  const inSyncCount = rows.length - failingRows.length - behindRows.length
  const under5 = rows.filter((r) => !["failing", "schema_behind", "blocked", "disconnected"].includes(r.state) && r.lag_seconds < 5).length
  const fiveTo30 = rows.filter((r) => !["failing", "schema_behind", "blocked", "disconnected"].includes(r.state) && r.lag_seconds >= 5 && r.lag_seconds < 30).length
  const thirtyTo5m = rows.filter((r) => !["failing", "schema_behind", "blocked", "disconnected"].includes(r.state) && r.lag_seconds >= 30).length
  const failSeriesValues = [2, 2, 2, 1, 1, 2, 2, 2, 2, 2, 2, 3, 4, 6, 6]
  const behindSeriesValues = [9, 9, 10, 11, 14, 19, 24, 22, 16, 12, 11, 12, 14, 16, 17]
  const sp = (vals) =>
    vals.map((v, i) => ({ t: Math.floor((now - (vals.length - 1 - i) * 10 * 60 * 1000) / 1000), v }))
  const failingItemSince1 = new Date(now - 14 * 60 * 1000).toISOString()
  const failingItemSince2 = new Date(now - 38 * 60 * 1000).toISOString()
  const failingItemSince3 = new Date(now - 4 * 60 * 1000).toISOString()
  const furthest = ["spoke-064", "spoke-017", "spoke-102", "spoke-388", "spoke-226"]
    .map((id) => rows.find((r) => r.id === id))
    .filter(Boolean)
  return {
    generated_at: new Date(now).toISOString(),
    range,
    banner: {
      level: failingRows.length > 0 ? "error" : behindRows.length > 0 ? "warn" : "ok",
      title: failingRows.length + " spokes need you",
      detail:
        "4 can't apply changes, 2 are missing a schema migration. " +
        behindRows.length +
        " spokes are behind the 30s target; the other " +
        inSyncCount +
        " are in sync.",
      failing: failingRows.length,
      behind: behindRows.length,
      disconnected: disconnectedRows.length,
      in_sync: inSyncCount,
    },
    tiles: {
      failing: counts.failing,
      failing_since: new Date(now - 38 * 60 * 1000).toISOString(),
      failing_series: sp(failSeriesValues),
      behind: counts.behind,
      behind_series: sp(behindSeriesValues),
      worst_behind_spoke: "spoke-017",
      worst_behind_seconds: 2460,
      lag_target_seconds: 30,
      oldest_unsynced: { seconds: 187200, spoke: "spoke-064", offline: true },
      lag_median_seconds: 0.8,
      lag_p99_seconds: 34,
      changes_waiting: 1_630_000,
      share_to_hub: 0.99,
    },
    lag: {
      history_since: new Date(historySince).toISOString(),
      median,
      p99,
      annotations,
    },
    failing: [
      {
        kind: "apply_failed",
        title: "spoke-102 can't apply 3 changes",
        detail: "duplicate key on customer.email, 10 of 10 retries",
        since: failingItemSince1,
        spokes: ["spoke-102"],
        batch_id: "0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f",
        actions: ["retry", "open", "skip"],
      },
      {
        kind: "schema_behind",
        title: "spoke-441, spoke-442 schema behind",
        detail: "column invoice.tax_code missing, migration v13 not run",
        since: failingItemSince2,
        spokes: ["spoke-441", "spoke-442"],
        actions: ["copy_migration", "open"],
      },
      {
        kind: "apply_failed",
        title: "3 more spokes can't apply changes",
        detail: "same duplicate key on customer.email",
        since: failingItemSince3,
        spokes: ["spoke-207", "spoke-318", "spoke-455"],
        actions: ["show"],
      },
    ],
    failed_batches_truncated: false,
    topology: rows.map((r) => ({ id: r.id, zone: r.zone, lag_seconds: r.lag_seconds, state: r.state })),
    topology_counts: [
      { label: "under 5s", count: under5 },
      { label: "5-30s", count: fiveTo30 },
      { label: "30s-5m", count: thirtyTo5m },
      { label: "failing", count: failingRows.length },
      { label: "disconnected", count: disconnectedRows.length },
    ],
    rates: {
      in_per_second: 361,
      out_per_second: 4770,
      in: inSeries,
      out: outSeries,
      peak_in: 556,
      peak_out: 7120,
      fan_out: 13.2,
      apply_rows_per_second: 8420,
      duplicate_batches: 2031,
      conflicts_resolved: 1284,
    },
    furthest_behind: furthest,
    hub: {
      apply_workers_busy: 14,
      apply_workers_total: 16,
      db_connections: 142,
      db_max_connections: 400,
      disk_used_bytes: null,
      disk_total_bytes: null,
      disk_growth_bytes_per_day: null,
      outbox_bytes: 38_400_000_000,
      outbox_days_kept: 3,
      standby_lag_seconds: null,
      primary: "pg-hub-a",
    },
  }
}

// ---- Performance ----------------------------------------------------------

export function buildPerformance(range = "24h") {
  const now = Date.now()
  const hourColumns = Array.from({ length: 24 }, (_, h) => String(h).padStart(2, "0"))
  const channelProfiles = {
    default: [0.35, 0.25, 0.2, 0.2, 0.25, 0.4, 0.55, 0.72, 0.85, 0.92, 0.95, 0.9, 0.88, 0.92, 0.9, 0.88, 0.85, 0.88, 0.9, 0.94, 0.85, 0.7, 0.55, 0.45],
    priority: [0.5, 0.55, 0.45, 0.35, 0.3, 0.32, 0.4, 0.55, 0.7, 0.82, 0.9, 0.92, 0.9, 0.88, 0.86, 0.84, 0.82, 0.8, 0.84, 0.9, 0.86, 0.78, 0.65, 0.55],
    reference: [0.4, 0.4, 0.35, 0.3, 0.3, 0.35, 0.45, 0.5, 0.6, 0.65, 0.7, 0.72, 0.7, 0.68, 0.68, 0.66, 0.64, 0.65, 0.68, 0.7, 0.62, 0.55, 0.48, 0.4],
    bulk: [0.1, 0.05, 0.04, 0.03, 0.04, 0.1, 0.3, 0.6, 0.85, 0.95, 1, 0.98, 0.9, 0.95, 0.97, 0.92, 0.88, 0.9, 0.95, 1, 0.9, 0.7, 0.4, 0.2],
  }
  const channelScale = { default: 6200, priority: 1800, reference: 900, bulk: 3200 }
  const heatRows = Object.entries(channelProfiles).map(([name, prof]) => {
    const values = prof.map((v) => Math.round(v * channelScale[name]))
    return { name, values, total: values.reduce((a, b) => a + b, 0) }
  })
  const hoursTotal = heatRows.reduce((a, r) => a + r.total, 0)
  const zoneCols = ZONE_LETTERS
  const conflictMatrix = [
    ["customer", [62, 40, 488, 55, 31, 20, 12, 18]],
    ["loyalty_card", [30, 22, 60, 28, 16, 10, 8, 12]],
    ["product_price", [20, 18, 25, 22, 15, 14, 12, 14]],
    ["inventory_movement", [12, 10, 30, 14, 8, 6, 5, 7]],
    ["settings", [10, 8, 14, 12, 9, 8, 9, 10]],
    ["invoice", [6, 4, 9, 5, 3, 2, 2, 3]],
    ["payment", [5, 3, 8, 4, 2, 1, 1, 2]],
  ]
  const conflictRows = conflictMatrix.map(([name, values]) => ({
    name,
    values,
    total: values.reduce((a, b) => a + b, 0),
  }))
  const conflictTotal = conflictRows.reduce((a, r) => a + r.total, 0)
  const tableTotals = [
    ["invoice_line", 38_100_000],
    ["inventory_movement", 21_400_000],
    ["invoice", 9_700_000],
    ["audit_log", 8_800_000],
    ["customer", 4_100_000],
    ["product_price", 2_900_000],
    ["payment", 2_600_000],
    ["loyalty_card", 1_200_000],
    ["session", 900_000],
    ["settings", 100_000],
  ]
  const bucketCounts = [12400, 18900, 5600, 3100, 780, 390, 38]
  const bucketLabels = ["<10ms", "10-50", "50-100", ".1-.5s", ".5-1s", "1-5s", ">5s"]
  return {
    generated_at: new Date(now).toISOString(),
    range,
    latency: {
      p50: [
        { key: "network", label: "network to hub", seconds: 0.12 },
        { key: "hub_queue", label: "queued at hub", seconds: 0.04 },
        { key: "apply", label: "applied at hub", seconds: 0.09 },
        { key: "delivery", label: "delivered to other spokes", seconds: 0.26 },
      ],
      p99: [
        { key: "network", label: "network to hub", seconds: 3.4 },
        { key: "hub_queue", label: "queued at hub", seconds: 21.0 },
        { key: "apply", label: "applied at hub", seconds: 1.2 },
        { key: "delivery", label: "delivered to other spokes", seconds: 6.3 },
      ],
      p50_total_seconds: 0.51,
      p99_total_seconds: 31.9,
      complete: false,
      insight:
        "At p99, 66% of the time is spent waiting in the hub queue while the hub paces spokes. Adding 4 apply workers or raising the pacing limit would cut p99 from 31.9s to about 12s.",
    },
    changes_by_hour: {
      columns: hourColumns,
      rows: heatRows,
      total: hoursTotal,
      insight: "",
    },
    changes_by_table: tableTotals.map(([label, count]) => ({ label, count })),
    conflicts: {
      columns: zoneCols,
      rows: conflictRows,
      total: conflictTotal,
      insight:
        "customer in zone-c causes 38% of all conflicts. Two spokes there edit the same customers; give one of them ownership or split the records by spoke.",
    },
    apply_times: {
      batches: bucketCounts.reduce((a, b) => a + b, 0),
      buckets: bucketLabels.map((label, i) => ({ label, count: bucketCounts[i] })),
      fast_path_share: 0.978,
      fast_path_note: "2.2% fell back to row-by-row, mostly invoice (unique invoice_no)",
    },
    db: {
      source: "pg-hub-a",
      commit_queue_p99_ms: 3.1,
      lock_waits_per_min: 12,
      cache_hit: 0.992,
      statements: [],
    },
    capture: { mean_ms: 0.7, tables: [] },
    network: [
      { spoke: "spoke-017", sent_today_rows: 4_800_000, compression: null, rtt_ms: 38, retry_rate: null, timeouts: 0 },
      { spoke: "spoke-388", sent_today_rows: 2_100_000, compression: null, rtt_ms: 3380, retry_rate: null, timeouts: 31 },
      { spoke: "spoke-149", sent_today_rows: 1_900_000, compression: null, rtt_ms: 22, retry_rate: null, timeouts: 0 },
      { spoke: "spoke-226", sent_today_rows: 1_700_000, compression: null, rtt_ms: 61, retry_rate: null, timeouts: 2 },
      { spoke: "spoke-077", sent_today_rows: 1_600_000, compression: null, rtt_ms: 29, retry_rate: null, timeouts: 0 },
    ],
    capacity: [
      {
        key: "apply_throughput",
        label: "Hub apply throughput",
        value: "9,880 of 14,000 rows/s",
        ratio: 0.71,
        marker: 0.8,
        note: "peak today 71%; add workers before 80%",
        level: "ok",
      },
      {
        key: "disk",
        label: "Hub disk",
        value: "not collected",
        ratio: 0,
        marker: null,
        note: "database disk usage is not collected yet",
        level: "ok",
      },
      {
        key: "spokes",
        label: "Spokes the hub can take",
        value: "~180 more",
        ratio: 0.73,
        marker: 1,
        note: "500 of about 680 at today's change mix",
        level: "ok",
      },
      {
        key: "retention",
        label: "Change log retention",
        value: "oldest spoke at 2d 4h of 7d",
        ratio: 0.31,
        marker: 1,
        note: "spoke-064 needs a full reload in 4d 20h if it stays offline",
        level: "warn",
      },
    ],
  }
}

// ---- Spoke detail ---------------------------------------------------------

export function buildSpokeDetail(id) {
  const now = Date.now()
  const rows = generateSpokes(now)
  const row = rows.find((r) => r.id === id)
  if (!row) return null
  const iso = (deltaSec) => new Date(now - deltaSec * 1000).toISOString()
  const pointSeries = (values, minutesTotal = 1440) =>
    values.map((v, i) => ({
      t: Math.floor((now - (1 - i / (values.length - 1)) * minutesTotal * 60 * 1000) / 1000),
      v: Number(v.toFixed(2)),
    }))
  const sendValues = [0.02, 0.02, 0.03, 0.02, 0.05, 0.04, 0.03, 0.02, 0.02, 0.02, 0.02, 0.02, 0.02, 0.02, 0.02, 0.02, 0.02, 0.03, 0.04, 0.03, 0.02, 0.02, 0.02, 0.02]
  const receiveFailing = [0.01, 0.01, 0.02, 0.01, 0.02, 0.03, 0.02, 0.01, 0.01, 0.01, 0.01, 0.01, 0.01, 0.01, 0.01, 0.01, 0.01, 0.01, 0.01, 0.01, 36, 252, 546, 840]
  const is102 = id === "spoke-102"
  const failing = is102
    ? {
        batch_id: "0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f",
        channel: "default",
        table: "customer",
        summary:
          "A customer edit from the hub can't be applied here: this spoke already has a different customer with the same email. The 2 changes queued behind it wait until it is resolved.",
        error:
          'ERROR:  duplicate key value violates unique constraint "customer_email_key"\n' +
          "DETAIL: Key (email)=(dewi.s@mail.id) already exists.\n" +
          "CONTEXT: apply public.customer, commit 51,902, row 3 of 3, 10 of 10 retries",
        attempts: 10,
        max_attempts: 10,
        queued_behind: 2,
        same_error_spokes: 3,
        compare: [
          { column: "id", incoming: "7f3a9e10…c21", local: "", local_known: false, differs: false },
          { column: "email", incoming: "dewi.s@mail.id", local: "", local_known: false, differs: false },
          { column: "name", incoming: "Dewi Santoso", local: "", local_known: false, differs: false },
          { column: "updated_at", incoming: "09:12:40.118", local: "", local_known: false, differs: false },
        ],
        since: iso(14 * 60),
      }
    : null
  const lagValuesFor = (base) => {
    const s = row.lag_series.map((p) => p.v)
    if (s.length >= 24) return s.slice(-24)
    const arr = []
    for (let i = 0; i < 24; i++) arr.push(base * (0.7 + 0.3 * (i / 23)))
    return arr
  }
  const sendVals = is102 ? sendValues : lagValuesFor(Math.max(row.lag_seconds, 0.02) * 0.6)
  const recvVals = is102 ? receiveFailing : lagValuesFor(Math.max(row.lag_seconds, 0.02) * 0.4)
  const queues =
    row.state === "failing"
      ? [
          { channel: "default", direction: "both", behind: 3, state: "blocked" },
          { channel: "priority", direction: "to hub", behind: 0, state: "ok" },
          { channel: "reference", direction: "from hub", behind: 0, state: "ok" },
          { channel: "bulk", direction: "to hub", behind: 0, state: "idle" },
        ]
      : [
          { channel: "default", direction: "both", behind: row.waiting_to_hub !== null && row.waiting_to_hub > 0 ? Math.min(row.waiting_to_hub, 10) : 0, state: row.state === "disconnected" ? "idle" : "ok" },
          { channel: "priority", direction: "to hub", behind: 0, state: "ok" },
          { channel: "reference", direction: "from hub", behind: 0, state: "ok" },
          { channel: "bulk", direction: "to hub", behind: 0, state: "idle" },
        ]
  const events = is102
    ? [
        { t: new Date(now - 2 * 60 * 1000).toISOString(), level: "err", message: "default queue blocked after 10 of 10 retries" },
        { t: new Date(now - 14 * 60 * 1000).toISOString(), level: "err", message: "apply failed public.customer: duplicate key customer_email_key" },
        { t: new Date(now - 60 * 60 * 1000).toISOString(), level: "inf", message: "config v42 installed, capture on public.audit_log updated" },
        { t: new Date(now - 31 * 3600 * 1000).toISOString(), level: "inf", message: "31,240 changes sent in 1 transaction, applied at hub in 2.6s" },
      ]
    : [
        { t: new Date(now - 20 * 60 * 1000).toISOString(), level: "inf", message: "config v42 installed, capture on public.audit_log updated" },
        { t: new Date(now - 3 * 3600 * 1000).toISOString(), level: "inf", message: "hello accepted, schema v13 matches hub" },
      ]
  let h = 7
  for (let k = 0; k < id.length; k++) h = (h * 31 + id.charCodeAt(k)) % 9973
  const reported =
    row.waiting_to_hub !== null &&
    row.state !== "disconnected" &&
    row.state !== "needs_load" &&
    row.state !== "disabled"
  const telemetryAt = reported ? iso(is102 ? 3 * 60 : 20 + (h % 120)) : null
  const rttMs = reported ? (is102 ? 38 : 18 + (h % 70)) : null
  const retries = reported ? (is102 ? 9 : h % 4) : null
  const timeouts = reported ? (is102 ? 0 : h % 13 === 0 ? 1 : 0) : null
  const changesSent = reported ? (is102 ? 41000 : Math.max(1, (h * 37) % 50000)) : null
  const attemptsTotal = reported ? (is102 ? 200 : 60 + (h % 140)) : null
  const retriesTotal = reported ? (is102 ? 9 : h % 4) : null
  const retryRate = reported && attemptsTotal > 0 ? Number((retriesTotal / attemptsTotal).toFixed(4)) : null
  const pushMeanMs = reported ? (is102 ? 182 : 42 + (h % 35)) : null
  const pullMeanMs = reported ? (is102 ? 51 : 12 + (h % 18)) : null
  const applyMeanMs = reported ? (is102 ? 96 : 8 + (h % 22)) : null
  const pacedSeconds = reported ? (is102 ? 14 : row.state === "paced" ? 12.5 : 0) : null
  const pushError = is102
    ? {
        at: iso(9 * 60),
        code: "apply_failed",
        message: "apply: postgres 23514 constraint customer_email_key",
        channel: "default",
      }
    : null
  const reportedAgent = {
    uptime_seconds: is102 ? 41 * 86400 + 3 * 3600 : 3600 * (12 + (h % 60)),
    disk_free_bytes: is102 ? 71_000_000_000 : (60 + (h % 40)) * 1_000_000_000,
    disk_total_bytes: 120_000_000_000,
    outbox_rows: is102 ? 1204 : 500 + (h % 1500),
    outbox_days_kept: 4,
    capture_mean_ms: is102 ? 0.3 : Number((0.2 + (h % 10) / 10).toFixed(1)),
    memory_bytes: is102 ? 84_000_000 : (64 + (h % 128)) * 1024 * 1024,
    compression: "zstd",
    oldest_open_txn_seconds: is102 ? 2 : Number(((h % 50) / 10).toFixed(1)),
    goroutines: is102 ? 42 : 20 + (h % 50),
    db_bytes: is102 ? 3_200_000_000 : (500 + (h % 500)) * 1_000_000,
  }
  const emptyAgent = {
    uptime_seconds: null,
    disk_free_bytes: null,
    disk_total_bytes: null,
    outbox_rows: null,
    outbox_days_kept: null,
    capture_mean_ms: null,
    memory_bytes: null,
    compression: "",
    oldest_open_txn_seconds: null,
    goroutines: null,
    db_bytes: null,
  }
  return {
    row,
    lag_since: is102 ? iso(14 * 60) : iso(3 * 3600),
    lag_trend: is102 ? "rising" : row.state === "in_sync" ? "flat" : "rising",
    rtt_ms: rttMs,
    clock_offset_seconds: is102 ? 0.2 : 0.1,
    clock_limit_seconds: 2,
    changes_sent_today: changesSent,
    changes_received_today: is102 ? 513000 : Math.max(row.waiting_to_spoke, 50) * 12,
    retries,
    timeouts,
    telemetry_at: telemetryAt,
    push_mean_ms: pushMeanMs,
    pull_mean_ms: pullMeanMs,
    apply_mean_ms: applyMeanMs,
    retry_rate: retryRate,
    paced_seconds: pacedSeconds,
    push_error: pushError,
    failing,
    agent: reported ? reportedAgent : emptyAgent,
    lag_send: pointSeries(sendVals),
    lag_receive: pointSeries(recvVals),
    queues,
    queue_note: is102 ? "only the default queue is stuck; other data keeps flowing" : "all queues flowing",
    events,
    token: { previous_valid_until: null, grace_seconds: 86400 },
  }
}

// ---- Errors and conflicts -------------------------------------------------

export function buildErrors() {
  const now = Date.now()
  const iso = (deltaSec) => new Date(now - deltaSec * 1000).toISOString()
  return {
    groups: [
      {
        kind: "apply_failed",
        title: "can't apply changes on customer",
        detail: "duplicate key on customer.email",
        channel: "default",
        table: "customer",
        spokes: ["spoke-102", "spoke-207", "spoke-318", "spoke-455"],
        batches: [
          "0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f",
          "0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e600",
          "0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e601",
          "0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e602",
        ],
        first: iso(38 * 60),
        last: iso(4 * 60),
        count: 4,
      },
      {
        kind: "push_rejected",
        title: "hub rejected push (apply_failed)",
        detail: "apply: postgres 23514 constraint customer_email_key",
        channel: "default",
        table: "",
        spokes: ["spoke-102"],
        batches: [],
        first: iso(9 * 60),
        last: iso(9 * 60),
        count: 1,
      },
      {
        kind: "schema_behind",
        title: "invoice.tax_code missing",
        detail: "migration v13 not run",
        channel: "default",
        table: "invoice",
        spokes: ["spoke-441", "spoke-442"],
        batches: [],
        first: iso(38 * 60),
        last: iso(10 * 60),
        count: 2,
      },
      {
        kind: "offline",
        title: "spoke-064 disconnected",
        detail: "no hello for 2d 4h; 41,200 changes waiting to hub",
        channel: "",
        table: "",
        spokes: ["spoke-064"],
        batches: [],
        first: iso(2 * 86400),
        last: iso(2 * 86400),
        count: 1,
      },
    ],
    dead_letters: [
      {
        id: 101,
        at: iso(2 * 3600),
        batch_id: "0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f",
        commit_no: 51902,
        error: 'duplicate key value violates unique constraint "customer_email_key"',
        rows: 3,
      },
      {
        id: 100,
        at: iso(26 * 3600),
        batch_id: "0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4dd00",
        commit_no: 49871,
        error: "schema mismatch: column invoice.tax_code missing on spoke",
        rows: 12,
      },
    ],
    failed_batches_truncated: false,
  }
}

function conflictTables() {
  return ["customer", "loyalty_card", "product_price", "inventory_movement", "settings", "invoice", "payment"]
}

export function buildConflicts({ table = "", origin = "", limit = 50, before = 0 } = {}) {
  const tables = conflictTables()
  const origins = ["spoke-213", "spoke-017", "spoke-102", "spoke-388", "spoke-149", "spoke-226"]
  const now = Date.now()
  const allTableRows = []
  for (let i = 0; i < 1284; i++) {
    const id = 52000 - i
    const name = tables[i % tables.length]
    const originSpoke = origins[i % origins.length]
    if (table && name !== table) continue
    if (origin && originSpoke !== origin) continue
    if (before && id >= before) continue
    allTableRows.push({
      id,
      at: new Date(now - i * 3 * 60 * 1000).toISOString(),
      table: name,
      pk: name === "product_price" ? { sku: "SKU-" + (1000 + (i % 90)), spoke: originSpoke } : { id: String(100000 + i) },
      origin: originSpoke,
      decision: i % 3 === 0 ? "local_won" : "incoming_won",
      fields: [
        {
          column: name === "product_price" ? "price" : "name",
          incoming: name === "product_price" ? String(15000 + (i % 50) * 100) : "Dewi Santoso",
          local: name === "product_price" ? String(14000 + (i % 50) * 100) : "Dewi S.",
          local_known: true,
          differs: true,
        },
        {
          column: "updated_at",
          incoming: "09:12:40.118",
          local: "09:10:02.551",
          local_known: true,
          differs: true,
        },
      ],
    })
  }
  const lim = Math.min(Math.max(Number(limit) || 50, 1), 200)
  const rows = allTableRows.slice(0, lim)
  const next = allTableRows.length > lim ? rows[rows.length - 1].id : 0
  return { total_in_range: allTableRows.length, rows, next_before: next }
}

// ---- Fixtures for schema tests -------------------------------------------

export function schemaFixtures() {
  const overview = buildOverview("24h")
  delete overview._byId
  return {
    me: buildMe(),
    overview,
    performance: buildPerformance("24h"),
    spokesPage: buildSpokesPage({ filter: "all", limit: 10 }),
    spokeDetail: buildSpokeDetail("spoke-102"),
    errors: buildErrors(),
    conflicts: buildConflicts({ limit: 10 }),
    configState: buildConfigState(baseConfig, 42),
    planResult: (() => {
      const r = planConfig(draftConfig(), baseConfig, 42)
      delete r._version
      return r
    })(),
    newSpokeResult: {
      id: "spoke-501",
      token: "hs_9f2c000000000000000000000000a41b",
      install: buildInstallSnippets("spoke-501", "hs_9f2c000000000000000000000000a41b", "https://hub.example.com", "0.4.0"),
      checklist: [
        "waiting for agent to connect",
        "schema matches hub (v13)",
        "initial copy from hub",
        "live changes flowing both ways",
      ],
    },
    rotateResult: { token: "hs_newtoken00000000000000000000cafe", previous_valid_until: new Date(Date.now() + 86400_000).toISOString() },
    settingsView: buildSettings(42),
    errorBody: { error: { code: "unauthorized", message: "wrong username or password" } },
  }
}

export function buildInstallSnippets(nodeId, token, hubURL, version) {
  return {
    docker: [
      "docker run -d --name hubsync-agent \\",
      "  --restart unless-stopped \\",
      "  -e HUBSYNC_NODE_ID=" + nodeId + " \\",
      "  -e HUBSYNC_HUB_URL=" + hubURL + " \\",
      "  -e HUBSYNC_TOKEN=" + token + " \\",
      "  -e HUBSYNC_DATABASE_URL=postgres://… \\",
      "  hubsync/agent:" + version,
    ].join("\n"),
    systemd: [
      "cat >/etc/hubsync/agent.env <<'EOF'",
      "HUBSYNC_NODE_ID=" + nodeId,
      "HUBSYNC_HUB_URL=" + hubURL,
      "HUBSYNC_TOKEN=" + token,
      "HUBSYNC_DATABASE_URL=postgres://…",
      "EOF",
      "systemctl enable --now hubsync-agent",
    ].join("\n"),
    windows: [
      "$env:HUBSYNC_NODE_ID = \"" + nodeId + "\"",
      "$env:HUBSYNC_HUB_URL = \"" + hubURL + "\"",
      "$env:HUBSYNC_TOKEN = \"" + token + "\"",
      "$env:HUBSYNC_DATABASE_URL = \"postgres://…\"",
      "hubsync-agent.exe",
    ].join("\n"),
  }
}
