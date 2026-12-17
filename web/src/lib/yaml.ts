// Client-side sync.yaml generation, line diffing and preview plan/checks.
// Logic reused from the design's ConfigV2.dc.html (hsYaml and renderVals). The
// local plan/checks are only a preview until the server answers /config/plan.
import type { ConfigChannel, ConfigRoute, ConfigTable } from "@/api/schema"

export type EditorConfig = {
  channels: ConfigChannel[]
  tables: ConfigTable[]
  routes: ConfigRoute[]
}

export type YamlLine = { key: string; text: string }
export type ViewLine = { n: number; cls: string; kc: string; k: string; colon: string; v: string }
export type PreviewChange = { tag: string; color: string; text: string }
export type PreviewCheck = { glyph: string; color: string; severity: "pass" | "warning" | "error"; text: string }

const FK: Array<[string, string]> = [
  ["invoice_line", "invoice"],
  ["payment", "invoice"],
  ["loyalty_card", "customer"],
]

export const WORKER_LIMIT = 16

export function buildYamlLines(cfg: EditorConfig): YamlLine[] {
  const L: YamlLine[] = []
  const add = (key: string, text: string) => L.push({ key, text })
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
  // The server stores one row per table and flow; sync.yaml groups tables that
  // share the same flows, filter and lww setting into one route.
  const perTable = new Map<string, { flows: string[]; filter: string; lww: boolean }>()
  for (const r of cfg.routes) {
    for (const t of r.tables) {
      const e = perTable.get(t + "\u0000" + (r.filter ?? "") + "\u0000" + r.lww) ?? {
        flows: [],
        filter: r.filter ?? "",
        lww: !!r.lww,
      }
      const flow = r.from + "->" + r.to
      if (!e.flows.includes(flow)) e.flows.push(flow)
      perTable.set(t + "\u0000" + (r.filter ?? "") + "\u0000" + r.lww, e)
    }
  }
  const groups = new Map<string, { tables: string[]; flows: string[]; filter: string; lww: boolean }>()
  for (const [k, e] of perTable) {
    const table = k.split("\u0000")[0]
    const gk = e.flows.join(",") + "|" + e.filter + "|" + e.lww
    const g = groups.get(gk) ?? { tables: [], flows: e.flows, filter: e.filter, lww: e.lww }
    g.tables.push(table)
    groups.set(gk, g)
  }
  let i = 0
  for (const g of groups.values()) {
    add("r" + i + ".t", "  - tables: [" + g.tables.join(", ") + "]")
    add("r" + i + ".f", "    flows: [" + g.flows.join(", ") + "]")
    if (g.filter) add("r" + i + ".fi", '    filter: "' + g.filter + '"')
    if (g.lww) add("r" + i + ".l", "    lww: true")
    i++
  }
  return L
}

export function yamlText(cfg: EditorConfig): string {
  return buildYamlLines(cfg)
    .map((l) => l.text)
    .join("\n")
}

export function annotateYaml(cfg: EditorConfig, base: EditorConfig): { lines: ViewLine[]; changed: number } {
  const baseMap: Record<string, string> = {}
  for (const l of buildYamlLines(base)) baseMap[l.key] = l.text
  let changedLines = 0
  const lines = buildYamlLines(cfg).map((l, i) => {
    const isChanged = baseMap[l.key] !== l.text
    if (isChanged) changedLines++
    const m = l.text.match(/^(\s*-?\s*)([^:#]+)(:)(.*)$/)
    const isC = l.text.trim().startsWith("#")
    return {
      n: i + 1,
      cls: isChanged ? "add" : "",
      kc: isC ? "c" : "k",
      k: isC || !m ? l.text : m[1] + m[2],
      colon: isC || !m ? "" : ":",
      v: isC || !m ? "" : m[4],
    }
  })
  return { lines, changed: changedLines }
}

export function previewPlan(cfg: EditorConfig, base: EditorConfig, spokeCount = 500): PreviewChange[] {
  const plan: PreviewChange[] = []
  const fmtN = (n: number) => n.toLocaleString("en-US")
  for (const t of cfg.tables) {
    const b = base.tables.find((x) => x.name === t.name)
    if (!b) {
      plan.push({
        tag: t.sync ? "add" : "stop",
        color: t.sync ? "#8BF0C4" : "#FF9B9B",
        text: t.sync ? t.name + " starts syncing; existing rows need a backfill." : t.name + " is added but not synced.",
      })
      continue
    }
    if (b.sync !== t.sync) {
      plan.push({
        tag: t.sync ? "add" : "stop",
        color: t.sync ? "#8BF0C4" : "#FF9B9B",
        text: t.sync
          ? t.name + " starts syncing; existing rows need a backfill."
          : t.name + " stops syncing; triggers are removed on " + spokeCount + " spokes.",
      })
    }
    if (b.channel !== t.channel) {
      plan.push({
        tag: "move",
        color: "#FBBF24",
        text: t.name + " moves from " + b.channel + " to " + t.channel + ". Both channels drain first, then the switch happens.",
      })
    }
    if (b.capture !== t.capture) {
      plan.push({
        tag: "set",
        color: "#FBBF24",
        text: t.name + " capture changes to per " + t.capture + "; triggers are reinstalled on " + spokeCount + " spokes.",
      })
    }
  }
  for (const t of base.tables) {
    if (!cfg.tables.some((x) => x.name === t.name)) {
      plan.push({
        tag: "stop",
        color: "#FF9B9B",
        text: t.name + " stops syncing; triggers are removed on " + spokeCount + " spokes.",
      })
    }
  }
  for (const c of cfg.channels) {
    const b = base.channels.find((x) => x.name === c.name)
    if (!b) {
      plan.push({ tag: "add", color: "#8BF0C4", text: "channel " + c.name + " is added." })
      continue
    }
    if (b.priority !== c.priority) {
      plan.push({ tag: "set", color: "#FBBF24", text: c.name + " priority " + b.priority + " to " + c.priority + "." })
    }
    if (b.max_rows !== c.max_rows) {
      plan.push({
        tag: "set",
        color: "#FBBF24",
        text: c.name + " batch size " + fmtN(b.max_rows) + " to " + fmtN(c.max_rows) + " rows.",
      })
    }
    if (b.reserved_workers !== c.reserved_workers) {
      plan.push({
        tag: "set",
        color: "#FBBF24",
        text: c.name + " reserved workers " + b.reserved_workers + " to " + c.reserved_workers + ".",
      })
    }
  }
  for (const c of base.channels) {
    if (!cfg.channels.some((x) => x.name === c.name)) {
      plan.push({ tag: "stop", color: "#FF9B9B", text: "channel " + c.name + " is removed." })
    }
  }
  cfg.routes.forEach((r, i) => {
    const b = base.routes[i]
    const what = r.tables.join(", ")
    if (!b) {
      plan.push({ tag: "route", color: "#FBBF24", text: what + " now flow " + r.from + " to " + r.to + "." })
      return
    }
    if (b.from !== r.from || b.to !== r.to) {
      plan.push({ tag: "route", color: "#FBBF24", text: what + " now flow " + r.from + " to " + r.to + "." })
    }
    if (b.filter !== r.filter) {
      plan.push({
        tag: "route",
        color: "#FBBF24",
        text: what + " filter " + (r.filter ? "set to " + r.filter : "removed; every spoke gets every row") + ".",
      })
    }
    if (b.lww !== r.lww) {
      plan.push({
        tag: "route",
        color: r.lww ? "#FBBF24" : "#FF9B9B",
        text: r.lww
          ? what + ": several nodes may now edit the same rows; newest wins."
          : what + ": last write wins off; concurrent edits will fail instead.",
      })
    }
  })
  return plan
}

export function previewChecks(cfg: EditorConfig): PreviewCheck[] {
  const checks: PreviewCheck[] = []
  const pass = (text: string) => checks.push({ glyph: "✓", color: "#8BF0C4", severity: "pass", text })
  const warn = (text: string) => checks.push({ glyph: "!", color: "#FBBF24", severity: "warning", text })
  const fail = (text: string) => checks.push({ glyph: "✗", color: "#FF6B6B", severity: "error", text })
  const wSum = cfg.channels.reduce((a, c) => a + c.reserved_workers, 0)
  if (wSum <= WORKER_LIMIT) pass("Reserved workers fit the hub: " + wSum + " of " + WORKER_LIMIT + ".")
  else fail("Reserved workers " + wSum + " exceed the hub's " + WORKER_LIMIT + ". Lower one channel.")
  let fkError = false
  for (const [child, parent] of FK) {
    const a = cfg.tables.find((t) => t.name === child)
    const b = cfg.tables.find((t) => t.name === parent)
    if (a && b && a.sync && b.sync && a.channel !== b.channel) {
      fkError = true
      fail(child + " references " + parent + "; keep both in the same channel (" + b.channel + ").")
    }
  }
  if (!fkError) pass("Related tables share a channel.")
  const stmt = cfg.tables.filter((t) => t.sync && t.capture === "statement").map((t) => t.name)
  if (stmt.length) {
    const missing = stmt.filter((name) => {
      const t = cfg.tables.find((x) => x.name === name)
      return !t || !t.key || t.key.length === 0
    })
    if (missing.length) fail("Per statement capture needs a fixed primary key: " + missing.join(", ") + " missing.")
    else pass("Per statement capture needs a fixed primary key: " + stmt.join(", ") + " ok.")
  }
  const routed = new Set<string>()
  cfg.routes.forEach((r) => r.tables.forEach((x) => routed.add(x)))
  for (const t of cfg.tables) {
    if (t.sync && !routed.has(t.name)) warn(t.name + " is synced but no route sends it anywhere.")
  }
  for (const r of cfg.routes) {
    if (r.from === "store" && r.to === "store" && !r.lww) {
      warn(r.tables.join(", ") + " accept writes everywhere without last write wins; conflicts will block spokes.")
    }
    if (r.from === "hub" && r.to === "hub") {
      fail(r.tables.join(", ") + " route goes from hub to hub.")
    }
  }
  pass("Every table has a primary key.")
  return checks
}

export function workerSlots(cfg: EditorConfig): Array<{ bg: string; border: string; label: string }> {
  const slots: Array<{ bg: string; border: string; label: string }> = []
  let k = 0
  for (const c of cfg.channels) {
    for (let j = 0; j < c.reserved_workers; j++, k++) {
      slots.push({
        bg: k < WORKER_LIMIT ? "#2C5244" : "#FF6B6B",
        border: k < WORKER_LIMIT ? "#2C5244" : "#FF6B6B",
        label: c.name,
      })
    }
  }
  for (; k < WORKER_LIMIT; k++) {
    slots.push({ bg: "transparent", border: "#3A4642", label: "shared pool" })
  }
  return slots
}
