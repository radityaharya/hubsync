import { describe, expect, it } from "vitest"
import { schemaFixtures } from "../../mock/data.mjs"
import { annotateYaml, previewChecks, previewPlan, workerSlots, yamlText, type EditorConfig } from "./yaml"
import type { ConfigState } from "@/api/schema"

function designConfigs() {
  const state = schemaFixtures().configState as ConfigState
  const base: EditorConfig = {
    channels: state.channels,
    tables: state.tables,
    routes: state.routes,
  }
  const draft: EditorConfig = JSON.parse(JSON.stringify(base)) as EditorConfig
  const movement = draft.tables.find((t) => t.name === "inventory_movement")
  if (!movement) throw new Error("fixture missing inventory_movement")
  movement.capture = "statement"
  const bulk = draft.channels.find((c) => c.name === "bulk")
  if (!bulk) throw new Error("fixture missing bulk")
  bulk.max_rows = 50000
  return { base, draft }
}

const DESIGN_DRAFT_YAML = `# sync.yaml, applied with hubsync admin apply
version: 1
channels:
  priority: { priority: 10, batch: 5000, workers: 2 }
  default: { priority: 20, batch: 20000, workers: 8 }
  reference: { priority: 30, batch: 20000, workers: 1 }
  bulk: { priority: 90, batch: 50000, workers: 0 }
tables:
  customer: { channel: default, capture: row }
  loyalty_card: { channel: default, capture: row }
  invoice: { channel: default, capture: row }
  invoice_line: { channel: default, capture: row }
  payment: { channel: default, capture: row }
  session: { channel: priority, capture: row }
  inventory_movement: { channel: bulk, capture: statement }
  product_price: { channel: reference, capture: row }
  audit_log: { channel: bulk, capture: row }
routes:
  - tables: [product_price]
    from: hub
    to: spokes
    filter: "row.spoke_id = :target"
  - tables: [invoice, invoice_line, payment, session, inventory_movement, audit_log]
    from: spokes
    to: hub
  - tables: [customer, loyalty_card]
    from: everyone
    to: everyone
    last_write_wins: true`

describe("sync.yaml builder (design ConfigV2 logic)", () => {
  it("produces the design's generated YAML for the design sample state", () => {
    const { draft } = designConfigs()
    expect(yamlText(draft)).toBe(DESIGN_DRAFT_YAML)
  })

  it("marks exactly the two changed lines (bulk 7 and inventory_movement 15)", () => {
    const { base, draft } = designConfigs()
    const annotated = annotateYaml(draft, base)
    expect(annotated.changed).toBe(2)
    expect(annotated.lines).toHaveLength(29)
    const added = annotated.lines.filter((l) => l.cls === "add").map((l) => l.n)
    expect(added).toEqual([7, 15])
    expect(annotated.lines.find((l) => l.n === 7)?.k).toBe("  bulk")
    expect(annotated.lines.find((l) => l.n === 7)?.v).toBe(
      " { priority: 90, batch: 50000, workers: 0 }",
    )
    expect(annotated.lines.find((l) => l.n === 1)?.kc).toBe("c")
  })

  it("comments out tables that are not synced", () => {
    const { base } = designConfigs()
    const draft = JSON.parse(JSON.stringify(base)) as EditorConfig
    const audit = draft.tables.find((t) => t.name === "audit_log")
    if (!audit) throw new Error("missing audit_log")
    audit.sync = false
    expect(yamlText(draft)).toContain("  # audit_log: not synced")
  })

  it("previews the design's two plan changes and four passing checks", () => {
    const { base, draft } = designConfigs()
    const plan = previewPlan(draft, base)
    expect(plan.map((p) => p.text)).toEqual([
      "inventory_movement capture changes to per statement; triggers are reinstalled on 500 spokes.",
      "bulk batch size 20,000 to 50,000 rows.",
    ])
    const checks = previewChecks(draft)
    expect(checks.map((c) => c.text)).toEqual([
      "Reserved workers fit the hub: 11 of 16.",
      "Related tables share a channel.",
      "Per statement capture needs a fixed primary key: inventory_movement ok.",
      "Every table has a primary key.",
    ])
    expect(checks.every((c) => c.severity === "pass")).toBe(true)
  })

  it("previews worker overcommit, channel mismatches and routes without lww", () => {
    const { base } = designConfigs()
    const draft = JSON.parse(JSON.stringify(base)) as EditorConfig
    const priority = draft.channels.find((c) => c.name === "priority")
    if (!priority) throw new Error("missing priority")
    priority.reserved_workers = 10
    const invoice = draft.tables.find((t) => t.name === "invoice")
    if (!invoice) throw new Error("missing invoice")
    invoice.channel = "priority"
    const route = draft.routes[1]
    route.from = "everyone"
    route.to = "everyone"
    route.lww = false
    const checks = previewChecks(draft)
    expect(checks.some((c) => c.severity === "error" && c.text.includes("exceed the hub's 16"))).toBe(true)
    expect(checks.some((c) => c.severity === "error" && c.text.includes("invoice_line references invoice"))).toBe(true)
    expect(checks.some((c) => c.severity === "warning" && c.text.includes("without last write wins"))).toBe(true)
  })

  it("returns 16 worker slots with overflow red", () => {
    const { base } = designConfigs()
    const draft = JSON.parse(JSON.stringify(base)) as EditorConfig
    const slots = workerSlots(draft)
    expect(slots).toHaveLength(16)
    expect(slots.filter((s) => s.bg === "#2C5244")).toHaveLength(11)
    const overflow = workerSlots({ ...draft, channels: draft.channels.map((c) => (c.name === "bulk" ? { ...c, reserved_workers: 10 } : c)) })
    expect(overflow.some((s) => s.bg === "#FF6B6B")).toBe(true)
  })
})
