import { describe, expect, it } from "vitest"
import { fireEvent, screen, waitFor, within } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { schemaFixtures } from "../../../mock/data.mjs"
import { MeSchema, PlanResultSchema } from "@/api/schema"
import { renderApp } from "@/test/app"
import { errorResponse, installFetch, jsonResponse, requestBody } from "@/test/http"

function parseConfigFixtures() {
  const raw = schemaFixtures()
  const me = MeSchema.parse(raw.me)
  const plan = PlanResultSchema.parse(raw.planResult)
  const configState = raw.configState as Record<string, unknown>
  return { me, raw, plan, configState }
}

describe("config editor", () => {
  it(
    "rewrites the design YAML live, renders the server plan/checks and confirms risky apply",
    { timeout: 20000 },
    async () => {
    const user = userEvent.setup()
    const { raw, plan, configState } = parseConfigFixtures()
    let applied = false
    const planBodies: Record<string, unknown>[] = []
    const applyBodies: Record<string, unknown>[] = []

    const serverPlan = JSON.parse(JSON.stringify(plan)) as Record<string, unknown>
    serverPlan.changes = (plan.changes ?? []).map((c) => ({ ...c, text: `SERVER: ${c.text}` }))
    serverPlan.checks = (plan.checks ?? []).map((c) => ({ ...c, text: `SERVER: ${c.text}` }))
    serverPlan.needs_confirm = false
    serverPlan.applied = false
    serverPlan.new_version = 0

    installFetch((url, init) => {
      if (url.pathname === "/console/api/me") return jsonResponse(raw.me)
      if (url.pathname === "/console/api/config") {
        const state = JSON.parse(JSON.stringify(configState)) as Record<string, unknown>
        if (applied) state.version = 43
        return jsonResponse(state)
      }
      if (url.pathname === "/console/api/config/plan" && init?.method === "POST") {
        planBodies.push(requestBody(init))
        return jsonResponse(serverPlan)
      }
      if (url.pathname === "/console/api/config/apply" && init?.method === "POST") {
        const body = requestBody(init)
        applyBodies.push(body)
        if (body.confirm !== true) {
          return jsonResponse({ ...serverPlan, needs_confirm: true, applied: false, new_version: 0 })
        }
        applied = true
        return jsonResponse({ ...serverPlan, needs_confirm: false, applied: true, new_version: 43 })
      }
      if (url.pathname === "/console/api/overview") {
        return jsonResponse(JSON.parse(JSON.stringify(raw.overview)))
      }
      return errorResponse(404, "not_found", `unhandled ${url.pathname}`)
    })

    renderApp("/console/config")
    expect(await screen.findByRole("heading", { name: "Config" })).toBeInTheDocument()
    expect(screen.getByTestId("draft-badge")).toHaveTextContent("no changes from v42")
    expect(screen.getByRole("button", { name: "Apply as v43" })).toBeDisabled()
    const preview = screen.getByTestId("yaml-preview")
    expect(preview.textContent).toContain("bulk: { priority: 90, batch: 20000, workers: 0 }")
    expect(preview.textContent).toContain("inventory_movement: { channel: bulk, capture: row }")

    const captureGroup = screen.getByRole("group", { name: "Capture mode for inventory_movement" })
    await user.click(within(captureGroup).getByRole("button", { name: "statement" }))
    await waitFor(() =>
      expect(screen.getByTestId("yaml-preview").textContent).toContain(
        "inventory_movement: { channel: bulk, capture: statement }",
      ),
    )
    expect(screen.getByTestId("draft-badge")).toHaveTextContent("draft, 1 change from v42")

    await user.click(screen.getByRole("tab", { name: /channels/ }))
    const batchInput = screen.getByLabelText("Batch size for bulk")
    fireEvent.change(batchInput, { target: { value: "50000" } })

    await waitFor(() =>
      expect(screen.getByTestId("yaml-preview").textContent).toContain(
        "bulk: { priority: 90, batch: 50000, workers: 0 }",
      ),
    )
    expect(screen.getByTestId("draft-badge")).toHaveTextContent("draft, 2 changes from v42")
    expect(screen.getByText("2 lines changed")).toBeInTheDocument()

    const added = preview.querySelectorAll(".ln.add")
    expect(added).toHaveLength(2)
    expect(added[0]?.querySelector(".n")?.textContent).toBe("7")
    expect(added[1]?.querySelector(".n")?.textContent).toBe("15")

    expect(await screen.findByText(/SERVER: inventory_movement capture changes to per statement/, {}, { timeout: 4000 })).toBeInTheDocument()
    expect(screen.getByText(/SERVER: bulk batch size 20,000 to 50,000 rows/)).toBeInTheDocument()
    expect(screen.getByText(/SERVER: Reserved workers fit the hub: 11 of 16/)).toBeInTheDocument()
    expect(screen.getByTestId("draft-badge")).toHaveTextContent("draft, 2 changes from v42")

    expect(planBodies).toHaveLength(1)
    expect(String(planBodies[0]?.yaml)).toContain("batch: 50000")
    expect(planBodies[0]?.confirm).toBe(false)

    await user.click(screen.getByRole("button", { name: "Apply as v43" }))
    const dialog = await screen.findByRole("alertdialog")
    expect(within(dialog).getByText("Apply config as v43?")).toBeInTheDocument()
    expect(within(dialog).getByText(/SERVER: bulk batch size/)).toBeInTheDocument()
    await user.click(within(dialog).getByRole("button", { name: "Apply as v43" }))

    const appliedMessages = await screen.findAllByText(/Applied v43\. Spokes pick it up on their next check-in\./, {}, { timeout: 4000 })
    expect(appliedMessages.length).toBeGreaterThan(0)
    expect(applyBodies).toHaveLength(2)
    expect(applyBodies[0]?.confirm).toBe(false)
    expect(applyBodies[1]?.confirm).toBe(true)
    expect(String(applyBodies[1]?.yaml)).toContain("inventory_movement: { channel: bulk, capture: statement }")
    },
  )

  it(
    "lists D-035 eligibility warnings as amber checks and shows a three-column key in full",
    { timeout: 20000 },
    async () => {
    const user = userEvent.setup()
    const { raw, configState } = parseConfigFixtures()
    const state = JSON.parse(JSON.stringify(configState)) as Record<string, unknown>
    const tables = state.tables as Record<string, unknown>[]
    tables.push({
      name: "tenant_order_line",
      channel: "default",
      capture: "row",
      key: ["tenant_id", "order_id", "line_no"],
      sync: true,
    })

    const serverPlan = PlanResultSchema.parse({
      valid: true,
      error: "",
      changes: [],
      checks: [
        { severity: "pass", code: "reserved_workers_ok", table: "", text: "Reserved workers fit the hub: 11 of 16" },
        {
          severity: "error",
          code: "fk_cross_channel",
          table: "public.invoice_line",
          text: "foreign key crosses channels",
        },
        {
          severity: "warning",
          code: "table_unlogged",
          table: "public.audit_log",
          text: "UNLOGGED table: crash recovery empties it on that node while its hs_outbox rows survive; fix: ALTER TABLE public.audit_log SET LOGGED",
        },
        {
          severity: "warning",
          code: "pk_type_not_canonical",
          table: "public.session",
          text: "primary-key column at (timestamp with time zone) has a text form that differs between nodes; fix: add a surrogate key",
        },
      ],
      blocked: true,
      needs_confirm: false,
      backfills: [],
      hash: "hash",
      new_version: 0,
      applied: false,
    })

    installFetch((url, init) => {
      if (url.pathname === "/console/api/me") return jsonResponse(raw.me)
      if (url.pathname === "/console/api/config") return jsonResponse(state)
      if (url.pathname === "/console/api/config/plan" && init?.method === "POST") return jsonResponse(serverPlan)
      if (url.pathname === "/console/api/overview") return jsonResponse(JSON.parse(JSON.stringify(raw.overview)))
      return errorResponse(404, "not_found", `unhandled ${url.pathname}`)
    })

    renderApp("/console/config")
    expect(await screen.findByRole("heading", { name: "Config" })).toBeInTheDocument()

    const keyCell = await screen.findByTitle("tenant_id, order_id, line_no")
    expect(keyCell).toBeInTheDocument()
    expect(keyCell).toHaveTextContent("tenant_id, order_id, line_no")
    expect(keyCell.closest("td")).not.toBeNull()
    expect(keyCell.className).toMatch(/truncate|whitespace-normal|break-words/)

    const captureGroup = screen.getByRole("group", { name: "Capture mode for inventory_movement" })
    await user.click(within(captureGroup).getByRole("button", { name: "statement" }))

    const unlogged = await screen.findByText(/UNLOGGED table: crash recovery empties it/, {}, { timeout: 4000 })
    const rows = Array.from(document.querySelectorAll('[data-check-severity="warning"]'))
    expect(rows).toHaveLength(2)
    for (const row of rows) {
      expect(row.textContent).toContain("!")
      const glyph = row.querySelector('[data-testid="check-glyph"]') as HTMLElement | null
      expect(glyph).not.toBeNull()
      expect(glyph).toHaveStyle({ color: "#FBBF24" })
      expect(glyph).not.toHaveStyle({ color: "#FF6B6B" })
    }
    expect(unlogged.closest('[data-check-severity="warning"]')).not.toBeNull()
    const mustFixLabel = screen.getByText("1 must fix")
    expect(mustFixLabel).toHaveStyle({ color: "#FF6B6B" })
    expect(screen.queryByText(/3 must fix/)).not.toBeInTheDocument()
    },
  )
})
