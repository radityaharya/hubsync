import { describe, expect, it, vi } from "vitest"
import { render, screen, waitFor, within } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { schemaFixtures } from "../../../mock/data.mjs"
import { MeSchema, SpokeDetailSchema } from "@/api/schema"
import { renderApp } from "@/test/app"
import { emptyResponse, errorResponse, installFetch, jsonResponse, requestBody } from "@/test/http"
import { ConfirmDialog } from "@/components/common/ConfirmDialog"
import { RemoveSpokeDialog } from "./RemoveSpokeDialog"

function detailWithNulls() {
  const fixtures = schemaFixtures()
  const me = MeSchema.parse(fixtures.me)
  const detail = SpokeDetailSchema.parse(fixtures.spokeDetail)
  detail.row.waiting_to_hub = null
  detail.changes_sent_today = null
  detail.rtt_ms = null
  detail.retries = null
  detail.timeouts = null
  detail.telemetry_at = null
  detail.push_mean_ms = null
  detail.pull_mean_ms = null
  detail.apply_mean_ms = null
  detail.retry_rate = null
  detail.paced_seconds = null
  detail.push_error = null
  detail.clock_offset_seconds = null
  detail.agent = {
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
  return { me, detail, rawMe: fixtures.me }
}

describe("spoke detail", () => {
  it("shows reported telemetry and the last report time when present", async () => {
    const fixtures = schemaFixtures()
    const rawDetail = fixtures.spokeDetail
    const rawMe = fixtures.me
    installFetch((url) => {
      if (url.pathname === "/console/api/me") return jsonResponse(rawMe)
      if (url.pathname === "/console/api/spokes/spoke-102") return jsonResponse(rawDetail)
      return errorResponse(404, "not_found", `unhandled ${url.pathname}`)
    })
    renderApp("/console/spokes/spoke-102")
    expect(await screen.findByRole("heading", { name: "spoke-102" }, { timeout: 4000 })).toBeInTheDocument()
    expect(screen.getByText(/last report 3 min ago/)).toBeInTheDocument()
    expect(screen.getByText("0.3ms mean")).toBeInTheDocument()
    expect(screen.getByText("retries reported").parentElement).toHaveTextContent("9")
    expect(screen.getByText("goroutines").parentElement).toHaveTextContent("42")
    expect(screen.getByText("rtt 38ms")).toBeInTheDocument()
    expect(screen.getByText("push latency").parentElement).toHaveTextContent("182ms")
    expect(screen.getByText("pull latency").parentElement).toHaveTextContent("51ms")
    expect(screen.getByText("apply latency").parentElement).toHaveTextContent("96ms")
    expect(screen.getByText("retry rate").parentElement).toHaveTextContent("4.5%")
    expect(screen.getByText("paced time (last 5m)").parentElement).toHaveTextContent("14s")
    expect(screen.getByText("hub rejected push")).toBeInTheDocument()
    expect(screen.getByText("apply: postgres 23514 constraint customer_email_key")).toBeInTheDocument()
  })

  it("colours the clock offset amber above the limit and leaves it plain within the limit", async () => {
    const fixtures = schemaFixtures()
    const rawDetail = JSON.parse(JSON.stringify(fixtures.spokeDetail)) as Record<string, unknown>
    installFetch((url) => {
      if (url.pathname === "/console/api/me") return jsonResponse(fixtures.me)
      if (url.pathname === "/console/api/spokes/spoke-102") return jsonResponse(rawDetail)
      return errorResponse(404, "not_found", `unhandled ${url.pathname}`)
    })
    const first = renderApp("/console/spokes/spoke-102")
    expect(await screen.findByRole("heading", { name: "spoke-102" }, { timeout: 4000 })).toBeInTheDocument()
    const within = screen.getByText("clock offset").closest("section") as HTMLElement
    expect(within).toHaveTextContent("within 2s limit")
    expect(within.querySelector(".m")).not.toHaveStyle({ color: "#FBBF24" })
    first.unmount()

    rawDetail.clock_offset_seconds = 3.5
    renderApp("/console/spokes/spoke-102")
    expect(await screen.findByRole("heading", { name: "spoke-102" }, { timeout: 4000 })).toBeInTheDocument()
    const over = screen.getByText("clock offset").closest("section") as HTMLElement
    expect(over).toHaveTextContent("over 2s limit")
    expect(over.querySelector(".m")).toHaveStyle({ color: "#FBBF24" })
  })

  it("shows 'not collected' for null gauges and the invisible local row, and confirms skip", async () => {
    const user = userEvent.setup()
    const { detail, rawMe } = detailWithNulls()
    let skipped = false
    let skipBody: Record<string, unknown> | null = null
    const skipURLs: string[] = []

    installFetch((url, init) => {
      if (url.pathname === "/console/api/me") return jsonResponse(rawMe)
      if (url.pathname === "/console/api/spokes/spoke-102") {
        const body = JSON.parse(JSON.stringify(detail)) as Record<string, unknown>
        if (skipped) body.failing = null
        return jsonResponse(body)
      }
      if (url.pathname === `/console/api/batches/${detail.failing?.batch_id}/skip` && init?.method === "POST") {
        skipURLs.push(url.pathname)
        skipBody = requestBody(init)
        skipped = true
        return emptyResponse(204)
      }
      if (url.pathname === `/console/api/batches/${detail.failing?.batch_id}/retry` && init?.method === "POST") {
        return emptyResponse(204)
      }
      return errorResponse(404, "not_found", `unhandled ${url.pathname}`)
    })

    renderApp("/console/spokes/spoke-102")
    expect(await screen.findByRole("heading", { name: "spoke-102" }, { timeout: 4000 })).toBeInTheDocument()

    const waitingTile = screen.getByText("waiting to hub").closest("section")
    expect(waitingTile).not.toBeNull()
    expect(within(waitingTile as HTMLElement).getByText("not collected")).toBeInTheDocument()
    expect(within(waitingTile as HTMLElement).queryByText("0")).not.toBeInTheDocument()

    expect(screen.getAllByText("not collected").length).toBeGreaterThanOrEqual(4)
    for (const label of ["push latency", "pull latency", "apply latency", "retry rate", "paced time (last 5m)"]) {
      expect(screen.getByText(label).parentElement).toHaveTextContent("not collected")
    }
    expect(screen.getByText("clock offset").closest("section")).toHaveTextContent("not collected")
    expect(screen.queryByText("hub rejected push")).not.toBeInTheDocument()
    // When no column is known the explanation is said once under the table, not
    // repeated in every row.
    expect(screen.getAllByText("this spoke's row is not visible to the hub for every column above")).toHaveLength(1)
    expect(screen.queryAllByText("this spoke's row is not visible to the hub")).toHaveLength(0)

    await user.click(screen.getByRole("button", { name: "Skip this change" }))
    const dialog = await screen.findByRole("alertdialog")
    expect(within(dialog).getByText("Skip this change?")).toBeInTheDocument()
    await user.click(within(dialog).getByRole("button", { name: "Skip this change" }))

    await waitFor(() => expect(skipped).toBe(true))
    expect(skipURLs).toHaveLength(1)
    expect(skipBody).toEqual({ confirm: true })
    await waitFor(() => expect(screen.getByText("No failing change")).toBeInTheDocument())
  })
})

describe("confirm dialogs", () => {
  it("ConfirmDialog calls onConfirm and cancel closes it", async () => {
    const user = userEvent.setup()
    const onConfirm = vi.fn()
    const onOpenChange = vi.fn()
    render(
      <ConfirmDialog
        open
        onOpenChange={onOpenChange}
        title="Apply config?"
        description="Are you sure?"
        confirmLabel="Apply now"
        onConfirm={onConfirm}
      />,
    )
    await user.click(screen.getByRole("button", { name: "Apply now" }))
    expect(onConfirm).toHaveBeenCalledTimes(1)
    await user.click(screen.getByRole("button", { name: "Cancel" }))
    expect(onOpenChange).toHaveBeenCalled()
    expect(onOpenChange.mock.calls[0]?.[0]).toBe(false)
  })

  it("RemoveSpokeDialog requires the typed spoke id (zod message shown)", async () => {
    const user = userEvent.setup()
    const onRemove = vi.fn().mockResolvedValue(undefined)
    render(
      <RemoveSpokeDialog open onOpenChange={() => {}} spokeId="spoke-102" onRemove={onRemove} />,
    )
    const input = screen.getByLabelText("type spoke-102 to confirm")
    await user.type(input, "spoke-10")
    expect(await screen.findByText("Type spoke-102 to confirm")).toBeInTheDocument()
    expect(screen.getByRole("button", { name: "Remove spoke" })).toBeDisabled()

    await user.clear(input)
    await user.type(input, "spoke-102")
    await user.click(screen.getByRole("button", { name: "Remove spoke" }))
    await waitFor(() => expect(onRemove).toHaveBeenCalledTimes(1))
  })
})
