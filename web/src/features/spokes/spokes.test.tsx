import { describe, expect, it } from "vitest"
import { fireEvent, screen, waitFor, within } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { buildSpokesPage, matchFilter, schemaFixtures } from "../../../mock/data.mjs"
import { MeSchema, NewSpokeResultSchema, SpokesPageSchema } from "@/api/schema"
import { renderApp } from "@/test/app"
import { errorResponse, installFetch, jsonResponse, requestBody } from "@/test/http"

function spokeFixtures() {
  const raw = schemaFixtures()
  return {
    raw,
    me: MeSchema.parse(raw.me),
    page: SpokesPageSchema.parse(raw.spokesPage),
    created: NewSpokeResultSchema.parse(raw.newSpokeResult),
  }
}

describe("spokes page", () => {
  it("counts and filters paced spokes under behind", () => {
    const all = buildSpokesPage({ filter: "all", limit: 500 })
    const behind = buildSpokesPage({ filter: "behind", limit: 500 })
    const pacedRows = behind.rows.filter((r: { state: string }) => r.state === "paced")
    expect(pacedRows.length).toBeGreaterThan(0)
    expect(all.counts.behind).toBe(behind.total)
    expect(matchFilter({ state: "paced" }, "behind")).toBe(true)
  })

  it("focuses the search on '/' and opens the spoke finder on ctrl+k", { timeout: 15000 }, async () => {
    const { raw, page } = spokeFixtures()
    installFetch((url, init) => {
      if (url.pathname === "/console/api/me") return jsonResponse(raw.me)
      if (url.pathname === "/console/api/spokes" && init?.method !== "POST") {
        if (url.searchParams.get("q")) {
          return jsonResponse({ ...page, rows: page.rows.filter((r) => r.id.includes(url.searchParams.get("q") ?? "")) })
        }
        return jsonResponse(page)
      }
      return errorResponse(404, "not_found", `unhandled ${url.pathname}`)
    })

    renderApp("/console/spokes")
    expect(await screen.findByRole("heading", { name: "Spokes" }, { timeout: 4000 })).toBeInTheDocument()
    const search = screen.getByRole("textbox", { name: "Filter spokes" })
    fireEvent.keyDown(window, { key: "/" })
    await waitFor(() => expect(search).toHaveFocus())

    fireEvent.keyDown(window, { key: "k", ctrlKey: true })
    await waitFor(() => expect(document.querySelector("[cmdk-input]")).not.toBeNull(), { timeout: 4000 })
    const finder = document.querySelector("[cmdk-input]") as HTMLInputElement
    const user = userEvent.setup()
    await user.type(finder, "spoke-102")
    expect(await screen.findByRole("option", { name: /spoke-102/ }, { timeout: 4000 })).toBeInTheDocument()
  })

  it("creates a spoke from the add-spoke sheet and shows the token once with install tabs", async () => {
    const user = userEvent.setup()
    const { raw, page, created } = spokeFixtures()
    let posted: Record<string, unknown> | null = null
    installFetch((url, init) => {
      if (url.pathname === "/console/api/me") return jsonResponse(raw.me)
      if (url.pathname === "/console/api/spokes" && init?.method === "POST") {
        posted = requestBody(init)
        return jsonResponse(created, 201)
      }
      if (url.pathname === "/console/api/spokes") return jsonResponse(page)
      return errorResponse(404, "not_found", `unhandled ${url.pathname}`)
    })

    renderApp("/console/spokes")
    expect(await screen.findByRole("heading", { name: "Spokes" }, { timeout: 4000 })).toBeInTheDocument()
    await user.click(screen.getByRole("button", { name: "Add spoke" }))
    expect(await screen.findByText("add a spoke")).toBeInTheDocument()
    expect(screen.getByText("1 identify")).toBeInTheDocument()
    expect(screen.getByText("2 install agent")).toBeInTheDocument()
    expect(screen.getByText("3 first sync")).toBeInTheDocument()

    await user.click(screen.getByRole("button", { name: "Create token" }))
    expect(await screen.findByTestId("new-spoke-token")).toHaveTextContent(created.token)
    expect(posted).toEqual({ id: "spoke-501", zone: "zone-c", tags: ["pilot", "ssd"] })
    expect(screen.getByText("the token is shown once and expires in 24h if unused")).toBeInTheDocument()

    const tabs = screen.getByRole("tablist", { name: "Install method" })
    expect(within(tabs).getByRole("tab", { name: "docker" })).toBeInTheDocument()
    expect(within(tabs).getByRole("tab", { name: "systemd" })).toBeInTheDocument()
    expect(within(tabs).getByRole("tab", { name: "windows" })).toBeInTheDocument()
    expect(screen.getByRole("button", { name: "copy" })).toBeInTheDocument()

    await user.click(within(tabs).getByRole("tab", { name: "systemd" }))
    expect(await screen.findByText(/systemctl enable --now hubsync-agent/)).toBeInTheDocument()
  })
})
