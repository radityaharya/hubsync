import { describe, expect, it } from "vitest"
import { screen } from "@testing-library/react"
import { schemaFixtures } from "../../../mock/data.mjs"
import { renderApp } from "@/test/app"
import { errorResponse, installFetch, jsonResponse } from "@/test/http"

describe("errors page", () => {
  it("shows a push_rejected group with the hub's error text", async () => {
    const fixtures = schemaFixtures()
    installFetch((url) => {
      if (url.pathname === "/console/api/me") return jsonResponse(fixtures.me)
      if (url.pathname === "/console/api/errors") return jsonResponse(fixtures.errors)
      return errorResponse(404, "not_found", `unhandled ${url.pathname}`)
    })
    renderApp("/console/errors")
    expect(await screen.findByRole("heading", { name: "Errors" }, { timeout: 4000 })).toBeInTheDocument()
    expect(screen.getByText("push_rejected")).toBeInTheDocument()
    expect(screen.getByText("hub rejected push (apply_failed)")).toBeInTheDocument()
    expect(screen.getByText("apply: postgres 23514 constraint customer_email_key")).toBeInTheDocument()
    expect(screen.getByText("4 groups, 2 dead letters")).toBeInTheDocument()
    expect(screen.queryByText("newest 1,000 failed batches only")).not.toBeInTheDocument()
  })

  it("notes when older failed batches are outside the cap", async () => {
    const fixtures = schemaFixtures()
    const errors = { ...(fixtures.errors as Record<string, unknown>), failed_batches_truncated: true }
    installFetch((url) => {
      if (url.pathname === "/console/api/me") return jsonResponse(fixtures.me)
      if (url.pathname === "/console/api/errors") return jsonResponse(errors)
      return errorResponse(404, "not_found", `unhandled ${url.pathname}`)
    })
    renderApp("/console/errors")
    expect(await screen.findByRole("heading", { name: "Errors" }, { timeout: 4000 })).toBeInTheDocument()
    expect(screen.getByText("newest 1,000 failed batches only")).toBeInTheDocument()
  })
})
