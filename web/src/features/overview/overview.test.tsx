import { describe, expect, it } from "vitest"
import { screen } from "@testing-library/react"
import { schemaFixtures } from "../../../mock/data.mjs"
import { renderApp } from "@/test/app"
import { errorResponse, installFetch, jsonResponse } from "@/test/http"

describe("overview page", () => {
  it("notes when older failed batches are outside the cap", async () => {
    const fixtures = schemaFixtures()
    const overview = { ...(fixtures.overview as Record<string, unknown>), failed_batches_truncated: true }
    installFetch((url) => {
      if (url.pathname === "/console/api/me") return jsonResponse(fixtures.me)
      if (url.pathname === "/console/api/overview") return jsonResponse(overview)
      return errorResponse(404, "not_found", `unhandled ${url.pathname}`)
    })
    renderApp("/console/overview?range=24h")
    expect(await screen.findByText(/Only the newest 1,000 failed batches are grouped/, {}, { timeout: 4000 })).toBeInTheDocument()
  })
})
