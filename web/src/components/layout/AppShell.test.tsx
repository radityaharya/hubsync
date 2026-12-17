import { describe, expect, it } from "vitest"
import { screen } from "@testing-library/react"
import { schemaFixtures } from "../../../mock/data.mjs"
import { renderApp } from "@/test/app"
import { errorResponse, installFetch, jsonResponse } from "@/test/http"

// The sidebar stays in view while the page scrolls, and each page header
// (title, state, actions) sticks to the top of the viewport. jsdom does not
// lay out, so the test pins the classes that do it.
describe("app shell layout", () => {
  it("keeps the sidebar and the page header in view while scrolling", async () => {
    const fixtures = schemaFixtures()
    installFetch((url) => {
      if (url.pathname === "/console/api/me") return jsonResponse(fixtures.me)
      if (url.pathname === "/console/api/errors") return jsonResponse(fixtures.errors)
      return errorResponse(404, "not_found", `unhandled ${url.pathname}`)
    })
    renderApp("/console/errors")
    expect(await screen.findByRole("heading", { name: "Errors" }, { timeout: 4000 })).toBeInTheDocument()

    const nav = screen.getByRole("navigation", { name: "Main" })
    for (const cls of ["sticky", "top-0", "h-screen", "overflow-y-auto"]) {
      expect(nav.className).toContain(cls)
    }

    const header = document.querySelector("main header")
    expect(header).not.toBeNull()
    expect(header?.className).toContain("page-header")
  })
})
