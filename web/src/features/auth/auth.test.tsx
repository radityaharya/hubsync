import { describe, expect, it } from "vitest"
import { act, screen, waitFor } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { schemaFixtures } from "../../../mock/data.mjs"
import { MeSchema, OverviewSchema } from "@/api/schema"
import { renderApp } from "@/test/app"
import { emptyResponse, errorResponse, installFetch, jsonResponse, requestBody } from "@/test/http"

function parseFixtures() {
  const raw = schemaFixtures()
  return { me: MeSchema.parse(raw.me), overview: OverviewSchema.parse(raw.overview), raw }
}

describe("login flow", () => {
  it("shows login on 401, the throttle seconds from 429 and signs in to Overview", async () => {
    const user = userEvent.setup()
    const { me, overview, raw } = parseFixtures()
    let authed = false
    let mode: "wrong" | "throttle" | "ok" = "wrong"

    installFetch((url, init) => {
      if (url.pathname === "/console/api/me") {
        return authed ? jsonResponse(raw.me) : errorResponse(401, "unauthorized", "not logged in")
      }
      if (url.pathname === "/console/api/login" && init?.method === "POST") {
        if (mode === "wrong") return errorResponse(401, "unauthorized", "wrong username or password")
        if (mode === "throttle") return errorResponse(429, "busy", "too many attempts", { "Retry-After": "42" })
        const body = requestBody(init)
        if (body.username !== "admin" || body.password !== "admin-dev-password") {
          return errorResponse(401, "unauthorized", "wrong username or password")
        }
        authed = true
        return emptyResponse(204, { "Set-Cookie": "hubsync_console=abc; Path=/console; HttpOnly" })
      }
      if (url.pathname === "/console/api/overview") return jsonResponse(JSON.parse(JSON.stringify(overview)))
      return errorResponse(404, "not_found", `unhandled ${url.pathname}`)
    })

    renderApp("/console/overview")
    expect(await screen.findByRole("heading", { name: "Sign in" }, { timeout: 4000 })).toBeInTheDocument()
    expect(screen.queryByRole("navigation", { name: "Main" })).not.toBeInTheDocument()

    const username = screen.getByLabelText("username")
    const password = screen.getByLabelText("password")
    await user.type(username, "admin")
    await user.type(password, "admin-dev-password")

    await user.click(screen.getByRole("button", { name: "Sign in" }))
    expect(await screen.findByText("Wrong username or password.", {}, { timeout: 4000 })).toBeInTheDocument()

    mode = "throttle"
    await user.click(screen.getByRole("button", { name: "Sign in" }))
    expect(await screen.findByText("Too many attempts. Try again in 42 seconds.", {}, { timeout: 4000 })).toBeInTheDocument()

    mode = "ok"
    await user.click(screen.getByRole("button", { name: "Sign in" }))
    expect(await screen.findByRole("heading", { name: "Overview" }, { timeout: 4000 })).toBeInTheDocument()
    expect(me.username).toBe("admin")
  })
})

describe("forced password change", () => {
  it("cannot navigate away while must_change is true and continues after credentials", async () => {
    const user = userEvent.setup()
    const { me, overview } = parseFixtures()
    let changed = false
    let credentialsBody: Record<string, unknown> | null = null
    const rawMe = JSON.parse(JSON.stringify(me)) as Record<string, unknown>

    installFetch((url, init) => {
      if (url.pathname === "/console/api/me") {
        return jsonResponse(changed ? { ...rawMe, must_change: false } : { ...rawMe, must_change: true })
      }
      if (url.pathname === "/console/api/credentials" && init?.method === "POST") {
        credentialsBody = requestBody(init)
        changed = true
        return emptyResponse(204, { "Set-Cookie": "hubsync_console=new; Path=/console; HttpOnly" })
      }
      if (url.pathname === "/console/api/overview") return jsonResponse(JSON.parse(JSON.stringify(overview)))
      if (url.pathname === "/console/api/settings") return errorResponse(500, "internal", "not needed")
      return errorResponse(404, "not_found", `unhandled ${url.pathname}`)
    })

    const { router } = renderApp("/console/overview")
    expect(await screen.findByRole("heading", { name: "Change the initial password" }, { timeout: 4000 })).toBeInTheDocument()
    expect(screen.queryByRole("navigation", { name: "Main" })).not.toBeInTheDocument()

    await act(async () => {
      await router.navigate({ to: "/settings" })
    })
    expect(screen.getByRole("heading", { name: "Change the initial password" })).toBeInTheDocument()
    expect(screen.queryByRole("navigation", { name: "Main" })).not.toBeInTheDocument()

    await user.type(screen.getByLabelText("current password"), "admin-dev-password")
    await user.type(screen.getByLabelText("new password"), "short")
    expect(await screen.findByText("Use at least 12 characters", {}, { timeout: 4000 })).toBeInTheDocument()

    await user.clear(screen.getByLabelText("new password"))
    await user.type(screen.getByLabelText("new password"), "correct-horse-staple")
    await user.type(screen.getByLabelText("confirm new password"), "correct-horse-staple")
    await user.click(screen.getByRole("button", { name: "Set new password" }))

    await waitFor(() => expect(changed).toBe(true))
    expect(credentialsBody).toEqual({
      current_password: "admin-dev-password",
      new_username: "",
      new_password: "correct-horse-staple",
    })
    expect(await screen.findByRole("navigation", { name: "Main" }, { timeout: 4000 })).toBeInTheDocument()
    expect(screen.queryByRole("heading", { name: "Change the initial password" })).not.toBeInTheDocument()
    await act(async () => {
      await router.navigate({ to: "/overview", search: { range: "24h" } })
    })
    expect(await screen.findByRole("heading", { name: "Overview" }, { timeout: 4000 })).toBeInTheDocument()
    expect(me.must_change).toBe(false)
  })
})
