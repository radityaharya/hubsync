import { describe, expect, it } from "vitest"
import { render, screen, waitFor } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { Outlet, RouterProvider, createMemoryHistory, createRootRoute, createRoute, createRouter } from "@tanstack/react-router"
import type { SpokeRow } from "@/api/schema"
import { DataTable } from "./DataTable"
import { spokeColumns } from "@/features/spokes/columns"

function spoke(id: string, lag: number): SpokeRow {
  return {
    id,
    zone: "zone-a",
    tags: [],
    state: "in_sync",
    state_detail: "",
    lag_seconds: lag,
    lag_series: [],
    waiting_to_hub: 0,
    waiting_to_spoke: 0,
    last_seen: null,
    last_seen_seconds: 1,
    agent_version: "0.4.0",
    schema_version: 13,
  }
}

function renderTable() {
  const rootRoute = createRootRoute({ component: () => <Outlet /> })
  const tableRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: "/t",
    component: () => (
      <DataTable
        columns={spokeColumns("0.4.0", 13)}
        data={[spoke("spoke-mid", 840), spoke("spoke-high", 187200), spoke("spoke-low", 30)]}
        getRowId={(row) => row.id}
        initialSorting={[{ id: "lag_seconds", desc: true }]}
      />
    ),
  })
  const spokesRoute = createRoute({ getParentRoute: () => rootRoute, path: "/spokes", component: () => null })
  const detailRoute = createRoute({ getParentRoute: () => rootRoute, path: "/spokes/$spokeId", component: () => null })
  const router = createRouter({
    routeTree: rootRoute.addChildren([tableRoute, spokesRoute, detailRoute]),
    history: createMemoryHistory({ initialEntries: ["/t"] }),
  })
  return render(<RouterProvider router={router} />)
}

describe("DataTable (TanStack Table column sorting)", () => {
  it("sorts spokes by lag, worst first, and toggles the sort direction", async () => {
    const user = userEvent.setup()
    renderTable()
    await waitFor(() => expect(document.querySelectorAll("tbody tr")).toHaveLength(3))
    const rowIds = () => Array.from(document.querySelectorAll("tbody tr")).map((tr) => tr.textContent ?? "")
    expect(rowIds()[0]).toContain("spoke-high")
    expect(rowIds()[2]).toContain("spoke-low")

    await user.click(screen.getByRole("button", { name: /Sort by lag/i }))
    await waitFor(() => expect(rowIds()[0]).toContain("spoke-low"))
    expect(rowIds()[2]).toContain("spoke-high")
  })

  it("renders an empty label when there are no rows", async () => {
    const rootRoute = createRootRoute({ component: () => <Outlet /> })
    const tableRoute = createRoute({
      getParentRoute: () => rootRoute,
      path: "/empty",
      component: () => (
        <DataTable columns={spokeColumns()} data={[]} emptyLabel="No spokes match this filter" />
      ),
    })
    const router = createRouter({
      routeTree: rootRoute.addChildren([tableRoute]),
      history: createMemoryHistory({ initialEntries: ["/empty"] }),
    })
    render(<RouterProvider router={router} />)
    expect(await screen.findByText("No spokes match this filter")).toBeInTheDocument()
  })
})
