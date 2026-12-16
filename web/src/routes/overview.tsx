import { createRoute, lazyRouteComponent } from "@tanstack/react-router"
import { rootRoute } from "./root"
import { overviewSearchSchema } from "./search"

export const overviewRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/overview",
  validateSearch: (search: Record<string, unknown>) => overviewSearchSchema.parse(search),
  component: lazyRouteComponent(() => import("@/features/overview/OverviewPage")),
})
