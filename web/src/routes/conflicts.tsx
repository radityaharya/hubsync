import { createRoute, lazyRouteComponent } from "@tanstack/react-router"
import { rootRoute } from "./root"
import { conflictsSearchSchema } from "./search"

export const conflictsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/conflicts",
  validateSearch: (search: Record<string, unknown>) => conflictsSearchSchema.parse(search),
  component: lazyRouteComponent(() => import("@/features/conflicts/ConflictsPage")),
})
