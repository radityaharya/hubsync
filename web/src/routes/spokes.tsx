import { createRoute, lazyRouteComponent } from "@tanstack/react-router"
import { rootRoute } from "./root"
import { spokesSearchSchema } from "./search"

export const spokesRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/spokes",
  validateSearch: (search: Record<string, unknown>) => spokesSearchSchema.parse(search),
  component: lazyRouteComponent(() => import("@/features/spokes/SpokesPage")),
})
