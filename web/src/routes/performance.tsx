import { createRoute, lazyRouteComponent } from "@tanstack/react-router"
import { rootRoute } from "./root"
import { performanceSearchSchema } from "./search"

export const performanceRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/performance",
  validateSearch: (search: Record<string, unknown>) => performanceSearchSchema.parse(search),
  component: lazyRouteComponent(() => import("@/features/performance/PerformancePage")),
})
