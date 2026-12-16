import { createRoute, lazyRouteComponent } from "@tanstack/react-router"
import { rootRoute } from "./root"

export const spokeDetailRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/spokes/$spokeId",
  component: lazyRouteComponent(() => import("@/features/spoke-detail/SpokeDetailPage")),
})
