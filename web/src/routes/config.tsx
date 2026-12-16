import { createRoute, lazyRouteComponent } from "@tanstack/react-router"
import { rootRoute } from "./root"

export const configRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/config",
  component: lazyRouteComponent(() => import("@/features/config/ConfigPage")),
})
