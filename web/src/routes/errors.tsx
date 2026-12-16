import { createRoute, lazyRouteComponent } from "@tanstack/react-router"
import { rootRoute } from "./root"

export const errorsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/errors",
  component: lazyRouteComponent(() => import("@/features/errors/ErrorsPage")),
})
