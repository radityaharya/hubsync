import { createRoute, createRouter } from "@tanstack/react-router"
import { rootRoute } from "./routes/root"
import { loginRoute } from "./routes/login"
import { overviewRoute } from "./routes/overview"
import { performanceRoute } from "./routes/performance"
import { spokesRoute } from "./routes/spokes"
import { spokeDetailRoute } from "./routes/spokeDetail"
import { errorsRoute } from "./routes/errors"
import { conflictsRoute } from "./routes/conflicts"
import { configRoute } from "./routes/config"
import { settingsRoute } from "./routes/settings"

const indexRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/",
  component: () => null,
})

export const routeTree = rootRoute.addChildren([
  indexRoute,
  loginRoute,
  overviewRoute,
  performanceRoute,
  spokesRoute,
  spokeDetailRoute,
  errorsRoute,
  conflictsRoute,
  configRoute,
  settingsRoute,
])

export const router = createRouter({
  routeTree,
  basepath: "/console",
  defaultPreload: "intent",
})

declare module "@tanstack/react-router" {
  interface Register {
    router: typeof router
  }
}

