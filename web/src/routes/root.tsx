import { useEffect } from "react"
import { createRootRoute, Outlet, useNavigate, useRouterState } from "@tanstack/react-router"
import { useMeQuery } from "@/api/queries"
import { setUnauthorizedHandler } from "@/api/client"
import { AppShell } from "@/components/layout/AppShell"
import { LoadingPage } from "@/components/common/Loading"
import { LoginPage } from "@/features/auth/LoginPage"
import { ChangePasswordPage } from "@/features/auth/ChangePasswordPage"
import { EmptyState } from "@/components/common/Loading"
import { Link } from "@tanstack/react-router"

function NotFoundPage() {
  return (
    <div className="flex flex-col gap-3">
      <h1 className="text-xl font-medium">Page not found</h1>
      <EmptyState title="That page does not exist." detail="Use the sidebar or the spoke finder." />
      <div>
        <Link to="/overview" search={{ range: "24h" }}>Back to Overview</Link>
      </div>
    </div>
  )
}

function RootComponent() {
  const meQuery = useMeQuery()
  const navigate = useNavigate()
  const pathname = useRouterState({ select: (s) => s.location.pathname })

  useEffect(() => {
    setUnauthorizedHandler(() => {
      void navigate({ to: "/login", replace: true })
    })
    return () => setUnauthorizedHandler(null)
  }, [navigate])

  useEffect(() => {
    if (meQuery.isError && pathname !== "/login") {
      void navigate({ to: "/login", replace: true })
    }
  }, [meQuery.isError, pathname, navigate])

  const me = meQuery.data

  useEffect(() => {
    if (me && !me.must_change && (pathname === "/login" || pathname === "/")) {
      void navigate({ to: "/overview", search: { range: "24h" }, replace: true })
    }
  }, [me, pathname, navigate])

  if (meQuery.isPending) return <LoadingPage />
  if (!me) return <LoginPage />
  if (me.must_change) return <ChangePasswordPage username={me.username} forced />
  if (pathname === "/login" || pathname === "/") return <LoadingPage label="Opening console" />
  return (
    <AppShell me={me}>
      <Outlet />
    </AppShell>
  )
}

export const rootRoute = createRootRoute({
  component: RootComponent,
  notFoundComponent: NotFoundPage,
})
