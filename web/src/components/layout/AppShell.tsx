import { Suspense, lazy, useEffect, useState, type ReactNode } from "react"
import { Link, useNavigate, useRouterState } from "@tanstack/react-router"
import { useLogoutMutation } from "@/api/mutations"
import type { Me } from "@/api/schema"
const SpokeCommand = lazy(() => import("./SpokeCommand").then((m) => ({ default: m.SpokeCommand })))
import { cn } from "cn"

const NAV_ITEMS = [
  { to: "/overview", label: "Overview" },
  { to: "/performance", label: "Performance" },
  { to: "/spokes", label: "Spokes" },
  { to: "/errors", label: "Errors" },
  { to: "/conflicts", label: "Conflicts" },
  { to: "/config", label: "Config" },
  { to: "/settings", label: "Settings" },
] as const

function isTypingTarget(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false
  const tag = target.tagName
  return tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT" || target.isContentEditable
}

export function AppShell({ me, children }: { me: Me; children: ReactNode }) {
  const pathname = useRouterState({ select: (s) => s.location.pathname })
  const navigate = useNavigate()
  const logout = useLogoutMutation()
  const [commandOpen, setCommandOpen] = useState(false)

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "k") {
        event.preventDefault()
        setCommandOpen(true)
        return
      }
      if (event.key === "/" && !isTypingTarget(event.target) && pathname !== "/spokes" && !commandOpen) {
        event.preventDefault()
        setCommandOpen(true)
      }
    }
    const onOpenCommand = () => setCommandOpen(true)
    window.addEventListener("keydown", onKeyDown)
    window.addEventListener("hs:open-spoke-command", onOpenCommand)
    return () => {
      window.removeEventListener("keydown", onKeyDown)
      window.removeEventListener("hs:open-spoke-command", onOpenCommand)
    }
  }, [pathname, commandOpen])

  const isActive = (to: string) => pathname === to || (to === "/spokes" && pathname.startsWith("/spokes/"))

  return (
    <div className="flex min-h-screen bg-[#0C100F] text-[#E8EEEC]">
      <nav
        aria-label="Main"
        className="sticky top-0 flex h-screen w-[228px] shrink-0 flex-col gap-0.5 overflow-y-auto border-r border-[#1E2624] py-[18px] max-[1100px]:w-[54px]"
      >
        <div className="flex items-center gap-2.5 px-3.5 pb-[22px] max-[1100px]:justify-center max-[1100px]:px-0">
          <span className="grid grid-cols-2 gap-0.5" aria-hidden="true">
            <span className="h-2 w-2 bg-[#8BF0C4]" />
            <span className="h-2 w-2 bg-[#2C5244]" />
            <span className="h-2 w-2 bg-[#3D5A50]" />
            <span className="h-2 w-2 bg-[#8BF0C4]" />
          </span>
          <span className="font-mono text-[15px] font-medium max-[1100px]:hidden">hubsync</span>
          <span className="lbl ml-auto max-[1100px]:hidden">{me.build.environment}</span>
        </div>
        {NAV_ITEMS.map((item) => {
          const active = isActive(item.to)
          return (
            <Link
              key={item.to}
              to={item.to}
              aria-label={item.label}
              title={item.label}
              aria-current={active ? "page" : undefined}
              className={cn(
                "flex h-[34px] items-center gap-2.5 border-l-2 px-3 text-sm no-underline hover:no-underline max-[1100px]:justify-center max-[1100px]:px-0",
                active
                  ? "border-l-[#8BF0C4] bg-[#15201C] text-[#E8EEEC]"
                  : "border-l-transparent text-[#9AA6A2] hover:bg-[#141A18] hover:text-[#E8EEEC]",
              )}
            >
              <span
                aria-hidden="true"
                className={cn(
                  "box-border h-3.5 w-3.5 shrink-0 border border-current",
                  active && "border-[#8BF0C4] bg-[#8BF0C4]",
                )}
              />
              <span className="max-[1100px]:hidden">{item.label}</span>
            </Link>
          )
        })}
        <div className="mt-auto border-t border-[#1E2624] px-3.5 pt-3 max-[1100px]:hidden">
          <div className="font-mono text-[11px] leading-[1.8] text-[#7F8B87]">
            <div>
              hub {me.health.hub}, db {me.health.database}
            </div>
            <div>
              build {me.build.version}, config v{me.build.config_version}
            </div>
          </div>
          <div className="mt-1.5 flex items-center justify-between gap-2 font-mono text-[11px] text-[#7F8B87]">
            <span className="truncate">{me.username}</span>
            <button
              type="button"
              aria-label="Log out"
              className="cursor-pointer border-0 bg-transparent p-0 font-mono text-[11px] text-[#9AA6A2] hover:text-[#E8EEEC]"
              onClick={() => {
                logout.mutate(undefined, {
                  onSuccess: () => {
                    void navigate({ to: "/login", replace: true })
                  },
                })
              }}
            >
              log out
            </button>
          </div>
        </div>
      </nav>
      <main className="flex min-w-0 flex-1 flex-col gap-3 px-5 pb-7">
        {children}
      </main>
      {commandOpen && (
        <Suspense fallback={null}>
          <SpokeCommand open={commandOpen} onOpenChange={setCommandOpen} />
        </Suspense>
      )}
    </div>
  )
}
