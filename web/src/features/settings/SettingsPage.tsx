import { useNavigate } from "@tanstack/react-router"
import { useLogoutMutation } from "@/api/mutations"
import { useMeQuery, useSettingsQuery } from "@/api/queries"
import { Button } from "@/components/ui/button"
import { ChangePasswordForm } from "@/features/auth/ChangePasswordForm"
import { ErrorPanel } from "@/components/common/ErrorPanel"
import { PageSkeleton } from "@/components/common/Loading"
import { Panel, PanelHead } from "@/components/common/Panel"
import { btnOutline } from "@/components/common/ui"
import { fmtDateTime, fmtDuration } from "@/lib/format"

export default function SettingsPage() {
  const settings = useSettingsQuery()
  const me = useMeQuery()
  const logout = useLogoutMutation()
  const navigate = useNavigate()

  if (settings.isPending) return <PageSkeleton />
  if (settings.isError) {
    return (
      <ErrorPanel
        title="Could not load Settings"
        error={settings.error}
        onRetry={() => {
          void settings.refetch()
        }}
      />
    )
  }

  const data = settings.data
  const rows: Array<{ label: string; value: React.ReactNode }> = [
    { label: "version", value: data.build.version },
    { label: "commit", value: data.build.commit },
    { label: "environment", value: data.build.environment },
    { label: "config version", value: `v${data.build.config_version}` },
    { label: "schema version", value: `v${data.build.schema_version}` },
    { label: "hub listen", value: data.listen },
    { label: "console listen", value: data.console_listen },
    { label: "tls", value: data.tls ? "enabled" : "disabled" },
    { label: "apply workers", value: String(data.apply_workers) },
    { label: "on row error", value: data.on_row_error },
    { label: "max outbox age", value: fmtDuration(data.max_outbox_age_seconds) },
    { label: "token grace", value: fmtDuration(data.token_grace_seconds) },
    { label: "lag target", value: fmtDuration(data.lag_target_seconds) },
  ]

  return (
    <div className="flex flex-col gap-3">
      <header className="page-header flex flex-wrap items-center gap-3">
        <h1 className="m-0 text-xl font-medium">Settings</h1>
        <span className="lbl">
          read-only hub settings and security checks
        </span>
      </header>

      <div className="grid12">
        <Panel style={{ gridColumn: "span 5" }}>
          <PanelHead title="account and credentials" right={me.data ? `signed in as ${me.data.username}` : undefined} />
          <div className="flex flex-col gap-3 p-3.5">
            <p className="m-0 text-[13px] leading-normal text-[#C9D2CF]">
              Changing the password signs out every other session. The new password needs at least 12 characters and
              must not equal the username.
            </p>
            {me.data && <ChangePasswordForm currentUsername={me.data.username} submitLabel="Update credentials" />}
            <div className="border-t border-[#1E2624] pt-3">
              <Button
                type="button"
                variant="ghost"
                className={btnOutline}
                onClick={() => {
                  logout.mutate(undefined, {
                    onSuccess: () => {
                      void navigate({ to: "/login", replace: true })
                    },
                  })
                }}
              >
                Log out
              </Button>
            </div>
          </div>
        </Panel>

        <Panel style={{ gridColumn: "span 7" }}>
          <PanelHead title="hub configuration" right="read only" />
          <div className="grid grid-cols-2 gap-x-6 gap-y-2 px-3.5 py-3 font-mono text-xs">
            {rows.map((row) => (
              <div key={row.label} className="flex justify-between gap-3 border-b border-[#18201E] py-1">
                <span className="text-[#7F8B87]">{row.label}</span>
                <span className="text-[#E8EEEC]">{row.value}</span>
              </div>
            ))}
          </div>
        </Panel>

        <Panel style={{ gridColumn: "span 12" }}>
          <PanelHead
            title="security checks"
            right={`${data.security.filter((i) => i.severity === "error").length} errors, ${
              data.security.filter((i) => i.severity === "warning").length
            } warnings`}
          />
          {data.security.length === 0 ? (
            <div className="lbl px-3.5 py-4">No security issues found.</div>
          ) : (
            <div className="flex flex-col">
              {data.security.map((issue, i) => {
                const color =
                  issue.severity === "error" ? "#FF6B6B" : issue.severity === "warning" ? "#FBBF24" : "#8BF0C4"
                return (
                  <div
                    key={`${issue.code}-${i}`}
                    className="flex flex-wrap items-baseline gap-3 border-b border-[#18201E] px-3.5 py-2.5 last:border-b-0"
                  >
                    <span className="m w-16 font-mono text-xs uppercase" style={{ color }}>
                      {issue.severity}
                    </span>
                    <span className="font-mono text-[11px] text-[#7F8B87]">{issue.code}</span>
                    <span className="text-[13px] text-[#DCE4E1]">{issue.text}</span>
                  </div>
                )
              })}
            </div>
          )}
        </Panel>
      </div>
      {data.build && (
        <div className="lbl">
          checked {fmtDateTime(new Date())} against build {data.build.version} ({data.build.commit})
        </div>
      )}
    </div>
  )
}
