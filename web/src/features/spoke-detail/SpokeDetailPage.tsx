import { useMemo, useState } from "react"
import { Link, useNavigate, useParams } from "@tanstack/react-router"
import { toast } from "sonner"
import {
  useRetryBatchMutation,
  useRotateTokenMutation,
  useRemoveSpokeMutation,
  useSkipBatchMutation,
  useSpokeActionMutation,
} from "@/api/mutations"
import { useSpokeDetailQuery } from "@/api/queries"
import type { RotateResult, SpokeDetail } from "@/api/schema"
import { DataTable } from "@/components/common/DataTable"
import { EmptyState, PageSkeleton } from "@/components/common/Loading"
import { ErrorPanel, errorMessage } from "@/components/common/ErrorPanel"
import { NullValue } from "@/components/common/NullValue"
import { Panel, PanelHead } from "@/components/common/Panel"
import { ConfirmDialog } from "@/components/common/ConfirmDialog"
import { btnDanger, btnOutline, btnPrimary } from "@/components/common/ui"
import { Button } from "@/components/ui/button"
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "@/components/ui/dialog"
import { SpokeLagChart } from "@/components/charts/SpokeLagChart"
import { queueColumns } from "./columns"
import { RemoveSpokeDialog } from "./RemoveSpokeDialog"
import {
  fmtAgoLong,
  fmtAttempts,
  fmtBytes,
  fmtClock,
  fmtCompact,
  fmtDateTime,
  fmtDuration,
  fmtDurationParts,
  fmtInt,
  fmtLatencyMs,
  fmtPct,
} from "@/lib/format"
import { stateColors, stateLabel, stateTone } from "@/lib/state"

function DetailTile({
  label,
  value,
  sub,
  color,
}: {
  label: string
  value: React.ReactNode
  sub: React.ReactNode
  color?: string
}) {
  return (
    <section className="panel p-3.5" style={{ gridColumn: "span 2" }}>
      <div className="lbl">{label}</div>
      <div className="m mt-2 font-mono text-[30px] leading-none font-medium tracking-[-0.03em]" style={{ color }}>
        {value}
      </div>
      <div className="lbl mt-1.5 text-[#9AA6A2]">{sub}</div>
    </section>
  )
}

function badgeColors(state: string): { border: string; color: string } {
  const tone = stateTone(state)
  if (tone === "error") return { border: "#5A2A2E", color: "#FF9B9B" }
  if (tone === "warn") return { border: "#6B5A2A", color: "#FBBF24" }
  if (tone === "hollow") return { border: "#26302D", color: "#9AA6A2" }
  return { border: "#2C5244", color: "#8BF0C4" }
}

export default function SpokeDetailPage() {
  const params = useParams({ strict: false }) as { spokeId?: string }
  const spokeId = typeof params.spokeId === "string" ? params.spokeId : ""
  const navigate = useNavigate()
  const query = useSpokeDetailQuery(spokeId)
  const actionMutation = useSpokeActionMutation()
  const rotateToken = useRotateTokenMutation()
  const removeSpoke = useRemoveSpokeMutation()
  const retryBatch = useRetryBatchMutation()
  const skipBatch = useSkipBatchMutation()
  const [skipOpen, setSkipOpen] = useState(false)
  const [removeOpen, setRemoveOpen] = useState(false)
  const [rotateResult, setRotateResult] = useState<RotateResult | null>(null)
  const [retryQueued, setRetryQueued] = useState(false)
  const queueCols = useMemo(() => queueColumns(), [])

  if (query.isPending) return <PageSkeleton />
  if (query.isError) {
    return (
      <ErrorPanel
        title="Could not load this spoke"
        error={query.error}
        onRetry={() => {
          void query.refetch()
        }}
      />
    )
  }

  const detail: SpokeDetail = query.data
  const { row, agent, failing, queues } = detail
  const colors = stateColors(row.state)
  const badge = badgeColors(row.state)
  const paused = row.state === "disabled"
  const lagParts = fmtDurationParts(row.lag_seconds)
  const clockOffset = detail.clock_offset_seconds
  const clockOverLimit = clockOffset !== null && Math.abs(clockOffset) > detail.clock_limit_seconds
  const lastSeenParts =
    row.last_seen_seconds !== null ? fmtDurationParts(row.last_seen_seconds) : null

  const runAction = async (action: "pause" | "resume" | "reload") => {
    try {
      await actionMutation.mutateAsync({ id: row.id, action })
      toast.success(action === "pause" ? "Sync paused" : action === "resume" ? "Sync resumed" : "Full reload queued")
    } catch (err) {
      toast.error(errorMessage(err))
    }
  }

  const handleRotate = async () => {
    try {
      const result = await rotateToken.mutateAsync(row.id)
      setRotateResult(result)
    } catch (err) {
      toast.error(errorMessage(err))
    }
  }

  const handleRetry = async () => {
    if (!failing) return
    try {
      await retryBatch.mutateAsync(failing.batch_id)
      setRetryQueued(true)
      toast.success("Retry queued")
    } catch (err) {
      toast.error(errorMessage(err))
    }
  }

  const handleSkip = async () => {
    if (!failing) return
    try {
      await skipBatch.mutateAsync(failing.batch_id)
      setSkipOpen(false)
      setRetryQueued(false)
      toast.success("Change skipped")
    } catch (err) {
      toast.error(errorMessage(err))
    }
  }

  const handleDownloadLog = () => {
    const text = detail.events
      .map((e) => `${fmtDateTime(e.t)} ${e.level.padEnd(3, " ")} ${e.message}`)
      .join("\n")
    const blob = new Blob([text + (text ? "\n" : "")], { type: "text/plain;charset=utf-8" })
    const url = URL.createObjectURL(blob)
    const a = document.createElement("a")
    a.href = url
    a.download = `${row.id}-events.log`
    document.body.appendChild(a)
    a.click()
    a.remove()
    URL.revokeObjectURL(url)
  }

  const agentRows: Array<{ name: string; value: React.ReactNode; pct: number }> = [
    {
      name: "disk free",
      value:
        agent.disk_free_bytes !== null && agent.disk_total_bytes !== null ? (
          `${fmtBytes(agent.disk_free_bytes)} of ${fmtBytes(agent.disk_total_bytes)}`
        ) : (
          <NullValue />
        ),
      pct:
        agent.disk_free_bytes !== null && agent.disk_total_bytes ? (agent.disk_free_bytes / agent.disk_total_bytes) * 100 : 0,
    },
    {
      name: "change log on spoke",
      value:
        agent.outbox_rows !== null && agent.outbox_days_kept !== null ? (
          `${fmtInt(agent.outbox_rows)} rows, ${Number(agent.outbox_days_kept.toFixed(0))} days kept`
        ) : (
          <NullValue />
        ),
      pct: agent.outbox_rows !== null && agent.outbox_days_kept !== null ? 3 : 0,
    },
    {
      name: "capture cost per write",
      value:
        agent.capture_mean_ms !== null ? `${Number(agent.capture_mean_ms.toFixed(1))}ms mean` : <NullValue />,
      pct: agent.capture_mean_ms !== null ? 15 : 0,
    },
    {
      name: "push latency",
      value: detail.push_mean_ms !== null ? fmtLatencyMs(detail.push_mean_ms) : <NullValue />,
      pct: detail.push_mean_ms !== null ? 25 : 0,
    },
    {
      name: "pull latency",
      value: detail.pull_mean_ms !== null ? fmtLatencyMs(detail.pull_mean_ms) : <NullValue />,
      pct: detail.pull_mean_ms !== null ? 20 : 0,
    },
    {
      name: "apply latency",
      value: detail.apply_mean_ms !== null ? fmtLatencyMs(detail.apply_mean_ms) : <NullValue />,
      pct: detail.apply_mean_ms !== null ? 30 : 0,
    },
    {
      name: "retry rate",
      value: detail.retry_rate !== null ? fmtPct(detail.retry_rate) : <NullValue />,
      pct: detail.retry_rate !== null ? detail.retry_rate * 100 : 0,
    },
    {
      name: "paced time (last 5m)",
      value:
        detail.paced_seconds !== null ? (
          `${Number(detail.paced_seconds.toFixed(1))}s`
        ) : (
          <NullValue />
        ),
      pct: detail.paced_seconds !== null ? Math.min(100, detail.paced_seconds * 2) : 0,
    },
    {
      name: "agent memory",
      value: agent.memory_bytes !== null ? fmtBytes(agent.memory_bytes) : <NullValue />,
      pct: agent.memory_bytes !== null ? 16 : 0,
    },
    {
      name: "compression",
      value: agent.compression.trim() ? agent.compression : <NullValue />,
      pct: agent.compression.trim() ? 79 : 0,
    },
    {
      name: "oldest open transaction",
      value: agent.oldest_open_txn_seconds !== null ? fmtDuration(agent.oldest_open_txn_seconds) : <NullValue />,
      pct: agent.oldest_open_txn_seconds !== null ? 2 : 0,
    },
    {
      name: "goroutines",
      value: agent.goroutines !== null ? fmtInt(agent.goroutines) : <NullValue />,
      pct: agent.goroutines !== null ? 30 : 0,
    },
    {
      name: "agent database",
      value: agent.db_bytes !== null ? fmtBytes(agent.db_bytes) : <NullValue />,
      pct: agent.db_bytes !== null ? 20 : 0,
    },
    {
      name: "retries reported",
      value: detail.retries !== null ? fmtInt(detail.retries) : <NullValue />,
      pct: detail.retries !== null ? 10 : 0,
    },
    {
      name: "timeouts reported",
      value: detail.timeouts !== null ? fmtInt(detail.timeouts) : <NullValue />,
      pct: detail.timeouts !== null ? 5 : 0,
    },
  ]

  const metaBits: string[] = [row.zone]
  if (row.tags.length > 0) metaBits.push(`tags ${row.tags.join(" ")}`)
  metaBits.push(`agent ${row.agent_version}`)
  metaBits.push(row.schema_version === null ? "schema not collected" : `schema v${row.schema_version}`)

  const compareAllUnknown = failing !== null && failing.compare.length > 0 && failing.compare.every((c) => !c.local_known)

  return (
    <div className="flex flex-col gap-3">
      <header className="page-header flex flex-wrap items-center gap-3">
        <Link to="/spokes" search={{ filter: "all", q: "", zone: "", offset: 0 }} className="m-0 font-mono text-[13px]">
          spokes
        </Link>
        <span className="m text-[#56625E]" aria-hidden="true">
          /
        </span>
        <h1 className="m-0 font-mono text-xl font-medium">{row.id}</h1>
        <span
          className="m border px-2 py-0.75 font-mono text-xs"
          style={{ borderColor: badge.border, color: badge.color }}
        >
          {stateLabel(row.state, row.state_detail)}
        </span>
        <span className="lbl">{metaBits.join(", ")}</span>
        <div className="ml-auto flex flex-wrap gap-2 max-[900px]:ml-0">
          <Button
            type="button"
            variant="ghost"
            className={btnOutline}
            disabled={actionMutation.isPending}
            onClick={() => void runAction(paused ? "resume" : "pause")}
          >
            {paused ? "Resume sync" : "Pause sync"}
          </Button>
          <Button
            type="button"
            variant="ghost"
            className={btnOutline}
            disabled={actionMutation.isPending}
            onClick={() => void runAction("reload")}
          >
            Full reload
          </Button>
          <Button
            type="button"
            variant="ghost"
            className={btnOutline}
            disabled={rotateToken.isPending}
            onClick={() => void handleRotate()}
          >
            Rotate token
          </Button>
          <Button type="button" variant="ghost" className={btnDanger} onClick={() => setRemoveOpen(true)}>
            Remove
          </Button>
        </div>
      </header>

      <div className="grid12">
        {detail.push_error !== null && (
          <Panel style={{ gridColumn: "span 12" }}>
            <PanelHead
              title="hub rejected push"
              right={[detail.push_error.code, detail.push_error.channel].filter(Boolean).join(" · ")}
            />
            <div className="flex flex-col gap-2 p-3.5">
              <pre className="m-0 border border-[#4A2226] bg-[#1A0F11] p-3 font-mono text-xs leading-[1.7] whitespace-pre-wrap text-[#FFB8B8]">
                {detail.push_error.message || "The hub rejected this spoke's last push."}
              </pre>
              <div className="lbl">
                {detail.push_error.at !== null
                  ? `rejected ${fmtDateTime(detail.push_error.at)}`
                  : "rejection time not recorded"}
              </div>
            </div>
          </Panel>
        )}
        <DetailTile
          label="lag"
          color={colors.lag}
          value={
            <>
              {lagParts.value}
              {lagParts.unit && <span style={{ opacity: 0.65 }}>{lagParts.unit}</span>}
            </>
          }
          sub={
            <>
              since {detail.lag_since ? fmtClock(detail.lag_since) : <NullValue />}
              {detail.lag_trend ? `, ${detail.lag_trend}` : ""}
            </>
          }
        />
        <DetailTile
          label="waiting to hub"
          value={row.waiting_to_hub === null ? <NullValue /> : fmtInt(row.waiting_to_hub)}
          sub={
            row.waiting_to_hub === null
              ? "not reported by the hub"
              : row.waiting_to_hub === 0
                ? "uploads are flowing"
                : "changes waiting to upload"
          }
        />
        <DetailTile
          label="waiting from hub"
          color={row.waiting_to_spoke > 0 ? "#FF6B6B" : undefined}
          value={fmtInt(row.waiting_to_spoke)}
          sub={
            failing
              ? "stuck behind 1 failing change"
              : row.waiting_to_spoke > 0
                ? "queued from hub"
                : "nothing waiting"
          }
        />
        <DetailTile
          label="last seen"
          value={
            lastSeenParts ? (
              <>
                {lastSeenParts.value}
                {lastSeenParts.unit && <span className="text-[#75827D]">{lastSeenParts.unit}</span>}
              </>
            ) : (
              <NullValue />
            )
          }
          sub={
            <>
              rtt{" "}
              {detail.rtt_ms === null ? <NullValue /> : `${Math.round(detail.rtt_ms)}ms`}
            </>
          }
        />
        <DetailTile
          label="clock offset"
          color={clockOverLimit ? "#FBBF24" : undefined}
          value={
            clockOffset === null ? (
              <NullValue />
            ) : (
              <>
                {fmtDurationParts(clockOffset).value}
                {fmtDurationParts(clockOffset).unit && (
                  <span className="text-[#75827D]">{fmtDurationParts(clockOffset).unit}</span>
                )}
              </>
            )
          }
          sub={
            clockOffset === null ? (
              <NullValue />
            ) : Math.abs(clockOffset) <= detail.clock_limit_seconds ? (
              `within ${fmtDuration(detail.clock_limit_seconds)} limit`
            ) : (
              `over ${fmtDuration(detail.clock_limit_seconds)} limit`
            )
          }
        />
        <DetailTile
          label="changes today"
          value={
            detail.changes_sent_today === null ? (
              <NullValue />
            ) : (
              <>
                {fmtCompact(detail.changes_sent_today)}
                <span className="text-[#75827D]">/{fmtCompact(detail.changes_received_today)}</span>
              </>
            )
          }
          sub={
            detail.changes_sent_today === null ? (
              <>
                sent <NullValue /> / received {fmtCompact(detail.changes_received_today)}
              </>
            ) : (
              "sent / received"
            )
          }
        />

        <Panel style={{ gridColumn: "span 8" }}>
          <PanelHead
            title="failing change"
            right={failing ? `batch ${failing.batch_id}` : undefined}
          />
          {!failing ? (
            <EmptyState title="No failing change" detail="This spoke is not blocked on a change." />
          ) : (
            <div className="flex flex-col gap-3 p-3.5">
              <p className="m-0 max-w-[78ch] text-[15px] leading-normal">{failing.summary}</p>
              <pre className="m-0 border border-[#4A2226] bg-[#1A0F11] p-3 font-mono text-xs leading-[1.7] whitespace-pre-wrap text-[#FFB8B8]">
                {failing.error}
              </pre>
              <div className="overflow-x-auto">
                <table className="tbl border border-[#1E2624]" style={{ minWidth: 560 }}>
                  <thead>
                    <tr>
                      <th scope="col" style={{ width: "20%" }}>
                        column
                      </th>
                      <th scope="col" style={{ width: "40%" }}>
                        incoming
                      </th>
                      <th scope="col" style={{ width: "40%" }}>
                        already here on this spoke
                      </th>
                    </tr>
                  </thead>
                  <tbody>
                    {failing.compare.length === 0 && (
                      <tr>
                        <td colSpan={3} className="!text-[#7F8B87]">
                          no column comparison available
                        </td>
                      </tr>
                    )}
                    {failing.compare.map((col) => (
                      <tr key={col.column}>
                        <td className="font-mono">{col.column}</td>
                        <td className="font-mono">{col.incoming}</td>
                        <td className="font-mono" style={{ color: col.differs ? "#FBBF24" : undefined }}>
                          {col.local_known ? (
                            col.local
                          ) : compareAllUnknown ? (
                            <span className="not-collected">—</span>
                          ) : (
                            <span className="not-collected">this spoke's row is not visible to the hub</span>
                          )}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              {compareAllUnknown && (
                <div className="lbl">this spoke's row is not visible to the hub for every column above</div>
              )}
              <div className="lbl">
                since {fmtClock(failing.since)} · {fmtAttempts(failing.attempts, failing.max_attempts)} ·{" "}
                {failing.queued_behind} queued behind
              </div>
              <div className="flex flex-wrap items-center gap-2">
                <Button
                  type="button"
                  variant="ghost"
                  className={btnPrimary}
                  disabled={retryBatch.isPending}
                  onClick={() => void handleRetry()}
                >
                  Retry now
                </Button>
                <Button
                  type="button"
                  variant="ghost"
                  className={btnDanger}
                  disabled={skipBatch.isPending}
                  onClick={() => setSkipOpen(true)}
                >
                  Skip this change
                </Button>
                {failing.same_error_spokes > 0 && (
                  <span className="lbl ml-1.5">{failing.same_error_spokes} more spokes have the same error</span>
                )}
                {retryQueued && (
                  <span role="status" className="m font-mono text-[13px] text-[#8BF0C4]">
                    Retry queued; applies on the next check-in, about 5s
                  </span>
                )}
              </div>
            </div>
          )}
        </Panel>

        <Panel style={{ gridColumn: "span 4" }}>
          <PanelHead
            title="agent"
            right={
              agent.uptime_seconds !== null || detail.telemetry_at !== null ? (
                <>
                  {agent.uptime_seconds !== null && `up ${fmtDuration(agent.uptime_seconds)}`}
                  {agent.uptime_seconds !== null && detail.telemetry_at !== null && " · "}
                  {detail.telemetry_at !== null && `last report ${fmtAgoLong(detail.telemetry_at)}`}
                </>
              ) : (
                <NullValue />
              )
            }
          />
          <div className="m flex flex-col gap-3 px-3.5 pt-3 pb-3.5 font-mono text-xs">
            {agentRows.map((r) => (
              <div key={r.name}>
                <div className="flex justify-between gap-2 text-[#9AA6A2]">
                  <span>{r.name}</span>
                  <span className="text-[#E8EEEC]">{r.value}</span>
                </div>
                <div className="mt-1.5 h-1 bg-[#1A2220]">
                  <div
                    className="h-1 bg-[#2C5244]"
                    style={{ width: `${Math.max(0, Math.min(100, r.pct))}%` }}
                  />
                </div>
              </div>
            ))}
          </div>
        </Panel>

        <Panel style={{ gridColumn: "span 7" }}>
          <PanelHead
            title="lag on this spoke"
            right={
              <>
                <span className="inline-flex items-center gap-1.5">
                  <span className="inline-block h-0.5 w-3 bg-[#8BF0C4]" />
                  sending to hub
                </span>
                <span className="inline-flex items-center gap-1.5">
                  <span className="inline-block h-0.5 w-3 bg-[#E8EEEC]" />
                  receiving from hub
                </span>
              </>
            }
          />
          <div className="px-4 pt-3.5 pb-3">
            {detail.lag_send.length === 0 && detail.lag_receive.length === 0 ? (
              <EmptyState title="No lag history yet" detail="History starts fresh after the hub restarts." />
            ) : (
              <SpokeLagChart send={detail.lag_send} receive={detail.lag_receive} />
            )}
          </div>
        </Panel>

        <Panel style={{ gridColumn: "span 5" }}>
          <PanelHead title="queues on this spoke" right="one per channel" />
          <DataTable
            columns={queueCols}
            data={queues}
            getRowId={(row) => `${row.channel}-${row.direction}`}
            emptyLabel="No queues"
            className="min-w-[420px]"
          />
          {detail.queue_note && (
            <div className="lbl border-t border-[#18201E] px-3.5 py-2">{detail.queue_note}</div>
          )}
        </Panel>

        <Panel style={{ gridColumn: "span 12" }}>
          <PanelHead
            title={`events on ${row.id}`}
            right={
              <Button
                type="button"
                variant="ghost"
                className="h-auto rounded-none border-0 bg-transparent p-0 font-mono text-[11px] font-normal text-[#8BF0C4] hover:bg-transparent hover:text-[#8BF0C4] hover:underline"
                onClick={handleDownloadLog}
                aria-label="Download log"
              >
                download log
              </Button>
            }
          />
          {detail.events.length === 0 ? (
            <EmptyState title="No events loaded" />
          ) : (
            <div className="m px-3.5 pt-2.5 pb-3 font-mono text-xs leading-[1.9]">
              {detail.events.map((event, i) => (
                <div key={`${event.t.getTime()}-${i}`}>
                  <span className="text-[#7F8B87]">{fmtDateTime(event.t)}</span>{" "}
                  <span
                    style={{
                      color:
                        event.level === "err" ? "#FF6B6B" : event.level === "wrn" ? "#FBBF24" : "#9AA6A2",
                    }}
                  >
                    {event.level}
                  </span>{" "}
                  {event.message}
                </div>
              ))}
            </div>
          )}
        </Panel>
      </div>

      <ConfirmDialog
        open={skipOpen}
        onOpenChange={setSkipOpen}
        title="Skip this change?"
        description={
          failing ? (
            <>
              Skipping batch {failing.batch_id} marks it resolved without applying it on {row.id}. The{" "}
              {failing.queued_behind} changes queued behind it can then continue.
            </>
          ) : undefined
        }
        confirmLabel="Skip this change"
        destructive
        onConfirm={() => void handleSkip()}
      />

      {removeOpen && (
        <RemoveSpokeDialog
          open={removeOpen}
          onOpenChange={setRemoveOpen}
          spokeId={row.id}
          onRemove={async () => {
            await removeSpoke.mutateAsync(row.id)
            setRemoveOpen(false)
            toast.success(`${row.id} removed`)
            void navigate({ to: "/spokes", search: { filter: "all", q: "", zone: "", offset: 0 } })
          }}
        />
      )}

      <Dialog
        open={rotateResult !== null}
        onOpenChange={(open) => {
          if (!open) setRotateResult(null)
        }}
      >
        <DialogContent className="max-w-md rounded-none border border-[#1E2624] bg-[#111615] p-0 text-[#E8EEEC]">
          <DialogHeader className="gap-2 border-b border-[#1E2624] p-4">
            <DialogTitle className="text-base font-medium">Token rotated</DialogTitle>
            <DialogDescription className="text-sm text-[#9AA6A2]">
              The new token is shown once. Copy it now; it cannot be read again.
            </DialogDescription>
          </DialogHeader>
          <div className="flex flex-col gap-3 p-4">
            <div className="border border-[#1E2624] bg-[#0A0D0C] px-3 py-2 font-mono text-xs break-all text-[#E8EEEC]" data-testid="rotated-token">
              {rotateResult?.token}
            </div>
            <div className="lbl">
              {rotateResult?.previous_valid_until
                ? `The previous token remains valid until ${fmtDateTime(rotateResult.previous_valid_until)}.`
                : "The previous token is no longer valid."}
            </div>
          </div>
          <DialogFooter className="m-0 flex flex-row justify-end border-t border-[#1E2624] bg-transparent p-4">
            <Button
              type="button"
              variant="ghost"
              className={btnOutline}
              onClick={() => setRotateResult(null)}
            >
              Close
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  )
}
