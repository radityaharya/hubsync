import { useEffect, useMemo, useState } from "react"
import { useStore, useForm } from "@tanstack/react-form"
import { toast } from "sonner"
import { useApplyConfigMutation, usePlanConfigMutation } from "@/api/mutations"
import { useConfigQuery } from "@/api/queries"
import type { ConfigRoute, ConfigState, PlanResult } from "@/api/schema"
import { DataTable } from "@/components/common/DataTable"
import { ErrorPanel, errorMessage } from "@/components/common/ErrorPanel"
import { PageSkeleton } from "@/components/common/Loading"
import { Panel, PanelHead } from "@/components/common/Panel"
import { ConfirmDialog } from "@/components/common/ConfirmDialog"
import { fieldErrors } from "@/components/common/form"
import { btnOutline, btnPrimary, inputClass, selectTriggerClass } from "@/components/common/ui"
import { Button } from "@/components/ui/button"
import { Checkbox } from "@/components/ui/checkbox"
import { Input } from "@/components/ui/input"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs"
import { configChannelColumns, configTableColumns, type ChannelPatch, type TablePatch } from "./columns"
import {
  annotateYaml,
  previewChecks,
  previewPlan,
  workerSlots,
  yamlText,
  type EditorConfig,
} from "@/lib/yaml"
import { fmtAgo } from "@/lib/format"
import { editorConfigSchema } from "@/lib/validators"

type ConfigTab = "tables" | "channels" | "routes"

function cloneEditor(cfg: EditorConfig): EditorConfig {
  return JSON.parse(JSON.stringify(cfg)) as EditorConfig
}

function editorFromState(state: ConfigState): EditorConfig {
  return cloneEditor({ channels: state.channels, tables: state.tables, routes: state.routes })
}

function verbColor(verb: string): string {
  if (verb === "add") return "#8BF0C4"
  if (verb === "remove" || verb === "stop") return "#FF9B9B"
  return "#FBBF24"
}

function routeChanged(base: ConfigRoute | undefined, route: ConfigRoute): boolean {
  if (!base) return true
  return base.from !== route.from || base.to !== route.to || base.filter !== route.filter || base.lww !== route.lww
}

function ConfigEditor({
  initial,
  appliedMessage,
  onApplied,
}: {
  initial: ConfigState
  appliedMessage: string | null
  onApplied: (message: string) => void
}) {
  const base = useMemo<EditorConfig>(() => editorFromState(initial), [initial])
  const baseYaml = useMemo(() => yamlText(base), [base])
  const [tab, setTab] = useState<ConfigTab>("tables")
  const [planResult, setPlanResult] = useState<PlanResult | null>(null)
  const [plannedYaml, setPlannedYaml] = useState<string | null>(null)
  const [applyError, setApplyError] = useState<string | null>(null)
  const [confirmResult, setConfirmResult] = useState<PlanResult | null>(null)
  const planMutation = usePlanConfigMutation()
  const applyMutation = useApplyConfigMutation()

  const form = useForm({
    defaultValues: cloneEditor(base),
    validators: { onChange: editorConfigSchema },
    onSubmit: async () => {
      // Applying is driven by the header button; the form holds the draft.
    },
  })
  const values = useStore(form.store, (state) => state.values)
  const formErrorList = fieldErrors(useStore(form.store, (state) => state.errors) as unknown[])

  const rawYaml = yamlText(values)
  const isDirty = rawYaml !== baseYaml
  const annotated = useMemo(() => annotateYaml(values, base), [values, base])
  const localPlan = useMemo(() => previewPlan(values, base), [values, base])
  const localChecks = useMemo(() => previewChecks(values), [values])

  const serverPlan = plannedYaml === rawYaml ? planResult : null
  const planning = isDirty && plannedYaml !== rawYaml

  useEffect(() => {
    if (!isDirty) return
    const yaml = rawYaml
    const timer = window.setTimeout(() => {
      planMutation.mutate(
        { yaml, confirm: false },
        {
          onSuccess: (result) => {
            setPlanResult(result)
            setPlannedYaml(yaml)
          },
          onError: (err) => {
            setApplyError(errorMessage(err))
          },
        },
      )
    }, 500)
    return () => window.clearTimeout(timer)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [rawYaml, isDirty])

  const channelNames = useMemo(() => values.channels.map((c) => c.name), [values.channels])
  const updateTable = (name: string, patch: TablePatch) => {
    const current = form.getFieldValue("tables")
    form.setFieldValue(
      "tables",
      current.map((t) => (t.name === name ? { ...t, ...patch } : t)),
    )
  }
  const updateChannel = (name: string, patch: ChannelPatch) => {
    const current = form.getFieldValue("channels")
    form.setFieldValue(
      "channels",
      current.map((c) => (c.name === name ? { ...c, ...patch } : c)),
    )
  }
  const updateRoute = (index: number, patch: Partial<ConfigRoute>) => {
    const current = form.getFieldValue("routes")
    form.setFieldValue(
      "routes",
      current.map((r, i) => (i === index ? { ...r, ...patch } : r)),
    )
  }

  const tableColumns = useMemo(
    () => configTableColumns({ channelNames, baseTables: base.tables, onUpdate: updateTable }),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [channelNames, base.tables],
  )
  const channelColumns = useMemo(
    () => configChannelColumns({ baseChannels: base.channels, tables: values.tables, onUpdate: updateChannel }),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [base.channels, values.tables],
  )

  const serverHasChanges = serverPlan && serverPlan.valid ? serverPlan.changes.length : null
  const changeCount = serverHasChanges !== null ? serverHasChanges : localPlan.length
  const draftLabel =
    changeCount > 0
      ? `draft, ${changeCount} ${changeCount === 1 ? "change" : "changes"} from v${initial.version}`
      : `no changes from v${initial.version}`
  const nextVersion = initial.version + 1
  const blocked = serverPlan !== null && (!serverPlan.valid || serverPlan.blocked)
  const formInvalid = formErrorList.length > 0 || !editorConfigSchema.safeParse(values).success
  const applyDisabled =
    changeCount === 0 ||
    blocked ||
    formInvalid ||
    !isDirty ||
    applyMutation.isPending ||
    (serverPlan !== null && !serverPlan.valid)

  const liveMeta = [
    `live v${initial.version}`,
    initial.applied_by ? `applied by ${initial.applied_by}` : null,
    initial.applied_at ? fmtAgo(initial.applied_at) : null,
  ]
    .filter(Boolean)
    .join(", ")

  const discard = () => {
    form.reset(cloneEditor(base))
    setPlanResult(null)
    setPlannedYaml(null)
    setApplyError(null)
    setConfirmResult(null)
    planMutation.reset()
  }

  const downloadYaml = () => {
    const blob = new Blob([rawYaml], { type: "text/yaml;charset=utf-8" })
    const url = URL.createObjectURL(blob)
    const a = document.createElement("a")
    a.href = url
    a.download = "sync.yaml"
    document.body.appendChild(a)
    a.click()
    a.remove()
    URL.revokeObjectURL(url)
  }

  const applyYaml = async (confirm: boolean) => {
    setApplyError(null)
    try {
      const result = await applyMutation.mutateAsync({ yaml: rawYaml, confirm })
      if (!result.valid) {
        setApplyError(result.error || "sync.yaml did not parse")
        return
      }
      if (result.blocked) {
        setApplyError("This config is blocked by a failed check; fix the errors before applying.")
        return
      }
      if (result.needs_confirm) {
        setConfirmResult(result)
        return
      }
      if (result.applied) {
        setConfirmResult(null)
        const backfillNote = result.backfills.length
          ? ` Backfill required for: ${result.backfills.join(", ")}.`
          : ""
        onApplied(`Applied v${result.new_version}. Spokes pick it up on their next check-in.${backfillNote}`)
      }
    } catch (err) {
      setApplyError(errorMessage(err))
    }
  }

  const checks = serverPlan && serverPlan.valid
    ? serverPlan.checks.map((c) => ({
        glyph: c.severity === "pass" ? "✓" : c.severity === "warning" ? "!" : "✗",
        color: c.severity === "pass" ? "#8BF0C4" : c.severity === "warning" ? "#FBBF24" : "#FF6B6B",
        text: c.text,
        severity: c.severity,
        code: c.code,
      }))
    : localChecks.map((c) => ({ ...c, code: "" }))
  const errorChecks = checks.filter((c) => c.severity === "error").length
  const warnChecks = checks.filter((c) => c.severity === "warning").length
  const checkLabel = errorChecks > 0 ? `${errorChecks} must fix` : warnChecks > 0 ? `${warnChecks} to review` : "all pass"
  const checkColor = errorChecks > 0 ? "#FF6B6B" : warnChecks > 0 ? "#FBBF24" : "#8BF0C4"

  const plannedChanges = serverPlan && serverPlan.valid
    ? serverPlan.changes.map((c) => ({
        tag: c.verb,
        color: verbColor(c.verb),
        text: c.text,
        key: `${c.object}-${c.key}-${c.text}`,
      }))
    : localPlan.map((p, i) => ({ ...p, key: `${p.tag}-${i}-${p.text}` }))

  const slots = workerSlots(values)
  const workerSum = values.channels.reduce((a, c) => a + c.reserved_workers, 0)

  return (
    <div className="flex flex-col gap-3">
      <header className="page-header flex flex-wrap items-center gap-3">
        <h1 className="m-0 text-xl font-medium">Config</h1>
        <span
          className="m border px-2 py-0.75 font-mono text-xs"
          data-testid="draft-badge"
          style={{
            borderColor: changeCount > 0 ? "#6B5A2A" : "#26302D",
            color: changeCount > 0 ? "#FBBF24" : "#9AA6A2",
          }}
        >
          {draftLabel}
        </span>
        <span className="lbl">{liveMeta}</span>
        <div className="ml-auto flex flex-wrap gap-2 max-[900px]:ml-0">
          <Button
            type="button"
            variant="ghost"
            className={btnOutline}
            disabled={changeCount === 0}
            onClick={discard}
          >
            Discard changes
          </Button>
          <Button type="button" variant="ghost" className={btnOutline} onClick={downloadYaml}>
            Download YAML
          </Button>
          <Button
            type="button"
            variant="ghost"
            className={btnPrimary}
            disabled={applyDisabled}
            onClick={() => void applyYaml(false)}
          >
            {applyMutation.isPending ? "Applying…" : `Apply as v${nextVersion}`}
          </Button>
        </div>
      </header>

      {appliedMessage && (
        <div
          role="status"
          className="m border border-[#2C5244] bg-[#13261E] px-3.5 py-2.5 font-mono text-[13px] text-[#B8F5DA]"
        >
          {appliedMessage}
        </div>
      )}

      <div className="grid12">
        <Panel style={{ gridColumn: "span 7" }}>
          <Tabs
            value={tab}
            onValueChange={(value) => setTab(value as ConfigTab)}
            className="gap-0"
          >
            <div className="flex min-h-[38px] flex-wrap items-center justify-between gap-2 border-b border-[#1E2624]">
              <TabsList className="flex h-auto w-fit gap-0 rounded-none bg-transparent p-0">
                <TabsTrigger
                  value="tables"
                  className="h-[38px] rounded-none border-0 border-r border-r-[#1E2624] bg-transparent px-4 font-mono text-xs text-[#9AA6A2] data-[active]:bg-[#1A2422] data-[active]:text-[#E8EEEC]"
                >
                  tables <span className="text-[#7F8B87]">{values.tables.length}</span>
                </TabsTrigger>
                <TabsTrigger
                  value="channels"
                  className="h-[38px] rounded-none border-0 border-r border-r-[#1E2624] bg-transparent px-4 font-mono text-xs text-[#9AA6A2] data-[active]:bg-[#1A2422] data-[active]:text-[#E8EEEC]"
                >
                  channels <span className="text-[#7F8B87]">{values.channels.length}</span>
                </TabsTrigger>
                <TabsTrigger
                  value="routes"
                  className="h-[38px] rounded-none border-0 border-r border-r-[#1E2624] bg-transparent px-4 font-mono text-xs text-[#9AA6A2] data-[active]:bg-[#1A2422] data-[active]:text-[#E8EEEC]"
                >
                  routes <span className="text-[#7F8B87]">{values.routes.length}</span>
                </TabsTrigger>
              </TabsList>
              <span className="lbl pr-3.5">
                {tab === "tables" ? "which tables sync, and how" : tab === "channels" ? "queues, order and hub workers" : "where changes go"}
              </span>
            </div>

            <TabsContent value="tables">
              <DataTable
                columns={tableColumns}
                data={values.tables}
                getRowId={(row) => row.name}
                minWidth="540px"
                rowClassName={(row) => {
                  const b = base.tables.find((t) => t.name === row.name)
                  return !b || b.channel !== row.channel || b.capture !== row.capture || b.sync !== row.sync
                    ? "bg-[#13221C] hover:bg-[#13221C]"
                    : undefined
                }}
              />
              <div className="lbl border-t border-[#18201E] px-3.5 py-2.5 leading-relaxed">
                row: one trigger call per changed row, best for normal writes. statement: one call per SQL statement, best for tables changed in bulk.
              </div>
            </TabsContent>

            <TabsContent value="channels">
              <p className="m-0 max-w-[78ch] border-b border-[#18201E] px-3.5 py-3 text-[13px] leading-normal text-[#C9D2CF]">
                A channel is a queue. Each one keeps its own order, so a big backlog in one channel never delays another. Lower priority numbers are served first, and reserved workers are hub apply workers kept for that channel only.
              </p>
              <DataTable
                columns={channelColumns}
                data={values.channels}
                getRowId={(row) => row.name}
                minWidth="540px"
                rowClassName={(row) => {
                  const b = base.channels.find((c) => c.name === row.name)
                  return !b || b.priority !== row.priority || b.max_rows !== row.max_rows || b.reserved_workers !== row.reserved_workers
                    ? "bg-[#13221C] hover:bg-[#13221C]"
                    : undefined
                }}
              />
              <div className="border-t border-[#18201E] px-3.5 py-3">
                <div className="m flex justify-between font-mono">
                  <span className="lbl">hub apply workers reserved</span>
                  <span className="text-xs" style={{ color: workerSum > 16 ? "#FF6B6B" : "#E8EEEC" }}>
                    {workerSum} of 16
                  </span>
                </div>
                <div className="mt-2 flex gap-0.5">
                  {slots.map((slot, i) => (
                    <span
                      key={i}
                      title={slot.label}
                      className="h-3 flex-1 box-border border"
                      style={{ background: slot.bg, borderColor: slot.border }}
                    />
                  ))}
                </div>
              </div>
            </TabsContent>

            <TabsContent value="routes">
              <p className="m-0 max-w-[78ch] border-b border-[#18201E] px-3.5 py-3 text-[13px] leading-normal text-[#C9D2CF]">
                A route says where changes to a table go. A filter limits which rows each spoke receives. Last write wins lets several nodes edit the same rows; the newest edit is kept.
              </p>
              <div className="flex flex-col">
                {values.routes.map((route, i) => {
                  const changed = routeChanged(base.routes[i], route)
                  return (
                    <div
                      key={`${route.tables.join(",")}-${i}`}
                      className="flex flex-col gap-2.5 border-b border-[#18201E] px-3.5 py-3 last:border-b-0"
                      style={{
                        background: changed ? "#13221C" : "transparent",
                        boxShadow: changed ? "inset 2px 0 0 #8BF0C4" : undefined,
                      }}
                    >
                      <div className="flex flex-wrap gap-1.5">
                        {route.tables.map((t) => (
                          <span
                            key={t}
                            className="m border border-[#26302D] px-2 py-[3px] font-mono text-[11px] text-[#C9D2CF]"
                          >
                            {t}
                          </span>
                        ))}
                      </div>
                      <div className="flex flex-wrap items-center gap-2.5">
                        <label className="lbl flex items-center gap-1.5">
                          from
                          <Select
                            items={["hub", "spokes", "everyone"].map((v) => ({ label: v, value: v }))}
                            value={route.from}
                            onValueChange={(value) => {
                              if (typeof value === "string") updateRoute(i, { from: value })
                            }}
                          >
                            <SelectTrigger
                              aria-label={`From for route ${i + 1}`}
                              className={selectTriggerClass + " !h-7 !w-auto min-w-[96px] !border-[#26302D] !bg-[#0C100F]"}
                            >
                              <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                              {["hub", "spokes", "everyone"].map((v) => (
                                <SelectItem key={v} value={v} className="font-mono text-xs">
                                  {v}
                                </SelectItem>
                              ))}
                            </SelectContent>
                          </Select>
                        </label>
                        <span className="m text-[#7F8B87]" aria-hidden="true">
                          →
                        </span>
                        <label className="lbl flex items-center gap-1.5">
                          to
                          <Select
                            items={["hub", "spokes", "everyone"].map((v) => ({ label: v, value: v }))}
                            value={route.to}
                            onValueChange={(value) => {
                              if (typeof value === "string") updateRoute(i, { to: value })
                            }}
                          >
                            <SelectTrigger
                              aria-label={`To for route ${i + 1}`}
                              className={selectTriggerClass + " !h-7 !w-auto min-w-[96px] !border-[#26302D] !bg-[#0C100F]"}
                            >
                              <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                              {["hub", "spokes", "everyone"].map((v) => (
                                <SelectItem key={v} value={v} className="font-mono text-xs">
                                  {v}
                                </SelectItem>
                              ))}
                            </SelectContent>
                          </Select>
                        </label>
                        <label className="lbl flex min-w-[200px] flex-1 items-center gap-1.5">
                          filter
                          <Input
                            value={route.filter}
                            placeholder="all rows"
                            aria-label={`Filter for route ${i + 1}`}
                            onChange={(e) => updateRoute(i, { filter: e.target.value })}
                            className={inputClass + " !h-7 flex-1"}
                          />
                        </label>
                        <label className="lbl flex items-center gap-1.5">
                          <Checkbox
                            aria-label={`Last write wins for route ${i + 1}`}
                            checked={route.lww}
                            onCheckedChange={(checked) => updateRoute(i, { lww: checked === true })}
                            className="data-[checked]:border-[#8BF0C4] data-[checked]:bg-[#8BF0C4] data-[checked]:text-[#062419]"
                          />
                          last write wins
                        </label>
                      </div>
                    </div>
                  )
                })}
              </div>
            </TabsContent>
          </Tabs>
        </Panel>

        <div
          className="flex min-w-0 flex-col gap-px bg-[#1E2624]"
          style={{ gridColumn: "span 5" }}
        >
          <Panel>
            <PanelHead
              title="sync.yaml, generated"
              right={
                <span style={{ color: annotated.changed > 0 ? "#8BF0C4" : "#7F8B87" }}>
                  {annotated.changed > 0 ? `${annotated.changed} lines changed` : `matches v${initial.version}`}
                </span>
              }
            />
            <div className="max-h-[440px] overflow-x-auto overflow-y-auto py-2" data-testid="yaml-preview">
              {annotated.lines.map((line) => (
                <div key={line.n} className={`ln ${line.cls}`}>
                  <span className="n">{line.n}</span>
                  <span className={line.kc}>{line.k}</span>
                  <span className="pu">{line.colon}</span>
                  <span className="s">{line.v}</span>
                </div>
              ))}
            </div>
          </Panel>

          <Panel>
            <PanelHead
              title="what applying does"
              right={`${planning ? "planning… · " : ""}v${initial.version} to v${nextVersion}`}
            />
            <div className="flex flex-col gap-2 px-3.5 pt-2.5 pb-3 text-[13px] leading-normal">
              {applyError && (
                <div role="alert" className="border border-[#5A2A2E] bg-[#1E1214] px-3 py-2 text-xs text-[#FFB8B8]">
                  {applyError}
                </div>
              )}
              {serverPlan && !serverPlan.valid && (
                <div role="alert" className="border border-[#5A2A2E] bg-[#1E1214] px-3 py-2 font-mono text-xs text-[#FFB8B8]">
                  {serverPlan.error || "sync.yaml did not parse"}
                </div>
              )}
              {plannedChanges.map((change) => (
                <div key={change.key} className="flex gap-2.5">
                  <span className="m w-[30px] flex-none font-mono text-xs" style={{ color: change.color }}>
                    {change.tag}
                  </span>
                  <span>{change.text}</span>
                </div>
              ))}
              {plannedChanges.length === 0 && !(serverPlan && !serverPlan.valid) && (
                <div className="m font-mono text-xs text-[#7F8B87]">
                  no changes; the draft matches v{initial.version}
                </div>
              )}
              {formErrorList.length > 0 && (
                <div className="flex flex-col gap-1 text-xs text-[#FF9B9B]" role="alert">
                  {formErrorList.map((err) => (
                    <span key={err}>{err}</span>
                  ))}
                </div>
              )}
              {serverPlan?.valid && serverPlan.backfills.length > 0 && (
                <div className="lbl">backfills after apply: {serverPlan.backfills.join(", ")}</div>
              )}
            </div>
          </Panel>

          <Panel className="flex-1">
            <PanelHead
              title="checks"
              right={<span style={{ color: checkColor }}>{checkLabel}</span>}
            />
            <div className="flex flex-col gap-2 px-3.5 pt-2.5 pb-3 text-[13px] leading-normal">
              {serverPlan && !serverPlan.valid ? (
                <div className="lbl">fix the YAML error above to run checks</div>
              ) : (
                checks.map((check, i) => (
                  <div
                    key={`${check.glyph}-${i}-${check.text}`}
                    className="flex gap-2.5"
                    data-check-severity={check.severity}
                    data-check-code={check.code}
                  >
                    <span
                      className="m w-3.5 flex-none font-mono"
                      style={{ color: check.color }}
                      data-testid="check-glyph"
                    >
                      {check.glyph}
                    </span>
                    <span>{check.text}</span>
                  </div>
                ))
              )}
            </div>
          </Panel>
        </div>
      </div>

      <ConfirmDialog
        open={confirmResult !== null}
        onOpenChange={(open) => {
          if (!open) setConfirmResult(null)
        }}
        title={`Apply config as v${nextVersion}?`}
        description="Some of these changes need your confirmation before they are applied."
        confirmLabel={`Apply as v${nextVersion}`}
        onConfirm={() => void applyYaml(true)}
      >
        <div className="flex flex-col gap-2 text-[13px]">
          {(confirmResult?.changes ?? []).map((change, i) => (
            <div key={`${change.object}-${change.key}-${i}`} className="flex gap-2.5">
              <span className="m w-[30px] flex-none font-mono text-xs" style={{ color: verbColor(change.verb) }}>
                {change.verb}
              </span>
              <span>{change.text}</span>
            </div>
          ))}
          {confirmResult && confirmResult.changes.length === 0 && (
            <span className="lbl">no changes need confirmation</span>
          )}
        </div>
      </ConfirmDialog>
    </div>
  )
}

export default function ConfigPage() {
  const query = useConfigQuery()
  const [appliedMessage, setAppliedMessage] = useState<string | null>(null)

  if (query.isPending) return <PageSkeleton />
  if (query.isError) {
    return (
      <ErrorPanel
        title="Could not load Config"
        error={query.error}
        onRetry={() => {
          void query.refetch()
        }}
      />
    )
  }

  return (
    <ConfigEditor
      key={`${query.data.version}-${query.data.yaml}`}
      initial={query.data}
      appliedMessage={appliedMessage}
      onApplied={(message) => {
        setAppliedMessage(message)
        toast.success(message)
      }}
    />
  )
}
