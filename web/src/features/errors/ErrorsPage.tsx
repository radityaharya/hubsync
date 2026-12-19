import { useMemo } from "react"
import { useNavigate } from "@tanstack/react-router"
import { useErrorsQuery } from "@/api/queries"
import { DataTable } from "@/components/common/DataTable"
import { PageSkeleton } from "@/components/common/Loading"
import { ErrorPanel } from "@/components/common/ErrorPanel"
import { Panel, PanelHead } from "@/components/common/Panel"
import { deadLetterColumns, errorGroupColumns } from "./columns"
import { fmtInt } from "@/lib/format"

export default function ErrorsPage() {
  const query = useErrorsQuery()
  const navigate = useNavigate()
  const groupCols = useMemo(() => errorGroupColumns(), [])
  const deadCols = useMemo(() => deadLetterColumns(), [])

  if (query.isPending) return <PageSkeleton />
  if (query.isError) {
    return (
      <ErrorPanel
        title="Could not load Errors"
        error={query.error}
        onRetry={() => {
          void query.refetch()
        }}
      />
    )
  }

  const data = query.data

  return (
    <div className="flex flex-col gap-3">
      <header className="page-header flex flex-wrap items-center gap-3">
        <h1 className="m-0 text-xl font-medium">Errors</h1>
        <span className="lbl">
          {fmtInt(data.groups.length)} groups, {fmtInt(data.dead_letters.length)} dead letters
        </span>
        {data.failed_batches_truncated && (
          <span className="lbl text-[#FBBF24]" title="Older failed batches exist; counts and first seen only cover the newest 1,000">
            newest 1,000 failed batches only
          </span>
        )}
      </header>

      <div className="grid12">
        <Panel style={{ gridColumn: "span 12" }}>
          <PanelHead title="error groups" right={`${fmtInt(data.groups.length)} groups`} />
          <DataTable
            columns={groupCols}
            data={data.groups}
            getRowId={(row) => `${row.kind}-${row.title}-${row.first.getTime()}`}
            minWidth="980px"
            onRowClick={(row) => {
              const first = row.spokes[0]
              if (first) void navigate({ to: "/spokes/$spokeId", params: { spokeId: first } })
            }}
            emptyLabel="No error groups"
          />
        </Panel>

        <Panel style={{ gridColumn: "span 12" }}>
          <PanelHead title="dead letters" right={`${fmtInt(data.dead_letters.length)} batches`} />
          <DataTable
            columns={deadCols}
            data={data.dead_letters}
            getRowId={(row) => String(row.id)}
            minWidth="900px"
            emptyLabel="No dead letters"
          />
        </Panel>
      </div>
    </div>
  )
}
