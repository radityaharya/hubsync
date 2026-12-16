import { Skeleton } from "@/components/ui/skeleton"

export function LoadingPage({ label = "Loading console" }: { label?: string }) {
  return (
    <div className="flex min-h-screen items-center justify-center bg-[#0C100F] text-[#9AA6A2]" role="status" aria-label={label}>
      <div className="flex flex-col items-center gap-3">
        <div className="grid grid-cols-2 gap-0.5" aria-hidden="true">
          <span className="h-2 w-2 bg-[#8BF0C4]" />
          <span className="h-2 w-2 bg-[#2C5244]" />
          <span className="h-2 w-2 bg-[#3D5A50]" />
          <span className="h-2 w-2 bg-[#8BF0C4]" />
        </div>
        <span className="lbl">loading…</span>
      </div>
    </div>
  )
}

export function PageSkeleton() {
  return (
    <div className="flex flex-col gap-3" aria-busy="true" aria-label="Loading">
      <div className="flex items-center gap-3">
        <Skeleton className="h-6 w-40 rounded-none bg-[#141A18]" />
        <Skeleton className="h-4 w-56 rounded-none bg-[#141A18]" />
      </div>
      <Skeleton className="h-12 w-full rounded-none bg-[#111615]" />
      <div className="grid grid-cols-12 gap-px bg-[#1E2624] p-px">
        {Array.from({ length: 6 }, (_, i) => (
          <Skeleton key={i} className="col-span-4 h-40 rounded-none bg-[#111615] lg:col-span-2" />
        ))}
      </div>
      <div className="grid grid-cols-12 gap-px bg-[#1E2624] p-px">
        <Skeleton className="col-span-7 h-64 rounded-none bg-[#111615]" />
        <Skeleton className="col-span-5 h-64 rounded-none bg-[#111615]" />
      </div>
    </div>
  )
}

export function EmptyState({ title, detail }: { title: string; detail?: string }) {
  return (
    <div className="flex flex-col items-center justify-center gap-1 px-4 py-10 text-center">
      <div className="text-sm text-[#9AA6A2]">{title}</div>
      {detail && <div className="lbl">{detail}</div>}
    </div>
  )
}
