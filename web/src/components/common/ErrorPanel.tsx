import { ApiError } from "@/api/client"
import { Button } from "@/components/ui/button"
import { btnOutline } from "./ui"

export function errorMessage(error: unknown): string {
  if (error instanceof ApiError) {
    return error.message
  }
  if (error instanceof Error) return error.message
  return "unknown error"
}

export function ErrorPanel({
  title = "Could not load this view",
  error,
  onRetry,
}: {
  title?: string
  error: unknown
  onRetry?: () => void
}) {
  return (
    <div
      role="alert"
      className="flex flex-col gap-3 border border-[#5A2A2E] bg-[#1E1214] p-4 text-sm text-[#FFB8B8]"
    >
      <div>
        <div className="font-medium text-[#FF9B9B]">{title}</div>
        <div className="mt-1 font-mono text-xs break-words text-[#FFB8B8]">{errorMessage(error)}</div>
      </div>
      {onRetry && (
        <div>
          <Button variant="ghost" className={btnOutline} onClick={onRetry}>
            Retry
          </Button>
        </div>
      )}
    </div>
  )
}
