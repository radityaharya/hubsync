import type { ReactNode } from "react"
import {
  AlertDialog,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog"
import { Button } from "@/components/ui/button"
import { btnDanger, btnOutline, btnPrimary } from "./ui"
import { cn } from "cn"

export function ConfirmDialog({
  open,
  onOpenChange,
  title,
  description,
  confirmLabel = "Confirm",
  cancelLabel = "Cancel",
  destructive = false,
  onConfirm,
  children,
  confirmDisabled = false,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  title: string
  description?: ReactNode
  confirmLabel?: string
  cancelLabel?: string
  destructive?: boolean
  onConfirm: () => void
  children?: ReactNode
  confirmDisabled?: boolean
}) {
  return (
    <AlertDialog open={open} onOpenChange={onOpenChange}>
      <AlertDialogContent className="max-w-md rounded-none border border-[#1E2624] bg-[#111615] p-0 text-[#E8EEEC]">
        <AlertDialogHeader className="gap-2 p-4 pb-2">
          <AlertDialogTitle className="text-base font-medium text-[#E8EEEC]">{title}</AlertDialogTitle>
          {description && (
            <AlertDialogDescription className="text-sm text-[#9AA6A2]">{description}</AlertDialogDescription>
          )}
        </AlertDialogHeader>
        {children && <div className="px-4 pb-2">{children}</div>}
        <AlertDialogFooter className="m-0 flex flex-row justify-end gap-2 border-t border-[#1E2624] bg-transparent p-4">
          <AlertDialogCancel variant="ghost" className={btnOutline}>
            {cancelLabel}
          </AlertDialogCancel>
          <Button
            variant="ghost"
            className={cn(destructive ? btnDanger : btnPrimary)}
            disabled={confirmDisabled}
            onClick={onConfirm}
          >
            {confirmLabel}
          </Button>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  )
}
