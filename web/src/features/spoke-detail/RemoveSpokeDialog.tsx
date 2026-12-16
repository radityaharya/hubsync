import { useState } from "react"
import { useForm } from "@tanstack/react-form"
import { Button } from "@/components/ui/button"
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "@/components/ui/dialog"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import { fieldErrors } from "@/components/common/form"
import { errorMessage } from "@/components/common/ErrorPanel"
import { btnDanger, btnOutline, inputClass } from "@/components/common/ui"
import { removeConfirmSchema } from "@/lib/validators"

export function RemoveSpokeDialog({
  open,
  onOpenChange,
  spokeId,
  onRemove,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  spokeId: string
  onRemove: () => Promise<unknown>
}) {
  const [submitError, setSubmitError] = useState<string | null>(null)
  const form = useForm({
    defaultValues: { confirm: "" },
    validators: { onChange: removeConfirmSchema(spokeId) },
    onSubmit: async ({ value, formApi }) => {
      if (value.confirm !== spokeId) return
      setSubmitError(null)
      try {
        await onRemove()
        formApi.reset()
      } catch (err) {
        setSubmitError(errorMessage(err))
      }
    },
  })

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-md rounded-none border border-[#1E2624] bg-[#111615] p-0 text-[#E8EEEC]">
        <DialogHeader className="gap-2 border-b border-[#1E2624] p-4">
          <DialogTitle className="text-base font-medium">Remove {spokeId}?</DialogTitle>
          <DialogDescription className="text-sm text-[#9AA6A2]">
            This disables the spoke, rotates it out and deletes hub-side state. Type the spoke id to confirm.
          </DialogDescription>
        </DialogHeader>
        <form
          className="flex flex-col gap-3 p-4"
          onSubmit={(e) => {
            e.preventDefault()
            e.stopPropagation()
            void form.handleSubmit()
          }}
          noValidate
        >
          <form.Field
            name="confirm"
            children={(field) => {
              const errors = fieldErrors(field.state.meta.errors)
              return (
                <div className="flex flex-col gap-1.5">
                  <Label htmlFor="remove-spoke-confirm" className="lbl">
                    type {spokeId} to confirm
                  </Label>
                  <Input
                    id="remove-spoke-confirm"
                    value={field.state.value}
                    onBlur={field.handleBlur}
                    onChange={(e) => field.handleChange(e.target.value)}
                    placeholder={spokeId}
                    className={inputClass}
                    aria-invalid={errors.length > 0}
                  />
                  {errors.map((err) => (
                    <span key={err} className="text-xs text-[#FF9B9B]" role="alert">
                      {err}
                    </span>
                  ))}
                </div>
              )
            }}
          />
          {submitError && (
            <div role="alert" className="border border-[#5A2A2E] bg-[#1E1214] px-3 py-2 text-xs text-[#FFB8B8]">
              {submitError}
            </div>
          )}
          <DialogFooter className="m-0 flex flex-row justify-end gap-2 border-0 bg-transparent p-0">
            <Button type="button" variant="ghost" className={btnOutline} onClick={() => onOpenChange(false)}>
              Cancel
            </Button>
            <form.Subscribe
              selector={(state) => [state.canSubmit, state.isSubmitting] as const}
              children={([canSubmit, isSubmitting]) => (
                <Button
                  type="submit"
                  variant="ghost"
                  className={btnDanger}
                  disabled={!canSubmit || isSubmitting}
                >
                  {isSubmitting ? "Removing…" : "Remove spoke"}
                </Button>
              )}
            />
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}
