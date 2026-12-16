import { useForm } from "@tanstack/react-form"
import { toast } from "sonner"
import { useCredentialsMutation } from "@/api/mutations"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import { fieldErrors } from "@/components/common/form"
import { btnPrimary, inputClass } from "@/components/common/ui"
import { errorMessage } from "@/components/common/ErrorPanel"
import { credentialsFormSchema } from "@/lib/validators"

export function ChangePasswordForm({
  currentUsername,
  submitLabel = "Change password",
  onSuccess,
}: {
  currentUsername: string
  submitLabel?: string
  onSuccess?: () => void
}) {
  const credentials = useCredentialsMutation()
  const form = useForm({
    defaultValues: {
      current_password: "",
      new_username: "",
      new_password: "",
      confirm_password: "",
    },
    validators: { onChange: credentialsFormSchema(currentUsername) },
    onSubmit: async ({ value, formApi }) => {
      try {
        await credentials.mutateAsync({
          current_password: value.current_password,
          new_username: value.new_username,
          new_password: value.new_password,
        })
        toast.success("Credentials updated")
        formApi.reset()
        onSuccess?.()
      } catch (err) {
        toast.error(errorMessage(err))
      }
    },
  })

  const serverError = credentials.error ? errorMessage(credentials.error) : null

  return (
    <form
      className="flex flex-col gap-4"
      onSubmit={(e) => {
        e.preventDefault()
        e.stopPropagation()
        void form.handleSubmit()
      }}
      noValidate
    >
      {serverError && (
        <div role="alert" className="border border-[#5A2A2E] bg-[#1E1214] px-3 py-2 text-sm text-[#FFB8B8]">
          {serverError}
        </div>
      )}
      <form.Field
        name="current_password"
        children={(field) => {
          const errors = fieldErrors(field.state.meta.errors)
          return (
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="cp-current" className="lbl">
                current password
              </Label>
              <Input
                id="cp-current"
                type="password"
                autoComplete="current-password"
                value={field.state.value}
                onBlur={field.handleBlur}
                onChange={(e) => field.handleChange(e.target.value)}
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
      <form.Field
        name="new_username"
        children={(field) => {
          const errors = fieldErrors(field.state.meta.errors)
          return (
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="cp-username" className="lbl">
                new username, optional
              </Label>
              <Input
                id="cp-username"
                autoComplete="username"
                placeholder={currentUsername}
                value={field.state.value}
                onBlur={field.handleBlur}
                onChange={(e) => field.handleChange(e.target.value)}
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
      <form.Field
        name="new_password"
        children={(field) => {
          const errors = fieldErrors(field.state.meta.errors)
          return (
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="cp-new" className="lbl">
                new password
              </Label>
              <Input
                id="cp-new"
                type="password"
                autoComplete="new-password"
                value={field.state.value}
                onBlur={field.handleBlur}
                onChange={(e) => field.handleChange(e.target.value)}
                className={inputClass}
                aria-invalid={errors.length > 0}
              />
              <span className="lbl">at least 12 characters and not the username</span>
              {errors.map((err) => (
                <span key={err} className="text-xs text-[#FF9B9B]" role="alert">
                  {err}
                </span>
              ))}
            </div>
          )
        }}
      />
      <form.Field
        name="confirm_password"
        children={(field) => {
          const errors = fieldErrors(field.state.meta.errors)
          return (
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="cp-confirm" className="lbl">
                confirm new password
              </Label>
              <Input
                id="cp-confirm"
                type="password"
                autoComplete="new-password"
                value={field.state.value}
                onBlur={field.handleBlur}
                onChange={(e) => field.handleChange(e.target.value)}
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
      <form.Subscribe
        selector={(state) => [state.canSubmit, state.isSubmitting] as const}
        children={([canSubmit, isSubmitting]) => (
          <Button type="submit" variant="ghost" className={btnPrimary} disabled={!canSubmit || isSubmitting || credentials.isPending}>
            {credentials.isPending || isSubmitting ? "Saving…" : submitLabel}
          </Button>
        )}
      />
    </form>
  )
}
