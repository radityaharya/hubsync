import { useState } from "react"
import { useForm } from "@tanstack/react-form"
import { ApiError } from "@/api/client"
import { useLoginMutation } from "@/api/mutations"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import { fieldErrors } from "@/components/common/form"
import { btnPrimary, inputClass } from "@/components/common/ui"
import { loginFormSchema } from "@/lib/validators"

export function LoginPage() {
  const login = useLoginMutation()
  const [serverError, setServerError] = useState<string | null>(null)
  const form = useForm({
    defaultValues: { username: "", password: "" },
    validators: { onChange: loginFormSchema },
    onSubmit: async ({ value }) => {
      setServerError(null)
      try {
        await login.mutateAsync(value)
      } catch (err) {
        if (err instanceof ApiError) {
          if (err.status === 429) {
            const seconds = err.retryAfter ?? 0
            setServerError(
              seconds > 0
                ? `Too many attempts. Try again in ${seconds} second${seconds === 1 ? "" : "s"}.`
                : "Too many attempts. Try again later.",
            )
          } else if (err.status === 401) {
            setServerError("Wrong username or password.")
          } else {
            setServerError(err.message)
          }
        } else if (err instanceof Error) {
          setServerError(err.message)
        } else {
          setServerError("Could not sign in.")
        }
      }
    },
  })

  return (
    <div className="flex min-h-screen items-center justify-center bg-[#0C100F] px-4 py-10 text-[#E8EEEC]">
      <div className="w-full max-w-sm border border-[#1E2624] bg-[#111615]">
        <div className="flex items-center gap-2.5 border-b border-[#1E2624] px-4 py-3.5">
          <span className="grid grid-cols-2 gap-0.5" aria-hidden="true">
            <span className="h-2 w-2 bg-[#8BF0C4]" />
            <span className="h-2 w-2 bg-[#2C5244]" />
            <span className="h-2 w-2 bg-[#3D5A50]" />
            <span className="h-2 w-2 bg-[#8BF0C4]" />
          </span>
          <span className="font-mono text-[15px] font-medium">hubsync</span>
          <span className="lbl ml-auto">console</span>
        </div>
        <form
          className="flex flex-col gap-4 p-4"
          onSubmit={(e) => {
            e.preventDefault()
            e.stopPropagation()
            void form.handleSubmit()
          }}
          noValidate
        >
          <div>
            <h1 className="m-0 text-lg font-medium">Sign in</h1>
            <p className="lbl mt-1 leading-relaxed">Use the admin credentials printed by the hub on first start.</p>
          </div>
          {serverError && (
            <div
              role="alert"
              className="border border-[#5A2A2E] bg-[#1E1214] px-3 py-2 text-sm text-[#FFB8B8]"
            >
              {serverError}
            </div>
          )}
          <form.Field
            name="username"
            children={(field) => {
              const errors = fieldErrors(field.state.meta.errors)
              return (
                <div className="flex flex-col gap-1.5">
                  <Label htmlFor="login-username" className="lbl">
                    username
                  </Label>
                  <Input
                    id="login-username"
                    name={field.name}
                    autoComplete="username"
                    value={field.state.value}
                    onBlur={field.handleBlur}
                    onChange={(e) => field.handleChange(e.target.value)}
                    className={inputClass}
                    aria-invalid={errors.length > 0}
                    aria-describedby={errors.length ? "login-username-error" : undefined}
                  />
                  {errors.map((err) => (
                    <span key={err} id="login-username-error" className="text-xs text-[#FF9B9B]" role="alert">
                      {err}
                    </span>
                  ))}
                </div>
              )
            }}
          />
          <form.Field
            name="password"
            children={(field) => {
              const errors = fieldErrors(field.state.meta.errors)
              return (
                <div className="flex flex-col gap-1.5">
                  <Label htmlFor="login-password" className="lbl">
                    password
                  </Label>
                  <Input
                    id="login-password"
                    name={field.name}
                    type="password"
                    autoComplete="current-password"
                    value={field.state.value}
                    onBlur={field.handleBlur}
                    onChange={(e) => field.handleChange(e.target.value)}
                    className={inputClass}
                    aria-invalid={errors.length > 0}
                    aria-describedby={errors.length ? "login-password-error" : undefined}
                  />
                  {errors.map((err) => (
                    <span key={err} id="login-password-error" className="text-xs text-[#FF9B9B]" role="alert">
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
              <Button type="submit" variant="ghost" className={btnPrimary} disabled={!canSubmit || isSubmitting || login.isPending}>
                {login.isPending || isSubmitting ? "Signing in…" : "Sign in"}
              </Button>
            )}
          />
        </form>
      </div>
    </div>
  )
}
