import { useLogoutMutation } from "@/api/mutations"
import { useNavigate } from "@tanstack/react-router"
import { Button } from "@/components/ui/button"
import { btnOutline } from "@/components/common/ui"
import { ChangePasswordForm } from "./ChangePasswordForm"

export function ChangePasswordPage({ username, forced = false }: { username: string; forced?: boolean }) {
  const logout = useLogoutMutation()
  const navigate = useNavigate()

  return (
    <div className="flex min-h-screen items-center justify-center bg-[#0C100F] px-4 py-10 text-[#E8EEEC]">
      <div className="w-full max-w-md border border-[#1E2624] bg-[#111615]">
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
        <div className="flex flex-col gap-4 p-4">
          <div>
            <h1 className="m-0 text-lg font-medium">
              {forced ? "Change the initial password" : "Change credentials"}
            </h1>
            <p className="lbl mt-1 leading-relaxed">
              {forced
                ? "The hub generated a password on first start. Set a new one to continue."
                : `Signed in as ${username}. Changing the password signs out every other session.`}
            </p>
          </div>
          <ChangePasswordForm currentUsername={username} submitLabel={forced ? "Set new password" : "Update credentials"} />
          {forced && (
            <div className="border-t border-[#1E2624] pt-3">
              <Button
                variant="ghost"
                className={btnOutline}
                onClick={() => {
                  logout.mutate(undefined, {
                    onSuccess: () => {
                      void navigate({ to: "/login" })
                    },
                  })
                }}
              >
                Sign out
              </Button>
            </div>
          )}
        </div>
      </div>
    </div>
  )
}
