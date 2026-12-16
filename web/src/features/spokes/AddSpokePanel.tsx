import { useState } from "react"
import { useForm } from "@tanstack/react-form"
import { toast } from "sonner"
import { useCreateSpokeMutation } from "@/api/mutations"
import type { NewSpokeResult } from "@/api/schema"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs"
import { fieldErrors } from "@/components/common/form"
import { errorMessage } from "@/components/common/ErrorPanel"
import { btnOutline, btnPrimary, inputClass, selectTriggerClass } from "@/components/common/ui"
import { newSpokeFormSchema } from "@/lib/validators"

type InstallMethod = "docker" | "systemd" | "windows"

export function AddSpokePanel({
  nextId,
  zones,
  onClose,
}: {
  nextId: string
  zones: string[]
  onClose: () => void
}) {
  const createSpoke = useCreateSpokeMutation()
  const [result, setResult] = useState<NewSpokeResult | null>(null)
  const [step, setStep] = useState(1)
  const [method, setMethod] = useState<InstallMethod>("docker")
  const zoneOptions = zones.length > 0 ? zones : ["zone-a", "zone-b", "zone-c", "zone-d", "zone-e", "zone-f", "zone-g", "zone-h"]
  const defaultZone = zoneOptions.includes("zone-c") ? "zone-c" : zoneOptions[0]
  const form = useForm({
    defaultValues: { id: nextId, zone: defaultZone, tags: "pilot, ssd" },
    validators: { onChange: newSpokeFormSchema },
    onSubmit: async ({ value }) => {
      try {
        const created = await createSpoke.mutateAsync({
          id: value.id.trim(),
          zone: value.zone,
          tags: value.tags
            .split(",")
            .map((t) => t.trim())
            .filter(Boolean),
        })
        setResult(created)
        setStep(2)
        setMethod("docker")
      } catch (err) {
        toast.error(errorMessage(err))
      }
    },
  })

  const snippet = result ? result.install[method] : ""

  return (
    <div className="flex flex-1 flex-col gap-4 p-3.5">
      <ol className="m flex list-none gap-0.5 p-0 text-[11px]" aria-label="Add spoke steps">
        <li
          className="flex-1 border-t-2 pt-1.5"
          style={{
            borderColor: step >= 1 ? "#8BF0C4" : "#3A4642",
            color: step >= 1 ? "#8BF0C4" : "#7F8B87",
          }}
        >
          1 identify
        </li>
        <li
          className="flex-1 border-t-2 pt-1.5"
          style={{
            borderColor: step >= 2 ? "#8BF0C4" : "#3A4642",
            color: step >= 2 ? "#8BF0C4" : "#7F8B87",
          }}
        >
          2 install agent
        </li>
        <li
          className="flex-1 border-t-2 pt-1.5"
          style={{
            borderColor: step >= 3 ? "#8BF0C4" : "#3A4642",
            color: step >= 3 ? "#8BF0C4" : "#7F8B87",
          }}
        >
          3 first sync
        </li>
      </ol>

      {!result && (
        <form
          className="flex flex-col gap-4"
          onSubmit={(e) => {
            e.preventDefault()
            e.stopPropagation()
            void form.handleSubmit()
          }}
          noValidate
        >
          <div className="flex gap-2.5">
            <form.Field
              name="id"
              children={(field) => {
                const errors = fieldErrors(field.state.meta.errors)
                return (
                  <div className="flex min-w-0 flex-1 flex-col gap-1.5">
                    <Label htmlFor="add-spoke-id" className="lbl">
                      spoke id
                    </Label>
                    <Input
                      id="add-spoke-id"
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
              name="zone"
              children={(field) => (
                <div className="flex w-[110px] flex-col gap-1.5">
                  <Label htmlFor="add-spoke-zone" className="lbl">
                    zone
                  </Label>
                  <Select
                    items={zoneOptions.map((z) => ({ label: z, value: z }))}
                    value={field.state.value}
                    onValueChange={(value) => {
                      if (typeof value === "string") field.handleChange(value)
                    }}
                  >
                    <SelectTrigger id="add-spoke-zone" className={selectTriggerClass} aria-label="Zone">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      {zoneOptions.map((zone) => (
                        <SelectItem key={zone} value={zone} className="font-mono text-xs">
                          {zone}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>
              )}
            />
          </div>
          <form.Field
            name="tags"
            children={(field) => {
              const errors = fieldErrors(field.state.meta.errors)
              return (
                <div className="flex flex-col gap-1.5">
                  <Label htmlFor="add-spoke-tags" className="lbl">
                    tags, comma separated
                  </Label>
                  <Input
                    id="add-spoke-tags"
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
          {createSpoke.isError && (
            <div role="alert" className="border border-[#5A2A2E] bg-[#1E1214] px-3 py-2 text-xs text-[#FFB8B8]">
              {errorMessage(createSpoke.error)}
            </div>
          )}
          <div className="flex justify-end gap-2">
            <Button type="button" variant="ghost" className={btnOutline} onClick={onClose}>
              Cancel
            </Button>
            <form.Subscribe
              selector={(state) => [state.canSubmit, state.isSubmitting] as const}
              children={([canSubmit, isSubmitting]) => (
                <Button
                  type="submit"
                  variant="ghost"
                  className={btnPrimary}
                  disabled={!canSubmit || isSubmitting || createSpoke.isPending}
                >
                  {createSpoke.isPending ? "Creating…" : "Create token"}
                </Button>
              )}
            />
          </div>
        </form>
      )}

      {result && (
        <>
          <div className="border border-[#6B5A2A] bg-[#1C1B12] px-3 py-2.5">
            <div className="lbl text-[#FBBF24]">token for {result.id}, shown once</div>
            <div className="mt-1 font-mono text-xs break-all text-[#E8EEEC]" data-testid="new-spoke-token">
              {result.token}
            </div>
          </div>
          <div>
            <div className="mb-1.5 flex items-center justify-between gap-2">
              <Tabs value={method} onValueChange={(value) => setMethod(value as InstallMethod)}>
                <TabsList aria-label="Install method" className="flex h-auto gap-0 rounded-none border border-[#26302D] bg-transparent p-0">
                  {(["docker", "systemd", "windows"] as InstallMethod[]).map((m, i) => (
                    <TabsTrigger
                      key={m}
                      value={m}
                      className={`h-6 rounded-none border-0 px-2 font-mono text-[11px] data-[active]:bg-[#E8EEEC] data-[active]:text-[#0C100F] ${
                        i > 0 ? "border-l border-l-[#26302D]" : ""
                      }`}
                    >
                      {m}
                    </TabsTrigger>
                  ))}
                </TabsList>
                <TabsContent value={method} className="hidden" />
              </Tabs>
              <Button
                type="button"
                variant="ghost"
                className="h-6 rounded-none border border-[#26302D] bg-transparent px-2 font-mono text-[11px] text-[#E8EEEC] hover:bg-[#141A18]"
                onClick={async () => {
                  try {
                    await navigator.clipboard.writeText(snippet)
                    toast.success("Install command copied")
                  } catch {
                    toast.error("Could not copy to the clipboard")
                  }
                }}
              >
                copy
              </Button>
            </div>
            <pre className="m-0 border border-[#1E2624] bg-[#0A0D0C] p-3 font-mono text-[11.5px] leading-[1.7] break-all whitespace-pre-wrap text-[#C9D2CF]">
              {snippet}
            </pre>
            <div className="lbl mt-1.5">the token is shown once and expires in 24h if unused</div>
          </div>
          <div className="border border-[#1E2624]">
            <div className="lbl border-b border-[#1E2624] px-3 py-2">first sync checklist</div>
            <div className="m flex flex-col gap-2 px-3 py-2 font-mono text-xs">
              {result.checklist.map((item, i) => (
                <div key={item} className="flex gap-2.5">
                  <span style={{ width: 14, color: i === 0 ? "#7F8B87" : "#3A4642" }}>·</span>
                  <span style={{ color: i === 0 ? "#9AA6A2" : "#7F8B87" }}>{item}</span>
                </div>
              ))}
            </div>
          </div>
          <div className="flex justify-end gap-2">
            <Button type="button" variant="ghost" className={btnOutline} onClick={onClose}>
              Close
            </Button>
          </div>
        </>
      )}
    </div>
  )
}
