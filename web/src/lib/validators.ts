import { z } from "zod"
import { ConfigChannelSchema, ConfigRouteSchema, ConfigTableSchema } from "@/api/schema"

export const loginFormSchema = z.object({
  username: z.string().trim().min(1, "Enter the username"),
  password: z.string().min(1, "Enter the password"),
})

export type LoginFormValues = z.infer<typeof loginFormSchema>

export function credentialsFormSchema(currentUsername: string) {
  return z
    .object({
      current_password: z.string().min(1, "Enter the current password"),
      new_username: z.string().trim(),
      new_password: z.string().min(12, "Use at least 12 characters"),
      confirm_password: z.string(),
    })
    .superRefine((value, ctx) => {
      const effectiveUsername = value.new_username || currentUsername
      if (value.new_password && value.new_password === effectiveUsername) {
        ctx.addIssue({
          code: "custom",
          path: ["new_password"],
          message: "New password must not equal the username",
        })
      }
      if (value.new_password !== value.confirm_password) {
        ctx.addIssue({
          code: "custom",
          path: ["confirm_password"],
          message: "Passwords do not match",
        })
      }
    })
}

export type CredentialsFormValues = z.infer<ReturnType<typeof credentialsFormSchema>>

export const newSpokeFormSchema = z.object({
  id: z
    .string()
    .trim()
    .min(1, "Enter a spoke id")
    .regex(/^[a-z0-9][a-z0-9-]*$/, "Use lowercase letters, digits and dashes"),
  zone: z.string().min(1, "Choose a zone"),
  tags: z.string(),
})
export type NewSpokeFormValues = z.infer<typeof newSpokeFormSchema>

export function removeConfirmSchema(id: string) {
  return z.object({ confirm: z.string() }).superRefine((value, ctx) => {
    if (value.confirm !== id) {
      ctx.addIssue({ code: "custom", path: ["confirm"], message: `Type ${id} to confirm` })
    }
  })
}
export type RemoveConfirmValues = z.infer<ReturnType<typeof removeConfirmSchema>>

export const editorConfigSchema = z
  .object({
    channels: z.array(ConfigChannelSchema).min(1, "At least one channel is required"),
    tables: z.array(ConfigTableSchema),
    routes: z.array(ConfigRouteSchema),
  })
  .superRefine((cfg, ctx) => {
    const names = new Set<string>()
    cfg.channels.forEach((c, i) => {
      if (!c.name.trim()) {
        ctx.addIssue({ code: "custom", path: ["channels", i, "name"], message: "Channel name is required" })
      }
      if (names.has(c.name)) {
        ctx.addIssue({ code: "custom", path: ["channels", i, "name"], message: "Channel names must be unique" })
      }
      names.add(c.name)
      if (!Number.isFinite(c.priority) || c.priority < 0) {
        ctx.addIssue({ code: "custom", path: ["channels", i, "priority"], message: "Priority must be 0 or more" })
      }
      if (!Number.isFinite(c.max_rows) || c.max_rows <= 0) {
        ctx.addIssue({ code: "custom", path: ["channels", i, "max_rows"], message: "Batch size must be above 0" })
      }
      if (!Number.isFinite(c.reserved_workers) || c.reserved_workers < 0) {
        ctx.addIssue({ code: "custom", path: ["channels", i, "reserved_workers"], message: "Workers must be 0 or more" })
      }
    })
    cfg.tables.forEach((t, i) => {
      if (!names.has(t.channel)) {
        ctx.addIssue({ code: "custom", path: ["tables", i, "channel"], message: `Unknown channel ${t.channel}` })
      }
    })
    const tableNames = new Set(cfg.tables.map((t) => t.name))
    cfg.routes.forEach((r, i) => {
      if (r.from !== r.from.trim() || !["hub", "spokes", "everyone"].includes(r.from)) {
        ctx.addIssue({ code: "custom", path: ["routes", i, "from"], message: "Choose hub, spokes or everyone" })
      }
      if (r.to !== r.to.trim() || !["hub", "spokes", "everyone"].includes(r.to)) {
        ctx.addIssue({ code: "custom", path: ["routes", i, "to"], message: "Choose hub, spokes or everyone" })
      }
      r.tables.forEach((name) => {
        if (!tableNames.has(name)) {
          ctx.addIssue({ code: "custom", path: ["routes", i, "tables"], message: `Route references unknown table ${name}` })
        }
      })
    })
  })
export type EditorConfigValues = z.infer<typeof editorConfigSchema>
