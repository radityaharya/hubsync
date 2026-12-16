import { z } from "zod"

const RangeFallback = z.enum(["1h", "6h", "24h", "7d"]).catch("24h").default("24h")

export const overviewSearchSchema = z.object({
  range: RangeFallback,
})
export type OverviewSearch = z.infer<typeof overviewSearchSchema>

export const performanceSearchSchema = z.object({
  range: RangeFallback,
})
export type PerformanceSearch = z.infer<typeof performanceSearchSchema>

export const SpokeFilterSchema = z.enum(["all", "failing", "behind", "disconnected", "old_agent"])
export type SpokeFilter = z.infer<typeof SpokeFilterSchema>

export const spokesSearchSchema = z.object({
  filter: SpokeFilterSchema.catch("all").default("all"),
  q: z.string().catch("").default(""),
  zone: z.string().catch("").default(""),
  offset: z.coerce.number().int().min(0).catch(0).default(0),
})
export type SpokesSearch = z.infer<typeof spokesSearchSchema>

export const conflictsSearchSchema = z.object({
  table: z.string().catch("").default(""),
  origin: z.string().catch("").default(""),
  range: RangeFallback,
})
export type ConflictsSearch = z.infer<typeof conflictsSearchSchema>
