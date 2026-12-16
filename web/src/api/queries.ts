import { useInfiniteQuery, useQuery } from "@tanstack/react-query"
import { apiFetch } from "./client"
import {
  ConflictsPageSchema,
  ConfigStateSchema,
  ErrorsPageSchema,
  MeSchema,
  OverviewSchema,
  PerformanceSchema,
  SettingsViewSchema,
  SpokeDetailSchema,
  SpokesPageSchema,
  type Range,
} from "./schema"

export type SpokesQueryParams = {
  filter: string
  q: string
  zone: string
  limit: number
  offset: number
}

export type ConflictsQueryParams = {
  table: string
  origin: string
  range: Range
  limit: number
}

// All query keys live here.
export const queryKeys = {
  me: ["me"] as const,
  overview: (range: Range) => ["overview", range] as const,
  performance: (range: Range) => ["performance", range] as const,
  spokes: (params: SpokesQueryParams) => ["spokes", params] as const,
  spoke: (id: string) => ["spoke", id] as const,
  errors: ["errors"] as const,
  conflicts: (params: ConflictsQueryParams) => ["conflicts", params] as const,
  config: ["config"] as const,
  settings: ["settings"] as const,
}

// Polling helper: refetch every 10 s and pause while the tab is hidden
// (refetchIntervalInBackground: false uses the focus/visibility manager).
export const pollingOptions = {
  refetchInterval: 10_000,
  refetchIntervalInBackground: false,
} as const

export function fetchMe() {
  return apiFetch("/me", { schema: MeSchema })
}

export function fetchOverview(range: Range) {
  return apiFetch("/overview", { schema: OverviewSchema, query: { range } })
}

export function fetchPerformance(range: Range) {
  return apiFetch("/performance", { schema: PerformanceSchema, query: { range } })
}

export function fetchSpokes(params: SpokesQueryParams) {
  return apiFetch("/spokes", {
    schema: SpokesPageSchema,
    query: {
      filter: params.filter || "all",
      q: params.q || undefined,
      zone: params.zone || undefined,
      limit: params.limit,
      offset: params.offset,
    },
  })
}

export function fetchSpokeDetail(id: string) {
  return apiFetch(`/spokes/${encodeURIComponent(id)}`, { schema: SpokeDetailSchema })
}

export function fetchErrors() {
  return apiFetch("/errors", { schema: ErrorsPageSchema })
}

export function fetchConflicts(params: ConflictsQueryParams & { before: number }) {
  return apiFetch("/conflicts", {
    schema: ConflictsPageSchema,
    query: {
      table: params.table || undefined,
      origin: params.origin || undefined,
      limit: params.limit,
      before: params.before || undefined,
      range: params.range,
    },
  })
}

export function fetchConfig() {
  return apiFetch("/config", { schema: ConfigStateSchema })
}

export function fetchSettings() {
  return apiFetch("/settings", { schema: SettingsViewSchema })
}

export function useMeQuery() {
  return useQuery({
    queryKey: queryKeys.me,
    queryFn: fetchMe,
    retry: false,
  })
}

export function useOverviewQuery(range: Range) {
  return useQuery({
    queryKey: queryKeys.overview(range),
    queryFn: () => fetchOverview(range),
    ...pollingOptions,
  })
}

export function usePerformanceQuery(range: Range) {
  return useQuery({
    queryKey: queryKeys.performance(range),
    queryFn: () => fetchPerformance(range),
    ...pollingOptions,
  })
}

export function useSpokesQuery(params: SpokesQueryParams) {
  return useQuery({
    queryKey: queryKeys.spokes(params),
    queryFn: () => fetchSpokes(params),
    ...pollingOptions,
    placeholderData: (prev) => prev,
  })
}

export function useSpokeDetailQuery(id: string) {
  return useQuery({
    queryKey: queryKeys.spoke(id),
    queryFn: () => fetchSpokeDetail(id),
    ...pollingOptions,
  })
}

export function useErrorsQuery() {
  return useQuery({
    queryKey: queryKeys.errors,
    queryFn: fetchErrors,
  })
}

export function useConflictsQuery(params: ConflictsQueryParams) {
  return useInfiniteQuery({
    queryKey: queryKeys.conflicts(params),
    queryFn: ({ pageParam }) => fetchConflicts({ ...params, before: pageParam }),
    initialPageParam: 0,
    getNextPageParam: (lastPage) => (lastPage.next_before > 0 ? lastPage.next_before : undefined),
  })
}

export function useConfigQuery() {
  return useQuery({
    queryKey: queryKeys.config,
    queryFn: fetchConfig,
  })
}

export function useSettingsQuery() {
  return useQuery({
    queryKey: queryKeys.settings,
    queryFn: fetchSettings,
  })
}
