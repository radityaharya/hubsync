import { useMutation, useQueryClient } from "@tanstack/react-query"
import { apiFetch } from "./client"
import { queryKeys } from "./queries"
import {
  NewSpokeResultSchema,
  PlanResultSchema,
  RotateResultSchema,
  type CredentialsRequest,
  type LoginRequest,
  type NewSpokeRequest,
  type PlanRequest,
  type PlanResult,
} from "./schema"
import { fetchMe } from "./queries"

export function loginRequest(req: LoginRequest) {
  return apiFetch("/login", { method: "POST", body: req, schema: null, skipUnauthorizedHandler: true })
}

export function logoutRequest() {
  return apiFetch("/logout", { method: "POST", schema: null })
}

export function credentialsRequest(req: CredentialsRequest) {
  return apiFetch("/credentials", { method: "POST", body: req, schema: null })
}

export function createSpokeRequest(req: NewSpokeRequest) {
  return apiFetch("/spokes", { method: "POST", body: req, schema: NewSpokeResultSchema })
}

function spokeAction(id: string, action: "pause" | "resume" | "reload") {
  return apiFetch(`/spokes/${encodeURIComponent(id)}/${action}`, {
    method: "POST",
    body: { confirm: false },
    schema: null,
  })
}

export function rotateTokenRequest(id: string) {
  return apiFetch(`/spokes/${encodeURIComponent(id)}/rotate-token`, {
    method: "POST",
    schema: RotateResultSchema,
  })
}

export function removeSpokeRequest(id: string) {
  return apiFetch(`/spokes/${encodeURIComponent(id)}`, {
    method: "DELETE",
    query: { confirm: 1 },
    schema: null,
  })
}

export function retryBatchRequest(batchID: string) {
  return apiFetch(`/batches/${encodeURIComponent(batchID)}/retry`, { method: "POST", schema: null })
}

export function skipBatchRequest(batchID: string) {
  return apiFetch(`/batches/${encodeURIComponent(batchID)}/skip`, {
    method: "POST",
    body: { confirm: true },
    schema: null,
  })
}

export function planConfigRequest(req: PlanRequest): Promise<PlanResult> {
  return apiFetch("/config/plan", { method: "POST", body: req, schema: PlanResultSchema })
}

export function applyConfigRequest(req: PlanRequest): Promise<PlanResult> {
  return apiFetch("/config/apply", { method: "POST", body: req, schema: PlanResultSchema })
}

export function useLoginMutation() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: async (req: LoginRequest) => {
      await loginRequest(req)
      return fetchMe()
    },
    onSuccess: (me) => {
      queryClient.setQueryData(queryKeys.me, me)
    },
  })
}

export function useLogoutMutation() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: logoutRequest,
    onSuccess: () => {
      queryClient.clear()
    },
  })
}

export function useCredentialsMutation() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: async (req: CredentialsRequest) => {
      await credentialsRequest(req)
      return fetchMe()
    },
    onSuccess: (me) => {
      queryClient.setQueryData(queryKeys.me, me)
    },
  })
}

export function useCreateSpokeMutation() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: createSpokeRequest,
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["spokes"] })
    },
  })
}

export function useSpokeActionMutation() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: ({ id, action }: { id: string; action: "pause" | "resume" | "reload" }) => spokeAction(id, action),
    onSuccess: (_data, vars) => {
      void queryClient.invalidateQueries({ queryKey: queryKeys.spoke(vars.id) })
      void queryClient.invalidateQueries({ queryKey: ["spokes"] })
      void queryClient.invalidateQueries({ queryKey: ["overview"] })
    },
  })
}

export function useRotateTokenMutation() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (id: string) => rotateTokenRequest(id),
    onSuccess: (_data, id) => {
      void queryClient.invalidateQueries({ queryKey: queryKeys.spoke(id) })
    },
  })
}

export function useRemoveSpokeMutation() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (id: string) => removeSpokeRequest(id),
    onSuccess: (_data, id) => {
      queryClient.removeQueries({ queryKey: queryKeys.spoke(id) })
      void queryClient.invalidateQueries({ queryKey: ["spokes"] })
      void queryClient.invalidateQueries({ queryKey: ["overview"] })
      void queryClient.invalidateQueries({ queryKey: ["errors"] })
    },
  })
}

export function useRetryBatchMutation() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (batchID: string) => retryBatchRequest(batchID),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["overview"] })
      void queryClient.invalidateQueries({ queryKey: ["errors"] })
      void queryClient.invalidateQueries({ queryKey: ["spoke"] })
    },
  })
}

export function useSkipBatchMutation() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (batchID: string) => skipBatchRequest(batchID),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["overview"] })
      void queryClient.invalidateQueries({ queryKey: ["errors"] })
      void queryClient.invalidateQueries({ queryKey: ["spoke"] })
    },
  })
}

export function usePlanConfigMutation() {
  return useMutation({
    mutationFn: (req: PlanRequest) => planConfigRequest(req),
  })
}

export function useApplyConfigMutation() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (req: PlanRequest) => applyConfigRequest(req),
    onSuccess: (result) => {
      if (result.applied) {
        void queryClient.invalidateQueries({ queryKey: queryKeys.config })
        void queryClient.invalidateQueries({ queryKey: queryKeys.me })
        void queryClient.invalidateQueries({ queryKey: ["overview"] })
      }
    },
  })
}
