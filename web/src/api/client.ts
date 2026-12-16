import { z } from "zod"
import { ErrorBodySchema } from "./schema"

export class ApiError extends Error {
  readonly status: number
  readonly code: string
  readonly retryAfter: number | null

  constructor(status: number, code: string, message: string, retryAfter: number | null = null) {
    super(message)
    this.name = "ApiError"
    this.status = status
    this.code = code
    this.retryAfter = retryAfter
  }
}

type QueryValue = string | number | boolean | undefined | null

export type ApiFetchOptions<T> = {
  method?: "GET" | "POST" | "PUT" | "DELETE"
  body?: unknown
  query?: Record<string, QueryValue>
  schema: z.ZodType<T> | null
  skipUnauthorizedHandler?: boolean
}

const API_PREFIX = "/console/api"

let unauthorizedHandler: (() => void) | null = null

export function setUnauthorizedHandler(handler: (() => void) | null): void {
  unauthorizedHandler = handler
}

function buildURL(path: string, query?: Record<string, QueryValue>): string {
  const url = new URL(API_PREFIX + path, window.location.origin)
  if (query) {
    for (const [key, value] of Object.entries(query)) {
      if (value === undefined || value === null) continue
      url.searchParams.set(key, String(value))
    }
  }
  return url.pathname + url.search
}

async function parseError(res: Response): Promise<ApiError> {
  let code = res.status === 401 ? "unauthorized" : "internal"
  let message = res.statusText || `request failed with status ${res.status}`
  try {
    const raw: unknown = await res.json()
    const parsed = ErrorBodySchema.safeParse(raw)
    if (parsed.success) {
      code = parsed.data.error.code
      message = parsed.data.error.message
    }
  } catch {
    // Non-JSON error body: keep the status message.
  }
  let retryAfter: number | null = null
  const header = res.headers.get("Retry-After")
  if (header !== null) {
    const seconds = Number.parseInt(header, 10)
    if (Number.isFinite(seconds)) retryAfter = seconds
  }
  return new ApiError(res.status, code, message, retryAfter)
}

export async function apiFetch<T>(path: string, options: ApiFetchOptions<T>): Promise<T> {
  const method = options.method ?? "GET"
  const headers = new Headers()
  if (method !== "GET") {
    headers.set("X-Hubsync-Console", "1")
  }
  let body: string | undefined
  if (options.body !== undefined) {
    headers.set("Content-Type", "application/json")
    body = JSON.stringify(options.body)
  }

  let res: Response
  try {
    res = await fetch(buildURL(path, options.query), {
      method,
      headers,
      body,
      credentials: "same-origin",
    })
  } catch (cause) {
    throw new ApiError(0, "network", cause instanceof Error ? cause.message : "network error")
  }

  if (res.status === 401 && !options.skipUnauthorizedHandler) {
    unauthorizedHandler?.()
  }

  if (!res.ok) {
    throw await parseError(res)
  }

  if (options.schema === null || res.status === 204) {
    return undefined as T
  }

  let raw: unknown
  try {
    raw = await res.json()
  } catch (cause) {
    throw new ApiError(res.status, "internal", cause instanceof Error ? cause.message : "invalid JSON")
  }

  const result = options.schema.safeParse(raw)
  if (!result.success) {
    const message = `response from ${path} did not match the console contract: ${z.prettifyError(result.error)}`
    if (import.meta.env.DEV) {
      console.error(message, result.error, raw)
    }
    throw new Error(message)
  }
  return result.data
}
