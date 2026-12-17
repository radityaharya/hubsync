export type MockSpokeRow = {
  id: string
  state: string
  state_detail: string
  agent_version: string
  lag_seconds: number
  [key: string]: unknown
}

export type MockSpokesPage = {
  total: number
  counts: Record<string, number>
  rows: MockSpokeRow[]
  [key: string]: unknown
}

export function buildSpokesPage(options?: {
  filter?: string
  q?: string
  zone?: string
  limit?: number
  offset?: number
}): MockSpokesPage
export function matchFilter(row: { state: string }, filter: string): boolean
export function schemaFixtures(): Record<string, unknown>
