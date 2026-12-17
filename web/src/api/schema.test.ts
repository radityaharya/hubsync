import { describe, expect, it } from "vitest"
import { schemaFixtures } from "../../mock/data.mjs"
import {
  ConfigRolloutSchema,
  ConflictsPageSchema,
  ConfigStateSchema,
  ErrorsPageSchema,
  ErrorBodySchema,
  MeSchema,
  NewSpokeResultSchema,
  OverviewSchema,
  PerformanceSchema,
  PlanResultSchema,
  PushErrorSchema,
  RotateResultSchema,
  SettingsViewSchema,
  SpokeDetailSchema,
  SpokesPageSchema,
  SpokeRowSchema,
  TokenInfoSchema,
} from "./schema"
import { z } from "zod"

describe("zod schemas mirror internal/console/dto", () => {
  const fixtures = schemaFixtures()

  it.each([
    ["me", MeSchema, fixtures.me],
    ["overview", OverviewSchema, fixtures.overview],
    ["performance", PerformanceSchema, fixtures.performance],
    ["spokesPage", SpokesPageSchema, fixtures.spokesPage],
    ["spokeDetail", SpokeDetailSchema, fixtures.spokeDetail],
    ["errors", ErrorsPageSchema, fixtures.errors],
    ["conflicts", ConflictsPageSchema, fixtures.conflicts],
    ["configState", ConfigStateSchema, fixtures.configState],
    ["planResult", PlanResultSchema, fixtures.planResult],
    ["newSpokeResult", NewSpokeResultSchema, fixtures.newSpokeResult],
    ["rotateResult", RotateResultSchema, fixtures.rotateResult],
    ["settingsView", SettingsViewSchema, fixtures.settingsView],
    ["errorBody", ErrorBodySchema, fixtures.errorBody],
  ])("parses the mock server fixture of %s", (_name, schema, fixture) => {
    expect(() => schema.parse(fixture)).not.toThrow()
  })

  it("fails loudly when the contract drifts", () => {
    const me = fixtures.me as Record<string, unknown>
    const bad = { ...me, build: { ...(me.build as Record<string, unknown>), config_version: "forty-two" } }
    expect(MeSchema.safeParse(bad).success).toBe(false)
    expect(() => MeSchema.parse(bad)).toThrow(z.ZodError)
  })

  it("accepts null for every nullable pointer added by m0", () => {
    const page = SpokesPageSchema.parse(fixtures.spokesPage)
    expect(SpokeRowSchema.parse({ ...page.rows[0], waiting_to_hub: null }).waiting_to_hub).toBeNull()
    const fleet = page.fleet
    expect(ConfigRolloutSchema.parse({ ...fleet.config, applied: null }).applied).toBeNull()
    const detail = SpokeDetailSchema.parse(fixtures.spokeDetail)
    expect(SpokeDetailSchema.parse({ ...detail, changes_sent_today: null }).changes_sent_today).toBeNull()
    expect(TokenInfoSchema.parse({ ...detail.token, grace_seconds: null }).grace_seconds).toBeNull()
    const nulls = SpokeDetailSchema.parse({
      ...detail,
      push_mean_ms: null,
      pull_mean_ms: null,
      apply_mean_ms: null,
      retry_rate: null,
      paced_seconds: null,
      push_error: null,
    })
    expect(nulls.push_mean_ms).toBeNull()
    expect(nulls.pull_mean_ms).toBeNull()
    expect(nulls.apply_mean_ms).toBeNull()
    expect(nulls.retry_rate).toBeNull()
    expect(nulls.paced_seconds).toBeNull()
    expect(nulls.push_error).toBeNull()
  })

  it("parses the D-037 observability fields and the hub push error", () => {
    const detail = SpokeDetailSchema.parse(fixtures.spokeDetail)
    expect(detail.push_mean_ms).toBeTypeOf("number")
    expect(detail.pull_mean_ms).toBeTypeOf("number")
    expect(detail.apply_mean_ms).toBeTypeOf("number")
    expect(detail.retry_rate).toBeTypeOf("number")
    expect(detail.paced_seconds).toBeTypeOf("number")
    expect(detail.push_error).not.toBeNull()
    expect(detail.push_error?.code).toBe("apply_failed")
    expect(detail.push_error?.at).toBeInstanceOf(Date)
    const nullAt = PushErrorSchema.parse({ at: null, code: "too_large", message: "x", channel: "bulk" })
    expect(nullAt.at).toBeNull()
    const errors = ErrorsPageSchema.parse(fixtures.errors)
    expect(errors.groups.some((g) => g.kind === "push_rejected")).toBe(true)
  })

  it("follows the telemetry mapping fields (mean capture, rows sent today, rtt_ms, retries/timeouts)", () => {
    const perf = PerformanceSchema.parse(fixtures.performance)
    expect(perf.capture.mean_ms).toBeTypeOf("number")
    expect(perf.network[0]?.sent_today_rows).toBeGreaterThan(0)
    expect(perf.network[0]?.rtt_ms).toBeTypeOf("number")
    expect(perf.network[0]?.compression).toBeNull()
    const detail = SpokeDetailSchema.parse(fixtures.spokeDetail)
    expect(detail.retries).toBeTypeOf("number")
    expect(detail.timeouts).toBeTypeOf("number")
    expect(detail.telemetry_at).toBeInstanceOf(Date)
    expect(detail.agent.capture_mean_ms).toBeTypeOf("number")
    expect(detail.agent.goroutines).toBeTypeOf("number")
    expect(detail.agent.db_bytes).toBeTypeOf("number")

    const stale = SpokeDetailSchema.parse({
      ...detail,
      retries: null,
      timeouts: null,
      telemetry_at: null,
      rtt_ms: null,
      agent: { ...detail.agent, capture_mean_ms: null, goroutines: null, db_bytes: null, uptime_seconds: null },
    })
    expect(stale.telemetry_at).toBeNull()
    expect(stale.agent.capture_mean_ms).toBeNull()
    expect(stale.agent.goroutines).toBeNull()
    expect(stale.agent.db_bytes).toBeNull()
    expect(stale.retries).toBeNull()
    expect(stale.timeouts).toBeNull()
  })

  it("keeps time fields as Date objects", () => {
    const detail = SpokeDetailSchema.parse(fixtures.spokeDetail)
    expect(detail.row.last_seen).toBeInstanceOf(Date)
    expect(detail.events[0]?.t).toBeInstanceOf(Date)
    const overview = OverviewSchema.parse(fixtures.overview)
    expect(overview.generated_at).toBeInstanceOf(Date)
    expect(overview.tiles.failing_since).toBeInstanceOf(Date)
  })
})
