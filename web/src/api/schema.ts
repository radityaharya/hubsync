// Zod schemas mirroring internal/console/dto/dto.go field for field with the
// same JSON names. Pointer fields in Go are `.nullable()` here. Time fields
// (`time.Time`) are RFC 3339 strings parsed to Date with z.coerce.date().
// The TypeScript types are inferred from these schemas; do not duplicate them.
import { z } from "zod"

const date = () => z.coerce.date()
const nullableDate = () => z.coerce.date().nullable()

export const RangeSchema = z.enum(["1h", "6h", "24h", "7d"])
export type Range = z.infer<typeof RangeSchema>

export const PointSchema = z.object({ t: z.number(), v: z.number() })
export type Point = z.infer<typeof PointSchema>

export const BucketSchema = z.object({ label: z.string(), count: z.number() })
export type Bucket = z.infer<typeof BucketSchema>

export const BuildSchema = z.object({
  version: z.string(),
  commit: z.string(),
  config_version: z.number(),
  schema_version: z.number(),
  environment: z.string(),
})
export type Build = z.infer<typeof BuildSchema>

export const HealthSchema = z.object({
  hub: z.string(),
  database: z.string(),
})
export type Health = z.infer<typeof HealthSchema>

export const MeSchema = z.object({
  username: z.string(),
  must_change: z.boolean(),
  build: BuildSchema,
  health: HealthSchema,
})
export type Me = z.infer<typeof MeSchema>

export const BannerSchema = z.object({
  level: z.string(),
  title: z.string(),
  detail: z.string(),
  failing: z.number(),
  behind: z.number(),
  disconnected: z.number(),
  in_sync: z.number(),
})
export type Banner = z.infer<typeof BannerSchema>

export const OldestUnsyncedSchema = z.object({
  seconds: z.number(),
  spoke: z.string(),
  offline: z.boolean(),
})
export type OldestUnsynced = z.infer<typeof OldestUnsyncedSchema>

export const TilesSchema = z.object({
  failing: z.number(),
  failing_since: nullableDate().default(null),
  failing_series: z.array(PointSchema),
  behind: z.number(),
  behind_series: z.array(PointSchema),
  worst_behind_spoke: z.string(),
  worst_behind_seconds: z.number(),
  lag_target_seconds: z.number(),
  oldest_unsynced: OldestUnsyncedSchema,
  lag_median_seconds: z.number().nullable(),
  lag_p99_seconds: z.number().nullable(),
  changes_waiting: z.number(),
  share_to_hub: z.number().nullable(),
})
export type Tiles = z.infer<typeof TilesSchema>

export const AnnotationSchema = z.object({
  t: z.number(),
  label: z.string(),
  kind: z.string(),
})
export type Annotation = z.infer<typeof AnnotationSchema>

export const LagChartSchema = z.object({
  history_since: nullableDate(),
  median: z.array(PointSchema),
  p99: z.array(PointSchema),
  annotations: z.array(AnnotationSchema),
})
export type LagChart = z.infer<typeof LagChartSchema>

export const FailingItemSchema = z.object({
  kind: z.string(),
  title: z.string(),
  detail: z.string(),
  since: date(),
  spokes: z.array(z.string()),
  batch_id: z.string().default(""),
  actions: z.array(z.string()),
})
export type FailingItem = z.infer<typeof FailingItemSchema>

export const TopoSpokeSchema = z.object({
  id: z.string(),
  zone: z.string(),
  lag_seconds: z.number(),
  state: z.string(),
})
export type TopoSpoke = z.infer<typeof TopoSpokeSchema>

export const RatesSchema = z.object({
  in_per_second: z.number(),
  out_per_second: z.number(),
  in: z.array(PointSchema),
  out: z.array(PointSchema),
  peak_in: z.number(),
  peak_out: z.number(),
  fan_out: z.number().nullable(),
  apply_rows_per_second: z.number().nullable(),
  duplicate_batches: z.number(),
  conflicts_resolved: z.number(),
})
export type Rates = z.infer<typeof RatesSchema>

export const HubHealthSchema = z.object({
  apply_workers_busy: z.number(),
  apply_workers_total: z.number(),
  db_connections: z.number(),
  db_max_connections: z.number(),
  disk_used_bytes: z.number().nullable(),
  disk_total_bytes: z.number().nullable(),
  disk_growth_bytes_per_day: z.number().nullable(),
  outbox_bytes: z.number(),
  outbox_days_kept: z.number(),
  standby_lag_seconds: z.number().nullable(),
  primary: z.string(),
})
export type HubHealth = z.infer<typeof HubHealthSchema>

export const SpokeRowSchema = z.object({
  id: z.string(),
  zone: z.string(),
  tags: z.array(z.string()),
  state: z.string(),
  state_detail: z.string(),
  lag_seconds: z.number(),
  lag_series: z.array(PointSchema),
  waiting_to_hub: z.number().nullable(),
  waiting_to_spoke: z.number(),
  last_seen: nullableDate(),
  last_seen_seconds: z.number().nullable(),
  agent_version: z.string(),
  schema_version: z.number().nullable(),
})
export type SpokeRow = z.infer<typeof SpokeRowSchema>

export const OverviewSchema = z.object({
  generated_at: date(),
  range: RangeSchema,
  banner: BannerSchema,
  tiles: TilesSchema,
  lag: LagChartSchema,
  failing: z.array(FailingItemSchema),
  failed_batches_truncated: z.boolean(),
  topology: z.array(TopoSpokeSchema),
  topology_counts: z.array(BucketSchema),
  rates: RatesSchema,
  furthest_behind: z.array(SpokeRowSchema),
  hub: HubHealthSchema,
})
export type Overview = z.infer<typeof OverviewSchema>

export const StageSchema = z.object({
  key: z.string(),
  label: z.string(),
  seconds: z.number(),
})
export type Stage = z.infer<typeof StageSchema>

export const LatencySchema = z.object({
  p50: z.array(StageSchema),
  p99: z.array(StageSchema),
  p50_total_seconds: z.number(),
  p99_total_seconds: z.number(),
  complete: z.boolean(),
  insight: z.string(),
})
export type Latency = z.infer<typeof LatencySchema>

export const HeatRowSchema = z.object({
  name: z.string(),
  values: z.array(z.number()),
  total: z.number(),
})
export type HeatRow = z.infer<typeof HeatRowSchema>

export const HeatSchema = z.object({
  columns: z.array(z.string()),
  rows: z.array(HeatRowSchema),
  total: z.number(),
  insight: z.string(),
})
export type Heat = z.infer<typeof HeatSchema>

export const ApplyTimesSchema = z.object({
  batches: z.number(),
  buckets: z.array(BucketSchema),
  fast_path_share: z.number().nullable(),
  fast_path_note: z.string(),
})
export type ApplyTimes = z.infer<typeof ApplyTimesSchema>

export const StatementStatSchema = z.object({
  text: z.string(),
  calls: z.number(),
  mean_ms: z.number(),
  total_seconds: z.number(),
})
export type StatementStat = z.infer<typeof StatementStatSchema>

export const DBPressureSchema = z.object({
  source: z.string(),
  commit_queue_p99_ms: z.number().nullable(),
  lock_waits_per_min: z.number().nullable(),
  cache_hit: z.number().nullable(),
  statements: z.array(StatementStatSchema),
})
export type DBPressure = z.infer<typeof DBPressureSchema>

export const TableCostSchema = z.object({
  table: z.string(),
  mean_ms: z.number(),
  note: z.string(),
})
export type TableCost = z.infer<typeof TableCostSchema>

export const CaptureCostSchema = z.object({
  mean_ms: z.number().nullable(),
  tables: z.array(TableCostSchema),
})
export type CaptureCost = z.infer<typeof CaptureCostSchema>

export const NetworkRowSchema = z.object({
  spoke: z.string(),
  sent_today_rows: z.number(),
  compression: z.number().nullable(),
  rtt_ms: z.number().nullable(),
  retry_rate: z.number().nullable(),
  timeouts: z.number().nullable(),
})
export type NetworkRow = z.infer<typeof NetworkRowSchema>

export const CapacityItemSchema = z.object({
  key: z.string(),
  label: z.string(),
  value: z.string(),
  ratio: z.number(),
  marker: z.number().nullable(),
  note: z.string(),
  level: z.string(),
})
export type CapacityItem = z.infer<typeof CapacityItemSchema>

export const PerformanceSchema = z.object({
  generated_at: date(),
  range: RangeSchema,
  latency: LatencySchema,
  changes_by_hour: HeatSchema,
  changes_by_table: z.array(BucketSchema),
  conflicts: HeatSchema,
  apply_times: ApplyTimesSchema,
  db: DBPressureSchema,
  capture: CaptureCostSchema,
  network: z.array(NetworkRowSchema),
  capacity: z.array(CapacityItemSchema),
})
export type Performance = z.infer<typeof PerformanceSchema>

export const ConfigRolloutSchema = z.object({
  version: z.number(),
  applied: z.number().nullable(),
  waiting: z.number(),
  applied_at: nullableDate(),
})
export type ConfigRollout = z.infer<typeof ConfigRolloutSchema>

export const FleetSchema = z.object({
  agent_versions: z.array(BucketSchema),
  latest_agent: z.string(),
  schema_versions: z.array(BucketSchema),
  latest_schema: z.number(),
  config: ConfigRolloutSchema,
})
export type Fleet = z.infer<typeof FleetSchema>

export const SpokesPageSchema = z.object({
  total: z.number(),
  counts: z.record(z.string(), z.number()),
  fleet: FleetSchema,
  zones: z.array(z.string()),
  rows: z.array(SpokeRowSchema),
})
export type SpokesPage = z.infer<typeof SpokesPageSchema>

export const ColumnCompareSchema = z.object({
  column: z.string(),
  incoming: z.string(),
  local: z.string(),
  local_known: z.boolean(),
  differs: z.boolean(),
})
export type ColumnCompare = z.infer<typeof ColumnCompareSchema>

export const FailingChangeSchema = z.object({
  batch_id: z.string(),
  channel: z.string(),
  table: z.string(),
  summary: z.string(),
  error: z.string(),
  attempts: z.number(),
  max_attempts: z.number(),
  queued_behind: z.number(),
  same_error_spokes: z.number(),
  compare: z.array(ColumnCompareSchema),
  since: date(),
})
export type FailingChange = z.infer<typeof FailingChangeSchema>

export const QueueSchema = z.object({
  channel: z.string(),
  direction: z.string(),
  behind: z.number(),
  state: z.string(),
})
export type Queue = z.infer<typeof QueueSchema>

export const EventSchema = z.object({
  t: date(),
  level: z.string(),
  message: z.string(),
})
export type Event = z.infer<typeof EventSchema>

export const AgentHealthSchema = z.object({
  uptime_seconds: z.number().nullable(),
  disk_free_bytes: z.number().nullable(),
  disk_total_bytes: z.number().nullable(),
  outbox_rows: z.number().nullable(),
  outbox_days_kept: z.number().nullable(),
  capture_mean_ms: z.number().nullable(),
  memory_bytes: z.number().nullable(),
  compression: z.string(),
  oldest_open_txn_seconds: z.number().nullable(),
  goroutines: z.number().nullable(),
  db_bytes: z.number().nullable(),
})
export type AgentHealth = z.infer<typeof AgentHealthSchema>

export const TokenInfoSchema = z.object({
  previous_valid_until: nullableDate(),
  grace_seconds: z.number().nullable(),
})
export type TokenInfo = z.infer<typeof TokenInfoSchema>

export const PushErrorSchema = z.object({
  at: nullableDate(),
  code: z.string(),
  message: z.string(),
  channel: z.string(),
})
export type PushError = z.infer<typeof PushErrorSchema>

export const SpokeDetailSchema = z.object({
  row: SpokeRowSchema,
  lag_since: nullableDate(),
  lag_trend: z.string(),
  rtt_ms: z.number().nullable(),
  clock_offset_seconds: z.number().nullable(),
  clock_limit_seconds: z.number(),
  changes_sent_today: z.number().nullable(),
  changes_received_today: z.number(),
  retries: z.number().nullable(),
  timeouts: z.number().nullable(),
  telemetry_at: nullableDate(),
  push_mean_ms: z.number().nullable(),
  pull_mean_ms: z.number().nullable(),
  apply_mean_ms: z.number().nullable(),
  retry_rate: z.number().nullable(),
  paced_seconds: z.number().nullable(),
  push_error: PushErrorSchema.nullable(),
  failing: FailingChangeSchema.nullable(),
  agent: AgentHealthSchema,
  lag_send: z.array(PointSchema),
  lag_receive: z.array(PointSchema),
  queues: z.array(QueueSchema),
  queue_note: z.string(),
  events: z.array(EventSchema),
  token: TokenInfoSchema,
})
export type SpokeDetail = z.infer<typeof SpokeDetailSchema>

export const ErrorGroupSchema = z.object({
  kind: z.string(),
  title: z.string(),
  detail: z.string(),
  channel: z.string(),
  table: z.string(),
  spokes: z.array(z.string()),
  batches: z.array(z.string()),
  first: date(),
  last: date(),
  count: z.number(),
})
export type ErrorGroup = z.infer<typeof ErrorGroupSchema>

export const DeadLetterSchema = z.object({
  id: z.number(),
  at: date(),
  batch_id: z.string(),
  commit_no: z.number(),
  error: z.string(),
  rows: z.number(),
})
export type DeadLetter = z.infer<typeof DeadLetterSchema>

export const ErrorsPageSchema = z.object({
  groups: z.array(ErrorGroupSchema),
  dead_letters: z.array(DeadLetterSchema),
  failed_batches_truncated: z.boolean(),
})
export type ErrorsPage = z.infer<typeof ErrorsPageSchema>

export const ConflictRowSchema = z.object({
  id: z.number(),
  at: date(),
  table: z.string(),
  pk: z.record(z.string(), z.string()),
  origin: z.string(),
  decision: z.string(),
  fields: z.array(ColumnCompareSchema),
})
export type ConflictRow = z.infer<typeof ConflictRowSchema>

export const ConflictsPageSchema = z.object({
  total_in_range: z.number(),
  rows: z.array(ConflictRowSchema),
  next_before: z.number(),
})
export type ConflictsPage = z.infer<typeof ConflictsPageSchema>

export const ConfigTableSchema = z.object({
  name: z.string(),
  channel: z.string(),
  capture: z.string(),
  key: z.array(z.string()),
  sync: z.boolean(),
})
export type ConfigTable = z.infer<typeof ConfigTableSchema>

export const ConfigChannelSchema = z.object({
  name: z.string(),
  priority: z.number(),
  max_rows: z.number(),
  max_bytes: z.number(),
  reserved_workers: z.number(),
  enabled: z.boolean(),
})
export type ConfigChannel = z.infer<typeof ConfigChannelSchema>

export const ConfigRouteSchema = z.object({
  tables: z.array(z.string()),
  from: z.string(),
  to: z.string(),
  filter: z.string(),
  lww: z.boolean(),
})
export type ConfigRoute = z.infer<typeof ConfigRouteSchema>

export const KnownTableSchema = z.object({
  name: z.string(),
  key: z.array(z.string()),
})
export type KnownTable = z.infer<typeof KnownTableSchema>

export const ConfigStateSchema = z.object({
  version: z.number(),
  yaml: z.string(),
  applied_by: z.string(),
  applied_at: nullableDate(),
  tables: z.array(ConfigTableSchema),
  channels: z.array(ConfigChannelSchema),
  routes: z.array(ConfigRouteSchema),
  known: z.array(KnownTableSchema),
})
export type ConfigState = z.infer<typeof ConfigStateSchema>

export const PlanRequestSchema = z.object({
  yaml: z.string(),
  confirm: z.boolean(),
})
export type PlanRequest = z.infer<typeof PlanRequestSchema>

export const PlanChangeSchema = z.object({
  verb: z.string(),
  object: z.string(),
  key: z.string(),
  text: z.string(),
  risky: z.boolean(),
})
export type PlanChange = z.infer<typeof PlanChangeSchema>

export const PlanCheckSchema = z.object({
  severity: z.string(),
  code: z.string(),
  table: z.string(),
  text: z.string(),
})
export type PlanCheck = z.infer<typeof PlanCheckSchema>

export const PlanResultSchema = z.object({
  valid: z.boolean(),
  error: z.string(),
  changes: z.array(PlanChangeSchema),
  checks: z.array(PlanCheckSchema),
  blocked: z.boolean(),
  needs_confirm: z.boolean(),
  backfills: z.array(z.string()),
  hash: z.string(),
  new_version: z.number(),
  applied: z.boolean(),
})
export type PlanResult = z.infer<typeof PlanResultSchema>

export const NewSpokeRequestSchema = z.object({
  id: z.string(),
  zone: z.string(),
  tags: z.array(z.string()),
})
export type NewSpokeRequest = z.infer<typeof NewSpokeRequestSchema>

export const InstallSnippetsSchema = z.object({
  docker: z.string(),
  systemd: z.string(),
  windows: z.string(),
})
export type InstallSnippets = z.infer<typeof InstallSnippetsSchema>

export const NewSpokeResultSchema = z.object({
  id: z.string(),
  token: z.string(),
  install: InstallSnippetsSchema,
  checklist: z.array(z.string()),
})
export type NewSpokeResult = z.infer<typeof NewSpokeResultSchema>

export const RotateResultSchema = z.object({
  token: z.string(),
  previous_valid_until: nullableDate(),
})
export type RotateResult = z.infer<typeof RotateResultSchema>

export const ActionRequestSchema = z.object({
  confirm: z.boolean(),
})
export type ActionRequest = z.infer<typeof ActionRequestSchema>

export const SecurityIssueSchema = z.object({
  severity: z.string(),
  code: z.string(),
  text: z.string(),
})
export type SecurityIssue = z.infer<typeof SecurityIssueSchema>

export const SettingsViewSchema = z.object({
  build: BuildSchema,
  listen: z.string(),
  console_listen: z.string(),
  tls: z.boolean(),
  apply_workers: z.number(),
  on_row_error: z.string(),
  max_outbox_age_seconds: z.number(),
  token_grace_seconds: z.number(),
  lag_target_seconds: z.number(),
  security: z.array(SecurityIssueSchema),
})
export type SettingsView = z.infer<typeof SettingsViewSchema>

export const LoginRequestSchema = z.object({
  username: z.string(),
  password: z.string(),
})
export type LoginRequest = z.infer<typeof LoginRequestSchema>

export const CredentialsRequestSchema = z.object({
  current_password: z.string(),
  new_username: z.string(),
  new_password: z.string(),
})
export type CredentialsRequest = z.infer<typeof CredentialsRequestSchema>

export const ErrorBodySchema = z.object({
  error: z.object({
    code: z.string(),
    message: z.string(),
  }),
})
export type ErrorBody = z.infer<typeof ErrorBodySchema>
