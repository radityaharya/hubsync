// Spoke state colour mapping and labels (dto.go: "Spoke states, worst first").
export type StateTone = "error" | "warn" | "hollow" | "ok"

export type StateColors = {
  tone: StateTone
  dotBg: string
  dotBorder: string
  spark: string
  lag: string
  dotSize: number
}

const ERROR_STATES = new Set(["failing", "schema_behind"])
const WARN_STATES = new Set(["behind", "paced", "slow_link"])

export function stateTone(state: string): StateTone {
  if (ERROR_STATES.has(state)) return "error"
  if (WARN_STATES.has(state)) return "warn"
  if (state === "disconnected") return "hollow"
  return "ok"
}

export function stateColors(state: string): StateColors {
  const tone = stateTone(state)
  if (tone === "error") {
    return {
      tone,
      dotBg: "#FF6B6B",
      dotBorder: "#FF6B6B",
      spark: "#FF6B6B",
      lag: "#FF6B6B",
      dotSize: 6,
    }
  }
  if (tone === "warn") {
    return {
      tone,
      dotBg: "#FBBF24",
      dotBorder: "#FBBF24",
      spark: "#FBBF24",
      lag: "#FBBF24",
      dotSize: 6,
    }
  }
  if (tone === "hollow") {
    return {
      tone,
      dotBg: "transparent",
      dotBorder: "#9AA6A2",
      spark: "#5C6A66",
      lag: "#E8EEEC",
      dotSize: 6,
    }
  }
  return {
    tone,
    dotBg: "#2C5244",
    dotBorder: "#2C5244",
    spark: "#3D6B5A",
    lag: "#E8EEEC",
    dotSize: 6,
  }
}

export function stateLabel(state: string, detail: string): string {
  switch (state) {
    case "failing":
      return detail || "failing"
    case "schema_behind":
      return detail || "schema behind"
    case "paced":
      return detail || "paced by hub"
    case "slow_link":
      return detail || "slow link"
    case "behind":
      return detail || "behind"
    case "blocked":
      return detail || "blocked"
    case "disconnected":
      return "disconnected"
    case "needs_load":
      return detail || "needs load"
    case "loading":
      return "loading"
    case "disabled":
      return "disabled"
    case "in_sync":
      return "in sync"
    default:
      return detail || state.replace(/_/g, " ")
  }
}

export function queueStateColor(state: string): string {
  if (state === "blocked") return "#FF6B6B"
  if (state === "paced") return "#FBBF24"
  if (state === "idle") return "#2C5244"
  if (state === "ok") return "#2C5244"
  return "#7F8B87"
}

export function conflictCellColors(v: number): { bg: string; fg: string } {
  if (v >= 200) return { bg: "#FF6B6B", fg: "#2A0D10" }
  if (v >= 50) return { bg: "#8E2E34", fg: "#FFD9DB" }
  if (v >= 20) return { bg: "#5A2328", fg: "#F2C4C7" }
  if (v >= 8) return { bg: "#3A1D20", fg: "#D9A8AC" }
  return { bg: "#1A1C1B", fg: "#7F8B87" }
}

export const LEVEL_COLORS: Record<string, string> = {
  ok: "#3D6B5A",
  warn: "#FBBF24",
  error: "#FF6B6B",
}

export function capacityColor(level: string, key?: string): string {
  if (level === "warn") return "#FBBF24"
  if (level === "error") return "#FF6B6B"
  if (key === "retention") return "#FBBF24"
  return "#3D6B5A"
}
