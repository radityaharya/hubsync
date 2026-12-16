import { describe, expect, it } from "vitest"
import { conflictCellColors, stateColors, stateLabel, stateTone } from "./state"

describe("spoke state colour mapping", () => {
  it.each([
    ["failing", "error"],
    ["schema_behind", "error"],
    ["behind", "warn"],
    ["paced", "warn"],
    ["slow_link", "warn"],
    ["disconnected", "hollow"],
    ["in_sync", "ok"],
    ["blocked", "ok"],
    ["needs_load", "ok"],
  ])("%s has tone %s", (state, tone) => {
    expect(stateTone(state)).toBe(tone)
  })

  it("maps tones to dot, sparkline and lag colours", () => {
    expect(stateColors("failing")).toMatchObject({ dotBg: "#FF6B6B", spark: "#FF6B6B", lag: "#FF6B6B" })
    expect(stateColors("paced")).toMatchObject({ dotBg: "#FBBF24", lag: "#FBBF24" })
    expect(stateColors("disconnected")).toMatchObject({ dotBg: "transparent", dotBorder: "#9AA6A2", spark: "#5C6A66" })
    expect(stateColors("in_sync")).toMatchObject({ dotBg: "#2C5244", spark: "#3D6B5A", lag: "#E8EEEC" })
  })

  it("labels states and prefers the server detail when present", () => {
    expect(stateLabel("failing", "can't apply 3 changes")).toBe("can't apply 3 changes")
    expect(stateLabel("failing", "")).toBe("failing")
    expect(stateLabel("paced", "")).toBe("paced by hub")
    expect(stateLabel("schema_behind", "")).toBe("schema behind")
    expect(stateLabel("behind", "clock off 3.4s")).toBe("clock off 3.4s")
    expect(stateLabel("slow_link", "slow link, rtt 3.4s")).toBe("slow link, rtt 3.4s")
    expect(stateLabel("slow_link", "")).toBe("slow link")
    expect(stateLabel("in_sync", "")).toBe("in sync")
  })

  it("maps conflict heat thresholds", () => {
    expect(conflictCellColors(250).bg).toBe("#FF6B6B")
    expect(conflictCellColors(60).bg).toBe("#8E2E34")
    expect(conflictCellColors(25).bg).toBe("#5A2328")
    expect(conflictCellColors(9).bg).toBe("#3A1D20")
    expect(conflictCellColors(1).bg).toBe("#1A1C1B")
  })
})
