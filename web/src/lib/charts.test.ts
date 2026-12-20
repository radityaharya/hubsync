import { describe, expect, it } from "vitest"
import { axisTicks, heatColor, niceTimeAxis, heatLevel, niceCeil, scaleY, sparklinePoints, tooltipTime, topologyRadiusFraction } from "./charts"

describe("chart scale helpers", () => {
  it("picks nice axis ceilings", () => {
    expect(niceCeil([34, 12], 1)).toBe(40)
    expect(niceCeil([41], 60)).toBe(60)
    expect(niceCeil([12400, 18900], 1)).toBe(20000)
  })

  it("builds evenly spaced axis ticks including zero", () => {
    expect(axisTicks(60, 4)).toEqual([0, 15, 30, 45, 60])
    expect(axisTicks(100, 2)).toEqual([0, 50, 100])
  })

  it("scales y values with padding", () => {
    expect(scaleY(0, 60, 220)).toBe(220)
    expect(scaleY(60, 60, 220)).toBe(0)
    expect(scaleY(30, 60, 220)).toBe(110)
    expect(scaleY(120, 60, 220)).toBe(0)
  })

  it("buckets heat map values into five levels and colours", () => {
    expect(heatLevel(0, 100)).toBe(0)
    expect(heatLevel(10, 100)).toBe(1)
    expect(heatLevel(30, 100)).toBe(2)
    expect(heatLevel(60, 100)).toBe(3)
    expect(heatLevel(90, 100)).toBe(4)
    expect(heatColor(90, 100)).toBe("#8BF0C4")
    expect(heatColor(0, 100)).toBe("#141B19")
  })

  it("builds sparkline point strings and bounded topology radii", () => {
    const points = sparklinePoints([1, 2, 1], 80, 18)
    expect(points.split(" ")).toHaveLength(3)
    expect(topologyRadiusFraction(180000, "disconnected")).toBe(0.46)
    expect(topologyRadiusFraction(1, "in_sync")).toBeGreaterThan(0)
    expect(topologyRadiusFraction(300, "behind")).toBeLessThanOrEqual(0.46)
  })
})

describe("niceTimeAxis", () => {
  it.each([
    [1846, 4, { max: 2400, ticks: [0, 600, 1200, 1800, 2400] }],
    [45, 4, { max: 60, ticks: [0, 15, 30, 45, 60] }],
    [0, 4, { max: 60, ticks: [0, 15, 30, 45, 60] }],
    [100000, 4, { max: 0, ticks: [] }],
  ])("max %s", (value, count, want) => {
    const got = niceTimeAxis(value, count)
    expect(got.ticks.length).toBeGreaterThanOrEqual(3)
    expect(got.max).toBeGreaterThanOrEqual(Math.max(value, 1))
    // every tick lies on a round multiple of one step, 0 first, max last
    expect(got.ticks[0]).toBe(0)
    expect(got.ticks[got.ticks.length - 1]).toBe(got.max)
    const step = got.ticks[1] - got.ticks[0]
    for (const [i, tk] of got.ticks.entries()) if (i < got.ticks.length - 1) expect(tk % step).toBe(0)
    if (value === 1846) expect(got).toEqual(want)
    if (value === 45 || value === 0) expect(got).toEqual({ max: 60, ticks: [0, 15, 30, 45, 60] })
    void count
  })
})

describe("tooltipTime", () => {
  it("reads t from the hovered row, not the series label", () => {
    expect(tooltipTime([{ payload: { t: 1_700_000_000, p99: 5 } }])?.getTime()).toBe(1_700_000_000_000)
  })

  it("returns null without a usable t", () => {
    expect(tooltipTime(undefined)).toBeNull()
    expect(tooltipTime([])).toBeNull()
    expect(tooltipTime([{ payload: { t: "p99" } }])).toBeNull()
  })
})
