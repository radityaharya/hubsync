import { describe, expect, it } from "vitest"
import {
  fmtAgoLong,
  fmtAttempts,
  fmtAxisDuration,
  fmtBytes,
  fmtCompact,
  fmtCompactParts,
  fmtDateTime,
  fmtDuration,
  fmtDurationParts,
  fmtInt,
  fmtLatencyMs,
  fmtMinutes,
  fmtMultiplier,
  fmtPct,
} from "./format"

describe("number and duration formatters", () => {
  it.each([
    [187200, "2d 4h"],
    [2460, "41m"],
    [840, "14m"],
    [130, "2m 10s"],
    [34, "34s"],
    [12, "12s"],
    [8, "8s"],
    [0.9, "0.9s"],
    [0.8, "0.8s"],
    [0.02, "0.02s"],
    [0, "0s"],
  ])("fmtDuration(%s) = %s", (seconds, expected) => {
    expect(fmtDuration(seconds)).toBe(expected)
  })

  it("splits numeric tiles into value and unit", () => {
    expect(fmtDurationParts(840)).toEqual({ value: "14", unit: "m" })
    expect(fmtDurationParts(34)).toEqual({ value: "34", unit: "s" })
    expect(fmtDurationParts(187200)).toEqual({ value: "2d 4h", unit: "" })
  })

  it("formats minutes phrases", () => {
    expect(fmtMinutes(38 * 60)).toBe("38 min")
  })

  it("formats bytes in SI units like the mockups", () => {
    expect(fmtBytes(612_000_000_000)).toBe("612 GB")
    expect(fmtBytes(2_000_000_000_000)).toBe("2,000 GB")
    expect(fmtBytes(38_400_000_000)).toBe("38.4 GB")
    expect(fmtBytes(4_800_000_000)).toBe("4.8 GB")
    expect(fmtBytes(1_600_000_000)).toBe("1.6 GB")
    expect(fmtBytes(120_000_000_000)).toBe("120 GB")
    expect(fmtBytes(84_000_000)).toBe("84 MB")
    expect(fmtBytes(512)).toBe("512 B")
  })

  it("formats integers with thousands separators", () => {
    expect(fmtInt(41200)).toBe("41,200")
    expect(fmtInt(0)).toBe("0")
    expect(fmtInt(1284)).toBe("1,284")
  })

  it("formats compact counts and their parts", () => {
    expect(fmtCompact(1_630_000)).toBe("1.63M")
    expect(fmtCompactParts(1_630_000)).toEqual({ value: "1.63", unit: "M" })
    expect(fmtCompact(41000)).toBe("41k")
    expect(fmtCompact(513000)).toBe("513k")
    expect(fmtCompact(900)).toBe("900")
  })

  it("formats percentages, multipliers and latency", () => {
    expect(fmtPct(0.992)).toBe("99.2%")
    expect(fmtPct(0.004, 1)).toBe("0.4%")
    expect(fmtMultiplier(13.2)).toBe("13.2x")
    expect(fmtMultiplier(7.9)).toBe("7.9x")
    expect(fmtLatencyMs(310)).toBe("310ms")
    expect(fmtLatencyMs(21000)).toBe("21.0s")
  })

  it("formats date-time deterministically", () => {
    const d = new Date(2026, 11, 16, 9, 26, 3)
    expect(fmtDateTime(d)).toBe("2026-12-16 09:26:03")
  })

  it("formats long relative ages like telemetry reports", () => {
    const now = new Date(2026, 11, 16, 9, 30, 0)
    expect(fmtAgoLong(new Date(now.getTime() - 3 * 60 * 1000), now)).toBe("3 min ago")
    expect(fmtAgoLong(new Date(now.getTime() - 12 * 1000), now)).toBe("12s ago")
    expect(fmtAgoLong(new Date(now.getTime() - 2 * 3600 * 1000), now)).toBe("2h ago")
    expect(fmtAgoLong(new Date(now.getTime() - 3 * 86400 * 1000), now)).toBe("3 days ago")
  })
})

describe("fmtAxisDuration", () => {
  it.each([
    [0, "0"],
    [5, "5s"],
    [30, "30s"],
    [60, "1m"],
    [150, "2.5m"],
    [450, "7.5m"],
    [600, "10m"],
    [5400, "1.5h"],
    [7200, "2h"],
    [172800, "2d"],
    [Number.NaN, "0"],
  ])("%s -> %s and never contains a space", (secs, want) => {
    const got = fmtAxisDuration(secs)
    expect(got).toBe(want)
    expect(got).not.toContain(" ")
  })
})

describe("fmtAttempts", () => {
  it.each([
    [0, 10, "0 of 10 retries"],
    [3, 10, "3 of 10 retries"],
    [10, 10, "gave up after 10 attempts, retry limit 10"],
    [11, 10, "gave up after 11 attempts, retry limit 10"],
    [5, 0, "5 of 0 retries"],
  ])("%s of %s -> %s", (a, m, want) => {
    expect(fmtAttempts(a, m)).toBe(want)
  })
})
