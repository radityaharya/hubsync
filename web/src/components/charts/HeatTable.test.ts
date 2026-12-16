import { describe, expect, it } from "vitest"
import { shortColumn } from "./HeatTable"

describe("shortColumn", () => {
  it.each([
    ["2026-12-15T18:00:00Z", false, "18:00"],
    ["2026-12-16T00:00:00Z", false, "16 00:00"],
    ["2026-12-15T21:00:00Z", true, "15 21:00"],
    ["mon", false, "mon"],
    ["", false, ""],
    ["2026-12-15", false, "2026-12-15"],
  ])("%s (first=%s) -> %s", (col, first, want) => {
    expect(shortColumn(col, first)).toBe(want)
  })
})
