import { describe, expect, it } from "vitest"
import { conflictsSearchSchema, overviewSearchSchema, performanceSearchSchema, spokesSearchSchema } from "./search"

describe("router search params (zod validated)", () => {
  it("defaults and validates the range param", () => {
    expect(overviewSearchSchema.parse({})).toEqual({ range: "24h" })
    expect(overviewSearchSchema.parse({ range: "7d" })).toEqual({ range: "7d" })
    expect(overviewSearchSchema.parse({ range: "nonsense" })).toEqual({ range: "24h" })
    expect(performanceSearchSchema.parse({ range: "1h" })).toEqual({ range: "1h" })
    expect(performanceSearchSchema.parse({ range: "5m" })).toEqual({ range: "24h" })
  })

  it("defaults spokes filter, q and offset and coerces the offset", () => {
    expect(spokesSearchSchema.parse({})).toEqual({ filter: "all", q: "", zone: "", offset: 0 })
    expect(spokesSearchSchema.parse({ filter: "failing", q: "spoke-102", offset: "50" })).toEqual({
      filter: "failing",
      q: "spoke-102",
      zone: "",
      offset: 50,
    })
    expect(spokesSearchSchema.parse({ filter: "bogus", offset: "-2" })).toEqual({
      filter: "all",
      q: "",
      zone: "",
      offset: 0,
    })
  })

  it("defaults conflict filters and range", () => {
    expect(conflictsSearchSchema.parse({})).toEqual({ table: "", origin: "", range: "24h" })
    expect(conflictsSearchSchema.parse({ table: "customer", origin: "spoke-213", range: "6h" })).toEqual({
      table: "customer",
      origin: "spoke-213",
      range: "6h",
    })
  })
})
