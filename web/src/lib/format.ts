// Number, duration and time formatting helpers used across the console.

export type DurationParts = { value: string; unit: string }

export function fmtDuration(seconds: number): string {
  if (!Number.isFinite(seconds)) return "0s"
  const sign = seconds < 0 ? "-" : ""
  let s = Math.abs(seconds)
  if (s >= 86400) {
    const days = Math.floor(s / 86400)
    const hours = Math.floor((s % 86400) / 3600)
    return sign + (hours > 0 ? `${days}d ${hours}h` : `${days}d`)
  }
  if (s >= 3600) {
    const hours = Math.floor(s / 3600)
    const mins = Math.floor((s % 3600) / 60)
    return sign + (mins > 0 ? `${hours}h ${mins}m` : `${hours}h`)
  }
  if (s >= 60) {
    let mins = Math.floor(s / 60)
    let secs = Math.round(s % 60)
    if (secs >= 60) {
      mins += 1
      secs = 0
    }
    return sign + (secs > 0 ? `${mins}m ${secs}s` : `${mins}m`)
  }
  s = Number(s.toFixed(2))
  if (s >= 10) return sign + `${Math.round(s)}s`
  if (s >= 1) return sign + `${Number(s.toFixed(1))}s`
  if (s >= 0.1) return sign + `${Number(s.toFixed(1))}s`
  if (s === 0) return "0s"
  return sign + `${Number(s.toFixed(2))}s`
}

// fmtAxisDuration is a one-token duration for chart axes: "2.5m", never "2m 30s",
// so an axis label cannot wrap onto two lines.
export function fmtAxisDuration(seconds: number): string {
  if (!Number.isFinite(seconds) || seconds <= 0) return "0"
  const short = (v: number, unit: string) => `${Number(v.toFixed(1))}${unit}`
  if (seconds >= 86400) return short(seconds / 86400, "d")
  if (seconds >= 3600) return short(seconds / 3600, "h")
  if (seconds >= 60) return short(seconds / 60, "m")
  return short(seconds, "s")
}

export function fmtDurationParts(seconds: number): DurationParts {
  const text = fmtDuration(seconds)
  if (text.includes(" ")) return { value: text, unit: "" }
  const m = text.match(/^(-?[0-9.]+)([a-z]+)$/)
  if (!m) return { value: text, unit: "" }
  return { value: m[1], unit: m[2] }
}

// "38 min" style phrase used in the overview tile descriptions.
export function fmtMinutes(seconds: number): string {
  if (seconds >= 86400) return `${Math.round(seconds / 86400)} d`
  if (seconds >= 3600) return `${Math.round(seconds / 3600)} h`
  return `${Math.round(seconds / 60)} min`
}

// formats milliseconds for latency segment labels: 310ms, 21.0s
export function fmtLatencyMs(ms: number): string {
  if (!Number.isFinite(ms)) return "0ms"
  if (Math.abs(ms) >= 1000) return `${(ms / 1000).toFixed(1)}s`
  return `${Math.round(ms)}ms`
}

export function fmtInt(n: number): string {
  return new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 }).format(n)
}

export function fmtCompactParts(n: number): { value: string; unit: string } {
  const abs = Math.abs(n)
  const sign = n < 0 ? "-" : ""
  if (abs >= 1e9) return { value: sign + (abs / 1e9).toFixed(2), unit: "B" }
  if (abs >= 1e6) return { value: sign + (abs / 1e6).toFixed(2), unit: "M" }
  if (abs >= 1000) {
    const k = abs / 1000
    return { value: sign + (k >= 10 ? Math.round(k).toString() : Number(k.toFixed(1)).toString()), unit: "k" }
  }
  return { value: String(n), unit: "" }
}

export function fmtCompact(n: number): string {
  const p = fmtCompactParts(n)
  return p.value + p.unit
}

export function fmtBytes(n: number): string {
  if (!Number.isFinite(n)) return "0 B"
  const sign = n < 0 ? "-" : ""
  let v = Math.abs(n)
  const units = ["B", "KB", "MB", "GB"]
  let unit = 0
  while (v >= 1000 && unit < units.length - 1) {
    v /= 1000
    unit++
  }
  if (unit === 0) return `${sign}${Math.round(v)} B`
  if (v < 10) return `${sign}${Number(v.toFixed(1))} ${units[unit]}`
  if (v < 100) return `${sign}${Number(v.toFixed(1))} ${units[unit]}`
  return `${sign}${fmtInt(Math.round(v))} ${units[unit]}`
}

export function fmtPct(ratio: number, digits = 1): string {
  return `${Number((ratio * 100).toFixed(digits))}%`
}

export function fmtMultiplier(x: number): string {
  if (!Number.isFinite(x)) return "0x"
  return `${Number(x.toFixed(1))}x`
}

function pad2(n: number): string {
  return String(n).padStart(2, "0")
}

export function fmtClock(date: Date): string {
  return `${pad2(date.getHours())}:${pad2(date.getMinutes())}`
}

export function fmtDate(date: Date): string {
  return `${date.getFullYear()}-${pad2(date.getMonth() + 1)}-${pad2(date.getDate())}`
}

export function fmtDateTime(date: Date): string {
  return `${fmtDate(date)} ${pad2(date.getHours())}:${pad2(date.getMinutes())}:${pad2(date.getSeconds())}`
}

export function fmtDateShort(date: Date): string {
  return `${pad2(date.getMonth() + 1)}-${pad2(date.getDate())} ${pad2(date.getHours())}:${pad2(date.getMinutes())}`
}

export function fmtAgo(date: Date, now: Date = new Date()): string {
  const diffSec = (now.getTime() - date.getTime()) / 1000
  const abs = Math.abs(diffSec)
  const suffix = diffSec >= 0 ? "ago" : "from now"
  let amount: string
  if (abs < 60) amount = `${Math.max(0, Math.round(abs))}s`
  else if (abs < 3600) amount = `${Math.round(abs / 60)}m`
  else if (abs < 86400) amount = `${Math.round(abs / 3600)}h`
  else {
    const days = Math.round(abs / 86400)
    return days === 1 ? `1 day ${suffix}` : `${days} days ${suffix}`
  }
  return `${amount} ${suffix}`
}

export function fmtAgoLong(date: Date, now: Date = new Date()): string {
  const diffSec = Math.max(0, (now.getTime() - date.getTime()) / 1000)
  if (diffSec < 60) return `${Math.max(1, Math.round(diffSec))}s ago`
  if (diffSec < 3600) return `${Math.round(diffSec / 60)} min ago`
  if (diffSec < 86400) return `${Math.round(diffSec / 3600)}h ago`
  const days = Math.round(diffSec / 86400)
  return days === 1 ? "1 day ago" : `${days} days ago`
}

export function fmtRangeLabel(range: string): string {
  switch (range) {
    case "1h":
      return "1h"
    case "6h":
      return "6h"
    case "24h":
      return "24h"
    case "7d":
      return "7d"
    default:
      return range
  }
}

// fmtAttempts words the retry counter of a failing batch. Past the limit the
// hub stops retrying on its own, so "11 of 10 retries" is shown as "gave up".
export function fmtAttempts(attempts: number, max: number): string {
  if (max > 0 && attempts >= max) return `gave up after ${attempts} attempts, retry limit ${max}`
  return `${attempts} of ${max} retries`
}
