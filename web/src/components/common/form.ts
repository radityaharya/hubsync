export function validationErrorText(err: unknown): string {
  if (typeof err === "string") return err
  if (err && typeof err === "object" && "message" in err) {
    const message = (err as { message?: unknown }).message
    if (typeof message === "string") return message
  }
  if (err === undefined || err === null) return ""
  if (Array.isArray(err)) return err.map(validationErrorText).filter(Boolean).join("; ")
  if (typeof err === "object") {
    return Object.values(err as Record<string, unknown>)
      .map(validationErrorText)
      .filter(Boolean)
      .join("; ")
  }
  return String(err)
}

export function fieldErrors(errors: unknown[] | undefined): string[] {
  if (!errors || errors.length === 0) return []
  const out: string[] = []
  for (const err of errors) {
    const text = validationErrorText(err)
    if (text && !out.includes(text)) out.push(text)
  }
  return out
}
