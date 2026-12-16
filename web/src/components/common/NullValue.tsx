export function NullValue({ label = "not collected" }: { label?: string }) {
  return <span className="not-collected">{label}</span>
}
