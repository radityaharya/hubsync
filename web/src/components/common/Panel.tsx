import type { ReactNode } from "react"
import { cn } from "cn"

export function Panel({
  children,
  className,
  ariaLabel,
  style,
}: {
  children: ReactNode
  className?: string
  ariaLabel?: string
  style?: React.CSSProperties
}) {
  return (
    <section className={cn("panel", className)} aria-label={ariaLabel} style={style}>
      {children}
    </section>
  )
}

export function PanelHead({
  title,
  right,
  className,
  children,
}: {
  title?: ReactNode
  right?: ReactNode
  className?: string
  children?: ReactNode
}) {
  return (
    <div className={cn("panel-head shrink-0", className)}>
      {children ?? (
        <>
          <span className="lbl">{title}</span>
          {right !== undefined && <span className="lbl flex items-center gap-2">{right}</span>}
        </>
      )}
    </div>
  )
}

export function PanelBody({
  children,
  className,
}: {
  children: ReactNode
  className?: string
}) {
  return <div className={cn("p-3.5", className)}>{children}</div>
}
