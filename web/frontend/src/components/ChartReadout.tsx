import { memo } from 'react'

// ─── ChartReadout ────────────────────────────────────────────────────────────
//
// The line over a chart that says what the chart shows at one point: the
// month in bold, then each figure after its name — «ноя  — пришло ₴1,24 млн
// — ушло ₴1,15 млн». A tap or a hover on the chart moves it and nothing
// else, so a reader can read any month without leaving the one the page is
// on. A live region: a screen reader hears the new figures when it moves.
// `swatch` is the series' own colour, drawn as a short line like the chart's.

export interface ReadoutItem {
  key: string
  /** «пришло», or the whole sentence when there is no figure («остаток не считаем»). */
  label: string
  /** The figure, in bold after the label. */
  value?: string
  swatch?: string
}

interface ChartReadoutProps {
  title: string
  items: readonly ReadoutItem[]
}

export const ChartReadout = memo(function ChartReadout({ title, items }: ChartReadoutProps) {
  return (
    <p
      aria-live="polite"
      className="flex min-h-[17px] flex-wrap items-baseline gap-x-3 gap-y-0.5 text-xs leading-[17px] text-slate-600"
    >
      <span className="font-semibold text-slate-900">{title}</span>
      {items.map((item) => (
        <span key={item.key} className="inline-flex items-center gap-1.5 whitespace-nowrap">
          {item.swatch && (
            <span aria-hidden="true" className="inline-block h-0.5 w-3.5 rounded-sm" style={{ backgroundColor: item.swatch }} />
          )}
          {item.label}
          {item.value && <b className="font-semibold tabular-nums text-slate-900">{item.value}</b>}
        </span>
      ))}
    </p>
  )
})
