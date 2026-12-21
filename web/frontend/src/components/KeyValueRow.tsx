import { memo } from 'react'

// ─── KeyValueRow ─────────────────────────────────────────────────────────────
//
// A figure and what it is, on one line: the words on the left, the figure on
// the right, each with an optional small line under it — «оценка 82 %» under
// the words, «окт ₴1,42 млн» under the figure. The phone's way to show a
// block of figures without a table. `level="sub"` is a part of the row above
// it, set smaller and without a rule between them; `swatch` is the colour the
// same part has in a bar beside it.

interface KeyValueRowProps {
  label: string
  /** A small line under the words. */
  hint?: string
  /** The figure, already formatted. */
  value: string
  /** `warn`: the figure is a caveat in its place («нет данных»), in amber. */
  tone?: 'default' | 'warn'
  /** A small line under the figure: what it was the month before. */
  note?: string
  level?: 'main' | 'sub'
  /** A rule above the row; off for the first one in a block. */
  divider?: boolean
  /** The series' own colour, where a bar beside the rows draws it. */
  swatch?: string
}

export const KeyValueRow = memo(function KeyValueRow({
  label, hint, value, tone = 'default', note, level = 'main', divider = true, swatch,
}: KeyValueRowProps) {
  const sub = level === 'sub'
  return (
    <div
      className={`flex items-start justify-between gap-3 ${
        sub ? 'py-1' : divider ? 'border-t border-slate-100 py-2.5' : 'pb-2.5 pt-0.5'
      }`}
    >
      <div className="min-w-0 text-[13px] leading-snug text-slate-600">
        {swatch && (
          <span
            aria-hidden="true"
            className="mr-1.5 inline-block h-2.5 w-2.5 rounded-sm align-[-1px]"
            style={{ backgroundColor: swatch }}
          />
        )}
        {label}
        {hint && <span className="block text-xs text-slate-500">{hint}</span>}
      </div>
      <div
        className={`shrink-0 whitespace-nowrap text-right font-semibold tabular-nums leading-snug ${
          sub ? 'text-sm' : 'text-[15px]'} ${tone === 'warn' ? 'text-amber-800' : 'text-slate-900'}`}
      >
        {value}
        {note && <span className="block text-xs font-normal text-slate-500">{note}</span>}
      </div>
    </div>
  )
})
