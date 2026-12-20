import { memo } from 'react'

// ─── MonthTable ──────────────────────────────────────────────────────────────
//
// The figures behind a chart of months, a row each: the month on the left,
// the figures right-aligned in tabular digits. A cell may be a caveat in
// amber («неполный», «нет данных») where a figure would mislead. Small and
// dense, sized to fit a phone without scrolling sideways: three figure
// columns beside a month fit 320 px.

export interface MonthTableCell {
  text: string
  tone?: 'default' | 'warn'
}

export interface MonthTableRow {
  key: string
  /** «ноя», «дек 2025», «дек · по 21». */
  label: string
  cells: ReadonlyArray<MonthTableCell>
  /** The month the page shows, set in bold. */
  current?: boolean
}

interface MonthTableProps {
  /** Said to a screen reader over the months' column. */
  monthHeader: string
  columns: readonly string[]
  rows: readonly MonthTableRow[]
}

export const MonthTable = memo(function MonthTable({ monthHeader, columns, rows }: MonthTableProps) {
  return (
    <table className="w-full border-collapse text-xs leading-4 tabular-nums min-[360px]:text-[13px]">
      <thead>
        <tr>
          <th scope="col" className="pb-1.5 text-left font-medium">
            <span className="sr-only">{monthHeader}</span>
          </th>
          {columns.map((c) => (
            <th key={c} scope="col" className="whitespace-nowrap pb-1.5 pl-2 text-right text-xs font-medium text-slate-500 min-[360px]:pl-2.5">
              {c}
            </th>
          ))}
        </tr>
      </thead>
      <tbody>
        {rows.map((r) => (
          <tr key={r.key} className={r.current ? 'font-semibold' : undefined}>
            <th
              scope="row"
              className={`whitespace-nowrap border-t border-slate-100 py-1.5 text-left text-slate-700 ${
                r.current ? 'font-semibold' : 'font-normal'}`}
            >
              {r.label}
            </th>
            {r.cells.map((c, i) => (
              <td
                key={i}
                className={`whitespace-nowrap border-t border-slate-100 py-1.5 pl-2 text-right min-[360px]:pl-2.5 ${
                  c.tone === 'warn' ? 'font-semibold text-amber-800' : 'text-slate-900'}`}
              >
                {c.text}
              </td>
            ))}
          </tr>
        ))}
      </tbody>
    </table>
  )
})
