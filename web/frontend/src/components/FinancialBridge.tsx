import { memo } from 'react'
import { useTranslation } from 'react-i18next'
import { CircleAlert } from 'lucide-react'
import { FinancialCard } from './FinancialCard'
import { WarningNotice } from './WarningNotice'
import { FINANCE_COLORS } from '../utils/colors'
import {
  bridgeGeometry, bridgeRows, lackOf, moneyShort, noDataText,
  type BridgeBar, type BridgeRow, type FinancialView, type Source,
} from '../utils/financial'

// ─── FinancialBridge ─────────────────────────────────────────────────────────
//
// From revenue to what is left, a horizontal bar a row: cost of goods, the
// internal shipments, the journal's five groups and the write-offs each take
// their part, the remainder starts again from zero, and taxes and investments
// take theirs on to the last line. The rows never change from month to month,
// so the eye finds a line where it found it last time.
//
// A month without a remainder (running, no salaries, a source missing) does
// not flow: each known figure is laid from zero, and the two result lines say
// why they say nothing. A journal that stopped is one amber line in place of
// its groups — never a row of zeros.

const JOURNAL_ROWS = new Set(['delivery', 'team', 'ads', 'store', 'other', 'taxes', 'investments'])

const SOURCE_OF: Record<string, Source> = {
  revenue: 'revenue', cogs: 'cogs', internal: 'cogs', writeoffs: 'stock',
  delivery: 'journal', team: 'journal', ads: 'journal', store: 'journal', other: 'journal',
  taxes: 'journal', investments: 'journal',
}

interface FinancialBridgeProps {
  view: FinancialView
  index: number
}

export const FinancialBridge = memo(function FinancialBridge({ view, index }: FinancialBridgeProps) {
  const { t } = useTranslation()
  const fig = view.figures[index]
  const flowing = fig.completeness.ok
  const rows = bridgeRows(fig, view.groups).filter((r) => !(fig.journalHit && JOURNAL_ROWS.has(r.key)))
  const { bars, zero } = bridgeGeometry(rows, flowing)

  const name = (key: string) =>
    key === 'revenue' || key === 'cogs' || key === 'remainder' ? t(`financial.tile.${key}`)
    : key === 'afterTaxes' ? t('financial.bridge.afterTaxes')
    : t(`financial.group.${key}`)

  const said = (row: BridgeRow): { text: string; warn: boolean } => {
    if (row.kind === 'result' && !flowing) {
      const why = fig.completeness.ok ? null : fig.completeness.why
      return { text: why === 'nodata' ? t('financial.noData') : t('financial.bridge.notCounted'), warn: true }
    }
    if (row.value === null) {
      return { text: noDataText(lackOf(fig, [SOURCE_OF[row.key]])?.since, t), warn: true }
    }
    return { text: moneyShort(row.kind === 'cost' ? -row.value : row.value), warn: false }
  }

  return (
    <FinancialCard title={t('financial.bridge.title')}>
      <ul className="flex flex-col">
        {rows.map((row, i) => (
          <BridgeLine
            key={row.key}
            name={name(row.key)}
            value={said(row)}
            kind={row.kind}
            bar={bars[i]}
            zero={zero}
            flowing={flowing}
            notice={fig.journalHit && row.key === 'internal'
              ? noDataText(fig.lacks.find((l) => l.source === 'journal')?.since, t)
              : null}
          />
        ))}
      </ul>
    </FinancialCard>
  )
})

function barColor(kind: BridgeRow['kind'], bar: BridgeBar): string {
  if (kind === 'cost') return FINANCE_COLORS.cost
  return bar.negative ? FINANCE_COLORS.negative : FINANCE_COLORS.inflow
}

function barShape(kind: BridgeRow['kind'], bar: BridgeBar, flowing: boolean): string {
  if (kind === 'cost') return flowing ? 'rounded-[3px]' : 'rounded-r-[3px]'
  return bar.negative ? 'rounded-l' : 'rounded-r'
}

/** One row: its name, its figure, its bar — and, after the internal
 *  shipments, the notice that stands for a journal that stopped. */
function BridgeLine({ name, value, kind, bar, zero, flowing, notice }: {
  name: string
  value: { text: string; warn: boolean }
  kind: BridgeRow['kind']
  bar: BridgeBar | null
  zero: number | null
  flowing: boolean
  notice: string | null
}) {
  const result = kind === 'result'
  return (
    <>
      <li className={result ? 'mt-1 border-t border-slate-200 pb-1 pt-2' : 'py-1'}>
        <div className="flex items-baseline justify-between gap-2.5 text-[13px] leading-4">
          <span className={`min-w-0 ${result ? 'font-semibold text-slate-900' : 'text-slate-600'}`}>{name}</span>
          <span className={`whitespace-nowrap font-semibold tabular-nums ${value.warn ? 'text-amber-800' : 'text-slate-900'}`}>
            {value.text}
          </span>
        </div>
        {bar && (
          <div className="relative mt-1 h-[9px]" aria-hidden="true">
            {zero !== null && (
              <div className="absolute -bottom-[3px] -top-[3px] w-px bg-slate-500" style={{ left: `${zero}%` }} />
            )}
            <div
              className={`absolute inset-y-0 min-w-[2px] ${barShape(kind, bar, flowing)}`}
              style={{ left: `${bar.left}%`, width: `${bar.width}%`, backgroundColor: barColor(kind, bar) }}
            />
          </div>
        )}
      </li>
      {notice && (
        <li className="py-1.5">
          <WarningNotice icon={CircleAlert} text={notice} />
        </li>
      )}
    </>
  )
}
