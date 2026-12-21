import { memo } from 'react'
import { useTranslation } from 'react-i18next'
import { Disclosure } from './Disclosure'
import { FinancialCard } from './FinancialCard'
import { FinancialTrendChart } from './FinancialTrendChart'
import { MonthTable, type MonthTableCell, type MonthTableRow } from './MonthTable'
import { Wrapper } from './Wrapper'
import { plural } from '../utils/plural'
import { isIncomplete, moneyShort, monthTitle, type FinancialView } from '../utils/financial'

// ─── FinancialTrendCard ──────────────────────────────────────────────────────
//
// The whole window at once: the remainder of every complete month, and under
// a fold the table of revenue, expenses and remainder month by month, where a
// month without a remainder says why in amber instead of a figure.

interface FinancialTrendCardProps {
  view: FinancialView
  index: number
}

export const FinancialTrendCard = memo(function FinancialTrendCard({ view, index }: FinancialTrendCardProps) {
  const { t } = useTranslation()
  const n = view.months.length
  const money = (v: number | null): MonthTableCell =>
    v === null ? { text: t('financial.noData'), tone: 'warn' } : { text: moneyShort(v) }

  const rows: MonthTableRow[] = view.months.map((m, j) => {
    const fig = view.figures[j]
    const c = fig.completeness
    const remainder: MonthTableCell = c.ok
      ? { text: moneyShort(fig.remainder) }
      : {
          text: c.why === 'partial' ? t('financial.why.partial')
            : c.why === 'nodata' ? t('financial.noData')
            : t('financial.incomplete'),
          tone: 'warn',
        }
    return {
      key: m,
      label: monthTitle(view, j, t),
      current: j === index,
      cells: [
        money(fig.revenue),
        fig.expenses !== null && isIncomplete(fig)
          ? { text: moneyShort(fig.expenses), tone: 'warn' }
          : money(fig.expenses),
        remainder,
      ],
    }
  })

  return (
    <FinancialCard title={t('financial.trend.title', { count: n, word: plural(t, 'financial.trend.monthWord', n) })}>
      <Wrapper gap="sm">
        <FinancialTrendChart view={view} index={index} />
        <Disclosure label={t('financial.table.toggle')}>
          <MonthTable
            monthHeader={t('financial.table.month')}
            columns={[t('financial.tile.revenue'), t('financial.tile.expenses'), t('financial.tile.remainder')]}
            rows={rows}
          />
        </Disclosure>
      </Wrapper>
    </FinancialCard>
  )
})
