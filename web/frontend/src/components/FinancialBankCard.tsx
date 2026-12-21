import { memo } from 'react'
import { useTranslation } from 'react-i18next'
import { CircleAlert } from 'lucide-react'
import { Disclosure } from './Disclosure'
import { FinancialBankChart } from './FinancialBankChart'
import { FinancialCard } from './FinancialCard'
import { KeyValueRow } from './KeyValueRow'
import { MonthTable, type MonthTableRow } from './MonthTable'
import { WarningNotice } from './WarningNotice'
import { Wrapper } from './Wrapper'
import { FINANCE_COLORS } from '../utils/colors'
import {
  SEP, blockAside, comparisonIndex, comparisonText, euro, moneyShort, moneySigned, monthLabel, monthTitle,
  noDataText, percentOf, type FinancialView,
} from '../utils/financial'

// ─── FinancialBankCard ───────────────────────────────────────────────────────
//
// The money itself, as the bank accounts connected to KeyCRM saw it: what
// came in, what went out, the difference. It is not revenue — cash, cash on
// delivery and other accounts never pass through — and it is set apart from
// the accrual figures above for that reason. What went out is split by
// whether a journal entry names it: the part nobody wrote down is what the
// journal is missing. Euros are their own line, never converted.

interface FinancialBankCardProps {
  view: FinancialView
  index: number
}

export const FinancialBankCard = memo(function FinancialBankCard({ view, index }: FinancialBankCardProps) {
  const { t } = useTranslation()
  const fig = view.figures[index]
  const partial = index === view.partialIndex
  const aside = blockAside(view.health.bank, fig.bankHit, partial, view.data.freshness.bank, t)
  const title = t('financial.bank.title')

  if (fig.bankHit) {
    return (
      <FinancialCard title={title}>
        <WarningNotice icon={CircleAlert} text={noDataText(view.health.bank.since, t)} />
      </FinancialCard>
    )
  }

  const bank = fig.raw?.bank
  const q = comparisonIndex(view, index)
  const prev = q === null ? null : view.figures[q]
  const before = prev && !prev.bankHit ? prev.raw?.bank : null
  const prevLabel = q === null ? '' : monthLabel(view.months, q, view.data.partial_month, t)
  const beside = (value: number | null | undefined, format = moneyShort) =>
    prev ? comparisonText(prevLabel, value ?? null, format, false, t) : undefined
  const said = (value: number | null | undefined, format = moneyShort) =>
    value == null ? { value: t('financial.noData'), tone: 'warn' as const } : { value: format(value) }

  const outflow = bank?.outflow ?? null
  const linked = bank?.outflow_linked ?? null
  const unlinked = bank?.outflow_unlinked ?? null
  const net = bank?.net ?? (bank?.inflow != null && outflow != null ? bank.inflow - outflow : null)
  const eurOut = bank?.eur_outflow ?? 0
  const eurIn = bank?.eur_inflow ?? 0

  const tableRows: MonthTableRow[] = view.months.map((m, j) => {
    const f = view.figures[j]
    const b = f.bankHit ? null : f.raw?.bank
    const cell = (text: string | null) => (text === null
      ? { text: t('financial.noData'), tone: 'warn' as const }
      : { text })
    return {
      key: m,
      label: monthTitle(view, j, t),
      current: j === index,
      cells: [
        cell(b?.inflow == null ? null : moneyShort(b.inflow)),
        cell(b?.outflow == null ? null : moneyShort(b.outflow)),
        cell(b?.outflow == null || b.outflow_linked == null ? null : percentOf(b.outflow_linked, b.outflow)),
      ],
    }
  })

  return (
    <FinancialCard title={title} aside={aside}>
      <KeyValueRow label={t('financial.bank.inflow')} {...said(bank?.inflow)} note={beside(before?.inflow)} divider={false} />
      <KeyValueRow label={t('financial.bank.outflow')} {...said(outflow)} note={beside(before?.outflow)} />
      <KeyValueRow
        label={t('financial.bank.net')}
        {...said(net, moneySigned)}
        note={beside(before?.net ?? (before?.inflow != null && before?.outflow != null ? before.inflow - before.outflow : null), moneySigned)}
      />
      {outflow != null && outflow > 0 && linked != null && unlinked != null && (
        <>
          <div
            role="img"
            aria-label={t('financial.bank.shareLabel', {
              linked: percentOf(linked, outflow), unlinked: percentOf(unlinked, outflow),
            })}
            className="mb-1 mt-1.5 flex h-2 gap-0.5"
          >
            {linked > 0 && (
              <i className="block h-full min-w-[2px] rounded" style={{ flex: `${linked} 1 0`, backgroundColor: FINANCE_COLORS.outflow }} />
            )}
            {unlinked > 0 && (
              <i className="block h-full rounded" style={{ flex: `${unlinked} 1 0`, backgroundColor: FINANCE_COLORS.unlinked }} />
            )}
          </div>
          <KeyValueRow
            label={t('financial.bank.linked')}
            value={`${moneyShort(linked)}${SEP}${percentOf(linked, outflow)}`}
            level="sub"
            swatch={FINANCE_COLORS.outflow}
          />
          <KeyValueRow
            label={t('financial.bank.unlinked')}
            value={moneyShort(unlinked)}
            level="sub"
            swatch={FINANCE_COLORS.unlinked}
          />
        </>
      )}
      {eurIn > 0 && (
        <KeyValueRow
          label={t('financial.bank.eurIn')}
          value={euro(eurIn)}
          note={before?.eur_inflow ? `${prevLabel}\u00a0${euro(before.eur_inflow)}` : undefined}
        />
      )}
      {eurOut > 0 && (
        <KeyValueRow
          label={t('financial.bank.eurOut')}
          value={euro(eurOut)}
          note={before?.eur_outflow ? `${prevLabel}\u00a0${euro(before.eur_outflow)}` : undefined}
        />
      )}
      <Wrapper gap="sm" marginTop="md">
        <FinancialBankChart view={view} index={index} />
        <Disclosure label={t('financial.table.toggle')}>
          <MonthTable
            monthHeader={t('financial.table.month')}
            columns={[t('financial.bank.inflow'), t('financial.bank.outflow'), t('financial.bank.linked')]}
            rows={tableRows}
          />
        </Disclosure>
      </Wrapper>
    </FinancialCard>
  )
})
