import { memo } from 'react'
import { useTranslation } from 'react-i18next'
import { ChevronDown } from 'lucide-react'
import { Card } from './Card'
import { JOURNAL_GROUPS, namesByGroup, type FinancialView } from '../utils/financial'

// ─── FinancialHow ────────────────────────────────────────────────────────────
//
// How every figure on the page is counted, a short line each, folded until
// asked: read once, not every time. Which journal types make up each group is
// read from the server's mapping, so a type added in KeyCRM shows up here the
// day it is counted — under «Прочее» until somebody places it.

interface FinancialHowProps {
  view: FinancialView
}

interface Line {
  key: string
  term: string
  text: string
}

export const FinancialHow = memo(function FinancialHow({ view }: FinancialHowProps) {
  const { t } = useTranslation()
  const names = namesByGroup(view.data.mapping)
  const fixed = (id: string): Line => ({ key: id, term: t(`financial.howTerm.${id}`), text: t(`financial.howText.${id}`) })

  const groupLines: Line[] = JOURNAL_GROUPS.map((g) => ({
    key: `group:${g}`,
    term: t(`financial.group.${g}`),
    text: [
      ...(g === 'delivery' ? [t('financial.groups.orderDelivery')] : []),
      ...(names[g as keyof typeof names] ?? []),
      ...(g === 'other' ? [t('financial.how.newTypes')] : []),
    ].join(', '),
  }))
  const below: Line[] = (['taxes', 'investments'] as const)
    .filter((g) => names[g]?.length)
    .map((g) => ({ key: `group:${g}`, term: t(`financial.group.${g}`), text: names[g]!.join(', ') }))
  const suppliers: Line[] = names.suppliers?.length
    ? [{ key: 'suppliers', term: t('financial.group.suppliers'), text: t('financial.howText.suppliers', { names: names.suppliers.join(', ') }) }]
    : []
  // The journal's own delivery type may be the orders' delivery entered twice.
  const deliveryType = view.data.mapping.find((m) => m.type_id === 1 && m.group === 'delivery')
  const repeat: Line[] = deliveryType?.name
    ? [{ key: 'repeat', term: deliveryType.name, text: t('financial.howText.deliveryRepeat') }]
    : []

  const lines: Line[] = [
    fixed('revenue'), fixed('cogs'), fixed('expenses'), fixed('writeoffs'), fixed('afterTaxes'),
    fixed('journal'), fixed('incomplete'),
    ...groupLines, ...below,
    fixed('hidden'), ...suppliers, ...repeat,
    fixed('bank'), fixed('bankVsRevenue'), fixed('unlinked'), fixed('stock'), fixed('estimate'),
  ]

  return (
    <Card>
      <details className="group">
        <summary
          className="flex min-h-12 cursor-pointer list-none items-center justify-between gap-2 px-3 text-base font-semibold
                     tracking-tight text-slate-800 sm:px-5 [&::-webkit-details-marker]:hidden"
        >
          {t('financial.how.title')}
          <ChevronDown className="h-4 w-4 shrink-0 text-slate-500 transition-transform group-open:rotate-180" aria-hidden />
        </summary>
        <ul className="px-3 pb-3 sm:px-5 sm:pb-5">
          {lines.map((l) => (
            <li key={l.key} className="border-t border-slate-100 py-1.5 text-[13px] leading-[18px] text-slate-600">
              <b className="font-semibold text-slate-900">{l.term}</b>: {l.text}
            </li>
          ))}
        </ul>
      </details>
    </Card>
  )
})
