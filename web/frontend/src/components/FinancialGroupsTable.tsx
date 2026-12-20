import { memo, useState, type ReactNode } from 'react'
import { useTranslation } from 'react-i18next'
import { ChevronDown, CircleAlert } from 'lucide-react'
import { FinancialCard } from './FinancialCard'
import { WarningNotice } from './WarningNotice'
import {
  JOURNAL_GROUPS, SEP, blockAside, comparisonIndex, gapText, groupMembers, groupTypes, isIncomplete,
  lackOf, moneyShort, monthAnywhere, monthLabel, moreTypesText, noDataText,
  type FinancialView, type TypeLine,
} from '../utils/financial'
import type { FinancialGroup } from '../types/api'

// ─── FinancialGroupsTable ────────────────────────────────────────────────────
//
// The month's expenses by group, beside the month before. Closed, a group is
// one row; a tap opens its types. What must not be missed is never folded: a
// type that had money the month before and has none now is an amber row
// («₴0 · было ₴4,2 тыс. в окт») under its group either way, because that is
// how a salary missing from the journal shows itself. A type with one or two
// entries in the team group is never named with its sum: it is counted in
// «ещё N статей · в сумме группы». Taxes and investments sit below the line,
// outside the remainder.

const EMPTY: ReadonlySet<string> = new Set()

interface FinancialGroupsTableProps {
  view: FinancialView
  index: number
}

export const FinancialGroupsTable = memo(function FinancialGroupsTable({ view, index }: FinancialGroupsTableProps) {
  const { t } = useTranslation()
  const fig = view.figures[index]
  const partial = index === view.partialIndex
  const current = view.data.partial_month
  const aside = blockAside(view.health.journal, fig.journalHit, partial, view.data.freshness.journal, t)
  // Which groups are open, for this month only: another month starts closed.
  const [open, setOpen] = useState<{ month: string; groups: ReadonlySet<string> }>({ month: fig.month, groups: EMPTY })
  const opened = open.month === fig.month ? open.groups : EMPTY
  const toggle = (g: string) => setOpen((was) => {
    const next = new Set(was.month === fig.month ? was.groups : EMPTY)
    if (next.has(g)) next.delete(g)
    else next.add(g)
    return { month: fig.month, groups: next }
  })

  if (fig.journalHit) {
    return (
      <FinancialCard title={t('financial.groups.title')}>
        <WarningNotice icon={CircleAlert} text={noDataText(lackOf(fig, ['journal'])?.since, t)} />
      </FinancialCard>
    )
  }

  const q = comparisonIndex(view, index)
  const prev = q === null ? null : view.figures[q]
  const compared = prev !== null
  const span = compared ? 2 : 1
  const prevIncomplete = isIncomplete(prev)
  const prevText = q === null ? '' : monthLabel(view.months, q, current, t)
  const types = fig.raw?.types ?? []

  const cell = (value: number | null | undefined, key: string) => (
    <Td key={key} tone={value == null ? 'warn' : value === 0 ? 'faint' : 'default'}>
      {value == null ? t('financial.noData') : moneyShort(value)}
    </Td>
  )
  const figures = (now: number | null | undefined, before: number | null | undefined) => (
    <>
      {cell(now, 'now')}
      {compared && cell(before, 'before')}
    </>
  )
  const wasText = (line: TypeLine) =>
    gapText(monthAnywhere(view.months, line.wasMonth ?? view.months[q ?? index], current, t), line.was, false, t)

  const rows: ReactNode[] = [
    <tr key="internal" className="font-semibold">
      <Th>{t('financial.group.internal')}</Th>
      {figures(fig.groups.internal, prev?.groups.internal)}
    </tr>,
  ]

  for (const g of JOURNAL_GROUPS) {
    const value = fig.groups[g]
    const before = prev?.groups[g]
    const label = t(`financial.group.${g}`)
    if (groupMembers(view.data.mapping, g) <= 1) {
      // One type only: the group row itself turns amber when it emptied.
      rows.push(compared && value === 0 && (before ?? 0) > 0 ? (
        <tr key={g}>
          <Th tone="amber">{label}</Th>
          <Td span={span} tone="amber" wrap>{gapText(prevText, before ?? null, prevIncomplete, t)}</Td>
        </tr>
      ) : (
        <tr key={g} className="font-semibold">
          <Th>{label}</Th>
          {figures(value, before)}
        </tr>
      ))
      continue
    }
    const { gaps, named, folded } = groupTypes(types, g as Exclude<FinancialGroup, 'internal' | 'writeoffs'>, compared, t)
    const expandable = named.length + folded > 0
    const isOpen = opened.has(g)
    rows.push(
      <tr key={g} className="font-semibold">
        <Th>
          {expandable ? (
            <button
              type="button"
              aria-expanded={isOpen}
              onClick={() => toggle(g)}
              className="-my-2 flex min-h-11 w-full items-center gap-1.5 text-left font-semibold text-slate-900
                         focus:outline-none focus-visible:ring-2 focus-visible:ring-slate-400/50"
            >
              <span>{label}</span>
              <ChevronDown
                className={`h-4 w-4 shrink-0 text-slate-400 transition-transform ${isOpen ? 'rotate-180' : ''}`}
                aria-hidden
              />
            </button>
          ) : label}
        </Th>
        {figures(value, before)}
      </tr>,
    )
    for (const line of gaps) {
      rows.push(
        <tr key={`${g}:${line.key}`}>
          <Th level="type" tone="amber">{line.name}</Th>
          <Td span={span} tone="amber" wrap>{wasText(line)}</Td>
        </tr>,
      )
    }
    if (!isOpen) continue
    for (const line of named) {
      rows.push(
        <tr key={`${g}:${line.key}`}>
          <Th level="type">{line.name}</Th>
          {cell(line.amount, 'now')}
          {compared && cell(line.prev, 'before')}
        </tr>,
      )
    }
    if (folded) {
      rows.push(
        <tr key={`${g}:folded`}>
          <Th level="type" tone="faint">{moreTypesText(folded, t)}</Th>
          <Td span={span} tone="faint">{t('financial.groups.inGroupSum')}</Td>
        </tr>,
      )
    }
  }

  rows.push(
    <tr key="writeoffs" className="font-semibold">
      <Th>{t('financial.group.writeoffs')}</Th>
      {figures(fig.groups.writeoffs, prev?.groups.writeoffs)}
    </tr>,
    <tr key="total" className="border-t-2 border-slate-200 font-bold">
      <Th level="total">{t('financial.groups.total')}</Th>
      {figures(fig.expenses, prev?.expenses)}
    </tr>,
    <tr key="below">
      <td
        colSpan={span + 1}
        className="pb-1 pt-3 text-[11px] uppercase leading-4 tracking-wide text-slate-500"
      >
        {t('financial.groups.below')}
      </td>
    </tr>,
    <tr key="taxes">
      <Th level="below">{t('financial.group.taxes')}</Th>
      {figures(fig.taxes, prev?.taxes)}
    </tr>,
    <tr key="investments">
      <Th level="below">{t('financial.group.investments')}</Th>
      {figures(fig.investments, prev?.investments)}
    </tr>,
  )

  return (
    <FinancialCard title={t('financial.groups.title')} aside={aside}>
      <table className="w-full border-collapse text-[13px] leading-[17px] tabular-nums">
        <thead>
          <tr>
            <th scope="col" className="pb-1.5 text-left">
              <span className="sr-only">{t('financial.groups.groupColumn')}</span>
            </th>
            <th scope="col" className="whitespace-nowrap pb-1.5 pl-2.5 text-right text-xs font-medium text-slate-500">
              {monthLabel(view.months, index, current, t)}
            </th>
            {compared && (
              <th scope="col" className="whitespace-nowrap pb-1.5 pl-2.5 text-right text-xs font-medium text-slate-500">
                {prevText}{prevIncomplete ? SEP + t('financial.incomplete') : ''}
              </th>
            )}
          </tr>
        </thead>
        <tbody>{rows}</tbody>
      </table>
    </FinancialCard>
  )
})

type Level = 'group' | 'type' | 'total' | 'below'
type Tone = 'default' | 'amber' | 'faint' | 'warn'

const levelClass: Record<Level, string> = {
  group: 'py-2 font-semibold text-slate-900',
  type: 'py-1.5 pl-3 font-normal text-slate-600',
  total: 'py-2 font-bold text-slate-900',
  below: 'py-2 font-normal text-slate-600',
}

/** The row's name cell. */
function Th({ children, level = 'group', tone = 'default' }: { children: ReactNode; level?: Level; tone?: Tone }) {
  const colour = tone === 'amber' ? 'bg-amber-50 font-semibold text-amber-900'
    : tone === 'faint' ? 'text-slate-500' : ''
  return (
    <th
      scope="row"
      className={`border-t border-slate-100 text-left align-middle [overflow-wrap:anywhere] ${levelClass[level]} ${colour}`}
    >
      {children}
    </th>
  )
}

/** A figure cell, or one that spans the figures with a sentence. */
function Td({ children, span, tone = 'default', wrap = false }: {
  children: ReactNode; span?: number; tone?: Tone; wrap?: boolean
}) {
  const colour = tone === 'amber' ? 'bg-amber-50 font-semibold text-amber-900'
    : tone === 'warn' ? 'text-xs font-semibold text-amber-800'
    : tone === 'faint' ? 'text-slate-500' : ''
  return (
    <td
      colSpan={span}
      className={`border-t border-slate-100 py-1.5 pl-2.5 text-right align-middle ${
        wrap ? '' : 'whitespace-nowrap'} ${colour}`}
    >
      {children}
    </td>
  )
}
