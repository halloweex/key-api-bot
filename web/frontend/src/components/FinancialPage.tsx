import { memo, useCallback, useEffect, useMemo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { CircleAlert, TriangleAlert } from 'lucide-react'
import { ApiError } from '../api/client'
import { useFinancialOverview } from '../hooks/useApi'
import { ApiErrorState } from './ApiErrorState'
import { ChartGrid } from './ChartGrid'
import { ChartSection } from './ChartSection'
import { FinancialBankCard } from './FinancialBankCard'
import { FinancialBridge } from './FinancialBridge'
import { FinancialGroupsTable } from './FinancialGroupsTable'
import { FinancialHow } from './FinancialHow'
import { FinancialStockCard } from './FinancialStockCard'
import { FinancialTiles } from './FinancialTiles'
import { FinancialTrendCard } from './FinancialTrendCard'
import { MonthChips, type MonthChip } from './MonthChips'
import { PageHeading } from './PageHeading'
import { PageShell } from './PageShell'
import { SkeletonChart } from './Skeleton'
import { StatCardSkeleton } from './StatCard'
import { TileGrid } from './TileGrid'
import { WarningNotice } from './WarningNotice'
import {
  defaultMonth, financialView, hashWithMonth, monthFromHash, monthLabel, monthNote, throughText,
} from '../utils/financial'

// ─── FinancialPage (/financial, admins only) ─────────────────────────────────
//
// Revenue down to what is left, a month at a time, over thirteen months, for
// every sales type at once. The role decides who sees it, not a tab: salaries
// are in it, so no checkbox may hand it out (`AdminGuard` in App, and
// `require_admin` on the server).
//
// The month is the chips' alone. It opens on the last closed month, is kept
// in the address (`#m=2026-11`) so a link opens the same month, and a tap on
// either chart moves only that chart's readout. Each block judges its own
// source: an import that stopped blanks its block from its last good day on,
// and the page never turns a missing figure into a zero.

/** A refusal: Postgres did not answer, and the server will not guess. */
function refused(error: unknown): boolean {
  return error instanceof ApiError && error.status === 503 && error.body?.surface === 'financial'
}

export const FinancialPage = memo(function FinancialPage() {
  const { t } = useTranslation()
  const { data, dataUpdatedAt, isLoading, error, refetch } = useFinancialOverview(13)
  const [chosen, setChosen] = useState<string | null>(() => monthFromHash(window.location.hash))

  // A link with another #m=… opened on top of the page.
  useEffect(() => {
    const read = () => {
      const named = monthFromHash(window.location.hash)
      if (named) setChosen(named)
    }
    window.addEventListener('hashchange', read)
    return () => window.removeEventListener('hashchange', read)
  }, [])

  // Staleness is judged against when the answer came, not against the clock
  // of a render.
  const view = useMemo(() => (data ? financialView(data, dataUpdatedAt || Date.parse(data.as_of)) : null), [data, dataUpdatedAt])
  const month = view
    ? chosen && view.months.includes(chosen) ? chosen : defaultMonth(view.months, view.data.partial_month)
    : null
  const index = view && month ? view.months.indexOf(month) : -1

  const choose = useCallback((next: string) => {
    setChosen(next)
    const { pathname, search, hash } = window.location
    try {
      window.history.replaceState(window.history.state, '', `${pathname}${search}${hashWithMonth(hash, next)}`)
    } catch {
      // A sandboxed frame without a history to write to; the month still changes.
    }
  }, [])

  const chips: MonthChip[] = view
    ? view.months.map((m, j) => ({
        value: m,
        label: monthLabel(view.months, j, view.data.partial_month, t),
        note: j === view.partialIndex ? throughText(view, t) : undefined,
      }))
    : []
  const note = view && index >= 0 ? monthNote(view.figures[index], view.data.freshness.journal, t) : null

  return (
    <PageShell variant="feature" ariaLabel={t('nav.financial')}>
      <PageHeading title={t('nav.financial')} subtitle={t('financial.scope')} />

      {isLoading && (
        <>
          <TileGrid columns={4}>
            {[0, 1, 2, 3].map((i) => <StatCardSkeleton key={i} />)}
          </TileGrid>
          <ChartGrid>
            <SkeletonChart />
            <SkeletonChart />
          </ChartGrid>
        </>
      )}

      {!isLoading && !view && error && (
        // A refusal is said as what it is, not as a server warming up: the
        // generic 503 wording would send the reader to wait for nothing.
        <ApiErrorState
          error={refused(error) ? null : error}
          onRetry={() => { void refetch() }}
          title={t('financial.error.title')}
          message={refused(error) ? t('financial.error.refused') : undefined}
        />
      )}

      {view && index < 0 && (
        <WarningNotice icon={CircleAlert} text={t('financial.noData')} />
      )}

      {view && index >= 0 && month && (
        <>
          <MonthChips chips={chips} value={month} onChange={choose} ariaLabel={t('financial.monthsLabel')} />
          {note && <WarningNotice icon={TriangleAlert} text={note} />}
          <FinancialTiles view={view} index={index} />
          <ChartGrid>
            <ChartSection><FinancialBridge view={view} index={index} /></ChartSection>
            <ChartSection><FinancialGroupsTable view={view} index={index} /></ChartSection>
          </ChartGrid>
          <ChartGrid>
            <ChartSection><FinancialStockCard view={view} index={index} /></ChartSection>
            <ChartSection><FinancialBankCard view={view} index={index} /></ChartSection>
          </ChartGrid>
          <ChartSection><FinancialTrendCard view={view} index={index} /></ChartSection>
          <FinancialHow view={view} />
        </>
      )}
    </PageShell>
  )
})

export default FinancialPage
