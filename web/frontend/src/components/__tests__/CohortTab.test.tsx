/**
 * The cohort tab says which figures are final and whose each one is
 * (`core/cohorts.py` on the server, `utils/cohorts` here).
 */
import { describe, expect, it, vi } from 'vitest'
import { render, screen, within } from '@testing-library/react'

// The numbers put into a phrase are what is under test, so the mock prints them.
vi.mock('react-i18next', () => ({
  initReactI18next: { type: '3rdParty', init: () => {} },
  useTranslation: () => ({
    t: (key: string, opts?: Record<string, unknown>) => (opts ? `${key}(${JSON.stringify(opts)})` : key),
  }),
}))

import { AtRiskTable } from '../AtRiskTable'
import { CohortLTVChart } from '../CohortLTVChart'
import { CohortSummaryCards } from '../CohortSummaryCards'
import { RetentionInsights } from '../RetentionInsights'
import { RetentionMatrix } from '../RetentionMatrix'
import { AT_RISK, COHORT_RETENTION, cohortLtv } from '../../test/cohortFixtures'
import type { CohortInsights, EnhancedCohortData } from '../../types/api'

const { cohorts, summary, insights } = COHORT_RETENTION

const renderMatrix = (rows: EnhancedCohortData[] = cohorts, average: Record<number, number> = summary.avgCustomerRetention) =>
  render(<RetentionMatrix cohorts={rows} retentionMonths={6} type="customer" average={average} />)

/** The figure of one cohort's month: the box inside its cell. */
function cell(month: string, index: number): HTMLElement {
  const row = screen.getByText(month).closest('tr')!
  return row.querySelectorAll('td')[index + 2].firstElementChild as HTMLElement
}

describe('the retention matrix', () => {
  it('marks the month still running and ranks it with nothing', () => {
    renderMatrix()
    // July's M1 is the lowest of all, and still to grow.
    expect(cell('2024-07', 1).title).toContain('retention.cellRunning')
    expect(cell('2024-07', 1).className).toContain('outline-dashed')
    expect(cell('2024-07', 1).className).not.toContain('ring-red')
    // The worst finished M1 is June's, the best February's.
    expect(cell('2024-06', 1).className).toContain('ring-red')
    expect(cell('2024-02', 1).className).toContain('ring-emerald')
    expect(cell('2024-06', 1).title).not.toContain('retention.cellRunning')
  })

  it('tells nobody from a month to come and from a figure there is none of', () => {
    const [january] = cohorts.filter((c) => c.month === '2024-01')
    const [may] = cohorts.filter((c) => c.month === '2024-05')
    renderMatrix([
      { ...may, retention: [100, null, 18.1, 3.5, null, null, null] },
      { ...january, retention: [100, 25, 20, 18, 16, 14, 0] },
    ])
    expect(cell('2024-01', 6).textContent).toBe('0%')
    expect(cell('2024-05', 4).textContent).toBe('-')
    expect(cell('2024-05', 4).title).toBe('retention.cellNotBegun')
    expect(cell('2024-05', 1).title).toBe('chart.noData')
  })

  it("prints the server's average, not one of its own over the cells", () => {
    renderMatrix(cohorts, { 0: 100, 1: 41.3 })
    const foot = screen.getByText('retention.average').closest('tr')!
    expect(within(foot).getByText('41.3%')).toBeInTheDocument()
    expect(within(foot).getAllByText('-')).toHaveLength(5)
  })
})

describe('the M1 tile', () => {
  const tiles = (activeTab: 'retention' | 'revenue', newestM1: { month: string; delta: number } | null) =>
    render(<CohortSummaryCards data={COHORT_RETENTION} activeTab={activeTab} monthsBack={12} newestM1={newestM1} />)

  it('names the cohort that stands so far from the average', () => {
    tiles('retention', { month: '2024-06', delta: -7.5 })
    expect(screen.getByText('retention.m1Newest({"month":"2024-06","delta":"-7.5"})')).toBeInTheDocument()
  })

  it('says nothing of a cohort that equals it, nor on the revenue tab', () => {
    const { unmount } = tiles('retention', { month: '2024-06', delta: 0 })
    expect(screen.queryByText(/m1Newest/)).toBeNull()
    unmount()
    tiles('revenue', { month: '2024-06', delta: -7.5 })
    expect(screen.queryByText(/m1Newest/)).toBeNull()
  })
})

describe('the decay card', () => {
  const withDecay = (over: Partial<NonNullable<CohortInsights['decayAnalysis']>>) =>
    render(<RetentionInsights insights={{ ...insights, decayAnalysis: { ...insights.decayAnalysis!, ...over } }} type="customer" />)

  it('puts beside each month its own figure', () => {
    withDecay({})
    expect(screen.getByText('retention.insightDecayStabilizes({"month":3,"rate":17.7,"lastMonth":6,"lastRate":13})')).toBeInTheDocument()
    expect(screen.getByText('retention.notHalved({"month":6})')).toBeInTheDocument()
  })

  it('names no gentle fall that starts at the last month there is', () => {
    withDecay({ stabilizationMonth: 6, stabilizationRetention: 13 })
    expect(screen.queryByText(/insightDecayStabilizes/)).toBeNull()
    expect(screen.getByText('retention.insightDecayNoHalfLife')).toBeInTheDocument()
  })

  it('calls no rise a gentle fall', () => {
    withDecay({ stabilizationMonth: 2, stabilizationRetention: 12.5 })
    expect(screen.queryByText(/insightDecayStabilizes/)).toBeNull()
  })

  it('states no drop to M3 before any M3 is over', () => {
    withDecay({ m1ToM3Drop: null })
    expect(screen.queryByText(/retention\.insightDrop/)).toBeNull()
  })
})

describe('lifetime value', () => {
  it('says through which month and over how many cohorts the average is', () => {
    render(<CohortLTVChart data={cohortLtv(3)} />)
    expect(screen.getByText('retention.ltvThrough({"month":3,"n":4})')).toBeInTheDocument()
    expect(screen.getByText('2024-02')).toBeInTheDocument()
  })

  it('names no best of the one cohort old enough', () => {
    render(<CohortLTVChart data={cohortLtv(6)} />)
    expect(screen.getByText('retention.ltvThrough({"month":6,"n":1})')).toBeInTheDocument()
    expect(screen.getByText('retention.bestCohort').parentElement!.textContent).toContain('-')
    expect(screen.queryByText(/LTV: /)).toBeNull()
  })

  it('draws a dash, not zero, while no cohort has finished a month', () => {
    const [august] = cohortLtv(6).cohorts
    render(<CohortLTVChart data={{
      cohorts: [august],
      summary: { avgLTV: null, throughMonth: null, cohortsCompared: 0, bestCohort: null, bestCohortLTV: null },
    }} />)
    expect(screen.getAllByText('-')).toHaveLength(2)
    expect(screen.queryByText(/retention\.ltvThrough|LTV: /)).toBeNull()
  })
})

describe('the risk table', () => {
  it('names both groups by the days they have been silent', () => {
    render(<AtRiskTable data={AT_RISK} />)
    expect(screen.getByText(/retention\.atRiskCol · retention\.daysBetween\(\{"from":91,"to":180\}\)/)).toBeInTheDocument()
    expect(screen.getByText(/retention\.churnedCol · retention\.daysOver\(\{"days":180\}\)/)).toBeInTheDocument()
  })

  it('gives each group its own customers, share and money', () => {
    render(<AtRiskTable data={AT_RISK} />)
    const february = screen.getByText('2024-02').closest('tr')!
    expect([...february.querySelectorAll('td')].map((td) => td.textContent)).toEqual([
      '2024-02', '250', '40', '16.0%', '₴34,000', '1.4', '105', '42.0%', '₴73,500',
    ])
  })

  it('totals the money by group, never both under "at risk"', () => {
    render(<AtRiskTable data={AT_RISK} />)
    const tile = (label: string) => screen.getAllByText(label)[0].parentElement!
    expect(tile('retention.atRiskRevenue').textContent).toContain('₴346,600')
    expect(tile('retention.churnedRevenue').textContent).toContain('₴154,700')
  })
})
