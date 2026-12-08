import { describe, expect, it } from 'vitest'
import { hasUnsplitDays, splitPointLabel, withCustomerSplit } from '../revenueTrendSplit'
import type { ChartDataPoint } from '../revenueTrendTypes'
import type { RevenueCustomerSplitResponse } from '../../types/api'

// The split answers sold days by ISO date (by month, by the trend's own
// `MM.YYYY`); the chart's points are labelled `dd.mm`. These lay one over the
// other: every sold point split, the forecast never.

function point(date: string, revenue: number, extra: Partial<ChartDataPoint> = {}): ChartDataPoint {
  return {
    date, shortDate: date, revenue, forecastRevenue: 0, orders: 0, prevRevenue: 0,
    prevOrders: 0, change: 0, changePercent: 0, isPeak: false, peakLabel: '',
    isCurrentMonth: true, isForecast: false, ...extra,
  }
}

function answer(points: RevenueCustomerSplitResponse['points'],
                granularity: 'daily' | 'monthly' = 'daily'): RevenueCustomerSplitResponse {
  return {
    granularity, start_date: '2026-11-01', end_date: '2026-11-18', points,
    returning_total: 0, new_total: 0, returning_share: null,
    previous_returning_share: null, previous_period: null, measure: 'revenue',
  }
}

const parts = (p: ChartDataPoint) => [p.returningRevenue, p.newRevenue, p.unsplitRevenue]

describe('splitPointLabel', () => {
  it('labels a day as the trend does, and a month as it stands', () => {
    expect(splitPointLabel('2026-11-03', false)).toBe('03.11')
    expect(splitPointLabel('11.2026', true)).toBe('11.2026')
  })
})

describe('withCustomerSplit', () => {
  it('splits every sold day and leaves the rest at zero', () => {
    const out = withCustomerSplit(
      [point('01.11', 100), point('02.11', 0), point('03.11', 300)],
      answer([{ date: '2026-11-01', returning: 60, new: 40 },
              { date: '2026-11-03', returning: 300, new: 0 }]),
      false)
    expect(out.map(parts)).toEqual([[60, 40, 0], [0, 0, 0], [300, 0, 0]])
    expect(hasUnsplitDays(out)).toBe(false)
  })

  it('leaves the forecast whole: today stacks its remainder on the split', () => {
    const today = point('18.11', 50_000, { forecastRevenue: 70_000, fullDayForecast: 120_000 })
    const ahead = point('19.11', 0, { forecastRevenue: 110_000, isForecast: true })
    const out = withCustomerSplit([today, ahead],
      answer([{ date: '2026-11-18', returning: 35_000, new: 15_000 }]), false)
    expect(out.map(parts)).toEqual([[35_000, 15_000, 0], [0, 0, 0]])
    expect(out.map((p) => p.forecastRevenue)).toEqual([70_000, 110_000])
  })

  it('draws a sold day the split does not hold whole, rather than as a gap', () => {
    const out = withCustomerSplit([point('01.11', 100), point('02.11', 80)],
      answer([{ date: '2026-11-01', returning: 60, new: 40 }]), false)
    expect(out.map(parts)).toEqual([[60, 40, 0], [0, 0, 80]])
    expect(hasUnsplitDays(out)).toBe(true)
  })

  it('matches a dd.mm that repeats in a range of over a year to its own day', () => {
    const points = [point('05.11', 10), point('06.11', 0), point('05.11', 20)]
    const out = withCustomerSplit(points,
      answer([{ date: '2025-11-05', returning: 4, new: 6 },
              { date: '2026-11-05', returning: 20, new: 0 }]), false)
    expect(out.map(parts)).toEqual([[4, 6, 0], [0, 0, 0], [20, 0, 0]])
  })

  it('keys a month by the trend’s own label', () => {
    const out = withCustomerSplit([point('10.2026', 6240), point('11.2026', 0)],
      answer([{ date: '10.2026', returning: 3800, new: 2440 }], 'monthly'), true)
    expect(out.map(parts)).toEqual([[3800, 2440, 0], [0, 0, 0]])
  })

  it('splits nothing from an answer of the other granularity', () => {
    const out = withCustomerSplit([point('10.2026', 6240)],
      answer([{ date: '2026-10-03', returning: 1, new: 1 }]), true)
    expect(out.map(parts)).toEqual([[0, 0, 6240]])
  })

  it('does not change the points it was given', () => {
    const points = [point('01.11', 100)]
    withCustomerSplit(points, answer([{ date: '2026-11-01', returning: 60, new: 40 }]), false)
    expect(points[0].returningRevenue).toBeUndefined()
  })
})
