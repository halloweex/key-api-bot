import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { fireEvent, render, screen } from '@testing-library/react'
import i18n from '../../lib/i18n'
import type { RevenueCustomerSplitResponse, RevenueTrendResponse } from '../../types/api'
import { CUSTOMER_SPLIT_COLORS } from '../../utils/colors'

// The toggle «Постоянные и новые» on the revenue chart: off, the chart is as
// it always was and the split is never asked for; on, each sold bar is split,
// returning under new, the legend names the two and the header says the
// returning share; and while the split loads or after it failed, the bars stay
// whole. Read for what it says, so with the real dictionaries.
vi.unmock('react-i18next')

const state = vi.hoisted(() => ({
  trend: {
    data: undefined as unknown,
    isLoading: false,
    error: null,
    refetch: () => {},
    dataUpdatedAt: 1,
  },
  split: {
    data: undefined as unknown,
    isError: false,
    isFetching: false,
    dataUpdatedAt: 2,
    refetch: vi.fn(),
  },
  asked: [] as boolean[],
}))

vi.mock('../../hooks', () => ({
  useRevenueTrend: () => state.trend,
  useRevenueCustomerSplit: (enabled: boolean) => {
    state.asked.push(enabled)
    return state.split
  },
  useMonthForecastOutlook: () => ({ monthRange: null, blackFriday: null, plannedPromotions: null }),
  usePermission: () => ({ canView: true, canEdit: false, canDelete: false }),
}))

// jsdom lays nothing out: the container would measure 0×0 and draw no chart.
vi.mock('recharts', async (importOriginal) => {
  const actual = await importOriginal<typeof import('recharts')>()
  const { cloneElement } = await import('react')
  return {
    ...actual,
    ResponsiveContainer: ({ children }: { children: React.ReactElement<{ width?: number; height?: number }> }) =>
      cloneElement(children, { width: 800, height: 400 }),
  }
})

import { RevenueTrendChart } from '../RevenueTrendChart'

const TREND: RevenueTrendResponse = {
  labels: ['01.11', '02.11', '03.11', '04.11', '05.11'],
  revenue: [100_000, 0, 300_000, 400_000, 0],
  orders: [3, 0, 9, 11, 0],
  measure: 'revenue',
}

const SPLIT: RevenueCustomerSplitResponse = {
  granularity: 'daily',
  start_date: '2026-11-01',
  end_date: '2026-11-05',
  points: [
    { date: '2026-11-01', returning: 60_000, new: 40_000 },
    { date: '2026-11-03', returning: 200_000, new: 100_000 },
    { date: '2026-11-04', returning: 400_000, new: 0 },
  ],
  returning_total: 660_000,
  new_total: 140_000,
  returning_share: 0.825,
  previous_returning_share: 0.69,
  previous_period: { start: '2025-11-01', end: '2025-11-05' },
  measure: 'revenue',
}

const KEY = 'ks_trend_customer_split'
const plain = (s: string | null | undefined) => (s ?? '').replace(/[\u00a0\u202f]/g, ' ')

function show() {
  const { container } = render(<RevenueTrendChart />)
  return {
    container,
    // What the chart says, the toggle's own label aside.
    text: plain(container.textContent).replace('Постоянные и новые', ''),
    bars: container.querySelectorAll('.recharts-bar').length,
    newParts: container.querySelectorAll(`path[fill="${CUSTOMER_SPLIT_COLORS.new}"]`).length,
    toggle: screen.getByRole('button', { name: 'Постоянные и новые' }),
  }
}

beforeEach(async () => {
  localStorage.removeItem(KEY)
  state.trend.data = TREND
  state.trend.dataUpdatedAt = 1
  state.split ={ data: undefined, isError: false, isFetching: false, dataUpdatedAt: 2, refetch: vi.fn() }
  state.asked = []
  await i18n.changeLanguage('ru')
})
afterEach(async () => {
  localStorage.removeItem(KEY)
  await i18n.changeLanguage('en')
})

describe('the toggle off', () => {
  it('asks for no split and draws the bars whole, as before', () => {
    state.split.data = SPLIT     // even with an answer in the cache
    const { text, bars, newParts, toggle } = show()
    expect(state.asked.length).toBeGreaterThan(0)
    expect(state.asked.every((enabled) => enabled === false)).toBe(true)
    expect(toggle.getAttribute('aria-pressed')).toBe('false')
    expect(bars).toBe(1)
    expect(newParts).toBe(0)
    expect(text).toContain('Этот месяц')
    expect(text).not.toContain('Постоянные')
    expect(text).not.toContain('постоянные')
  })

  it('turns on with a tap, and is remembered', () => {
    const { toggle } = show()
    fireEvent.click(toggle)
    expect(localStorage.getItem(KEY)).toBe('1')
    expect(state.asked.at(-1)).toBe(true)
    expect(toggle.getAttribute('aria-pressed')).toBe('true')
    fireEvent.click(toggle)
    expect(localStorage.getItem(KEY)).toBeNull()
    expect(state.asked.at(-1)).toBe(false)
  })
})

describe('the toggle on', () => {
  beforeEach(() => localStorage.setItem(KEY, '1'))

  it('splits each sold bar, names the two parts and says the share', () => {
    state.split.data = SPLIT
    const { text, bars, newParts, toggle } = show()
    expect(state.asked.at(-1)).toBe(true)
    expect(toggle.getAttribute('aria-pressed')).toBe('true')
    // The day drawn whole for want of a split, returning, new.
    expect(bars).toBe(3)
    // New sits on the two days that had any: 1 and 3 November.
    expect(newParts).toBe(2)
    expect(text).toContain('Постоянные')
    expect(text).toContain('Новые')
    expect(text).not.toContain('Этот месяц')
    expect(text).toContain('постоянные 83 % (год назад 69 %)')
  })

  it('says the share alone where there is no year ago', () => {
    state.split.data = { ...SPLIT, previous_returning_share: null }
    const { text } = show()
    expect(text).toContain('постоянные 83 %')
    expect(text).not.toContain('год назад')
  })

  it('keeps the bars whole while the split loads', () => {
    state.split.isFetching = true
    const { text, bars, newParts, toggle } = show()
    expect(toggle.getAttribute('aria-pressed')).toBe('true')
    expect(bars).toBe(1)
    expect(newParts).toBe(0)
    expect(text).toContain('Этот месяц')
    expect(text).not.toContain('постоянные')
  })

  it('keeps the bars whole after a failure, and says so', () => {
    state.split.isError = true
    const { text, bars } = show()
    expect(bars).toBe(1)
    expect(text).toContain('Не удалось разделить на постоянных и новых')
  })

  it('asks the split again when the trend has a sold day it lacks', () => {
    state.trend.dataUpdatedAt = 5
    state.split.data = { ...SPLIT, points: SPLIT.points.slice(0, 2) }
    show()
    expect(state.split.refetch).toHaveBeenCalledTimes(1)
  })
})
