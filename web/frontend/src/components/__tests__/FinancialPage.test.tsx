import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { fireEvent, render, screen, within } from '@testing-library/react'
import { ApiError } from '../../api/client'
import { financialFixture } from '../../test/financialFixtures'
import type { FinancialOverviewResponse } from '../../types/api'

// The page against an invented answer. `t` returns keys here (test/setup), so
// a month reads as its `YYYY-MM` and a sentence as its key.

const NOW = Date.parse('2026-12-21T12:00:00Z')

const hook = vi.hoisted(() => ({
  result: {} as {
    data?: FinancialOverviewResponse
    dataUpdatedAt: number
    isLoading: boolean
    error: Error | null
    refetch: () => void
  },
}))

vi.mock('../../hooks/useApi', () => ({
  useFinancialOverview: () => hook.result,
}))

// Recharts measures nothing in jsdom; the charts are not what is tested here.
vi.mock('../FinancialBankChart', () => ({ FinancialBankChart: () => null, MonthTick: () => null }))
vi.mock('../FinancialTrendChart', () => ({ FinancialTrendChart: () => null }))

import { FinancialPage } from '../FinancialPage'

function answer(data?: FinancialOverviewResponse, error: Error | null = null) {
  hook.result = { data, dataUpdatedAt: NOW, isLoading: false, error, refetch: vi.fn() }
}

beforeEach(() => {
  window.history.replaceState(null, '', '/financial')
})

afterEach(() => {
  window.history.replaceState(null, '', '/')
})

describe('the month', () => {
  it('opens on the last closed month and writes the chosen one into the address', () => {
    answer(financialFixture(NOW))
    render(<FinancialPage />)
    const months = screen.getByRole('tablist')
    expect(within(months).getByRole('tab', { selected: true }).textContent).toBe('2026-11')
    // November is complete: no amber line over the tiles.
    expect(screen.queryByText('financial.note.no_salaries')).toBeNull()

    fireEvent.click(within(months).getByRole('tab', { name: '2026-09' }))
    expect(window.location.hash).toBe('#m=2026-09')
    expect(within(months).getByRole('tab', { selected: true }).textContent).toBe('2026-09')
    expect(screen.getByText('financial.note.no_salaries')).toBeTruthy()
  })

  it('opens on the month a link names, and ignores one the window does not hold', () => {
    answer(financialFixture(NOW))
    window.history.replaceState(null, '', '/financial#m=2026-06')
    const { unmount } = render(<FinancialPage />)
    expect(within(screen.getByRole('tablist')).getByRole('tab', { selected: true }).textContent).toBe('2026-06')
    unmount()

    window.history.replaceState(null, '', '/financial#m=2019-06')
    render(<FinancialPage />)
    expect(within(screen.getByRole('tablist')).getByRole('tab', { selected: true }).textContent).toBe('2026-11')
  })

  it('keeps Telegram\'s launch parameters beside the month', () => {
    answer(financialFixture(NOW))
    window.history.replaceState(null, '', '/financial#tgWebAppData=abc&tgWebAppVersion=7.0')
    render(<FinancialPage />)
    fireEvent.click(within(screen.getByRole('tablist')).getByRole('tab', { name: '2026-10' }))
    expect(window.location.hash).toBe('#m=2026-10&tgWebAppData=abc&tgWebAppVersion=7.0')
  })
})

describe('what the page refuses to say', () => {
  it('says a refused read as a refusal, with no figures', () => {
    answer(undefined, new ApiError(503, 'read refused', 'SERVER_ERROR', { detail: 'read refused', surface: 'financial' }))
    render(<FinancialPage />)
    expect(screen.getByText('financial.error.title')).toBeTruthy()
    expect(screen.getByText('financial.error.refused')).toBeTruthy()
    expect(screen.queryByRole('tablist')).toBeNull()
  })

  it('never turns the running month\'s remainder into a figure', () => {
    answer(financialFixture(NOW))
    window.history.replaceState(null, '', '/financial#m=2026-12')
    render(<FinancialPage />)
    const remainder = screen.getAllByRole('article').find((a) => a.getAttribute('aria-label')?.startsWith('financial.tile.remainder'))
    expect(remainder?.getAttribute('aria-label')).toBe('financial.tile.remainder: –')
    expect(screen.getByText('financial.why.partial')).toBeTruthy()
  })
})
