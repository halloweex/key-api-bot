/**
 * The stock's summary cards and its turnover: the certificates are named in the
 * total they stand in, and the frozen money is at the price it was paid
 * (`core/repositories/inventory.py`, `utils/stockCost`).
 */
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { render, screen } from '@testing-library/react'

vi.mock('react-i18next', () => ({
  initReactI18next: { type: '3rdParty', init: () => {} },
  useTranslation: () => ({
    t: (key: string, opts?: Record<string, unknown>) => (opts ? `${key}(${JSON.stringify(opts)})` : key),
  }),
}))

const state = vi.hoisted(() => ({ summary: undefined as unknown, turnover: undefined as unknown }))

vi.mock('../../hooks', () => ({
  useStockSummary: () => ({ data: state.summary, isLoading: false, error: null }),
  useInventoryTurnover: () => ({ data: state.turnover, isLoading: false, error: null }),
  useAbcSkus: () => ({ data: [], isLoading: false }),
}))

import { InventoryTurnoverChart } from '../InventoryTurnoverChart'
import { StockSummaryChart } from '../StockSummaryChart'
import { formatCurrency } from '../../utils/formatters'
import { STOCK_SUMMARY, TURNOVER, turnoverWithoutCost } from '../../test/stockOverviewFixtures'

beforeEach(() => {
  state.summary = STOCK_SUMMARY
  state.turnover = TURNOVER
})

describe('the stock value card', () => {
  it('names the certificates standing in it', () => {
    render(<StockSummaryChart />)
    expect(screen.getByText('inventory.certificatesPart({"amount":"₴6,000"}) · ₴1,350 inventory.reserved')).toBeInTheDocument()
  })

  it('names nothing there is none of', () => {
    state.summary = { ...STOCK_SUMMARY, summary: { ...STOCK_SUMMARY.summary, certificatesValue: 0, reserveValue: 0 } }
    render(<StockSummaryChart />)
    expect(screen.queryByText(/inventory\.certificatesPart/)).toBeNull()
    expect(screen.queryByText(/₴0 inventory\.reserved/)).toBeNull()
  })
})

describe('the average stock card', () => {
  it('says how many days it rests on only when they are fewer than thirty', () => {
    const { unmount } = render(<StockSummaryChart />)
    expect(screen.queryByText(/inventory\.daysRecorded/)).toBeNull()
    unmount()
    state.summary = { ...STOCK_SUMMARY, summary: { ...STOCK_SUMMARY.summary, avgDataPoints: 12 } }
    render(<StockSummaryChart />)
    expect(screen.getByText('inventory.daysRecorded({"n":12})')).toBeInTheDocument()
  })
})

describe('the frozen capital', () => {
  it('is at cost, with its storage, for the admin', () => {
    render(<InventoryTurnoverChart />)
    const { excess } = TURNOVER
    expect(screen.getByText('inventory.turnover.excessCost').nextSibling?.textContent).toBe(formatCurrency(excess.excessCost!))
    expect(screen.getByText('inventory.turnover.carryingCost').nextSibling?.textContent).toBe(formatCurrency(excess.carryingCostAnnual!))
    expect(screen.queryByText('inventory.turnover.excessValue')).toBeNull()
  })

  it('is at sale price, and without storage, for anybody else', () => {
    state.turnover = turnoverWithoutCost()
    render(<InventoryTurnoverChart />)
    expect(screen.getByText('inventory.turnover.excessValue').nextSibling?.textContent).toBe(formatCurrency(TURNOVER.excess.excessValue))
    expect(screen.queryByText('inventory.turnover.excessCost')).toBeNull()
    expect(screen.queryByText('inventory.turnover.carryingCost')).toBeNull()
  })

  it('is not drawn when the stock is within the optimal', () => {
    state.turnover = { ...TURNOVER, excess: { excessValue: 0, excessCost: 0, carryingCostAnnual: 0 } }
    render(<InventoryTurnoverChart />)
    expect(screen.queryByText('inventory.turnover.frozenCapital')).toBeNull()
  })
})
