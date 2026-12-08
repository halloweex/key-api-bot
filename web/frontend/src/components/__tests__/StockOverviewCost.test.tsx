/**
 * /inventory's «Обзор» draws what the stock cost only when the answer carries
 * it (`utils/stockCost`): the admin's does, anybody else's has every figure
 * computed from the purchase price null (`core/stock_cost.py`). Each block is
 * rendered on both answers.
 */
import type { ReactNode } from 'react'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { fireEvent, render, screen } from '@testing-library/react'

const state = vi.hoisted(() => ({
  skus: undefined as unknown,
  brands: undefined as unknown,
  analysis: undefined as unknown,
}))

vi.mock('../../hooks', () => ({
  useSkuRotation: () => ({ data: state.skus, isLoading: false, error: null }),
  useBrandRotation: () => ({ data: state.brands, isLoading: false, error: null }),
  useInventoryAnalysis: () => ({ data: state.analysis, isLoading: false, error: null }),
  useStockActions: () => ({ data: [] }),
}))

// jsdom lays nothing out, so the virtual list would draw no row: draw them all.
vi.mock('../VirtualList', () => ({
  VirtualList: ({ items, renderItem }: { items: unknown[]; renderItem: (it: unknown, i: number) => ReactNode }) => (
    <div>{items.map((it, i) => <div key={i}>{renderItem(it, i)}</div>)}</div>
  ),
}))

import { BrandRotationCard } from '../BrandRotationCard'
import { DeadStockChart } from '../DeadStockChart'
import { SkuRotationTable } from '../SkuRotationTable'
import { ToastProvider } from '../Toast'
import { formatCurrency } from '../../utils/formatters'
import {
  ANALYSIS,
  BRANDS,
  SKUS,
  analysisWithoutCost,
  brandsWithoutCost,
  skusWithoutCost,
} from '../../test/stockOverviewFixtures'

const skuOrder = () => screen.getAllByText(/^DEMO-0\d$/).map((e) => e.textContent)

// The CSV export reports through a toast.
const renderTable = () => render(<ToastProvider><SkuRotationTable /></ToastProvider>)

beforeEach(() => {
  state.skus = undefined
  state.brands = undefined
  state.analysis = undefined
})

describe('the SKU rotation table', () => {
  it("draws GMROI, the margin and the NPVs from the admin's answer", () => {
    state.skus = SKUS
    renderTable()
    expect(screen.getByText('GMROI')).toBeTruthy()
    fireEvent.click(screen.getAllByRole('button', { name: 'Expand' })[0])
    expect(screen.getByText(/Margin:/)).toBeTruthy()
    expect(screen.getByText('NPV')).toBeTruthy()
  })

  it("draws none of them from anybody else's", () => {
    state.skus = skusWithoutCost()
    renderTable()
    expect(screen.queryByText('GMROI')).toBeNull()
    fireEvent.click(screen.getAllByRole('button', { name: 'Expand' })[0])
    expect(screen.queryByText(/Margin:/)).toBeNull()
    expect(screen.queryByText('NPV')).toBeNull()
    expect(screen.getByText(/Price:/)).toBeTruthy()
  })

  it('ranks by the excess at cost for the admin and at sale price for anybody else', () => {
    state.skus = SKUS
    const { unmount } = renderTable()
    const byCost = skuOrder()
    unmount()
    state.skus = skusWithoutCost()
    renderTable()
    const bySale = skuOrder()
    expect(byCost).toEqual(SKUS.map((s) => s.sku))
    expect(bySale).toEqual(skusWithoutCost().map((s) => s.sku))
    expect(bySale).not.toEqual(byCost)
  })

  it('suggests no discount and no carrying saved without the cost', () => {
    state.skus = skusWithoutCost()
    renderTable()
    fireEvent.click(screen.getByRole('button', { name: /Discount candidates/ }))
    expect(screen.queryByText('Discount / recovery')).toBeNull()
    expect(screen.queryByText(/avg discount/)).toBeNull()
    expect(screen.queryByText(/экономит carrying/)).toBeNull()
  })

  it('suggests them to the admin', () => {
    state.skus = SKUS
    renderTable()
    fireEvent.click(screen.getByRole('button', { name: /Discount candidates/ }))
    expect(screen.getByText('Discount / recovery')).toBeTruthy()
    expect(screen.getByText(/avg discount/)).toBeTruthy()
  })
})

describe('the brand rotation card', () => {
  it("draws GMROI from the admin's answer", () => {
    state.brands = BRANDS
    render(<BrandRotationCard />)
    expect(screen.getByText('GMROI')).toBeTruthy()
  })

  it("draws the brands in the order anybody else's answer gives, without GMROI", () => {
    state.brands = brandsWithoutCost()
    render(<BrandRotationCard />)
    expect(screen.queryByText('GMROI')).toBeNull()
    const names = brandsWithoutCost().map((b) => b.brand)
    const drawn = screen.getAllByTitle(/^Brand [A-D]$/).map((e) => e.getAttribute('title'))
    expect(drawn).toEqual(names)
  })
})

describe('the dead-stock analysis', () => {
  it("draws the capital at risk from the admin's answer", () => {
    state.analysis = ANALYSIS
    render(<DeadStockChart />)
    expect(screen.getByText('Capital at Risk (cost basis)')).toBeTruthy()
  })

  it("draws no capital at risk from anybody else's", () => {
    state.analysis = analysisWithoutCost()
    render(<DeadStockChart />)
    expect(screen.queryByText('Capital at Risk (cost basis)')).toBeNull()
  })

  it('lists the products at sale price, without GMROI, for anybody else', () => {
    state.analysis = analysisWithoutCost()
    render(<DeadStockChart />)
    fireEvent.click(screen.getByText(/inventory\.itemsTab/))
    expect(screen.queryByText('GMROI')).toBeNull()
    expect(screen.queryByText('Cost ₴')).toBeNull()
    expect(screen.getByText('Retail ₴')).toBeTruthy()
  })

  it('lists them at cost, with GMROI, for the admin', () => {
    state.analysis = ANALYSIS
    render(<DeadStockChart />)
    fireEvent.click(screen.getByText(/inventory\.itemsTab/))
    expect(screen.getByText('GMROI')).toBeTruthy()
    expect(screen.getByText('Cost ₴')).toBeTruthy()
  })

  it("measures the matrix at sale price in anybody else's answer", () => {
    state.analysis = analysisWithoutCost()
    render(<DeadStockChart />)
    fireEvent.click(screen.getByText('ABC × Velocity'))
    expect(screen.getByText(/по цене продажи/)).toBeTruthy()
    const cell = ANALYSIS.quadrantMatrix.C.frozen
    expect(screen.getAllByText(formatCurrency(cell.saleValue)).length).toBeGreaterThan(0)
    expect(screen.queryByText(formatCurrency(cell.costBasis ?? 0))).toBeNull()
  })

  it("measures it at cost in the admin's", () => {
    state.analysis = ANALYSIS
    render(<DeadStockChart />)
    fireEvent.click(screen.getByText('ABC × Velocity'))
    expect(screen.getByText(/по cost basis/)).toBeTruthy()
  })
})
