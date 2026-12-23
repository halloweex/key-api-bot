import { describe, expect, it } from 'vitest'
import { fireEvent, render, screen, within } from '@testing-library/react'
import { WarehouseStockPanel } from '../WarehouseStockPanel'
import { WAREHOUSE_STOCKS } from '../../test/warehouseFixtures'

// Texts are their keys here (src/test/setup.ts).

describe('WarehouseStockPanel', () => {
  it('shows the totals of the chosen place', async () => {
    render(<WarehouseStockPanel data={WAREHOUSE_STOCKS} />)
    fireEvent.click(screen.getByRole('radio', { name: 'warehouses.where.store' }))
    expect(screen.getByRole('radio', { name: 'warehouses.where.store' })).toBeChecked()
    expect(await screen.findByText('240', {}, { timeout: 4000 })).toBeInTheDocument()
    expect(await screen.findByText('52', {}, { timeout: 4000 })).toBeInTheDocument()
  })

  it('names how many to bring to the store', () => {
    render(<WarehouseStockPanel data={WAREHOUSE_STOCKS} />)
    const list = screen.getByRole('region', { name: 'warehouses.toStore' })
    const cells = within(within(list).getByText('Matcha Cleanser').closest('tr')!).getAllByRole('cell')
    expect(cells.map((c) => c.textContent)).toEqual(['Matcha Cleanser', '5', '200', '16'])
  })

  it('folds a long list and opens it whole', () => {
    render(<WarehouseStockPanel data={WAREHOUSE_STOCKS} />)
    expect(screen.queryByText('Night Sleeping Pack')).toBeNull()
    fireEvent.click(screen.getByRole('button', { name: /restock\.more/ }))
    expect(screen.getByText('Night Sleeping Pack')).toBeInTheDocument()
  })

  it('says when the figures are old', () => {
    const { container } = render(<WarehouseStockPanel data={{ ...WAREHOUSE_STOCKS, stale: true }} />)
    expect(container.querySelector('.text-amber-700')).not.toBeNull()
  })
})
