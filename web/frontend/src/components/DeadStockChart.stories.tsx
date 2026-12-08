import type { Meta, StoryObj } from '@storybook/react-vite'
import { useState, type ReactNode } from 'react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { DeadStockChart } from './DeadStockChart'
import { queryKeys } from '../hooks/useApi'
import { ACTIONS, ANALYSIS, analysisWithoutCost } from '../test/stockOverviewFixtures'

// Invented stock (`test/stockOverviewFixtures`). The capital at risk, the cost
// column and GMROI are the admin's only: anybody else's answer carries no
// cost, and its matrix is measured at sale price (`core/stock_cost.py`).
function Seeded({ seed, children }: { seed: [readonly unknown[], unknown][]; children: ReactNode }) {
  const [client] = useState(() => {
    const c = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } })
    for (const [key, data] of seed) c.setQueryData(key, data)
    return c
  })
  return <QueryClientProvider client={client}>{children}</QueryClientProvider>
}

const meta = {
  title: 'Inventory/DeadStockChart',
  component: DeadStockChart,
} satisfies Meta<typeof DeadStockChart>

export default meta
type Story = StoryObj<typeof meta>

export const Admin: Story = {
  render: () => (
    <Seeded seed={[[queryKeys.inventoryAnalysis(), ANALYSIS], [queryKeys.stockActions(), ACTIONS]]}>
      <DeadStockChart />
    </Seeded>
  ),
}

export const WithoutCost: Story = {
  render: () => (
    <Seeded seed={[[queryKeys.inventoryAnalysis(), analysisWithoutCost()], [queryKeys.stockActions(), ACTIONS]]}>
      <DeadStockChart />
    </Seeded>
  ),
}
