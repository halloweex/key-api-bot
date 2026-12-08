import type { Meta, StoryObj } from '@storybook/react-vite'
import { useState, type ReactNode } from 'react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { SkuRotationTable } from './SkuRotationTable'
import { ToastProvider } from './Toast'
import { queryKeys } from '../hooks/useApi'
import { SKUS, skusWithoutCost } from '../test/stockOverviewFixtures'

// Invented products (`test/stockOverviewFixtures`). GMROI, the margin, the
// NPVs and the discount are the admin's only: anybody else's answer carries no
// cost and is ranked by the excess at sale price (`core/stock_cost.py`).
function Seeded({ seed, children }: { seed: [readonly unknown[], unknown][]; children: ReactNode }) {
  const [client] = useState(() => {
    const c = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } })
    for (const [key, data] of seed) c.setQueryData(key, data)
    return c
  })
  return <QueryClientProvider client={client}>{children}</QueryClientProvider>
}

const meta = {
  title: 'Inventory/SkuRotationTable',
  component: SkuRotationTable,
} satisfies Meta<typeof SkuRotationTable>

export default meta
type Story = StoryObj<typeof meta>

export const Admin: Story = {
  render: () => (
    <Seeded seed={[[queryKeys.skuRotation(), SKUS]]}>
      <ToastProvider>
        <SkuRotationTable />
      </ToastProvider>
    </Seeded>
  ),
}

export const WithoutCost: Story = {
  render: () => (
    <Seeded seed={[[queryKeys.skuRotation(), skusWithoutCost()]]}>
      <ToastProvider>
        <SkuRotationTable />
      </ToastProvider>
    </Seeded>
  ),
}
