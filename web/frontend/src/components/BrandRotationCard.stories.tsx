import type { Meta, StoryObj } from '@storybook/react-vite'
import { useState, type ReactNode } from 'react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { BrandRotationCard } from './BrandRotationCard'
import { queryKeys } from '../hooks/useApi'
import { BRANDS, brandsWithoutCost } from '../test/stockOverviewFixtures'

// Invented brands (`test/stockOverviewFixtures`). GMROI is the admin's only:
// anybody else's answer carries no cost and is ranked by the stock at sale
// price (`core/stock_cost.py`).
function Seeded({ seed, children }: { seed: [readonly unknown[], unknown][]; children: ReactNode }) {
  const [client] = useState(() => {
    const c = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } })
    for (const [key, data] of seed) c.setQueryData(key, data)
    return c
  })
  return <QueryClientProvider client={client}>{children}</QueryClientProvider>
}

const meta = {
  title: 'Inventory/BrandRotationCard',
  component: BrandRotationCard,
} satisfies Meta<typeof BrandRotationCard>

export default meta
type Story = StoryObj<typeof meta>

export const Admin: Story = {
  render: () => (
    <Seeded seed={[[queryKeys.brandRotation(), BRANDS]]}>
      <BrandRotationCard />
    </Seeded>
  ),
}

export const WithoutCost: Story = {
  render: () => (
    <Seeded seed={[[queryKeys.brandRotation(), brandsWithoutCost()]]}>
      <BrandRotationCard />
    </Seeded>
  ),
}
