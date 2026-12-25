import type { Meta, StoryObj } from '@storybook/react-vite'
import { useState, type ReactNode } from 'react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { InventoryTurnoverChart } from './InventoryTurnoverChart'
import { queryKeys } from '../hooks/useApi'
import { TURNOVER, turnoverWithoutCost } from '../test/stockOverviewFixtures'
import type { InventoryTurnoverResponse } from '../types/api'

// The settings the panel opens with, which its question is asked with.
const DEFAULTS = { days: 30, leadTime: 14, safetyMultiplier: 1.5, bufferDays: 5, maxAcceptableDays: 60 }

function Seeded({ data, children }: { data: InventoryTurnoverResponse; children: ReactNode }) {
  const [client] = useState(() => {
    const c = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } })
    c.setQueryData(queryKeys.inventoryTurnover(DEFAULTS), data)
    return c
  })
  return <QueryClientProvider client={client}>{children}</QueryClientProvider>
}

const meta = {
  title: 'Inventory/InventoryTurnoverChart',
  component: InventoryTurnoverChart,
} satisfies Meta<typeof InventoryTurnoverChart>

export default meta
type Story = StoryObj<typeof meta>

/** The frozen capital at what was paid for it, with its storage a year. */
export const Admin: Story = {
  render: () => <Seeded data={TURNOVER}><InventoryTurnoverChart /></Seeded>,
}

/** Anybody else's answer carries no cost: the same stock at sale price. */
export const WithoutCost: Story = {
  render: () => <Seeded data={turnoverWithoutCost()}><InventoryTurnoverChart /></Seeded>,
}
