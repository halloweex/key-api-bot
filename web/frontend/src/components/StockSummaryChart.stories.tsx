import type { Meta, StoryObj } from '@storybook/react-vite'
import { useState, type ReactNode } from 'react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { StockSummaryChart } from './StockSummaryChart'
import { queryKeys } from '../hooks/useApi'
import { STOCK_SUMMARY } from '../test/stockOverviewFixtures'
import type { StockSummaryResponse } from '../types/api'

function Seeded({ data, children }: { data: StockSummaryResponse; children: ReactNode }) {
  const [client] = useState(() => {
    const c = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } })
    c.setQueryData(queryKeys.stockSummary(15), data)
    return c
  })
  return <QueryClientProvider client={client}>{children}</QueryClientProvider>
}

const meta = {
  title: 'Inventory/StockSummaryChart',
  component: StockSummaryChart,
} satisfies Meta<typeof StockSummaryChart>

export default meta
type Story = StoryObj<typeof meta>

/** The certificates are part of the total, and named under it. */
export const Default: Story = {
  render: () => <Seeded data={STOCK_SUMMARY}><StockSummaryChart /></Seeded>,
}

/** Fewer recorded days than the average is asked for. */
export const ShortHistory: Story = {
  render: () => (
    <Seeded data={{ ...STOCK_SUMMARY, summary: { ...STOCK_SUMMARY.summary, avgDataPoints: 12 } }}>
      <StockSummaryChart />
    </Seeded>
  ),
}
