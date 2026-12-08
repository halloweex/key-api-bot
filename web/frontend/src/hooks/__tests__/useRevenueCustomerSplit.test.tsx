import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cleanup, renderHook, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'

// The split behind the revenue chart's toggle is asked only while the toggle
// is on, and then with the trend's own filters and period — by month for the
// whole history, as the trend is — so the two answers meet point by point.

const calls: string[] = []

vi.mock('../../api/client', () => ({
  ApiError: class ApiError extends Error {
    status = 0
  },
  api: {
    getRevenueCustomerSplit: (params: string) => {
      calls.push(params)
      return Promise.resolve({ points: [] })
    },
  },
}))

vi.mock('../useRouter', () => ({ useRouter: () => '/' }))

import { useRevenueCustomerSplit } from '../useApi'
import { useFilterStore } from '../../store/filterStore'

function wrapper() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={client}>{children}</QueryClientProvider>
  )
}

beforeEach(() => {
  calls.length = 0
})
// Unmounted before the store is put back, or the hook still mounted would ask
// again for the store it is put back to.
afterEach(() => {
  cleanup()
  useFilterStore.setState({ period: 'month', startDate: null, endDate: null,
                            salesType: 'retail', brand: null })
})

describe('the customer split request', () => {
  it('is not made while the toggle is off', async () => {
    const { result } = renderHook(() => useRevenueCustomerSplit(false), { wrapper: wrapper() })
    await new Promise((resolve) => setTimeout(resolve, 20))
    expect(result.current.fetchStatus).toBe('idle')
    expect(calls).toEqual([])
  })

  it('carries the trend’s filters while it is on', async () => {
    useFilterStore.setState({ brand: 'COSRX', salesType: 'all' })
    const { result } = renderHook(() => useRevenueCustomerSplit(true), { wrapper: wrapper() })
    await waitFor(() => expect(result.current.data).toEqual({ points: [] }))
    expect(calls).toEqual(['period=month&sales_type=all&brand=COSRX'])
  })

  it('asks by month for the whole history', async () => {
    useFilterStore.setState({ period: 'all_time' })
    const { result } = renderHook(() => useRevenueCustomerSplit(true), { wrapper: wrapper() })
    await waitFor(() => expect(result.current.data).toBeDefined())
    expect(calls).toEqual(['period=all_time&sales_type=retail&granularity=monthly'])
  })
})
