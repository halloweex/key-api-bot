import { describe, expect, it } from 'vitest'
import { formatAxisK } from '../chartConfig'

describe('formatAxisK', () => {
  it('never prints two ticks of one axis alike', () => {
    // 750 · 1500 · 2250 · 3000 read "750, 2k, 2k, 3k" (2026-12-25).
    expect([0, 750, 1500, 2250, 3000].map(formatAxisK)).toEqual(['0', '750', '1.5k', '2.25k', '3k'])
    expect([12_500, 25_000, 187_500].map(formatAxisK)).toEqual(['12.5k', '25k', '187.5k'])
  })

  it('shortens a loss as it does a gain', () => {
    expect([-500, -5000].map(formatAxisK)).toEqual(['-500', '-5k'])
  })
})
