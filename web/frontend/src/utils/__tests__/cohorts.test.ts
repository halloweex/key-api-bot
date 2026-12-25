import { describe, expect, it } from 'vitest'
import { hasBegun, isRunning, m1AgainstAverage } from '../cohorts'
import { COHORT_RETENTION } from '../../test/cohortFixtures'

const cohort = (month: string) => COHORT_RETENTION.cohorts.find((c) => c.month === month)!

describe('which months of a cohort a figure may rest on', () => {
  it('knows the running month, and that none runs once all shown are over', () => {
    const march = cohort('2024-03')
    expect([4, 5, 6].map((m) => isRunning(march, m))).toEqual([false, true, false])
    expect([5, 6].map((m) => isRunning(cohort('2024-01'), m))).toEqual([false, false])
  })

  it('knows a month that has not begun from one that has', () => {
    const march = cohort('2024-03')
    expect([4, 5, 6].map((m) => hasBegun(march, m))).toEqual([true, true, false])
    expect(hasBegun(cohort('2024-01'), 6)).toBe(true)
  })
})

describe('the M1 badge', () => {
  it('reads the newest cohort whose M1 is over, not the one still running', () => {
    // July's 5 % is of a month half gone; June's 15 % is a whole one.
    expect(cohort('2024-07').retention[1]).toBe(5)
    expect(m1AgainstAverage(COHORT_RETENTION)).toEqual({ month: '2024-06', delta: -7.5 })
  })

  it('counts a finished month that brought nobody back', () => {
    const june = { ...cohort('2024-06'), retention: [100, 0, 2.7, null, null, null, null] }
    const cohorts = COHORT_RETENTION.cohorts.map((c) => (c.month === june.month ? june : c))
    expect(m1AgainstAverage({ ...COHORT_RETENTION, cohorts })).toEqual({ month: '2024-06', delta: -22.5 })
  })

  it('says nothing without a finished M1, an average or an answer', () => {
    const young = COHORT_RETENTION.cohorts.filter((c) => c.month >= '2024-07')
    expect(m1AgainstAverage({ ...COHORT_RETENTION, cohorts: young })).toBeNull()
    const summary = { ...COHORT_RETENTION.summary, avgCustomerRetention: { 0: 100 } }
    expect(m1AgainstAverage({ ...COHORT_RETENTION, summary })).toBeNull()
    expect(m1AgainstAverage(undefined)).toBeNull()
  })
})
