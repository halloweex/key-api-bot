/**
 * Which months of a customer cohort a figure may rest on. The server decides it
 * (`core/cohorts.py`): a month that has not begun comes as null, and the one
 * still running is named by `partialMonth`, its figures being so far. Averages
 * and comparisons read finished months only, here as there.
 */
import type { EnhancedCohortData, EnhancedCohortRetentionResponse } from '../types/api'

/** Whether `month` is the one still running for this cohort. */
export function isRunning(cohort: Pick<EnhancedCohortData, 'partialMonth'>, month: number): boolean {
  return cohort.partialMonth === month
}

/** Whether `month` has begun for this cohort. A begun month without a figure is
 *  one the server could not compute: a share of no first-month revenue. */
export function hasBegun(cohort: Pick<EnhancedCohortData, 'partialMonth'>, month: number): boolean {
  return cohort.partialMonth === null || month <= cohort.partialMonth
}

/** The newest cohort whose M1 is over, and its M1 against the average in
 *  percentage points. Null when either is missing. */
export function m1AgainstAverage(
  data: Pick<EnhancedCohortRetentionResponse, 'cohorts' | 'summary'> | undefined,
): { month: string; delta: number } | null {
  const average = data?.summary.avgCustomerRetention[1]
  const newest = data?.cohorts.find((c) => c.retention[1] != null && !isRunning(c, 1))
  if (average == null || newest?.retention[1] == null) return null
  return { month: newest.month, delta: Math.round((newest.retention[1] - average) * 10) / 10 }
}
