const EXPENSES_KEY = 'koreanstory_custom_expenses'

export function getStoredExpenses(): number {
  try {
    const stored = localStorage.getItem(EXPENSES_KEY)
    return stored ? parseFloat(stored) : 0
  } catch {
    // localStorage may be unavailable in private browsing or disabled
    return 0
  }
}

export function setStoredExpenses(value: number): void {
  try {
    localStorage.setItem(EXPENSES_KEY, String(value))
  } catch {
    // Silently fail if localStorage is unavailable
  }
}

// The revenue chart's toggle «Постоянные и новые», remembered per viewer in
// this browser. Off unless this viewer turned it on: a missing, unreadable or
// unknown value is off, so the chart opens as it always has.
const TREND_CUSTOMER_SPLIT_KEY = 'ks_trend_customer_split'

export function getStoredTrendCustomerSplit(): boolean {
  try {
    return localStorage.getItem(TREND_CUSTOMER_SPLIT_KEY) === '1'
  } catch {
    return false
  }
}

export function setStoredTrendCustomerSplit(on: boolean): void {
  try {
    if (on) localStorage.setItem(TREND_CUSTOMER_SPLIT_KEY, '1')
    else localStorage.removeItem(TREND_CUSTOMER_SPLIT_KEY)
  } catch {
    // The toggle still works for this visit; it is only not remembered.
  }
}
