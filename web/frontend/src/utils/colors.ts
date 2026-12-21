// Chart colors matching the current dashboard
export const COLORS = {
  primary: '#2563EB',    // Blue - Telegram
  accent: '#7C3AED',     // Purple - Instagram
  success: '#16A34A',    // Green
  warning: '#F59E0B',    // Orange
  shopify: '#eb4200',    // Orange-red - Shopify
  pink: '#EC4899',
  violet: '#8B5CF6',
  cyan: '#06B6D4',
  exhibition: '#0D9488', // Teal - Виставка
  offlineStore: '#B45309', // Amber - Офлайн-магазин
}

// Source-specific colors
export const SOURCE_COLORS: Record<number, string> = {
  1: COLORS.accent,     // Instagram - purple
  2: COLORS.primary,    // Telegram - blue
  4: COLORS.shopify,    // Shopify - orange-red
  5: COLORS.exhibition, // Виставка - teal
  7: COLORS.offlineStore, // Офлайн-магазин - amber
}

// Category chart color palette
export const CATEGORY_COLORS = [
  COLORS.accent,
  COLORS.primary,
  COLORS.success,
  COLORS.warning,
  COLORS.shopify,
  COLORS.pink,
  COLORS.violet,
  COLORS.cyan,
]

// Customer chart colors
export const CUSTOMER_COLORS = {
  new: COLORS.primary,
  returning: COLORS.accent,
}

// The revenue chart's bars split into returning (the bottom segment) and new
// customers (on top), under the toggle «Постоянные и новые». A pair of its
// own, not CUSTOMER_COLORS: that blue and its purple #7C3AED are 0.4 ΔE apart
// to a deuteranope, one colour stacked in one bar. Blue and orange were
// checked against the white card: ΔE 29.9 under colour-vision deficiency,
// 38.5 for normal vision, each at least 3:1 against white. Returning keeps
// the chart's own blue (`CHART_THEME.primary`), so the part that repeats
// reads as the bar it was.
export const CUSTOMER_SPLIT_COLORS = {
  returning: '#2563EB',
  new: '#eb6834',
} as const

// Expense chart colors
export const EXPENSE_COLORS = {
  revenue: COLORS.primary,
  expenses: COLORS.shopify,
  profit: COLORS.success,
}

// /financial draws in the brand's own colours (core/brand.py), as the mockup
// the owner approved did. Two were darkened to hold 3:1 against white: lime
// as text and line is unreadable, beige as a bar invisible (WCAG 1.4.11).
export const FINANCE_COLORS = {
  /** Bordeaux: the month selected. */
  accent: '#821532',
  /** Plum: revenue, money in, a remainder. */
  inflow: '#922146',
  /** Rose, a shade of the brand's pink: a remainder below zero. */
  negative: '#c15f95',
  /** The brand's pink: a deduction in the bridge. */
  cost: '#ecafcd',
  /** Lime, darkened: money out, the part in the journal. */
  outflow: '#8b8c00',
  /** Beige, darkened: money out that no journal entry names. */
  unlinked: '#695a58',
  /** A month with no remainder to draw. */
  stub: '#94a3b8',
  /** The column of the month being read. */
  band: '#f1f5f9',
} as const
