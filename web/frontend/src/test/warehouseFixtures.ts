import type { WarehouseStocksResponse } from '../types/api'

// Invented goods and figures: the repository is public.
const good = (id: number, name: string, warehouse: number, store: number, sold: number, move?: number) =>
  ({ id, name, brand: null, warehouse, store, sold, ...(move == null ? {} : { move }) })

export const WAREHOUSE_STOCKS: WarehouseStocksResponse = {
  asOf: '2026-01-15T10:40:00+00:00',
  stale: false,
  rules: { salesDays: 30, storeLowDays: 7, storeTargetDays: 14 },
  totals: {
    all: { units: 1240, goods: 61 },
    warehouse: { units: 1000, goods: 48 },
    store: { units: 240, goods: 52 },
  },
  onlineOut: [
    good(1, 'Morning Dew Toner - Тонер для обличчя', 0, 3, 40),
    good(2, 'Cloud Cream - Крем для обличчя', 0, 12, 31),
    good(3, 'Soft Clay Mask', 0, 2, 22),
    good(4, 'Green Tea Ampoule', 0, 5, 14),
    good(5, 'Rice Water Foam', 0, 1, 9),
    good(6, 'Night Sleeping Pack', 0, 4, 2),
  ],
  toStore: [
    good(7, 'Matcha Cleanser', 200, 5, 45, 16),
    good(8, 'Peptide Eye Cream', 9, 0, 6, 3),
  ],
}
