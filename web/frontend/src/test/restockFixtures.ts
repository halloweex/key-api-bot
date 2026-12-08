import type { RestockItem, RestockResponse, RestockStatus } from '../types/api'
import type { RestockMatrix } from '../utils/restock'

// Illustrative products for «Дозаказ»: invented names and figures, one of
// every kind the page has to say — nothing left, gone before the batch, time
// to order, long gone (a steady earner and a set that is not shown), plenty,
// no pace at all, no purchase price, mostly wholesale, sunscreen, and a long
// KeyCRM name with its Ukrainian description. Production's numbers stay off a
// public repository.

const TODAY = '2031-03-10'

function item(id: number, name: string, status: RestockStatus, over: Partial<RestockItem> = {}): RestockItem {
  return {
    id, name, brand: 'Brand A', price: 400, available: 40, status,
    coverDays: 30, orderQty: null, unitsMonth: 40, revMonth: 16000, gpMonth: 9000,
    noCost: false, wholesaleShare: 0, monthsSold12: 12,
    lastPaid: '2031-03-09', lastIn: '2031-02-20', outDays90: 0, paceWindow: 90,
    seasonal: false, longOutShown: false,
    ...over,
  }
}

export const RESTOCK_ITEMS: RestockItem[] = [
  item(1, 'Rice Glow Cleansing Foam 150 ml', 'soon', {
    available: 120, coverDays: 18.4, orderQty: 95, unitsMonth: 196, revMonth: 78000, gpMonth: 41000,
    wholesaleShare: 0.55, outDays90: 12,
  }),
  item(2, 'Cica Calm Toner 200 ml', 'out', {
    available: 0, coverDays: 0, orderQty: 88, unitsMonth: 60, revMonth: 24000, gpMonth: 15000,
    outDays90: 34, lastPaid: '2031-03-01',
  }),
  item(3, 'Peptide Night Cream 50 ml', 'urgent', {
    available: 9, coverDays: 4.5, orderQty: 79, unitsMonth: 60, revMonth: 36000, gpMonth: 21000,
  }),
  item(4, 'Snail Repair Essence - есенція з муцином равлика для відновлення шкіри 100 мл', 'urgent', {
    brand: 'Brand B', available: 3, coverDays: 2.1, orderQty: 60, unitsMonth: 43, revMonth: 19000, gpMonth: 12000,
  }),
  item(5, 'Vitamin C Drops 30 ml', 'ok', {
    available: 300, coverDays: 74, unitsMonth: 122, revMonth: 61000, gpMonth: 35000,
  }),
  item(6, 'Hyaluronic Water Cream 100 ml', 'long_out', {
    available: 0, coverDays: 0, orderQty: 44, unitsMonth: 30, revMonth: 13500, gpMonth: 8000,
    monthsSold12: 7, lastPaid: '2030-12-28', outDays90: 90, paceWindow: 180, longOutShown: true,
  }),
  item(7, 'Holiday Gift Set 3 items', 'long_out', {
    available: 0, coverDays: 0, orderQty: 10, unitsMonth: 7, revMonth: 9000, gpMonth: 6000,
    monthsSold12: 3, lastPaid: '2030-12-20', outDays90: 90, longOutShown: false,
  }),
  item(8, 'Mild Sun Cream SPF50+ 50 ml', 'soon', {
    brand: 'Brand C', available: 14, coverDays: 21, orderQty: 16, unitsMonth: 20, revMonth: 8000, gpMonth: 4000,
    seasonal: true,
  }),
  item(9, 'Green Tea Clay Mask 100 ml', 'ok', {
    brand: 'Brand C', available: 75, coverDays: 140, unitsMonth: 16, revMonth: 6400, gpMonth: null, noCost: true,
  }),
  item(10, 'Centella Spot Patches 60 pcs', 'ok', {
    available: 18, coverDays: null, unitsMonth: 0, revMonth: null, gpMonth: null, monthsSold12: 2,
    lastPaid: '2030-11-15',
  }),
  item(11, 'Collagen Eye Patches 60 pcs', 'soon', {
    available: 22, coverDays: 25, orderQty: 31, unitsMonth: 26, revMonth: 13000, gpMonth: 7800,
    outDays90: 61, paceWindow: 180,
  }),
  item(12, 'Barrier Lotion 300 ml', 'ok', {
    available: 60, coverDays: 45, unitsMonth: 40, revMonth: 20000, gpMonth: 11000,
  }),
]

/** Goods marked «больше не закупаем»: one product alone, and two of a brand
 *  taken off whole. A stopped product has no order, whatever its status. */
export const RESTOCK_STOPPED: RestockItem[] = [
  item(13, 'Bamboo Mist Toner 150 ml', 'urgent', {
    brand: 'Brand D', available: 6, coverDays: 3, unitsMonth: 52, revMonth: 18000, gpMonth: 9500,
    stop: { id: 2, brand: 'Brand D', since: '2031-03-08' },
  }),
  item(14, 'Bamboo Sleeping Mask 80 ml', 'out', {
    brand: 'Brand D', available: 0, coverDays: 0, unitsMonth: 12, revMonth: 5000, gpMonth: 2600,
    outDays90: 20, stop: { id: 2, brand: 'Brand D', since: '2031-03-08' },
  }),
  item(15, 'Retinal Eye Cream 20 ml', 'soon', {
    available: 11, coverDays: 16, unitsMonth: 21, revMonth: 9200, gpMonth: 5100,
    stop: { id: 1, brand: null, since: '2031-03-02' },
  }),
]

export function restockFixture(showsProfit = true, withStops = false): RestockResponse {
  const all = withStops ? [...RESTOCK_ITEMS, ...RESTOCK_STOPPED] : RESTOCK_ITEMS
  const items = all.map((i) => (showsProfit ? i : { ...i, gpMonth: null, noCost: null }))
  return {
    asOf: TODAY,
    leadTime: 14,
    showsProfit,
    rules: {
      window: 90, longWindow: 180, minRateDays: 30, safetyDays: 7, reviewDays: 7,
      targetCoverDays: 30, longOutDays: 60, longOutMinMonths: 3, longOutMinGpMonth: 5000,
    },
    items,
  }
}

/** A matrix over the products above: five in the profit core, three
 *  bringing new customers, two of them in both. */
export const RESTOCK_MATRIX: RestockMatrix = {
  members: {
    1: { roles: ['profit_core', 'traffic'], retailGpMonth: 36000, coreMonths: 6, newCustomers: 140, newShare: 0.041, newMonths: 6 },
    3: { roles: ['profit_core'], retailGpMonth: 18000, coreMonths: 5 },
    5: { roles: ['profit_core', 'traffic'], retailGpMonth: 30000, coreMonths: 6, newCustomers: 95, newShare: 0.028, newMonths: 5 },
    6: { roles: ['profit_core'], retailGpMonth: 7000, coreMonths: 3, coreMonthsOf: 3 },
    12: { roles: ['profit_core'], retailGpMonth: 9000, coreMonths: 6 },
    2: { roles: ['traffic'], newCustomers: 60, newShare: 0.018, newMonths: 4 },
  },
  monthsOf: 6,
  window: { from: '2030-09-01', to: '2031-02-28' },
}
