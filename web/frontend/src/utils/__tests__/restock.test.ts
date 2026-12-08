import { describe, it, expect } from 'vitest'
import type { TFunction } from 'i18next'
import {
  REORDER, firstDir, inScope, marginOf, matrixCounts, picked, restockCsv, shortName, sortItems, splitStopped,
  stopRequest, toRestockMatrix,
} from '../restock'
import { RESTOCK_ITEMS, RESTOCK_MATRIX, RESTOCK_STOPPED } from '../../test/restockFixtures'
import type { AssortmentMatrixMember, AssortmentMatrixResponse, RestockItem } from '../../types/api'

const byId = (id: number): RestockItem => {
  const found = RESTOCK_ITEMS.find((i) => i.id === id)
  if (!found) throw new Error(`no fixture ${id}`)
  return found
}
const ids = (items: readonly RestockItem[]) => items.map((i) => i.id)
const t = ((key: string) => key) as unknown as TFunction

describe('which products a view lists', () => {
  it('lists every product among all goods but a long-gone one the server did not find a steady earner', () => {
    expect(ids(RESTOCK_ITEMS.filter((i) => inScope(i, 'all')))).toEqual([1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12])
  })

  it('lists every member of a matrix, long gone or not, and nobody else', () => {
    expect(ids(RESTOCK_ITEMS.filter((i) => inScope(i, 'profit_core', RESTOCK_MATRIX)))).toEqual([1, 3, 5, 6, 12])
    expect(ids(RESTOCK_ITEMS.filter((i) => inScope(i, 'traffic', RESTOCK_MATRIX)))).toEqual([1, 2, 5])
  })

  it('lists nothing for a matrix scope when there is no matrix', () => {
    expect(RESTOCK_ITEMS.filter((i) => inScope(i, 'profit_core'))).toEqual([])
  })

  it('reorders what has run out, will run out before the batch, is due, or is long gone', () => {
    expect(REORDER).toEqual(['out', 'urgent', 'soon', 'long_out'])
    expect(ids(RESTOCK_ITEMS.filter((i) => picked(i, 'reorder')))).toEqual([1, 2, 3, 4, 6, 7, 8, 11])
    expect(ids(RESTOCK_ITEMS.filter((i) => picked(i, 'urgent')))).toEqual([3, 4])
    expect(RESTOCK_ITEMS.filter((i) => picked(i, 'all'))).toHaveLength(RESTOCK_ITEMS.length)
  })
})

describe('the matrix from its endpoint', () => {
  const member = (productId: number, roles: AssortmentMatrixMember['roles'], over: Partial<AssortmentMatrixMember> = {}):
    AssortmentMatrixMember => ({
    productId, roles, retailGpMonth: null, coreMonths: null, coreMonthsOf: null, newCustomers: null, newShare: null,
    newMonths: null, ...over,
  })
  const answer = (members: AssortmentMatrixMember[]): AssortmentMatrixResponse => ({
    asOf: '2031-03-10', window: { from: '2030-09-01', to: '2031-02-28' }, monthsOf: 6,
    sizes: { profit_core: 2, traffic: 1 }, members,
  })

  it('keys the members by product id and keeps the rule\'s figures', () => {
    const m = toRestockMatrix(answer([
      member(1, ['profit_core', 'traffic'], { retailGpMonth: 36000, coreMonths: 6, coreMonthsOf: 6, newCustomers: 140, newShare: 0.041 }),
      member(3, ['profit_core'], { coreMonths: 3, coreMonthsOf: 3 }),
    ]))
    expect(m?.monthsOf).toBe(6)
    expect(m?.window).toEqual({ from: '2030-09-01', to: '2031-02-28' })
    expect(m?.members[1]).toEqual({
      roles: ['profit_core', 'traffic'], retailGpMonth: 36000, coreMonths: 6, coreMonthsOf: 6, newCustomers: 140,
      newShare: 0.041, newMonths: null,
    })
    expect(m?.members[3]).toMatchObject({ roles: ['profit_core'], coreMonths: 3, coreMonthsOf: 3 })
  })

  it('is no matrix when it names nobody, or only roles the page does not know', () => {
    expect(toRestockMatrix(answer([]))).toBeUndefined()
    const unknown = member(4, ['bestseller' as never])
    expect(toRestockMatrix(answer([unknown]))).toBeUndefined()
  })

  it('counts each matrix by the products the list holds, so a chip says the rows it opens', () => {
    expect(matrixCounts(RESTOCK_ITEMS, RESTOCK_MATRIX)).toEqual({ profit_core: 5, traffic: 3 })
    const notListed = { ...RESTOCK_MATRIX, members: { ...RESTOCK_MATRIX.members, 999: { roles: ['profit_core' as const] } } }
    expect(matrixCounts(RESTOCK_ITEMS, notListed)).toEqual({ profit_core: 5, traffic: 3 })
    expect(matrixCounts(RESTOCK_ITEMS)).toEqual({ profit_core: 0, traffic: 0 })
  })
})

describe('goods no longer purchased', () => {
  it('keeps a stopped product apart from the purchased ones, whatever its status', () => {
    const { active, stopped } = splitStopped([...RESTOCK_ITEMS, ...RESTOCK_STOPPED])
    expect(ids(active)).toEqual(ids(RESTOCK_ITEMS))
    expect(ids(stopped)).toEqual([13, 14, 15])
  })

  it('reads an answer without marks, or with a null one, as all purchased', () => {
    expect(splitStopped(RESTOCK_ITEMS).stopped).toEqual([])
    expect(splitStopped([{ ...byId(1), stop: null }]).active).toHaveLength(1)
  })

  it('stops the whole brand only when asked and the product has one', () => {
    expect(stopRequest(byId(4), true)).toEqual({ brand: 'Brand B' })
    expect(stopRequest(byId(4), false)).toEqual({ productId: 4 })
    expect(stopRequest({ ...byId(4), brand: null }, true)).toEqual({ productId: 4 })
    expect(stopRequest({ ...byId(4), brand: '  ' }, true)).toEqual({ productId: 4 })
    expect(stopRequest({ ...byId(4), brand: ' Brand B ' }, true)).toEqual({ brand: 'Brand B' })
  })
})

describe('the order', () => {
  it('ranks by profit, a product without a purchase price last, ties by id', () => {
    expect(ids(sortItems(RESTOCK_ITEMS, 'gp', 'desc', true))).toEqual([1, 5, 3, 2, 4, 12, 6, 11, 7, 8, 9, 10])
  })

  it('keeps a figure nobody has last in either direction', () => {
    const asc = ids(sortItems(RESTOCK_ITEMS, 'gp', 'asc', true))
    expect(asc.slice(0, 2)).toEqual([8, 7])
    expect(asc.slice(-2)).toEqual([9, 10])
  })

  it('puts nothing left first by cover, the money breaking the tie, and no pace last', () => {
    expect(ids(sortItems(RESTOCK_ITEMS, 'cover', 'asc', true))).toEqual([2, 6, 7, 4, 3, 1, 8, 11, 12, 5, 9, 10])
  })

  it('ranks by revenue for whoever sees no profit', () => {
    const staff = RESTOCK_ITEMS.map((i) => ({ ...i, gpMonth: null, noCost: null }))
    expect(ids(sortItems(staff, 'qty', 'desc', false)).slice(0, 3)).toEqual([1, 2, 3])
    // Equal quantities (none) fall back on the revenue.
    expect(ids(sortItems(staff, 'qty', 'desc', false)).slice(-4)).toEqual([5, 12, 9, 10])
  })

  it('sorts by the matrix rule\'s new customers, the products outside it last', () => {
    expect(ids(sortItems(RESTOCK_ITEMS, 'newc', 'desc', true, RESTOCK_MATRIX)).slice(0, 3)).toEqual([1, 5, 2])
  })

  it('sorts names and days from the smallest first, every figure from the largest', () => {
    expect(firstDir('name')).toBe('asc')
    expect(firstDir('cover')).toBe('asc')
    expect(firstDir('gp')).toBe('desc')
    expect(firstDir('qty')).toBe('desc')
  })

  it('reads the margin as profit over revenue, none without both', () => {
    expect(marginOf(byId(1))).toBeCloseTo(41000 / 78000)
    expect(marginOf(byId(9))).toBeNull()
    expect(marginOf(byId(10))).toBeNull()
  })
})

describe('a short name', () => {
  it('keeps the product before a spaced dash', () => {
    expect(shortName(byId(4).name, byId(4).brand)).toBe('Snail Repair Essence')
  })

  it('cuts at the first word written wholly in Cyrillic', () => {
    expect(shortName('Brand A Daily Cream крем для обличчя 50 мл', 'Brand A')).toBe('Brand A Daily Cream')
  })

  it('keeps a Latin word with a Cyrillic letter typed into it', () => {
    // The С of Сica is Cyrillic.
    expect(shortName('Brand A Сica Cream крем 50 мл', 'Brand A')).toBe('Brand A Сica Cream')
  })

  it('keeps the whole name when the cut would leave under two words beside the brand', () => {
    expect(shortName('Brand A Cream крем 50 мл', 'Brand A')).toBe('Brand A Cream крем 50 мл')
  })

  it('says nothing for no name', () => {
    expect(shortName(null, null)).toBe('')
  })
})

describe('the CSV', () => {
  const rows = [byId(1), byId(9)]

  it('carries profit and margin only for whoever may see them', () => {
    const admin = restockCsv(rows, t, true).split('\n')
    const staff = restockCsv(rows, t, false).split('\n')
    expect(admin[0]).toContain('restock.csv.gpMonth')
    expect(admin[0]).toContain('"restock.col.margin, %"')
    expect(staff[0]).not.toContain('restock.csv.gpMonth')
    expect(staff[0]).not.toContain('restock.col.margin')
  })

  it('writes whole days, hryvnia a month and the margin as a percent number', () => {
    const [, first, second] = restockCsv(rows, t, true).split('\n')
    expect(first).toBe(
      'Rice Glow Cleansing Foam 150 ml,Brand A,restock.status.soon,18,95,120,196,78000,41000,52.6,2031-03-09,12',
    )
    // No purchase price: an empty profit and margin, never a zero.
    expect(second).toBe('Green Tea Clay Mask 100 ml,Brand C,restock.status.ok,140,,75,16,6400,,,2031-03-09,0')
  })
})
