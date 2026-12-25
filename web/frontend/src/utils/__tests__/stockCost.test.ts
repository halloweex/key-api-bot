import { describe, expect, it } from 'vitest'
import {
  analysisShowsCost,
  capitalAtRisk,
  cellMoney,
  excessOf,
  frozenCapital,
  listShowsCost,
} from '../stockCost'
import {
  ANALYSIS,
  BRANDS,
  SKUS,
  TURNOVER,
  analysisWithoutCost,
  brandsWithoutCost,
  skusWithoutCost,
  turnoverWithoutCost,
} from '../../test/stockOverviewFixtures'

describe('what the answer carries', () => {
  it("the admin's lists carry the cost and anybody else's do not", () => {
    expect(listShowsCost(SKUS)).toBe(true)
    expect(listShowsCost(BRANDS)).toBe(true)
    expect(listShowsCost(skusWithoutCost())).toBe(false)
    expect(listShowsCost(brandsWithoutCost())).toBe(false)
  })

  it('an empty list shows no cost columns', () => {
    expect(listShowsCost([])).toBe(false)
  })

  it("the admin's analysis carries the cost and anybody else's does not", () => {
    expect(analysisShowsCost(ANALYSIS)).toBe(true)
    expect(analysisShowsCost(analysisWithoutCost())).toBe(false)
  })
})

describe('the money a product or a cell is measured in', () => {
  it("a product's excess is at cost for the admin, at sale price for anybody else", () => {
    const [first] = SKUS
    const plain = skusWithoutCost().find((s) => s.offerId === first.offerId)!
    expect(excessOf(first)).toBe(first.excessCapitalCost)
    expect(excessOf(plain)).toBe(first.excessSaleValue)
    expect(first.excessSaleValue).toBeGreaterThan(first.excessCapitalCost ?? 0)
  })

  it("a matrix cell's money is its stock at cost, or at sale price", () => {
    const cell = ANALYSIS.quadrantMatrix.C.frozen
    const plain = analysisWithoutCost().quadrantMatrix.C.frozen
    expect(cellMoney(cell)).toBe(cell.costBasis)
    expect(cellMoney(plain)).toBe(cell.saleValue)
  })
})

describe('the capital-at-risk panel', () => {
  it("is built from the admin's answer", () => {
    const capital = capitalAtRisk(ANALYSIS)
    expect(capital).not.toBeNull()
    expect(capital!.liquidation.costBasis).toBe(ANALYSIS.liquidationSummary.costBasis)
    expect(capital!.gmroi).toBe(ANALYSIS.gmroiDistribution)
  })

  it("has nothing to stand on in anybody else's", () => {
    expect(capitalAtRisk(analysisWithoutCost())).toBeNull()
  })

  it('is not drawn half-filled when only the liquidation lost its cost', () => {
    const half = {
      ...ANALYSIS,
      liquidationSummary: { ...ANALYSIS.liquidationSummary, carryingCostSavedPerYear: null },
    }
    expect(capitalAtRisk(half)).toBeNull()
  })
})

describe('the capital frozen above the optimal stock', () => {
  it('is what was paid for it, and what holding it costs, for the admin', () => {
    const { excess } = TURNOVER
    expect(excess.excessCost).toBeGreaterThan(0)
    expect(frozenCapital(excess)).toEqual({
      value: excess.excessCost, atCost: true, carryingAnnual: excess.carryingCostAnnual,
    })
  })

  it("is the sale price, and no storage, in anybody else's answer", () => {
    const { excess } = turnoverWithoutCost()
    expect(frozenCapital(excess)).toEqual({ value: TURNOVER.excess.excessValue, atCost: false, carryingAnnual: null })
  })

  it('is nothing when the stock at cost is within the optimal, whatever its sale price', () => {
    expect(frozenCapital({ excessValue: 900, excessCost: 0, carryingCostAnnual: 0 })).toBeNull()
    expect(frozenCapital({ excessValue: 0, excessCost: null, carryingCostAnnual: null })).toBeNull()
  })
})

describe('the fixtures follow the server', () => {
  it('rank the products without cost by the excess at sale price', () => {
    const excess = skusWithoutCost().map((s) => s.excessSaleValue)
    expect(excess).toEqual([...excess].sort((a, b) => b - a))
  })

  it('rank the brands without cost by their stock at sale price', () => {
    const sale = brandsWithoutCost().map((b) => b.saleValue)
    expect(sale).toEqual([...sale].sort((a, b) => b - a))
  })
})
