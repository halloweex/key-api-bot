import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import i18n from '../../lib/i18n'
import type { T } from '../plural'
import {
  axisMonths, axisTick, blockAside, bridgeGeometry, bridgeRows, comparisonIndex, comparisonText,
  dayBefore, defaultMonth, euro, financialView, gapText, groupMembers, groupTypes, hashWithMonth,
  importHealth, initialMonth, isIncomplete, lastDayOf, monthAnywhere, monthFromHash, monthLabel,
  monthNote, moneyFull, moneyShort, moneySigned, moreTypesText, namesByGroup, needsYear, niceScale,
  noDataText, percent, percentOf, reaches, STALE_AFTER_HOURS,
} from '../financial'
import {
  BANK_FAILING, FIN_MAPPING, FIN_MONTHS, JOURNAL_FAILING, STOCK_STALE, financialFixture, withImports,
} from '../../test/financialFixtures'

const t = ((key: string, opts?: Record<string, unknown>) => i18n.t(key, opts)) as T
// Intl joins a number and its unit, and groups thousands, with no-break
// spaces; the sign is held to the figure by a word joiner.
const plain = (s: string | null | undefined) =>
  (s ?? '').replace(/[\u00a0\u202f]/g, ' ').replace(/\u2060/g, '')

// The fixture's December is the running month, to the 21st; "now" is a day in
// it, so its fresh imports are fresh.
const NOW = Date.parse('2026-12-21T12:00:00Z')

beforeEach(async () => { await i18n.changeLanguage('ru') })
afterEach(async () => { await i18n.changeLanguage('en') })

describe('money as the page writes it', () => {
  it('says hundreds whole, thousands to a tenth under ten, then whole, millions to two decimals', () => {
    expect(plain(moneyShort(920))).toBe('₴920')
    expect(plain(moneyShort(5400))).toBe('₴5,4 тыс.')
    expect(plain(moneyShort(425_300))).toBe('₴425 тыс.')
    expect(plain(moneyShort(5_952_288))).toBe('₴5,95 млн')
    expect(plain(moneyShort(0))).toBe('₴0')
  })

  it('rounds into the next unit rather than writing a thousand of the one below', () => {
    expect(plain(moneyShort(9960))).toBe('₴10 тыс.')
    expect(plain(moneyShort(999_600))).toBe('₴1,00 млн')
  })

  it('puts a minus sign before the hryvnia sign, held to it', () => {
    expect(moneyShort(-40_000)).toBe('−\u2060₴40\u00a0тыс.')
    expect(plain(moneySigned(12_000))).toBe('+₴12 тыс.')
    expect(plain(moneySigned(-12_000))).toBe('−₴12 тыс.')
  })

  it('says no figure as a dash, never as zero', () => {
    expect(moneyShort(null)).toBe('–')
    expect(moneyFull(undefined)).toBe('–')
    expect(moneySigned(null)).toBe('–')
    expect(euro(null)).toBe('–')
  })

  it('writes the whole figure for a wide tile, and euros apart', () => {
    expect(plain(moneyFull(5_952_288))).toBe('₴5 952 288')
    expect(plain(moneyFull(-1200))).toBe('−₴1 200')
    expect(plain(euro(880))).toBe('€880')
  })

  it('follows the reader\'s language', async () => {
    await i18n.changeLanguage('uk')
    expect(plain(moneyShort(425_300))).toBe('₴425 тис.')
    await i18n.changeLanguage('en')
    expect(moneyShort(5_952_288)).toBe('₴5.95M')
    expect(moneyShort(425_300)).toBe('₴425K')
  })

  it('writes a share to a tenth under ten percent and whole above, with nothing to divide by a dash', () => {
    expect(plain(percent(0.054))).toBe('5,4 %')
    expect(plain(percent(0.551))).toBe('55 %')
    expect(plain(percentOf(3_300_000, 6_000_000))).toBe('55 %')
    expect(percentOf(100, 0)).toBe('–')
    expect(percentOf(null, 100)).toBe('–')
  })
})

describe('months', () => {
  it('opens on the last closed month, the one before the running month', () => {
    expect(defaultMonth(FIN_MONTHS, '2026-12')).toBe('2026-11')
    expect(defaultMonth(['2026-12'], '2026-12')).toBe('2026-12')
    expect(defaultMonth(['2026-10', '2026-11'], '2027-01')).toBe('2026-11')
    expect(defaultMonth([], '2026-12')).toBeNull()
  })

  it('reads #m=YYYY-MM wherever it stands, beside Telegram\'s own parameters', () => {
    expect(monthFromHash('#m=2026-09')).toBe('2026-09')
    expect(monthFromHash('#tgWebAppData=a%3Db&m=2026-09&tgWebAppVersion=7.0')).toBe('2026-09')
    expect(monthFromHash('#m=2026-13')).toBeNull()
    expect(monthFromHash('#m=26-09')).toBeNull()
    expect(monthFromHash('')).toBeNull()
  })

  it('writes the month and keeps every other part of the hash', () => {
    expect(hashWithMonth('', '2026-09')).toBe('#m=2026-09')
    expect(hashWithMonth('#m=2026-01', '2026-09')).toBe('#m=2026-09')
    expect(hashWithMonth('#tgWebAppData=x&tgWebAppVersion=7.0', '2026-09'))
      .toBe('#m=2026-09&tgWebAppData=x&tgWebAppVersion=7.0')
  })

  it('takes the address\'s month only when the window holds it', () => {
    expect(initialMonth(FIN_MONTHS, '2026-12', '#m=2026-06')).toBe('2026-06')
    expect(initialMonth(FIN_MONTHS, '2026-12', '#m=2024-06')).toBe('2026-11')
    expect(initialMonth(FIN_MONTHS, '2026-12', '')).toBe('2026-11')
  })

  it('says the year on the first month of another year and on each December before the running year', () => {
    const window = ['2025-03', '2025-04', '2025-12', '2026-01', '2026-03']
    expect(window.map((_, i) => needsYear(window, i, '2026-03'))).toEqual([true, false, true, false, false])
    expect(plain(monthLabel(FIN_MONTHS, 0, '2026-12', t))).toBe('дек 2025')
    expect(monthLabel(FIN_MONTHS, 11, '2026-12', t)).toBe('ноя')
    expect(monthLabel(FIN_MONTHS, 12, '2026-12', t)).toBe('дек')
    expect(plain(monthAnywhere(FIN_MONTHS, '2025-11', '2026-12', t))).toBe('ноя 2025')
  })

  it('counts days by the calendar', () => {
    expect(lastDayOf('2026-02')).toBe('2026-02-28')
    expect(lastDayOf('2028-02')).toBe('2028-02-29')
    expect(lastDayOf('2026-12')).toBe('2026-12-31')
    expect(dayBefore('2026-03-01')).toBe('2026-02-28')
  })
})

describe('an import that stopped', () => {
  it('is healthy within its cadence, stale past it, broken when failing or never read', () => {
    const at = (hours: number) => new Date(NOW - hours * 3_600_000).toISOString()
    expect(STALE_AFTER_HOURS).toEqual({ journal: 30, stock: 30, bank: 3 })
    expect(importHealth('journal', { last_ok_at: at(29), failing: false }, NOW).broken).toBe(false)
    expect(importHealth('journal', { last_ok_at: at(31), failing: false }, NOW).broken).toBe(true)
    expect(importHealth('bank', { last_ok_at: at(2.5), failing: false }, NOW).broken).toBe(false)
    expect(importHealth('bank', { last_ok_at: at(3.5), failing: false }, NOW).broken).toBe(true)
    expect(importHealth('bank', { last_ok_at: at(0.2), failing: true }, NOW)).toEqual({ broken: true, since: '2026-12-21' })
    expect(importHealth('stock', { last_ok_at: null, failing: true }, NOW)).toEqual({ broken: true, since: null })
  })

  it('dates the gap by the Kyiv day of the last good read', () => {
    // 22:30 UTC on the 17th is already the 18th in Kyiv.
    expect(importHealth('journal', { last_ok_at: '2026-12-17T22:30:00Z', failing: true }, NOW).since).toBe('2026-12-18')
  })

  it('reaches only the months that end on or after its last good day', () => {
    const health = { broken: true, since: '2026-11-30' }
    expect(reaches(health, '2026-10')).toBe(false)
    expect(reaches(health, '2026-11')).toBe(true)
    expect(reaches(health, '2026-12')).toBe(true)
    expect(reaches({ broken: true, since: null }, '2025-01')).toBe(true)
    expect(reaches({ broken: false, since: null }, '2026-12')).toBe(false)
  })

  it('says «нет данных с dd.mm» in the months it reaches and keeps the months before it', () => {
    const view = financialView(withImports(financialFixture(NOW), JOURNAL_FAILING), NOW)
    const dec = view.figures[12]
    const nov = view.figures[11]
    expect(dec.journalHit).toBe(true)
    expect(dec.groups.team).toBeNull()
    expect(dec.expenses).toBeNull()
    expect(dec.taxes).toBeNull()
    // Cost of goods and internal shipments do not come from the journal.
    expect(dec.cogs).not.toBeNull()
    expect(dec.groups.internal).not.toBeNull()
    expect(plain(monthNote(dec, '2026-12-17', t))).toBe('Журнал: нет данных с 18.12')
    expect(nov.journalHit).toBe(false)
    expect(nov.remainder).not.toBeNull()
  })

  it('takes the remainder away from a month a stale stock reaches', () => {
    const view = financialView(withImports(financialFixture(NOW), STOCK_STALE), NOW)
    const dec = view.figures[12]
    expect(dec.stockHit).toBe(true)
    expect(dec.groups.writeoffs).toBeNull()
    expect(dec.completeness).toEqual({ ok: false, why: 'nodata' })
    expect(plain(monthNote(dec, '2026-12-17', t))).toBe('Склад: нет данных с 17.12')
  })

  it('names every source a month lacks', () => {
    const data = withImports(financialFixture(NOW), { ...JOURNAL_FAILING, ...STOCK_STALE })
    const dec = financialView(data, NOW).figures[12]
    expect(monthNote(dec, null, t)).toBe('Нет данных: журнал, склад')
  })

  it('marks the corner of a block it does not blank, and says how far a healthy one reaches', () => {
    const view = financialView(withImports(financialFixture(NOW), BANK_FAILING), NOW)
    expect(blockAside(view.health.bank, true, true, '2026-12-19', t)).toBeNull()
    expect(blockAside(view.health.bank, false, false, '2026-12-19', t)).toEqual({ text: 'данные по 19.12', warn: true })
    expect(blockAside(view.health.stock, false, true, '2026-12-20', t)).toEqual({ text: 'по 20.12', warn: false })
    expect(blockAside(view.health.stock, false, false, '2026-12-20', t)).toBeNull()
  })

  it('says «нет данных» without a date when nothing was ever read', () => {
    expect(noDataText(null, t)).toBe('нет данных')
    expect(plain(noDataText('2026-12-18', t))).toBe('нет данных с 18.12')
  })
})

describe('a month\'s completeness', () => {
  const view = financialView(financialFixture(NOW), NOW)

  it('gives a complete month its remainder, and none to the running month or one without salaries', () => {
    expect(view.figures[11].completeness).toEqual({ ok: true })
    expect(view.figures[11].remainder).not.toBeNull()
    expect(view.figures[12].completeness).toEqual({ ok: false, why: 'partial' })
    expect(view.figures[12].remainder).toBeNull()
    expect(view.figures[9].completeness).toEqual({ ok: false, why: 'no_salaries' })
    expect(view.figures[8].completeness).toEqual({ ok: false, why: 'low_salaries' })
    expect(view.figures[9].afterTaxes).toBeNull()
  })

  it('says why in the amber line', () => {
    expect(plain(monthNote(view.figures[12], '2026-12-17', t))).toBe('Месяц идёт · журнал по 17.12')
    expect(monthNote(view.figures[9], null, t)).toBe('Журнал неполный: нет зарплат')
    expect(monthNote(view.figures[8], null, t)).toBe('Журнал неполный: мало зарплат')
    expect(monthNote(view.figures[11], null, t)).toBeNull()
  })

  it('reads a null figure as unknown, never as zero', () => {
    const data = financialFixture(NOW)
    data.by_month[11] = { ...data.by_month[11], revenue: null }
    const nov = financialView(data, NOW).figures[11]
    expect(nov.completeness).toEqual({ ok: false, why: 'nodata' })
    expect(nov.remainder).toBeNull()
    expect(monthNote(nov, null, t)).toBe('Выручка: нет данных')
  })

  it('keeps a month below zero', () => {
    expect(view.figures[6].completeness).toEqual({ ok: true })
    expect(view.figures[6].remainder).toBeLessThan(0)
  })
})

describe('comparisons', () => {
  const view = financialView(financialFixture(NOW), NOW)

  it('sets a month beside the one before it, and the running month beside none', () => {
    expect(comparisonIndex(view, 11)).toBe(10)
    expect(comparisonIndex(view, 12)).toBeNull()
    expect(comparisonIndex(view, 0)).toBeNull()
  })

  it('marks a figure from the journal set beside an incomplete month', () => {
    expect(isIncomplete(view.figures[9])).toBe(true)
    expect(isIncomplete(view.figures[11])).toBe(false)
    expect(plain(comparisonText('сен', 104_000, moneyShort, true, t))).toBe('сен ₴104 тыс. · неполный')
    expect(plain(comparisonText('окт', 5_950_000, moneyShort, false, t))).toBe('окт ₴5,95 млн')
    expect(plain(comparisonText('окт', null, moneyShort, false, t))).toBe('окт нет данных')
  })
})

describe('the bridge', () => {
  it('flows in a complete month: each cost hangs from what is left before it', () => {
    const g = bridgeGeometry([
      { key: 'revenue', kind: 'total', value: 1000 },
      { key: 'cogs', kind: 'cost', value: 500 },
      { key: 'team', kind: 'cost', value: 300 },
      { key: 'remainder', kind: 'result', value: 200 },
      { key: 'taxes', kind: 'cost', value: 50 },
      { key: 'afterTaxes', kind: 'result', value: 150 },
    ], true)
    expect(g.zero).toBeNull()
    expect(g.bars.map((b) => b && [b.left, b.width])).toEqual([
      [0, 100], [50, 50], [20, 30], [0, 20], [15, 5], [0, 15],
    ])
  })

  it('reaches below zero for a month that ends below it, and marks zero', () => {
    const g = bridgeGeometry([
      { key: 'revenue', kind: 'total', value: 600 },
      { key: 'cogs', kind: 'cost', value: 400 },
      { key: 'team', kind: 'cost', value: 400 },
      { key: 'remainder', kind: 'result', value: -200 },
    ], true)
    expect(g.zero).toBe(25)
    expect(g.bars[2]).toEqual({ left: 0, width: 50, negative: false })
    expect(g.bars[3]).toEqual({ left: 0, width: 25, negative: true })
  })

  it('lays every known figure from zero in an incomplete month, with no result at all', () => {
    const g = bridgeGeometry([
      { key: 'revenue', kind: 'total', value: 1000 },
      { key: 'cogs', kind: 'cost', value: 500 },
      { key: 'team', kind: 'cost', value: null },
      { key: 'remainder', kind: 'result', value: 300 },
    ], false)
    expect(g.bars.map((b) => b && [b.left, b.width])).toEqual([[0, 100], [0, 50], null, null])
  })

  it('lists its rows in a fixed order, whatever the month', () => {
    const view = financialView(financialFixture(NOW), NOW)
    expect(bridgeRows(view.figures[11], view.groups).map((r) => r.key)).toEqual([
      'revenue', 'cogs', 'internal', 'delivery', 'team', 'ads', 'store', 'other', 'writeoffs',
      'remainder', 'taxes', 'investments', 'afterTaxes',
    ])
  })
})

describe('a group\'s types', () => {
  const data = financialFixture(NOW)

  it('shows the gaps always, names what both months can show, folds the hidden', () => {
    const nov = groupTypes(data.by_month[11].types, 'team', true, t)
    expect(nov.gaps.map((l) => l.name)).toEqual(['Премии'])
    expect(nov.named.map((l) => l.name)).toEqual(['Оплата труда'])
    // Two team types were hidden in October, so November cannot set them beside it.
    expect(nov.folded).toBe(2)
    expect(plain(moreTypesText(nov.folded, t))).toBe('ещё 2 статьи')
  })

  it('lists the orders\' own delivery by its words, and the biggest first', () => {
    const nov = groupTypes(data.by_month[11].types, 'delivery', true, t)
    expect(nov.named[0].name).toBe('доставка заказов')
    expect(nov.gaps.map((l) => l.name)).toEqual(['Таможенные сборы'])
  })

  it('in the running month lists nothing that has nothing yet', () => {
    const dec = groupTypes(data.by_month[12].types, 'team', false, t)
    expect(dec.gaps).toEqual([])
    expect(dec.named).toEqual([])
    expect(dec.folded).toBe(2)
  })

  it('says what an amber row last had, or only when, if that was hidden', () => {
    expect(plain(gapText('окт', 4200, false, t))).toBe('₴0 · было ₴4,2 тыс. в окт')
    expect(plain(gapText('окт', null, true, t))).toBe('₴0 · было в окт · неполный')
  })

  it('counts a group\'s members by the mapping, the orders\' delivery among them', () => {
    expect(groupMembers(FIN_MAPPING, 'store')).toBe(1)
    expect(groupMembers(FIN_MAPPING, 'delivery')).toBe(5)
    expect(namesByGroup(FIN_MAPPING).taxes).toEqual(['Налог ФЛП'])
  })
})

describe('chart axes', () => {
  it('steps by 1, 2 or 5 and never sits under the data', () => {
    expect(niceScale(0, 1_240_000).ticks).toEqual([0, 500_000, 1_000_000, 1_500_000])
    const below = niceScale(-149_000, 420_000)
    expect(below.lo).toBeLessThanOrEqual(-149_000)
    expect(below.hi).toBeGreaterThanOrEqual(420_000)
    expect(below.ticks).toContain(0)
    expect(niceScale(0, 0).ticks.length).toBeGreaterThan(1)
  })

  it('says the whole axis in one unit', () => {
    const big = [0, 500_000, 1_000_000, 1_500_000]
    expect(plain(axisTick(500_000, big, t))).toBe('0,5 млн')
    expect(plain(axisTick(1_000_000, big, t))).toBe('1 млн')
    const small = [-200_000, 0, 200_000, 400_000]
    expect(plain(axisTick(-200_000, small, t))).toBe('−200 тыс.')
    expect(axisTick(0, small, t)).toBe('0')
  })

  it('names every third month and the selected one, none crowding it', () => {
    expect(axisMonths(13, 11)).toEqual([0, 3, 6, 9, 11])
    expect(axisMonths(13, 12)).toEqual([0, 3, 6, 9, 12])
    expect(axisMonths(13, 4)).toEqual([0, 4, 6, 9, 12])
  })
})
