import { describe, it, expect, vi } from 'vitest'
import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { SmsExclusions, type QuickExclusion } from '../SmsExclusions'
import { quickExclusion, type BoughtExclusion, type ExclusionRule } from '../../utils/smsConditions'
import type { SmsExclusionShare } from '../../types/api'

// src/lib/i18n.ts reads localStorage while the module is being imported, and
// jsdom here exposes the object without its methods.
vi.hoisted(() => {
  const store = new Map<string, string>()
  Object.defineProperty(globalThis, 'localStorage', {
    configurable: true,
    value: {
      getItem: (k: string) => store.get(k) ?? null,
      setItem: (k: string, v: string) => void store.set(k, String(v)),
      removeItem: (k: string) => void store.delete(k),
      clear: () => store.clear(),
    },
  })
})

// The interpolation stays in the text, so a test reads the numbers the block
// chose rather than the copy around them.
vi.mock('react-i18next', () => ({
  initReactI18next: { type: '3rdParty', init: () => {} },
  useTranslation: () => ({
    t: (key: string, opts?: Record<string, unknown>) =>
      opts ? `${key}(${JSON.stringify(opts)})` : key,
  }),
}))

const TODAY = '2026-11-30'
const bought = (over: Partial<BoughtExclusion> = {}): BoughtExclusion => ({
  id: 'b', kind: 'bought', period: { kind: 'last', days: 7 },
  brands: [], categoryIds: [], promocode: '', sourceIds: [], ...over,
})
const share = (removed: number, removedTarget: number, onlyHere: number): SmsExclusionShare =>
  ({ rule: 1, matched: removed + 10, removed, removedTarget, onlyHere })
const picks = (count?: number): QuickExclusion[] =>
  (['bought7', 'boughtSinceLast', 'sms3'] as const).map((key) => ({
    key, rule: quickExclusion(key, '2026-11-26')!, count,
  }))

function draw(over: Partial<Parameters<typeof SmsExclusions>[0]> = {}) {
  const onChange = vi.fn()
  const onEditingChange = vi.fn()
  render(
    <SmsExclusions
      rules={[]}
      onChange={onChange}
      counting={false}
      quick={picks()}
      campaigns={[]}
      editingId={null}
      onEditingChange={onEditingChange}
      phone={false}
      brandOptions={[]}
      categoryOptions={[]}
      today={TODAY}
      {...over}
    />,
  )
  return { onChange, onEditingChange }
}

const block = () => screen.getByRole('region', { name: 'sms.excl.title' })

describe('SmsExclusions', () => {
  it('says what a rule removes, and how much of it is its own', () => {
    draw({
      rules: [bought({ id: 'a' }), bought({ id: 'z', period: { kind: 'range', from: '2026-11-26', to: '' } })],
      shares: [share(575, 520, 126), share(449, 405, 0)],
      reach: { before: 9305, after: 8730 },
    })
    expect(within(block()).getByText(/^sms\.excl\.countOnly.*"n":"575".*"target":"520".*"only":"126"/))
      .toBeTruthy()
    expect(within(block()).getByText(/^sms\.excl\.countOnly.*"n":"449".*"target":"405".*"only":"0"/))
      .toBeTruthy()
    // The relative one says which days it means today; the dated one does not need to.
    expect(within(block()).getAllByText(/^periodControl\.resolved/)).toHaveLength(1)
  })

  it('says "removes nobody" plainly, and drops "of which" when every number was a target', () => {
    draw({
      rules: [bought({ id: 'a' }), { id: 's', kind: 'sms', days: 3 }],
      shares: [share(0, 0, 0), share(40, 40, 40)],
      reach: { before: 100, after: 60 },
    })
    expect(within(block()).getByText('sms.excl.countNone')).toBeTruthy()
    expect(within(block()).getByText(/^sms\.excl\.countAll\(.*"n":"40"/)).toBeTruthy()
  })

  it('pins counts to the finished rules only, and says nothing of an unfinished one', () => {
    draw({
      rules: [bought({ id: 'open', period: { kind: 'last', days: null } }), bought({ id: 'a' })],
      shares: [share(10, 9, 10)],
      reach: { before: 100, after: 90 },
    })
    expect(within(block()).getByText('sms.excl.problem.incomplete')).toBeTruthy()
    expect(within(block()).getAllByText(/^sms\.excl\.count/)).toHaveLength(1)
  })

  it('shows no counts that belong to another set of rules', () => {
    draw({ rules: [bought({ id: 'a' })], shares: [share(10, 9, 10), share(4, 4, 4)] })
    expect(within(block()).queryByText(/^sms\.excl\.count/)).toBeNull()
  })

  it('says it is counting while the preview is on its way', () => {
    draw({ rules: [bought({ id: 'a' })], counting: true, shares: [share(10, 9, 10)] })
    expect(within(block()).getByText('sms.excl.counting')).toBeTruthy()
  })

  it('names the rule that removes the most when nobody is left, or nearly', () => {
    draw({
      rules: [bought({ id: 'a' }), { id: 's', kind: 'sms', days: 30 }],
      shares: [share(5, 5, 0), share(100, 90, 95)],
      reach: { before: 100, after: 0 },
    })
    expect(screen.getByRole('status').textContent)
      .toMatch(/^sms\.excl\.removesAll.*sms\.excl\.label\.sms/)
  })

  it('warns when the exclusions leave a fifth of the audience or less', () => {
    draw({
      rules: [{ id: 's', kind: 'sms', days: 3 }],
      shares: [share(8405, 7560, 8405)],
      reach: { before: 9305, after: 900 },
    })
    expect(screen.getByRole('status').textContent).toMatch(/^sms\.excl\.removesAlmostAll.*"n":"900".*"before":"9,305"/)
  })

  it('adds a quick pick in one tap, and takes it back off with the next', async () => {
    const { onChange } = draw({ quick: picks(126) })
    await userEvent.click(screen.getByRole('button', { name: /^sms\.excl\.quick\.bought7\s·\s−126/ }))
    const [added] = onChange.mock.calls[0][0] as ExclusionRule[]
    expect(added).toMatchObject({ kind: 'bought', period: { kind: 'last', days: 7 } })
    expect(added.id).not.toBe('q-bought7')
  })

  it('shows a pick that is on as pressed, with its own share, and removes it', async () => {
    const { onChange } = draw({
      rules: [bought({ id: 'mine' })],
      shares: [share(575, 520, 575)],
      reach: { before: 9305, after: 8730 },
      quick: picks(3),
    })
    const chip = screen.getByRole('button', { name: /^sms\.excl\.quick\.bought7\s·\s−575/ })
    expect(chip.getAttribute('aria-pressed')).toBe('true')
    await userEvent.click(chip)
    expect(onChange).toHaveBeenCalledWith([])
  })

  it('stops at three rules, says so, and disables the picks that would add a fourth', () => {
    draw({
      rules: [bought({ id: 'a' }), { id: 's', kind: 'sms', days: 3 }, { id: 'c', kind: 'sms', campaign: 'bf' }],
      quick: picks(5),
    })
    expect(screen.getByRole('button', { name: 'sms.excl.add' }).hasAttribute('disabled')).toBe(true)
    expect(screen.getByText('sms.excl.limit')).toBeTruthy()
    expect(screen.getByRole('button', { name: /^sms\.excl\.quick\.boughtSinceLast/ })
      .hasAttribute('disabled')).toBe(true)
    // The one that is on can still be taken off.
    expect(screen.getByRole('button', { name: /^sms\.excl\.quick\.sms3/ })
      .hasAttribute('disabled')).toBe(false)
  })

  it('adds a rule from the menu and opens it for editing', async () => {
    const { onChange, onEditingChange } = draw()
    await userEvent.click(screen.getByRole('button', { name: 'sms.excl.add' }))
    await userEvent.click(screen.getByRole('button', { name: /^sms\.excl\.menu\.sms/ }))
    const [rule] = onChange.mock.calls[0][0] as ExclusionRule[]
    expect(rule).toMatchObject({ kind: 'sms', days: null })
    expect(onEditingChange).toHaveBeenCalledWith(rule.id)
  })

  it('says at the end that exclusions are counted when the campaign is saved', () => {
    draw({ rules: [bought({ id: 'a' })] })
    expect(screen.getByText('sms.excl.atFreeze')).toBeTruthy()
  })
})
