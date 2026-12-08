import { useState } from 'react'
import type { Meta, StoryObj } from '@storybook/react-vite'
import { SmsExclusions, type QuickExclusion } from './SmsExclusions'
import type { SentCampaignOption } from './SmsExclusionEditor'
import type { PickOption } from './MultiPick'
import {
  quickExclusion, type BoughtExclusion, type ExclusionRule,
} from '../utils/smsConditions'
import type { SmsExclusionShare } from '../types/api'

/**
 * «Кроме тех, кто…» — who is taken out of the audience the groups built, as
 * the owner approved it on 2026-11-30.
 *
 * Each exclusion is one sentence, a rule: a phone number matching any rule
 * gets no SMS, in neither the target arm nor the control. Under each rule the
 * dates a relative period means today, and what it removes from this
 * audience, from the latest preview. Under the block, three quick picks, each
 * with what it would remove on top of the rules already set.
 *
 * The numbers are the morning of 2026-11-30 on production: the Black Friday
 * audience, 9 305 numbers after one SMS per phone, less the ones who bought
 * since 26 November. `today` is pinned so the dates do not move.
 *
 * A follow-up has no block at all — its people are the first campaign's, and
 * whoever bought since is left out on its own. That state is the wizard's:
 * see `SMS/SmsCampaignWizard` → «Follow-up has no exclusions».
 */

const TODAY = '2026-11-30'

const BRANDS: PickOption[] = ['Anua', 'COSRX', 'Medicube', 'Round Lab']
  .map((name) => ({ value: name, label: name }))
const CATEGORIES: PickOption[] = [
  { value: '1', label: 'Догляд за обличчям' },
  { value: '4', label: 'Маски' },
]

const CAMPAIGNS: SentCampaignOption[] = [
  { campaign: 'black-friday-2026-11-29-push', sentAt: '2026-11-29T10:00:00Z', recipients: 8_178 },
  { campaign: 'black-friday-2026-11-26', sentAt: '2026-11-26T09:00:00Z', recipients: 8_403 },
]

const bought = (over: Partial<BoughtExclusion>): BoughtExclusion => ({
  id: 'b', kind: 'bought', period: { kind: 'last', days: 7 },
  brands: [], categoryIds: [], promocode: '', sourceIds: [], ...over,
})

const SINCE_BF = bought({ id: 'since', period: { kind: 'range', from: '2026-11-26', to: '' } })
const LAST_7 = bought({ id: 'last7' })
const SMS_3: ExclusionRule = { id: 'sms3', kind: 'sms', days: 3 }

/** The quick picks with what each would remove on top of the rules set. */
function picks(counts: Partial<Record<'bought7' | 'boughtSinceLast' | 'sms3', number | 'loading'>>): QuickExclusion[] {
  return (['bought7', 'boughtSinceLast', 'sms3'] as const).map((key) => ({
    key,
    rule: quickExclusion(key, '2026-11-26')!,
    count: counts[key],
  }))
}

function Live({
  initial, shares, reach, counting = false, quick = picks({}), phone = false, editing = null,
}: {
  initial: ExclusionRule[]
  shares?: SmsExclusionShare[]
  reach?: { before: number; after: number }
  counting?: boolean
  quick?: QuickExclusion[]
  phone?: boolean
  editing?: string | null
}) {
  const [rules, setRules] = useState(initial)
  const [editingId, setEditingId] = useState<string | null>(editing)
  return (
    <SmsExclusions
      rules={rules}
      onChange={setRules}
      shares={shares}
      reach={reach}
      counting={counting}
      quick={quick}
      campaigns={CAMPAIGNS}
      editingId={editingId}
      onEditingChange={setEditingId}
      phone={phone}
      brandOptions={BRANDS}
      categoryOptions={CATEGORIES}
      categoryName={(id) => CATEGORIES.find((o) => o.value === String(id))?.label}
      today={TODAY}
    />
  )
}

const meta = {
  title: 'SMS/SmsExclusions',
  component: SmsExclusions,
  parameters: { layout: 'padded' },
  // Required props; every story renders through `Live`, which holds the rules.
  args: {
    rules: [],
    onChange: () => {},
    counting: false,
    quick: [],
    campaigns: [],
    editingId: null,
    onEditingChange: () => {},
    phone: false,
    brandOptions: [],
    categoryOptions: [],
  },
} satisfies Meta<typeof SmsExclusions>

export default meta
type Story = StoryObj<typeof meta>

/**
 * Nothing excluded yet: «+ Исключить» and the three quick picks, each with
 * what it would remove from this audience — asked of the server once the row
 * is on screen, one at a time.
 */
export const NoneSet: Story = {
  render: () => <Live initial={[]} quick={picks({ bought7: 575, boughtSinceLast: 449, sms3: 8_405 })} />,
}

/**
 * One rule, the one the owner asked for: bought since the last campaign. It
 * removes 449 of the 9 305 numbers, 405 of which would have got the SMS —
 * the other 44 were in the control. The «after the last campaign» pick is on.
 */
export const OneRuleWithCounts: Story = {
  render: () => (
    <Live
      initial={[SINCE_BF]}
      shares={[{ rule: 1, matched: 539, removed: 449, removedTarget: 405, onlyHere: 449 }]}
      reach={{ before: 9_305, after: 8_856 }}
      quick={picks({ bought7: 126, sms3: 7_956 })}
    />
  ),
}

/**
 * Two rules that remove some of the same numbers: the last seven days
 * contain the days since 26 November, so of the 575 the first removes only
 * 126 are its own. The quick picks say what each would add on top of both.
 */
export const OverlapWithOnlyHere: Story = {
  render: () => (
    <Live
      initial={[LAST_7, SINCE_BF]}
      shares={[
        { rule: 1, matched: 690, removed: 575, removedTarget: 520, onlyHere: 126 },
        { rule: 2, matched: 539, removed: 449, removedTarget: 405, onlyHere: 0 },
      ]}
      reach={{ before: 9_305, after: 8_730 }}
      quick={picks({ sms3: 7_850 })}
    />
  ),
}

/** A rule that matches people, but none of this audience: said plainly, not as a warning. */
export const ZeroRemoved: Story = {
  render: () => (
    <Live
      initial={[bought({ id: 'brand', brands: ['Round Lab'], period: { kind: 'last', days: 30 } })]}
      shares={[{ rule: 1, matched: 41, removed: 0, removedTarget: 0, onlyHere: 0 }]}
      reach={{ before: 9_305, after: 9_305 }}
      quick={picks({ bought7: 575, boughtSinceLast: 449, sms3: 8_405 })}
    />
  ),
}

/**
 * «Got an SMS in the last 3 days» after yesterday's push: 900 numbers left of
 * 9 305, control included. The block says how few are left and which rule
 * does it — one tap on that pick is most of the campaign.
 */
export const RemovesAlmostAll: Story = {
  render: () => (
    <Live
      initial={[SINCE_BF, SMS_3]}
      shares={[
        { rule: 1, matched: 539, removed: 449, removedTarget: 405, onlyHere: 449 },
        { rule: 2, matched: 8_178, removed: 7_956, removedTarget: 7_160, onlyHere: 7_956 },
      ]}
      reach={{ before: 9_305, after: 900 }}
      quick={picks({ bought7: 120 })}
    />
  ),
}

/** The exclusions take every number: nobody to send to, and the rule that removes most is named. */
export const RemovesEveryone: Story = {
  render: () => (
    <Live
      initial={[{ id: 'sms30', kind: 'sms', days: 30 }]}
      shares={[{ rule: 1, matched: 9_480, removed: 9_305, removedTarget: 8_450, onlyHere: 9_305 }]}
      reach={{ before: 9_305, after: 0 }}
    />
  ),
}

/**
 * Two rules not filled in: «bought» whose number of days is still to be
 * typed, and «bought anything, ever», which would take every buyer. Neither
 * is in the count, both are marked, and the wizard holds the step.
 */
export const Unfinished: Story = {
  render: () => (
    <Live
      initial={[
        bought({ id: 'open', period: { kind: 'last', days: null } }),
        bought({ id: 'all', period: { kind: 'all' } }),
      ]}
      shares={[]}
      reach={{ before: 9_305, after: 9_305 }}
    />
  ),
}

/** Three rules, the most there may be: «+ Исключить» is disabled and says why, and so are the picks not on. */
export const LimitReached: Story = {
  render: () => (
    <Live
      initial={[SINCE_BF, SMS_3, { id: 'camp', kind: 'sms', campaign: 'black-friday-2026-11-26' }]}
      shares={[
        { rule: 1, matched: 539, removed: 449, removedTarget: 405, onlyHere: 312 },
        { rule: 2, matched: 8_178, removed: 7_956, removedTarget: 7_160, onlyHere: 410 },
        { rule: 3, matched: 8_403, removed: 7_640, removedTarget: 6_880, onlyHere: 96 },
      ]}
      reach={{ before: 9_305, after: 702 }}
    />
  ),
}

/** A preview of this audience on its way: every rule says it is being counted, the picks «…». */
export const Loading: Story = {
  render: () => (
    <Live
      initial={[SINCE_BF]}
      counting
      quick={picks({ bought7: 'loading', sms3: 'loading' })}
    />
  ),
}

/** A rule open for editing on desktop: its inputs under its sentence, «Готово» at the end. */
export const EditingOnDesktop: Story = {
  render: () => (
    <Live
      initial={[bought({ id: 'edit', brands: ['Anua'], period: { kind: 'range', from: '2026-11-26', to: '2026-11-30' } })]}
      shares={[{ rule: 1, matched: 88, removed: 61, removedTarget: 55, onlyHere: 61 }]}
      reach={{ before: 9_305, after: 9_244 }}
      editing="edit"
    />
  ),
}

/** «Got an SMS in campaign …», picked from the sent campaigns, open for editing. */
export const SmsInACampaign: Story = {
  render: () => (
    <Live
      initial={[{ id: 'camp', kind: 'sms', campaign: 'black-friday-2026-11-29-push' }]}
      shares={[{ rule: 1, matched: 8_178, removed: 7_901, removedTarget: 7_110, onlyHere: 7_901 }]}
      reach={{ before: 9_305, after: 1_404 }}
      editing="camp"
    />
  ),
}

/**
 * A phone: «+ Исключить» opens a bottom sheet with the two kinds, and a rule
 * is edited in a sheet of its own that counts when it closes — tap a blank.
 */
export const OnAPhone: Story = {
  globals: { viewport: { value: 'mobile2', isRotated: false } },
  render: () => (
    <Live
      initial={[SINCE_BF]}
      shares={[{ rule: 1, matched: 539, removed: 449, removedTarget: 405, onlyHere: 449 }]}
      reach={{ before: 9_305, after: 8_856 }}
      quick={picks({ bought7: 126, sms3: 7_956 })}
      phone
    />
  ),
}
