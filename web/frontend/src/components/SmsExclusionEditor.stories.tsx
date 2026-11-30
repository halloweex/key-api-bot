import { useState } from 'react'
import type { Meta, StoryObj } from '@storybook/react-vite'
import { useTranslation } from 'react-i18next'
import { SmsExclusionEditor, type SentCampaignOption } from './SmsExclusionEditor'
import { Wrapper } from './Wrapper'
import type { PickOption } from './MultiPick'
import { exclusionProblem, type ExclusionRule } from '../utils/smsConditions'
import { exclusionNamed } from '../utils/smsConditionText'

/**
 * The inputs of one exclusion rule — what the blanks of its sentence are made
 * of — the same under the sentence on desktop and in a bottom sheet on a
 * phone. Each story prints the sentence the card would show and whether the
 * rule is counted yet, because the editor and the sentence move together.
 *
 * «Купил(а)» takes a period and, if it matters, what and where — all of one
 * purchase. «Получил(а) SMS» takes the last N days or one sent campaign.
 * `today` is pinned so the dates under a number do not move.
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

function Live({ initial, campaigns = CAMPAIGNS }: { initial: ExclusionRule; campaigns?: SentCampaignOption[] }) {
  const { t } = useTranslation()
  const [rule, setRule] = useState(initial)
  const categoryName = (id: number) => CATEGORIES.find((o) => o.value === String(id))?.label
  const problem = exclusionProblem(rule)
  return (
    <Wrapper dir="column" gap="md">
      <SmsExclusionEditor
        rule={rule}
        onChange={setRule}
        brandOptions={BRANDS}
        categoryOptions={CATEGORIES}
        campaigns={campaigns}
        today={TODAY}
      />
      <p className="text-xs text-slate-500">
        {exclusionNamed(rule, t, { categoryName })}
        {problem ? ` — ${t(`sms.excl.problem.${problem}`)}` : ''}
      </p>
    </Wrapper>
  )
}

const meta = {
  title: 'SMS/SmsExclusionEditor',
  component: SmsExclusionEditor,
  parameters: { layout: 'padded' },
  // Required props; every story renders through `Live`.
  args: {
    rule: { id: 'x', kind: 'sms', days: 3 },
    onChange: () => {},
    brandOptions: [],
    categoryOptions: [],
    campaigns: [],
  },
} satisfies Meta<typeof SmsExclusionEditor>

export default meta
type Story = StoryObj<typeof meta>

/** A fresh «Купил(а)»: the number of days still to choose, the quick picks days rather than months. */
export const BoughtNew: Story = {
  render: () => (
    <Live initial={{
      id: 'b', kind: 'bought', period: { kind: 'last', days: null },
      brands: [], categoryIds: [], promocode: '', sourceIds: [],
    }} />
  ),
}

/** A brand, between two dates, in the offline store: all of one purchase. */
export const BoughtBrandBetweenDates: Story = {
  render: () => (
    <Live initial={{
      id: 'b', kind: 'bought', period: { kind: 'range', from: '2026-11-26', to: '2026-11-30' },
      brands: ['Anua'], categoryIds: [], promocode: '', sourceIds: [7],
    }} />
  ),
}

/** «Bought anything, ever»: every buyer here has, so it is held as the empty exclusion. */
export const BoughtAnythingEver: Story = {
  render: () => (
    <Live initial={{
      id: 'b', kind: 'bought', period: { kind: 'all' },
      brands: [], categoryIds: [], promocode: '', sourceIds: [],
    }} />
  ),
}

/** «Получил(а) SMS за последние 3 дня», with the dates those three days are. */
export const SmsLastDays: Story = {
  render: () => <Live initial={{ id: 's', kind: 'sms', days: 3 }} />,
}

/** «Получил(а) SMS в кампании …», picked from the sent campaigns. */
export const SmsInACampaign: Story = {
  render: () => <Live initial={{ id: 's', kind: 'sms', campaign: 'black-friday-2026-11-26' }} />,
}

/** No campaign has gone out yet: nothing to pick, and it says so. */
export const SmsNoCampaignSent: Story = {
  render: () => <Live initial={{ id: 's', kind: 'sms', campaign: '' }} campaigns={[]} />,
}
