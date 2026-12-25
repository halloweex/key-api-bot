import type { Meta, StoryObj } from '@storybook/react-vite'
import { RetentionInsights } from './RetentionInsights'
import { COHORT_RETENTION } from '../test/cohortFixtures'
import type { CohortInsights } from '../types/api'

const meta = {
  title: 'Cohorts/RetentionInsights',
  component: RetentionInsights,
  args: { insights: COHORT_RETENTION.insights, type: 'customer' },
} satisfies Meta<typeof RetentionInsights>

export default meta
type Story = StoryObj<typeof meta>

const decay = (over: Partial<NonNullable<CohortInsights['decayAnalysis']>>): CohortInsights => ({
  ...COHORT_RETENTION.insights,
  decayAnalysis: { ...COHORT_RETENTION.insights.decayAnalysis!, ...over },
})

/** Not halved by the last month, and falling gently from M3 on. */
export const GentleFall: Story = {}

/** Halved by M2; no gentle fall to speak of. */
export const Halved: Story = {
  args: { insights: decay({ halfLifeMonth: 2, stabilizationMonth: null, stabilizationRetention: null }) },
}

/** Cohorts too young for an M3 that is over. */
export const Young: Story = {
  args: {
    insights: decay({
      stabilizationMonth: 2, stabilizationRetention: 19.4, terminalMonth: 2, terminalRetention: 19.4, m1ToM3Drop: null,
    }),
  },
}
