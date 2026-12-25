import type { Meta, StoryObj } from '@storybook/react-vite'
import { RetentionLegend, RetentionMatrix } from './RetentionMatrix'
import { COHORT_RETENTION } from '../test/cohortFixtures'

// Invented cohorts (`test/cohortFixtures`). Each row ends with the month still
// running, in a dashed box: its figure is so far, the average row leaves it out
// and it is neither the best nor the worst of its column.
const meta = {
  title: 'Cohorts/RetentionMatrix',
  component: RetentionMatrix,
  args: {
    cohorts: COHORT_RETENTION.cohorts,
    retentionMonths: COHORT_RETENTION.retentionMonths,
    type: 'customer',
    average: COHORT_RETENTION.summary.avgCustomerRetention,
  },
} satisfies Meta<typeof RetentionMatrix>

export default meta
type Story = StoryObj<typeof meta>

export const Customers: Story = {
  render: (args) => (
    <>
      <RetentionMatrix {...args} />
      <RetentionLegend />
    </>
  ),
}

export const Revenue: Story = {
  args: { type: 'revenue', average: COHORT_RETENTION.summary.avgRevenueRetention },
}
