import type { Meta, StoryObj } from '@storybook/react-vite'
import { AtRiskTable } from './AtRiskTable'
import { AT_RISK } from '../test/cohortFixtures'

// Two groups that never overlap, each with its own customers, share and money.
const meta = {
  title: 'Cohorts/AtRiskTable',
  component: AtRiskTable,
  args: { data: AT_RISK },
} satisfies Meta<typeof AtRiskTable>

export default meta
type Story = StoryObj<typeof meta>

export const Default: Story = {}

/** The banner of a base where two customers in five are at risk. */
export const ManyAtRisk: Story = {
  args: { data: { ...AT_RISK, summary: { ...AT_RISK.summary, overallAtRiskPct: 41.5 } } },
}
