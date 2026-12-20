import type { Meta, StoryObj } from '@storybook/react-vite'
import { FinancialTrendCard } from './FinancialTrendCard'
import { financialView } from '../utils/financial'
import { financialFixture } from '../test/financialFixtures'
import type { FinancialOverviewResponse } from '../types/api'

// Invented figures (`test/financialFixtures`), never production's.

const VIEW = financialView(financialFixture(), Date.now())
const index = (month: string) => VIEW.months.indexOf(month)

/** Every closed month without salaries: nothing complete to draw. */
function noneComplete(): FinancialOverviewResponse {
  const data = financialFixture()
  return {
    ...data,
    by_month: data.by_month.map((m) => m.partial ? m : {
      ...m, complete: false, incomplete_reason: 'no_salaries', remainder: null, after_taxes: null,
    }),
  }
}

const meta = {
  title: 'Financial/FinancialTrendCard',
  component: FinancialTrendCard,
  args: { view: VIEW, index: index('2026-11') },
  decorators: [(Story) => <div style={{ maxWidth: 420 }}><Story /></div>],
} satisfies Meta<typeof FinancialTrendCard>

export default meta
type Story = StoryObj<typeof meta>

/** Complete months as bars, the others as a dash; June below zero. */
export const Default: Story = {}

/** The page on a month without a remainder: the readout says so. */
export const OnAnIncompleteMonth: Story = { args: { index: index('2026-09') } }

/** No complete month in the window: a line of text, not an empty axis. */
export const NoCompleteMonth: Story = { args: { view: financialView(noneComplete(), Date.now()) } }
