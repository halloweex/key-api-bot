import type { Meta, StoryObj } from '@storybook/react-vite'
import { FinancialHow } from './FinancialHow'
import { financialView } from '../utils/financial'
import { financialFixture } from '../test/financialFixtures'

// Invented type names (`test/financialFixtures`), never production's.

const meta = {
  title: 'Financial/FinancialHow',
  component: FinancialHow,
  args: { view: financialView(financialFixture(), Date.now()) },
  decorators: [(Story) => <div style={{ maxWidth: 420 }}><Story /></div>],
} satisfies Meta<typeof FinancialHow>

export default meta
type Story = StoryObj<typeof meta>

/** Folded until asked; open it to read a line a rule, and which types make each group. */
export const Default: Story = {}
