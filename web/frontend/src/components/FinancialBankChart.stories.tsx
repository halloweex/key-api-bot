import type { Meta, StoryObj } from '@storybook/react-vite'
import { FinancialBankChart } from './FinancialBankChart'
import { financialView } from '../utils/financial'
import { BANK_FAILING, financialFixture, withImports } from '../test/financialFixtures'

// Invented figures (`test/financialFixtures`), never production's.

const VIEW = financialView(financialFixture(), Date.now())
const index = (month: string) => VIEW.months.indexOf(month)

const meta = {
  title: 'Financial/FinancialBankChart',
  component: FinancialBankChart,
  args: { view: VIEW, index: index('2026-11') },
  decorators: [(Story) => <div style={{ maxWidth: 420 }}><Story /></div>],
} satisfies Meta<typeof FinancialBankChart>

export default meta
type Story = StoryObj<typeof meta>

/** Thirteen months in and out; hover or tap to read one. */
export const Default: Story = {}

/** On a phone: the axis names every third month and the one selected. */
export const OnAPhone: Story = { globals: { viewport: { value: 'mobile2', isRotated: false } } }

/** Without a running month's points where the import stopped. */
export const ImportStopped: Story = {
  args: { view: financialView(withImports(financialFixture(), BANK_FAILING), Date.now()), index: index('2026-11') },
}
