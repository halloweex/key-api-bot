import type { Meta, StoryObj } from '@storybook/react-vite'
import { FinancialBridge } from './FinancialBridge'
import { financialView } from '../utils/financial'
import { JOURNAL_FAILING, financialFixture, withImports } from '../test/financialFixtures'

// Invented figures (`test/financialFixtures`), never production's.

const VIEW = financialView(financialFixture(), Date.now())
const FAILING = financialView(withImports(financialFixture(), JOURNAL_FAILING), Date.now())
const index = (month: string) => VIEW.months.indexOf(month)

const meta = {
  title: 'Financial/FinancialBridge',
  component: FinancialBridge,
  args: { view: VIEW, index: index('2026-11') },
  decorators: [(Story) => <div style={{ maxWidth: 420 }}><Story /></div>],
} satisfies Meta<typeof FinancialBridge>

export default meta
type Story = StoryObj<typeof meta>

/** A complete month flows down to the remainder, and on past taxes and investments. */
export const CompleteMonth: Story = {}

/** Below zero: the bars cross the zero line and the results turn rose. */
export const BelowZero: Story = { args: { index: index('2026-06') } }

/** No salaries: every figure from zero, and no result. */
export const NoSalaries: Story = { args: { index: index('2026-09') } }

/** The running month, the same way. */
export const RunningMonth: Story = { args: { index: index('2026-12') } }

/** The journal stopped: one amber line for its groups, nothing below the remainder. */
export const JournalStopped: Story = { args: { view: FAILING, index: index('2026-12') } }
