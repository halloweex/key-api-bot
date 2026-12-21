import type { Meta, StoryObj } from '@storybook/react-vite'
import { FinancialBankCard } from './FinancialBankCard'
import { financialView } from '../utils/financial'
import { BANK_FAILING, financialFixture, withImports } from '../test/financialFixtures'

// Invented figures (`test/financialFixtures`), never production's.

const VIEW = financialView(financialFixture(), Date.now())
const FAILING = financialView(withImports(financialFixture(), BANK_FAILING), Date.now())
const index = (month: string) => VIEW.months.indexOf(month)

const meta = {
  title: 'Financial/FinancialBankCard',
  component: FinancialBankCard,
  args: { view: VIEW, index: index('2026-11') },
  decorators: [(Story) => <div style={{ maxWidth: 420 }}><Story /></div>],
} satisfies Meta<typeof FinancialBankCard>

export default meta
type Story = StoryObj<typeof meta>

/** In, out, the difference, and how much of what went out the journal names.
 *  A tap on the chart reads another month; the page's month stays. */
export const ClosedMonth: Story = {}

/** A month with euros, said apart and never converted. */
export const WithEuros: Story = { args: { index: index('2026-10') } }

/** The running month: its stretch dashed, its point hollow. */
export const RunningMonth: Story = { args: { index: index('2026-12') } }

/** The bank import failing since the 19th: the running month says so … */
export const BankFailing: Story = { args: { view: FAILING, index: index('2026-12') } }

/** … and a month before it keeps its figures, marked in the corner. */
export const BeforeTheFailure: Story = { args: { view: FAILING, index: index('2026-11') } }
