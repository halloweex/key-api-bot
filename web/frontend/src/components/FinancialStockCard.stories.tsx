import type { Meta, StoryObj } from '@storybook/react-vite'
import { FinancialStockCard } from './FinancialStockCard'
import { financialView } from '../utils/financial'
import { STOCK_STALE, financialFixture, withImports } from '../test/financialFixtures'

// Invented figures (`test/financialFixtures`), never production's.

const VIEW = financialView(financialFixture(), Date.now())
const STALE = financialView(withImports(financialFixture(), STOCK_STALE), Date.now())
const index = (month: string) => VIEW.months.indexOf(month)

const meta = {
  title: 'Financial/FinancialStockCard',
  component: FinancialStockCard,
  args: { view: VIEW, index: index('2026-11') },
  decorators: [(Story) => <div style={{ maxWidth: 420 }}><Story /></div>],
} satisfies Meta<typeof FinancialStockCard>

export default meta
type Story = StoryObj<typeof meta>

/** A closed month, with a payment to suppliers from the journal. */
export const ClosedMonth: Story = {}

/** The running month: stock as of the last night it was read. */
export const RunningMonth: Story = { args: { index: index('2026-12') } }

/** The first month of the window: nothing before it to compare with, no
 *  snapshot of what was on hand. */
export const FirstMonth: Story = { args: { index: 0 } }

/** The stock not read since the 17th: the running month says so. */
export const StockStale: Story = { args: { view: STALE, index: index('2026-12') } }
