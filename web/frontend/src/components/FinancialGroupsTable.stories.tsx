import type { Meta, StoryObj } from '@storybook/react-vite'
import { FinancialGroupsTable } from './FinancialGroupsTable'
import { financialView } from '../utils/financial'
import { JOURNAL_FAILING, financialFixture, withImports } from '../test/financialFixtures'

// Invented figures and type names (`test/financialFixtures`), never production's.

const VIEW = financialView(financialFixture(), Date.now())
const FAILING = financialView(withImports(financialFixture(), JOURNAL_FAILING), Date.now())
const index = (month: string) => VIEW.months.indexOf(month)

const meta = {
  title: 'Financial/FinancialGroupsTable',
  component: FinancialGroupsTable,
  args: { view: VIEW, index: index('2026-11') },
  decorators: [(Story) => <div style={{ maxWidth: 420 }}><Story /></div>],
} satisfies Meta<typeof FinancialGroupsTable>

export default meta
type Story = StoryObj<typeof meta>

/** Closed groups and the amber rows under them; a tap opens a group. Two team
 *  types were hidden the month before, so they are «ещё 2 статьи». */
export const CompleteMonth: Story = {}

/** The month without salaries: the salary type is an amber row, and the
 *  single-type group turns amber itself. */
export const NoSalaries: Story = { args: { index: index('2026-09') } }

/** Set beside a month that was incomplete: its column says so. */
export const BesideAnIncompleteMonth: Story = { args: { index: index('2026-10') } }

/** The running month: one column, nothing compared. */
export const RunningMonth: Story = { args: { index: index('2026-12') } }

/** The journal stopped: the block says since when, not ₴0. */
export const JournalStopped: Story = { args: { view: FAILING, index: index('2026-12') } }

/** A month the stop does not reach keeps its figures, marked in the corner. */
export const BeforeTheStop: Story = { args: { view: FAILING, index: index('2026-11') } }
