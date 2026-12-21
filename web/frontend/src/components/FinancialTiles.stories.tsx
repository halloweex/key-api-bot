import type { Meta, StoryObj } from '@storybook/react-vite'
import { FinancialTiles } from './FinancialTiles'
import { financialView } from '../utils/financial'
import { JOURNAL_FAILING, financialFixture, withImports } from '../test/financialFixtures'

// Invented figures (`test/financialFixtures`), never production's.

const VIEW = financialView(financialFixture(), Date.now())
const FAILING = financialView(withImports(financialFixture(), JOURNAL_FAILING), Date.now())
const index = (month: string) => VIEW.months.indexOf(month)

const meta = {
  title: 'Financial/FinancialTiles',
  component: FinancialTiles,
  args: { view: VIEW, index: index('2026-11') },
} satisfies Meta<typeof FinancialTiles>

export default meta
type Story = StoryObj<typeof meta>

/** A complete month, each figure beside the month before. */
export const CompleteMonth: Story = {}

/** Two by two on a phone. */
export const OnAPhone: Story = { globals: { viewport: { value: 'mobile2', isRotated: false } } }

/** The running month: how far it goes, no comparison, no remainder. */
export const RunningMonth: Story = { args: { index: index('2026-12') } }

/** No salaries in the journal: expenses «неполные», no remainder. */
export const NoSalaries: Story = { args: { index: index('2026-09') } }

/** Set beside a month without salaries: its journal figure says so. */
export const BesideAnIncompleteMonth: Story = { args: { index: index('2026-10') } }

/** A month that ended below zero. */
export const BelowZero: Story = { args: { index: index('2026-06') } }

/** The journal stopped on the 18th: what it feeds says so, never ₴0. */
export const JournalStopped: Story = { args: { view: FAILING, index: index('2026-12') } }
