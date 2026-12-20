import type { Meta, StoryObj } from '@storybook/react-vite'
import { FinancialTrendChart } from './FinancialTrendChart'
import { financialView } from '../utils/financial'
import { financialFixture } from '../test/financialFixtures'

// Invented figures (`test/financialFixtures`), never production's.

const VIEW = financialView(financialFixture(), Date.now())

const meta = {
  title: 'Financial/FinancialTrendChart',
  component: FinancialTrendChart,
  args: { view: VIEW, index: VIEW.months.indexOf('2026-11') },
  decorators: [(Story) => <div style={{ maxWidth: 420 }}><Story /></div>],
} satisfies Meta<typeof FinancialTrendChart>

export default meta
type Story = StoryObj<typeof meta>

/** Hover or tap a column to read it; the selected month keeps its band. */
export const Default: Story = {}

/** On a phone. */
export const OnAPhone: Story = { globals: { viewport: { value: 'mobile2', isRotated: false } } }
