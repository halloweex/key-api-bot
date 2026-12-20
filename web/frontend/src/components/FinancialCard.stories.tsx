import type { Meta, StoryObj } from '@storybook/react-vite'
import { FinancialCard } from './FinancialCard'

const meta = {
  title: 'Financial/FinancialCard',
  component: FinancialCard,
  args: {
    title: 'Склад',
    children: <p className="text-sm text-slate-600">Пары «подпись → число».</p>,
  },
  decorators: [(Story) => <div style={{ maxWidth: 420 }}><Story /></div>],
} satisfies Meta<typeof FinancialCard>

export default meta
type Story = StoryObj<typeof meta>

/** A closed month of a healthy import: nothing in the corner. */
export const Plain: Story = {}

/** The running month: how far the data goes. */
export const RunningMonth: Story = { args: { aside: { text: 'по 20.12', warn: false } } }

/** The import stopped after this month: the month keeps its figures, marked. */
export const ImportStopped: Story = { args: { aside: { text: 'данные по 17.12', warn: true } } }
