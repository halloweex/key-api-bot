import type { Meta, StoryObj } from '@storybook/react-vite'
import { useState } from 'react'
import { MonthChips, type MonthChip } from './MonthChips'

const CHIPS: MonthChip[] = [
  { value: '2025-12', label: 'дек 2025' },
  ...['янв', 'фев', 'мар', 'апр', 'май', 'июн', 'июл', 'авг', 'сен', 'окт', 'ноя'].map((label, i) => ({
    value: `2026-${String(i + 1).padStart(2, '0')}`, label,
  })),
  { value: '2026-12', label: 'дек', note: 'по 21' },
]

function Picker({ initial }: { initial: string }) {
  const [value, setValue] = useState(initial)
  return <MonthChips chips={CHIPS} value={value} onChange={setValue} ariaLabel="Месяц" />
}

const meta = {
  title: 'Controls/MonthChips',
  component: MonthChips,
  args: { chips: CHIPS, value: '2026-11', onChange: () => {}, ariaLabel: 'Месяц' },
} satisfies Meta<typeof MonthChips>

export default meta
type Story = StoryObj<typeof meta>

/** The last closed month chosen; the running one carries how far it goes. */
export const Default: Story = { render: () => <Picker initial="2026-11" /> }

/** On a phone the row scrolls and keeps the chosen chip in the middle. */
export const OnAPhone: Story = {
  render: () => <Picker initial="2026-06" />,
  globals: { viewport: { value: 'mobile2', isRotated: false } },
}

/** The month still running, chosen. */
export const RunningMonth: Story = { render: () => <Picker initial="2026-12" /> }
