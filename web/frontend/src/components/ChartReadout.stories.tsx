import type { Meta, StoryObj } from '@storybook/react-vite'
import { ChartReadout } from './ChartReadout'
import { FINANCE_COLORS } from '../utils/colors'

const meta = {
  title: 'Charts/ChartReadout',
  component: ChartReadout,
  args: {
    title: 'ноя',
    items: [
      { key: 'in', label: 'пришло', value: '₴1,24 млн', swatch: FINANCE_COLORS.inflow },
      { key: 'out', label: 'ушло', value: '₴1,15 млн', swatch: FINANCE_COLORS.outflow },
    ],
  },
} satisfies Meta<typeof ChartReadout>

export default meta
type Story = StoryObj<typeof meta>

/** Two series, each after its own colour. */
export const TwoSeries: Story = {}

/** One figure. */
export const OneFigure: Story = {
  args: { title: 'окт', items: [{ key: 'r', label: 'остаток', value: '₴163 тыс.' }] },
}

/** No figure to say: the sentence alone. */
export const NoFigure: Story = {
  args: { title: 'сен', items: [{ key: 'r', label: 'остаток не считаем' }] },
}
