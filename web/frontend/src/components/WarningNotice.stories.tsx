import type { Meta, StoryObj } from '@storybook/react-vite'
import { CircleAlert, TriangleAlert } from 'lucide-react'
import { WarningNotice } from './WarningNotice'

const meta = {
  title: 'Feedback/WarningNotice',
  component: WarningNotice,
  args: { icon: TriangleAlert, text: 'Журнал неполный: нет зарплат' },
} satisfies Meta<typeof WarningNotice>

export default meta
type Story = StoryObj<typeof meta>

/** Over a page's figures: why they read differently this month. */
export const AboutTheMonth: Story = {}

/** In place of a block's figures, when the import feeding them stopped. */
export const NoData: Story = { args: { icon: CircleAlert, text: 'нет данных с 18.12' } }

/** The running month: said every day of it, so short. */
export const MonthRunning: Story = { args: { text: 'Месяц идёт · журнал по 17.12' } }
