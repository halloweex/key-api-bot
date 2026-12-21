import type { Meta, StoryObj } from '@storybook/react-vite'
import { MonthTable, type MonthTableRow } from './MonthTable'

const ROWS: MonthTableRow[] = [
  { key: '2025-12', label: 'дек 2025', cells: [{ text: '₴1,31 млн' }, { text: '₴536 тыс.' }, { text: '₴119 тыс.' }] },
  { key: '2026-08', label: 'авг', cells: [{ text: '₴1,33 млн' }, { text: '₴482 тыс.', tone: 'warn' }, { text: 'неполный', tone: 'warn' }] },
  { key: '2026-11', label: 'ноя', current: true, cells: [{ text: '₴1,54 млн' }, { text: '₴620 тыс.' }, { text: '₴144 тыс.' }] },
  { key: '2026-12', label: 'дек · по 21', cells: [{ text: '₴812 тыс.' }, { text: '₴269 тыс.', tone: 'warn' }, { text: 'месяц идёт', tone: 'warn' }] },
]

const meta = {
  title: 'Data display/MonthTable',
  component: MonthTable,
  args: { monthHeader: 'Месяц', columns: ['Выручка', 'Расходы', 'Остаток'], rows: ROWS },
  decorators: [(Story) => <div style={{ maxWidth: 360 }}><Story /></div>],
} satisfies Meta<typeof MonthTable>

export default meta
type Story = StoryObj<typeof meta>

/** Figures per month, the month on screen in bold, caveats in amber. */
export const Default: Story = {}

/** The narrowest phone: three figure columns still fit. */
export const Narrow: Story = {
  decorators: [(Story) => <div style={{ width: 288 }}><Story /></div>],
}
