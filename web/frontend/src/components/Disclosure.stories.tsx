import type { Meta, StoryObj } from '@storybook/react-vite'
import { Disclosure } from './Disclosure'

const meta = {
  title: 'Controls/Disclosure',
  component: Disclosure,
  args: {
    label: 'Таблица',
    children: <p className="text-sm text-slate-600">Цифры за каждый месяц.</p>,
  },
  decorators: [(Story) => <div style={{ maxWidth: 360 }}><Story /></div>],
} satisfies Meta<typeof Disclosure>

export default meta
type Story = StoryObj<typeof meta>

/** Closed until asked; the button opens it in place and says so. */
export const Default: Story = {}
