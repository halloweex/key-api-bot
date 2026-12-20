import type { Meta, StoryObj } from '@storybook/react-vite'
import { KeyValueRow } from './KeyValueRow'
import { FINANCE_COLORS } from '../utils/colors'

const meta = {
  title: 'Data display/KeyValueRow',
  component: KeyValueRow,
  args: { label: 'Пришло товара', value: '₴810 тыс.' },
  decorators: [(Story) => <div style={{ maxWidth: 360 }}><Story /></div>],
} satisfies Meta<typeof KeyValueRow>

export default meta
type Story = StoryObj<typeof meta>

/** A block of them: the first without a rule, each figure beside the month before. */
export const Block: Story = {
  render: () => (
    <div>
      <KeyValueRow label="Пришло товара" hint="оценка 82 %" value="₴810 тыс." note="окт ₴740 тыс." divider={false} />
      <KeyValueRow label="Продано по себестоимости" value="₴772 тыс." note="окт ₴709 тыс." />
      <KeyValueRow label="Списано" value="₴30 тыс." note="окт ₴27 тыс." />
    </div>
  ),
}

/** Parts of the row above, each with the colour its bar has. */
export const Parts: Story = {
  render: () => (
    <div>
      <KeyValueRow label="Ушло" value="₴1,15 млн" note="окт ₴1,10 млн" divider={false} />
      <KeyValueRow label="в журнале" value="₴310 тыс. · 27 %" level="sub" swatch={FINANCE_COLORS.outflow} />
      <KeyValueRow label="не в журнале" value="₴840 тыс." level="sub" swatch={FINANCE_COLORS.unlinked} />
    </div>
  ),
}

/** A figure nobody can state, said in its place. */
export const Unknown: Story = { args: { label: 'Списано', value: 'нет данных с 17.12', tone: 'warn' } }
