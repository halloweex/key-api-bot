import { useState } from 'react'
import type { Meta, StoryObj } from '@storybook/react-vite'
import { FilterChip } from './FilterChip'
import { Wrapper } from './Wrapper'

const meta = {
  title: 'Forms/FilterChip',
  component: FilterChip,
} satisfies Meta<typeof FilterChip>

export default meta
type Story = StoryObj<typeof meta>

function ChipRow({ tone }: { tone?: Parameters<typeof FilterChip>[0]['tone'] }) {
  const [active, setActive] = useState('week')
  const options = ['today', 'week', 'month']
  return (
    <Wrapper dir="row" gap="sm">
      {options.map((o) => (
        <FilterChip key={o} active={active === o} onClick={() => setActive(o)} tone={tone}>
          {o}
        </FilterChip>
      ))}
    </Wrapper>
  )
}

export const Purple: Story = {
  args: { active: true, onClick: () => {}, children: 'chip' },
  render: () => <ChipRow tone="purple" />,
}

export const Slate: Story = {
  args: { active: true, onClick: () => {}, children: 'chip' },
  render: () => <ChipRow tone="slate" />,
}

export const Blue: Story = {
  args: { active: true, onClick: () => {}, children: 'chip' },
  render: () => <ChipRow tone="blue" />,
}

/** The SMS audience's exclusion block («Кроме тех, кто…»): a chip there takes people out. */
export const Rose: Story = {
  args: { active: true, onClick: () => {}, children: 'chip' },
  render: () => <ChipRow tone="rose" />,
}

export const Disabled: Story = {
  args: { active: false, onClick: () => {}, children: 'unavailable', disabled: true },
}

function Toggle() {
  const [on, setOn] = useState(false)
  return (
    <FilterChip active={on} onClick={() => setOn(!on)} tone="blue" size="touch">
      Постоянные и новые
    </FilterChip>
  )
}

/** A toggle in a chart's header (the revenue chart's «Постоянные и новые»):
 *  the `sm` chip, in a 44px target on a phone, which the row it sits in does
 *  not grow by. */
export const Touch: Story = {
  args: { active: false, onClick: () => {}, children: 'chip', size: 'touch' },
  render: () => <Toggle />,
}

/** The same on a phone. */
export const TouchOnAPhone: Story = {
  ...Touch,
  globals: { viewport: { value: 'mobile2', isRotated: false } },
}
