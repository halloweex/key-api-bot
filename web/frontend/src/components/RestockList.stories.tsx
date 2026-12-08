import type { Meta, StoryObj } from '@storybook/react-vite'
import { RestockList } from './RestockList'
import { RESTOCK_MATRIX, restockFixture } from '../test/restockFixtures'

// Illustrative products and figures (test/restockFixtures.ts), not
// production's: one of every kind the section has to say.

const meta = {
  title: 'Inventory/RestockList',
  component: RestockList,
  args: {
    data: restockFixture(true),
    onExport: () => {},
  },
} satisfies Meta<typeof RestockList>

export default meta
type Story = StoryObj<typeof meta>

/** An admin: profit and margin beside the revenue, the list by profit. */
export const Admin: Story = {}

/** Anybody else with the tab: no profit, no margin, the list by revenue. */
export const Staff: Story = { args: { data: restockFixture(false) } }

/** With the assortment matrix: its chips above the tiles, every member
 *  listed, the rule's own figures in a row's details. */
export const WithMatrix: Story = { args: { matrix: RESTOCK_MATRIX } }

/** A phone: two lines a product, sorted by a select, details under the row. */
export const Phone: Story = { globals: { viewport: { value: 'mobile2', isRotated: false } } }

/** A phone, with the matrix. */
export const PhoneWithMatrix: Story = {
  args: { matrix: RESTOCK_MATRIX },
  globals: { viewport: { value: 'mobile2', isRotated: false } },
}

/** Goods no longer purchased, for whoever may edit the tab: out of the tiles,
 *  the order and the CSV, in a fold of their own at the bottom. A row's
 *  details stop the product or its whole brand, or bring a stopped one back. */
export const WithStops: Story = {
  args: { data: restockFixture(true, true), matrix: RESTOCK_MATRIX, onStop: () => {}, onRestore: () => {} },
}

/** The same for a reader who may not edit: the fold, no buttons. */
export const WithStopsReadOnly: Story = { args: { data: restockFixture(false, true) } }

/** A phone, with goods no longer purchased. */
export const PhoneWithStops: Story = {
  args: { data: restockFixture(true, true), onStop: () => {}, onRestore: () => {} },
  globals: { viewport: { value: 'mobile2', isRotated: false } },
}
