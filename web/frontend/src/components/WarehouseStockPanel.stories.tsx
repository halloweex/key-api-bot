import type { Meta, StoryObj } from '@storybook/react-vite'
import { WarehouseStockPanel } from './WarehouseStockPanel'
import { WAREHOUSE_STOCKS } from '../test/warehouseFixtures'

// Illustrative goods and figures (test/warehouseFixtures.ts), not production's.

const meta = {
  title: 'Inventory/WarehouseStockPanel',
  component: WarehouseStockPanel,
  args: { data: WAREHOUSE_STOCKS },
} satisfies Meta<typeof WarehouseStockPanel>

export default meta
type Story = StoryObj<typeof meta>

export const Default: Story = {}

/** The hourly sync has not answered for over three hours. */
export const Stale: Story = { args: { data: { ...WAREHOUSE_STOCKS, stale: true } } }

/** Nothing to move and nothing the website lacks. */
export const NothingToDo: Story = { args: { data: { ...WAREHOUSE_STOCKS, onlineOut: [], toStore: [] } } }

export const Phone: Story = { globals: { viewport: { value: 'mobile2', isRotated: false } } }
