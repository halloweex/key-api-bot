import { describe, expect, it, vi } from 'vitest'
import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { RestockList } from '../RestockList'
import { restockFixture } from '../../test/restockFixtures'
import type { RestockItem } from '../../types/api'

// «Больше не закупаем» on «Дозаказ». A stopped product leaves the tiles, the
// list and the CSV for a fold of its own at the bottom. A row's details stop
// the product or its whole brand, or bring a stopped one back, and only for
// whoever may edit the tab: the section hands the two callbacks to nobody
// else. Texts are their keys here (src/test/setup.ts).

type Props = Parameters<typeof RestockList>[0]

function renderList(props: Partial<Props> = {}) {
  const onExport = vi.fn<(rows: RestockItem[]) => void>()
  render(<RestockList data={restockFixture(true, true)} onExport={onExport} {...props} />)
  return { onExport }
}

const fold = () => screen.getByText('restock.stopped').closest('details') as HTMLElement

async function openRow(name: string) {
  await userEvent.click(screen.getByRole('button', { name }))
}

describe('goods no longer purchased', () => {
  it('keeps them out of the tiles and the list, and lists them in their fold', () => {
    renderList()
    // Two urgent goods are purchased; the stopped urgent one is not counted.
    expect(screen.getByRole('button', { name: /restock\.status\.urgent/ }))
      .toHaveTextContent(/^restock\.status\.urgent2restock\.tile\.money$/)
    for (const name of ['Bamboo Mist Toner 150 ml', 'Bamboo Sleeping Mask 80 ml', 'Retinal Eye Cream 20 ml']) {
      const found = screen.getAllByText(name)
      expect(found).toHaveLength(1)
      expect(fold()).toContainElement(found[0])
    }
    expect(within(fold()).getByText('3')).toBeInTheDocument()
  })

  it('leaves them out of the CSV', async () => {
    const { onExport } = renderList()
    await userEvent.click(screen.getByRole('button', { name: 'restock.csv' }))
    const sent = onExport.mock.calls[0][0].map((i) => i.id)
    expect(sent).not.toContain(13)
    expect(sent).not.toContain(14)
    expect(sent).not.toContain(15)
    expect(sent).toContain(1)
  })

  it('asks what to stop, the product alone or its whole brand, and stops the one picked', async () => {
    const onStop = vi.fn<(item: RestockItem, wholeBrand: boolean) => void>()
    renderList({ onStop, onRestore: vi.fn() })
    await openRow('Snail Repair Essence')
    await userEvent.click(screen.getByRole('button', { name: 'restock.stop.button' }))
    // The click did not fold the row: the question is there.
    expect(screen.getByRole('group', { name: 'restock.stop.ask' })).toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: 'restock.stop.brand' }))
    expect(onStop).toHaveBeenCalledTimes(1)
    const [item, wholeBrand] = onStop.mock.calls[0]
    expect(item.id).toBe(4)
    expect(wholeBrand).toBe(true)
  })

  it('takes the question back on cancel, stopping nothing', async () => {
    const onStop = vi.fn()
    renderList({ onStop, onRestore: vi.fn() })
    await openRow('Snail Repair Essence')
    await userEvent.click(screen.getByRole('button', { name: 'restock.stop.button' }))
    await userEvent.click(screen.getByRole('button', { name: 'common.cancel' }))
    expect(screen.queryByRole('group', { name: 'restock.stop.ask' })).not.toBeInTheDocument()
    expect(onStop).not.toHaveBeenCalled()
  })

  it('says since when a product is stopped, and brings back the mark that covers it', async () => {
    const onRestore = vi.fn<(item: RestockItem) => void>()
    renderList({ onStop: vi.fn(), onRestore })
    await userEvent.click(screen.getByText('restock.stopped'))
    await openRow('Bamboo Mist Toner 150 ml')
    expect(within(fold()).getByText('restock.d.stopped')).toBeInTheDocument()
    expect(within(fold()).getByText('restock.v.stoppedBrand')).toBeInTheDocument()
    await userEvent.click(within(fold()).getByRole('button', { name: 'restock.stop.restoreBrand' }))
    expect(onRestore).toHaveBeenCalledTimes(1)
    expect(onRestore.mock.calls[0][0].stop).toEqual({ id: 2, brand: 'Brand D', since: '2031-03-08' })
  })

  it('offers neither to whoever may not edit the tab', async () => {
    renderList()
    await openRow('Snail Repair Essence')
    expect(screen.queryByRole('button', { name: 'restock.stop.button' })).not.toBeInTheDocument()
    await userEvent.click(screen.getByText('restock.stopped'))
    await openRow('Retinal Eye Cream 20 ml')
    expect(within(fold()).getByText('restock.v.stopped')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /restock\.stop\.restore/ })).not.toBeInTheDocument()
  })

  it('holds its buttons while a mark is being written', async () => {
    renderList({ onStop: vi.fn(), onRestore: vi.fn(), writing: true })
    await openRow('Snail Repair Essence')
    expect(screen.getByRole('button', { name: 'restock.stop.button' })).toBeDisabled()
  })

  it('lists no fold when nothing is stopped', () => {
    render(<RestockList data={restockFixture(true)} onExport={vi.fn()} />)
    expect(screen.queryByText('restock.stopped')).not.toBeInTheDocument()
  })
})
