/**
 * The /inventory tab's sections, each a path of its own, as /traffic's
 * (`utils/trafficTabs`).
 *
 * «Дозаказ» answers what to order now, and the tab opens on it; «Обзор» is
 * everything the tab held before, unchanged. The owner's decision of
 * 2026-12-07: two sections, links under the header, each a path.
 */

export type InventoryTab = 'restock' | 'overview'

export const INVENTORY_TABS: ReadonlyArray<{ tab: InventoryTab; path: string }> = [
  { tab: 'restock', path: '/inventory' },
  { tab: 'overview', path: '/inventory/overview' },
]

/** The section a path opens — `/v2/…` and a trailing slash included — or null
 *  when the path is not one of them. */
export function inventoryTabFor(path: string): InventoryTab | null {
  const bare = path.startsWith('/v2/') ? path.slice(3) : path
  const trimmed = bare.length > 1 ? bare.replace(/\/+$/, '') : bare
  return INVENTORY_TABS.find((t) => t.path === trimmed)?.tab ?? null
}

/** The path a section lives at. */
export function inventoryPath(tab: InventoryTab): string {
  return INVENTORY_TABS.find((t) => t.tab === tab)?.path ?? '/inventory'
}
