import { describe, expect, it } from 'vitest'
import { INVENTORY_TABS, inventoryPath, inventoryTabFor } from '../inventoryTabs'
import { isUnder } from '../../hooks/useRouter'

describe('the /inventory sections', () => {
  it('opens on «Дозаказ», and «Обзор» at a path of its own, /v2 and a trailing slash included', () => {
    expect(inventoryTabFor('/inventory')).toBe('restock')
    expect(inventoryTabFor('/inventory/')).toBe('restock')
    expect(inventoryTabFor('/v2/inventory')).toBe('restock')
    expect(inventoryTabFor('/inventory/overview')).toBe('overview')
    expect(inventoryTabFor('/v2/inventory/overview/')).toBe('overview')
  })

  it('opens nothing at a path that is not one of them', () => {
    expect(inventoryTabFor('/inventory/restock')).toBeNull()
    expect(inventoryTabFor('/inventoryx')).toBeNull()
    expect(inventoryTabFor('/')).toBeNull()
  })

  it('puts every section at the path that opens it', () => {
    for (const { tab, path } of INVENTORY_TABS) {
      expect(inventoryPath(tab)).toBe(path)
      expect(inventoryTabFor(path)).toBe(tab)
    }
  })

  it('keeps the sidebar link lit on «Обзор» too', () => {
    expect(isUnder('/inventory/overview', '/inventory')).toBe(true)
  })
})
