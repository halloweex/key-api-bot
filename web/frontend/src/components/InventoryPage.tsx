import { memo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { PageShell } from './PageShell'
import { ChartSection } from './ChartSection'
import { ChartGrid } from './ChartGrid'
import { RestockSection } from './RestockSection'
import { SectionNav } from './SectionNav'
import { WarehouseStockSection } from './WarehouseStockSection'
import {
  LazyStockSummaryChart,
  LazyDeadStockChart,
  LazyInventoryTurnoverChart,
  LazyInventoryTrendChart,
  LazyBrandRotationCard,
  LazySkuRotationTable,
} from './chartsLazy'
import { useRouter } from '../hooks/useRouter'
import { INVENTORY_TABS, inventoryPath, inventoryTabFor } from '../utils/inventoryTabs'

type SkuPreset = 'all' | 'discount' | 'reorder' | 'skip' | 'decelerating'

// Two sections, each a path (`utils/inventoryTabs`, the owner's decision of
// 2026-12-07): «Дозаказ», what to order now, which the tab opens on, and
// «Обзор», everything the tab held before, unchanged.

export const InventoryPage = memo(function InventoryPage() {
  const { t } = useTranslation()
  const tab = inventoryTabFor(useRouter()) ?? 'restock'
  const [skuBrandFilter, setSkuBrandFilter] = useState<string | null>(null)
  const [skuPreset, setSkuPreset] = useState<SkuPreset | null>(null)

  // Click on brand row in BrandRotationCard → drill into Discount preset filtered to that brand
  const onBrandClick = (brand: string) => {
    setSkuBrandFilter(brand)
    setSkuPreset('discount')
  }

  const onClearExternalFilter = () => {
    setSkuBrandFilter(null)
    setSkuPreset(null)
  }

  const sections = INVENTORY_TABS.map((s) => ({ href: s.path, label: t(`inventory.section.${s.tab}`) }))

  return (
    <PageShell variant="feature">
      <SectionNav items={sections} active={inventoryPath(tab)} ariaLabel={t('inventory.sectionsLabel')} />

      {tab === 'restock' && (
        <>
          <WarehouseStockSection />
          <section aria-label={t('restock.title')}>
            <RestockSection />
          </section>
        </>
      )}

      {tab === 'overview' && (
        <>
          <ChartGrid>
            <ChartSection>
              <LazyStockSummaryChart />
            </ChartSection>
            <ChartSection>
              <LazyDeadStockChart />
            </ChartSection>
          </ChartGrid>
          <ChartSection>
            <LazyInventoryTurnoverChart />
          </ChartSection>
          <ChartSection>
            <LazyBrandRotationCard onBrandClick={onBrandClick} />
          </ChartSection>
          <ChartSection>
            <LazySkuRotationTable
              brandFilter={skuBrandFilter}
              presetOverride={skuPreset}
              onClearExternalFilter={onClearExternalFilter}
            />
          </ChartSection>
          <ChartSection>
            <LazyInventoryTrendChart />
          </ChartSection>
        </>
      )}
    </PageShell>
  )
})

export default InventoryPage
