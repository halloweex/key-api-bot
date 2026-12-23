import { memo } from 'react'
import { useTranslation } from 'react-i18next'
import { ChartContainer } from './ChartContainer'
import { WarehouseStockPanel } from './WarehouseStockPanel'
import { useWarehouseStocks } from '../hooks'

/** The warehouse and the store apart: owns the request, the panel draws.
 *  Before the first sync has written the breakdown there is nothing to say,
 *  and the section is absent. */
export const WarehouseStockSection = memo(function WarehouseStockSection() {
  const { t } = useTranslation()
  const { data, isLoading, error, refetch } = useWarehouseStocks()

  if (data) return data.asOf ? <WarehouseStockPanel data={data} /> : null
  return (
    <ChartContainer title={t('warehouses.title')} isLoading={isLoading} error={error} onRetry={refetch} height="auto">
      {null}
    </ChartContainer>
  )
})
