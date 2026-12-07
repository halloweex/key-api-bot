import { memo, useCallback } from 'react'
import { useTranslation } from 'react-i18next'
import { ChartContainer } from './ChartContainer'
import { RestockList } from './RestockList'
import { useFileExport } from './useFileExport'
import { useRestock } from '../hooks'
import { saveCsv } from '../utils/deliverFile'
import { restockCsv } from '../utils/restock'
import type { RestockItem } from '../types/api'

// ─── RestockSection ──────────────────────────────────────────────────────────
//
// «Дозаказ», the section /inventory opens on: it owns the request and the
// CSV, and RestockList draws. Who sees the profit is the server's answer
// (`showsProfit`, the admin role only); this neither asks nor guesses.
// While the request is out, fails or finds no goods, the panel says so.

export const RestockSection = memo(function RestockSection() {
  const { t } = useTranslation()
  const { data, isLoading, error, refetch } = useRestock()
  const { run: runExport, busy: exporting } = useFileExport()

  const exportRows = useCallback((rows: RestockItem[]) => {
    if (!data) return
    void runExport(() => saveCsv(restockCsv(rows, t, data.showsProfit), `restock-${data.asOf}.csv`))
  }, [runExport, t, data])

  if (data && data.items.length > 0) {
    return <RestockList data={data} onExport={exportRows} exporting={exporting} />
  }
  return (
    <ChartContainer
      title={t('restock.title')}
      isLoading={isLoading}
      error={error}
      onRetry={refetch}
      isEmpty={!isLoading && !error}
      emptyMessage={t('restock.empty')}
      height="auto"
    >
      {null}
    </ChartContainer>
  )
})
