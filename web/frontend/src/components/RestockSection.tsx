import { memo, useCallback, useMemo } from 'react'
import { useTranslation } from 'react-i18next'
import { ChartContainer } from './ChartContainer'
import { RestockList } from './RestockList'
import { useFileExport } from './useFileExport'
import { useAssortmentMatrix, useRestock } from '../hooks'
import { saveCsv } from '../utils/deliverFile'
import { restockCsv, toRestockMatrix } from '../utils/restock'
import type { RestockItem } from '../types/api'

// ─── RestockSection ──────────────────────────────────────────────────────────
//
// «Дозаказ», the section /inventory opens on: it owns the requests and the
// CSV, and RestockList draws. Who sees the profit is the server's answer
// (`showsProfit`, the admin role only); this neither asks nor guesses.
// While the request is out, fails or finds no goods, the panel says so.
//
// The assortment matrix comes from its own endpoint and only adds to the
// list: while it is not there — not served yet, failed, still loading — the
// list shows all goods, as it did before the matrix existed.

export const RestockSection = memo(function RestockSection() {
  const { t } = useTranslation()
  const { data, isLoading, error, refetch } = useRestock()
  const { data: matrixAnswer } = useAssortmentMatrix()
  const matrix = useMemo(() => (matrixAnswer ? toRestockMatrix(matrixAnswer) : undefined), [matrixAnswer])
  const { run: runExport, busy: exporting } = useFileExport()

  const exportRows = useCallback((rows: RestockItem[]) => {
    if (!data) return
    void runExport(() => saveCsv(restockCsv(rows, t, data.showsProfit), `restock-${data.asOf}.csv`))
  }, [runExport, t, data])

  if (data && data.items.length > 0) {
    return <RestockList data={data} matrix={matrix} onExport={exportRows} exporting={exporting} />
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
