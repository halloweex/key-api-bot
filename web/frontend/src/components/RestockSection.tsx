import { memo, useCallback, useMemo } from 'react'
import { useTranslation } from 'react-i18next'
import { ChartContainer } from './ChartContainer'
import { RestockList } from './RestockList'
import { useToast } from './Toast'
import { useFileExport } from './useFileExport'
import { useAssortmentMatrix, usePermission, useRestock, useRestorePurchase, useStopPurchase } from '../hooks'
import { saveCsv } from '../utils/deliverFile'
import { restockCsv, shortName, stopRequest, toRestockMatrix } from '../utils/restock'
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
//
// «Больше не закупаем» and «Вернуть» write a mark (`/api/assortment/stops`)
// for whoever may edit the tab; the server refuses anybody else as well. The
// list and the matrix are asked again after either, and a toast says where
// the product went.

export const RestockSection = memo(function RestockSection() {
  const { t } = useTranslation()
  const { data, isLoading, error, refetch } = useRestock()
  const { data: matrixAnswer } = useAssortmentMatrix()
  const matrix = useMemo(() => (matrixAnswer ? toRestockMatrix(matrixAnswer) : undefined), [matrixAnswer])
  const { run: runExport, busy: exporting } = useFileExport()
  const { canEdit } = usePermission('inventory')
  const { addToast } = useToast()

  const named = (item: RestockItem) => shortName(item.name, item.brand) || `#${item.id}`
  const failed = (e: Error) => addToast({ type: 'error', title: t('restock.stop.failed'), message: e.message })
  const { mutate: stopMutate, isPending: stopping } = useStopPurchase({
    onSuccess: ({ body, item }) => addToast({
      type: 'success',
      title: 'brand' in body
        ? t('restock.stop.doneBrand', { brand: body.brand })
        : t('restock.stop.done', { name: named(item) }),
      message: t('restock.stop.doneHint'),
      duration: 4000,
    }),
    onError: failed,
  })
  const { mutate: restoreMutate, isPending: restoring } = useRestorePurchase({
    onSuccess: ({ item }) => addToast({
      type: 'success',
      title: item.stop?.brand
        ? t('restock.stop.restoredBrand', { brand: item.stop.brand })
        : t('restock.stop.restored', { name: named(item) }),
      duration: 3000,
    }),
    onError: failed,
  })

  const stopItem = useCallback(
    (item: RestockItem, wholeBrand: boolean) => stopMutate({ body: stopRequest(item, wholeBrand), item }),
    [stopMutate],
  )
  const restoreItem = useCallback((item: RestockItem) => {
    if (item.stop) restoreMutate({ id: item.stop.id, item })
  }, [restoreMutate])

  const exportRows = useCallback((rows: RestockItem[]) => {
    if (!data) return
    void runExport(() => saveCsv(restockCsv(rows, t, data.showsProfit), `restock-${data.asOf}.csv`))
  }, [runExport, t, data])

  if (data && data.items.length > 0) {
    return (
      <RestockList data={data} matrix={matrix} onExport={exportRows} exporting={exporting}
        onStop={canEdit ? stopItem : undefined} onRestore={canEdit ? restoreItem : undefined}
        writing={stopping || restoring} />
    )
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
