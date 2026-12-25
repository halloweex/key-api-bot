import { memo } from 'react'
import { useTranslation } from 'react-i18next'
import { AlertTriangle, Users, TrendingUp } from 'lucide-react'
import type { AtRiskCohort, AtRiskResponse } from '../types/api'
import { formatNumber, formatCurrency, formatPercent } from '../utils/formatters'
import { MetricCard } from './MetricCard'
import { InfoBanner } from './InfoBanner'
import { TileGrid } from './TileGrid'
import { Wrapper } from './Wrapper'

// ─── Types ───────────────────────────────────────────────────────────────────

interface AtRiskTableProps {
  data: AtRiskResponse
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

function getShareColor(percent: number): string {
  if (percent >= 50) return 'bg-red-100 text-red-800'
  if (percent >= 30) return 'bg-orange-100 text-orange-800'
  if (percent >= 20) return 'bg-amber-100 text-amber-800'
  return 'bg-emerald-100 text-emerald-800'
}

function Share({ percent }: { percent: number }) {
  return (
    <span className={`inline-block px-2 py-0.5 rounded text-xs font-medium ${getShareColor(percent)}`}>
      {formatPercent(percent)}
    </span>
  )
}

const total = (cohorts: AtRiskCohort[], of: 'atRiskRevenue' | 'churnedRevenue') =>
  cohorts.reduce((sum, c) => sum + c[of], 0)

const groupHead = 'text-left sm:text-center pt-2 px-3 font-medium text-slate-700 border-l border-slate-200'
const firstHead = 'text-center py-2 px-3 font-normal border-l border-slate-200'
const head = 'text-center py-2 px-3 font-normal'

// ─── Component ───────────────────────────────────────────────────────────────
//
// Two groups that never overlap: at risk (silent for longer than the chosen
// time) and lost (twice as long). Every figure says whose it is. Until
// 2026-12-25 the share, the money and the orders under "at risk" were both
// groups' together, beside a count of the first alone.

export const AtRiskTable = memo(function AtRiskTable({ data }: AtRiskTableProps) {
  const { t } = useTranslation()
  const { summary, cohorts, daysThreshold, churnDaysThreshold } = data

  return (
    <div>
      {/* Summary Stats */}
      <Wrapper marginBottom="xl"><TileGrid columns={4}>
        <MetricCard
          surface="tile-gradient"
          tone="orange"
          iconStyle="watermark"
          icon={AlertTriangle}
          label={t('retention.atRiskCustomers')}
          value={formatNumber(summary.totalAtRisk)}
          sub={`${formatPercent(summary.overallAtRiskPct)} ${t('retention.atRiskOfTotal')}`}
        />
        <MetricCard
          surface="tile-gradient"
          tone="orange"
          iconStyle="watermark"
          icon={TrendingUp}
          label={t('retention.atRiskRevenue')}
          value={formatCurrency(total(cohorts, 'atRiskRevenue'))}
          sub={t('retention.historicalValue')}
        />
        <MetricCard
          surface="tile-gradient"
          tone="red"
          iconStyle="watermark"
          icon={Users}
          label={t('retention.churnedCustomers')}
          value={formatNumber(summary.totalChurned)}
          sub={`${formatPercent(summary.churnPct)} ${t('retention.atRiskOfTotal')}`}
        />
        <MetricCard
          surface="tile-gradient"
          tone="red"
          iconStyle="watermark"
          icon={TrendingUp}
          label={t('retention.churnedRevenue')}
          value={formatCurrency(total(cohorts, 'churnedRevenue'))}
          sub={t('retention.historicalValue')}
        />
      </TileGrid></Wrapper>

      {/* Table */}
      <div className="overflow-x-auto">
        <table className="w-full text-sm">
          <thead>
            <tr>
              <th rowSpan={2} className="text-left align-bottom py-2 px-3 font-medium text-slate-700">
                {t('retention.cohort')}
              </th>
              <th rowSpan={2} className="text-center align-bottom py-2 px-3 font-medium text-slate-700">
                {t('retention.totalCol')}
              </th>
              <th colSpan={4} scope="colgroup" className={groupHead}>
                {t('retention.atRiskCol')} · {t('retention.daysBetween', { from: daysThreshold + 1, to: churnDaysThreshold })}
              </th>
              <th colSpan={3} scope="colgroup" className={groupHead}>
                {t('retention.churnedCol')} · {t('retention.daysOver', { days: churnDaysThreshold })}
              </th>
            </tr>
            <tr className="border-b border-slate-200 text-slate-500">
              <th className={firstHead}>{t('retention.customers')}</th>
              <th className={head}>{t('retention.shareCol')}</th>
              <th className={head}>{t('retention.revenueCol')}</th>
              <th className={head}>{t('retention.avgOrders')}</th>
              <th className={firstHead}>{t('retention.customers')}</th>
              <th className={head}>{t('retention.shareCol')}</th>
              <th className={head}>{t('retention.revenueCol')}</th>
            </tr>
          </thead>
          <tbody>
            {cohorts.map((cohort) => (
              <tr key={cohort.cohort} className="border-b border-slate-100 text-center text-slate-600 hover:bg-slate-50">
                <td className="py-2 px-3 text-left whitespace-nowrap font-medium text-slate-700">{cohort.cohort}</td>
                <td className="py-2 px-3">{formatNumber(cohort.totalCustomers)}</td>
                <td className="py-2 px-3 font-medium text-slate-800 border-l border-slate-200">
                  {formatNumber(cohort.atRiskCount)}
                </td>
                <td className="py-2 px-3"><Share percent={cohort.atRiskPct} /></td>
                <td className="py-2 px-3">{formatCurrency(cohort.atRiskRevenue)}</td>
                <td className="py-2 px-3">{cohort.atRiskCount > 0 ? cohort.avgOrdersAtRisk.toFixed(1) : '-'}</td>
                <td className="py-2 px-3 font-medium text-slate-800 border-l border-slate-200">
                  {formatNumber(cohort.churnedCount)}
                </td>
                <td className="py-2 px-3"><Share percent={cohort.churnedPct} /></td>
                <td className="py-2 px-3">{formatCurrency(cohort.churnedRevenue)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      {/* Recommendations */}
      <div className="mt-4 space-y-2">
        {summary.overallAtRiskPct >= 40 && (
          <div className="p-3 bg-red-50 border border-red-200 rounded-lg">
            <p className="text-sm text-red-800">
              <strong>{t('retention.actionRequired')}</strong> {formatPercent(summary.overallAtRiskPct)} {t('retention.actionDesc')}
            </p>
          </div>
        )}
        <InfoBanner>
          <strong>{t('retention.tip')}</strong> {t('retention.tipDesc')}
        </InfoBanner>
      </div>
    </div>
  )
})
