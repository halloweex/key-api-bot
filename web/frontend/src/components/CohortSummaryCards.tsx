import { Users, TrendingUp, Repeat } from 'lucide-react'
import { useTranslation } from 'react-i18next'
import type { EnhancedCohortRetentionResponse } from '../types/api'
import { formatNumber, formatPercent, formatCurrency } from '../utils/formatters'
import { MetricCard } from './MetricCard'
import { Badge } from './Badge'
import type { TabId } from './cohortTabsConfig'
import { TileGrid } from './TileGrid'
import { Wrapper } from './Wrapper'

interface CohortSummaryCardsProps {
  data: EnhancedCohortRetentionResponse
  activeTab: TabId
  monthsBack: number
  /** The newest finished cohort's M1 against the average (`utils/cohorts`). */
  newestM1: { month: string; delta: number } | null
}

export function CohortSummaryCards({ data, activeTab, monthsBack, newestM1 }: CohortSummaryCardsProps) {
  const { t } = useTranslation()

  if (!data.summary) return null

  const avgRetention =
    activeTab === 'retention' ? data.summary.avgCustomerRetention : data.summary.avgRevenueRetention

  // Names its cohort: beside an average, a bare "-1.2" read as the average's
  // own change.
  const newestBadge =
    activeTab === 'retention' && newestM1 && newestM1.delta !== 0
      ? (
          <Badge tone={newestM1.delta > 0 ? 'green' : 'red'} shape="square">
            {t('retention.m1Newest', {
              month: newestM1.month,
              delta: `${newestM1.delta > 0 ? '+' : ''}${newestM1.delta.toFixed(1)}`,
            })}
          </Badge>
        )
      : undefined

  return (
    <Wrapper marginBottom="xl"><TileGrid columns={4}>
      <MetricCard
        surface="tile-gradient"
        tone="neutral"
        iconStyle="watermark"
        icon={Users}
        label={t('retention.totalCohorts')}
        value={formatNumber(data.summary.totalCohorts)}
        sub={t('retention.lastMonths', { count: monthsBack })}
      />
      <MetricCard
        surface="tile-gradient"
        tone="neutral"
        iconStyle="watermark"
        icon={Repeat}
        label={t('customer.totalCustomers')}
        value={formatNumber(data.summary.totalCustomers)}
        sub={t('retention.inAnalyzedCohorts')}
      />
      <MetricCard
        surface="tile-gradient"
        tone="green"
        iconStyle="watermark"
        icon={TrendingUp}
        label={activeTab === 'revenue' ? t('retention.avgM1RevRetention') : t('retention.avgM1Retention')}
        value={avgRetention?.[1] != null ? formatPercent(avgRetention[1]) : '-'}
        sub={t('retention.returnIn2ndMonth')}
        valueExtra={newestBadge}
      />
      {activeTab === 'revenue' && data.summary.totalRevenue != null && (
        <MetricCard
          surface="tile-gradient"
          tone="blue"
          label={t('chart.totalRevenue')}
          value={formatCurrency(data.summary.totalRevenue)}
          sub={t('retention.m0Revenue')}
        />
      )}
      {activeTab === 'retention' && (
        <MetricCard
          surface="tile-gradient"
          tone="neutral"
          label={t('retention.avgM3Retention')}
          value={avgRetention?.[3] != null ? formatPercent(avgRetention[3]) : '-'}
          sub={t('retention.returnIn4thMonth')}
        />
      )}
    </TileGrid></Wrapper>
  )
}
