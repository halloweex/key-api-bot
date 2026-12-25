import { memo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { TrendingUp, TrendingDown, DollarSign, Activity, Award, ChevronDown, ChevronUp, Minus } from 'lucide-react'
import { InsightCard } from './InsightCard'
import { TileGrid } from './TileGrid'
import type { CohortInsights } from '../types/api'
import { formatCurrency } from '../utils/formatters'

interface RetentionInsightsProps {
  insights: CohortInsights
  type: 'customer' | 'revenue'
}

export const RetentionInsights = memo(function RetentionInsights({ insights }: RetentionInsightsProps) {
  const { t } = useTranslation()
  const [expanded, setExpanded] = useState(true)

  const hasAny = insights.retentionTrend || insights.revenueImpact ||
    insights.decayAnalysis || insights.cohortQualityTrend

  if (!hasAny) return null

  const decay = insights.decayAnalysis
  // Said only of a fall: from the month its steps turn small, the last month
  // there is stands lower. Small steps up are none.
  const gentle = decay && decay.stabilizationRetention !== null && decay.terminalRetention < decay.stabilizationRetention
    ? { month: decay.stabilizationMonth, rate: decay.stabilizationRetention,
        lastMonth: decay.terminalMonth, lastRate: decay.terminalRetention }
    : null

  return (
    <div className="mt-4">
      <button
        onClick={() => setExpanded(!expanded)}
        className="flex items-center gap-1.5 text-sm font-semibold text-slate-700 hover:text-slate-900 transition-colors mb-2"
      >
        {expanded ? <ChevronUp size={16} /> : <ChevronDown size={16} />}
        {t('retention.keyInsights')}
      </button>

      {expanded && (
        <TileGrid columns={2}>
          {/* Retention Trend */}
          {insights.retentionTrend && (
            <InsightCard
              icon={
                insights.retentionTrend.direction === 'improving' ? TrendingUp :
                insights.retentionTrend.direction === 'declining' ? TrendingDown :
                Minus
              }
              title={t('retention.retentionTrend')}
              value={
                insights.retentionTrend.direction === 'stable'
                  ? t('retention.points', { value: '~0' })
                  : t('retention.points', { value: `${insights.retentionTrend.delta > 0 ? '+' : ''}${insights.retentionTrend.delta}` })
              }
              description={
                insights.retentionTrend.direction === 'improving'
                  ? t('retention.insightTrendImproving', { delta: Math.abs(insights.retentionTrend.delta) })
                  : insights.retentionTrend.direction === 'declining'
                  ? t('retention.insightTrendDeclining', { delta: Math.abs(insights.retentionTrend.delta) })
                  : t('retention.insightTrendStable')
              }
              tone={
                insights.retentionTrend.direction === 'improving' ? 'green' :
                insights.retentionTrend.direction === 'declining' ? 'red' : 'neutral'
              }
            />
          )}

          {/* Revenue Opportunity */}
          {insights.revenueImpact && insights.revenueImpact.monthlyPotential > 0 && (
            <InsightCard
              icon={DollarSign}
              title={t('retention.revenueOpportunity')}
              value={t('retention.perMonth', { amount: formatCurrency(insights.revenueImpact.monthlyPotential) })}
              description={t('retention.insightRevenueImpact', {
                amount: formatCurrency(insights.revenueImpact.monthlyPotential),
                bestM1: insights.revenueImpact.bestM1,
              })}
              tone="amber"
            />
          )}

          {/* Decay Profile */}
          {decay && (
            <InsightCard
              icon={Activity}
              title={t('retention.decayProfile')}
              value={
                decay.halfLifeMonth
                  ? `${t('retention.halfLife')}: M${decay.halfLifeMonth}`
                  : t('retention.notHalved', { month: decay.terminalMonth })
              }
              description={
                gentle
                  ? t('retention.insightDecayStabilizes', gentle)
                  : decay.halfLifeMonth
                  ? t('retention.insightDecayHalfLife', { month: decay.halfLifeMonth })
                  : t('retention.insightDecayNoHalfLife')
              }
              subtext={
                decay.m1ToM3Drop !== null && decay.m1ToM3Drop > 0
                  ? `${t('retention.insightDrop')}: ${t('retention.points', { value: decay.m1ToM3Drop })}`
                  : undefined
              }
              tone={
                !decay.halfLifeMonth ? 'green' :
                decay.halfLifeMonth <= 2 ? 'red' :
                decay.halfLifeMonth <= 3 ? 'amber' : 'green'
              }
            />
          )}

          {/* Best Cohort */}
          {insights.cohortQualityTrend && (
            <InsightCard
              icon={Award}
              title={t('retention.bestCohort')}
              value={insights.cohortQualityTrend.bestCohort.month}
              description={t('retention.insightBestCohort', {
                month: insights.cohortQualityTrend.bestCohort.month,
                score: insights.cohortQualityTrend.bestCohort.score,
              })}
              tone="green"
            />
          )}
        </TileGrid>
      )}
    </div>
  )
})
