import { memo, useMemo } from 'react'
import { useTranslation } from 'react-i18next'
import {
  LineChart,
  Line,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  ResponsiveContainer,
  Legend,
} from 'recharts'
import { DollarSign, TrendingUp, Users } from 'lucide-react'
import type { CohortLTVResponse } from '../types/api'
import { formatCurrency, formatNumber } from '../utils/formatters'
import {
  CHART_DIMENSIONS,
  TOOLTIP_STYLE,
  TOOLTIP_LABEL_STYLE,
  GRID_PROPS,
  X_AXIS_PROPS,
  Y_AXIS_PROPS,
  formatAxisK,
} from './chartConfig'
import { MetricCard } from './MetricCard'
import { TileGrid } from './TileGrid'
import { Wrapper } from './Wrapper'

// ─── Types ───────────────────────────────────────────────────────────────────

interface CohortLTVChartProps {
  data: CohortLTVResponse
}

// ─── Colors ──────────────────────────────────────────────────────────────────

const COHORT_COLORS = [
  '#2563EB', // blue-600
  '#7C3AED', // violet-600
  '#059669', // emerald-600
  '#DC2626', // red-600
  '#D97706', // amber-600
  '#0891B2', // cyan-600
  '#4F46E5', // indigo-600
  '#DB2777', // pink-600
  '#65A30D', // lime-600
  '#0D9488', // teal-600
  '#9333EA', // purple-600
  '#EA580C', // orange-600
]

// ─── Component ───────────────────────────────────────────────────────────────

export const CohortLTVChart = memo(function CohortLTVChart({
  data
}: CohortLTVChartProps) {
  const { t } = useTranslation()
  const { avgLTV, throughMonth, cohortsCompared, bestCohort, bestCohortLTV } = data.summary

  // The newest eight that have finished a month. A line ends at the last month
  // its cohort has finished.
  const visibleCohorts = useMemo(
    () => data.cohorts.filter((c) => c.cumulativeRevenue.length > 0).slice(0, 8),
    [data.cohorts],
  )

  // Transform data for line chart
  const chartData = useMemo(() => {
    const lived = Math.max(0, ...visibleCohorts.map((c) => c.cumulativeRevenue.length))

    return Array.from({ length: lived }, (_, monthIndex) => {
      const point: Record<string, number | string> = { month: `M${monthIndex}` }

      visibleCohorts.forEach((cohort) => {
        const total = cohort.cumulativeRevenue[monthIndex]
        if (total !== undefined && cohort.customerCount > 0) {
          point[cohort.month] = Math.round(total / cohort.customerCount)
        }
      })

      return point
    })
  }, [visibleCohorts])

  return (
    <div>
      {/* Summary Stats */}
      <Wrapper marginBottom="xl"><TileGrid columns={3}>
        <MetricCard
          surface="tile-gradient"
          tone="blue"
          iconStyle="watermark"
          icon={DollarSign}
          label={t('retention.avgLTV')}
          value={avgLTV !== null ? formatCurrency(avgLTV) : '-'}
          sub={throughMonth !== null
            ? t('retention.ltvThrough', { month: throughMonth, n: cohortsCompared })
            : undefined}
        />
        <MetricCard
          surface="tile-gradient"
          tone="green"
          iconStyle="watermark"
          icon={TrendingUp}
          label={t('retention.bestCohort')}
          value={bestCohort ?? '-'}
          sub={bestCohortLTV !== null ? `LTV: ${formatCurrency(bestCohortLTV)}` : undefined}
        />
        <MetricCard
          surface="tile-gradient"
          tone="neutral"
          iconStyle="watermark"
          icon={Users}
          label={t('retention.cohortsAnalyzed')}
          value={formatNumber(data.cohorts.length)}
        />
      </TileGrid></Wrapper>

      {/* Chart */}
      <div style={{ height: CHART_DIMENSIONS.height.xl }}>
        <ResponsiveContainer width="100%" height="100%">
          <LineChart data={chartData} margin={{ ...CHART_DIMENSIONS.margin.default, right: 30 }}>
            <CartesianGrid {...GRID_PROPS} />
            <XAxis
              dataKey="month"
              {...X_AXIS_PROPS}
            />
            <YAxis
              {...Y_AXIS_PROPS}
              tickFormatter={(v) => formatAxisK(v)}
              label={{ value: 'LTV', angle: -90, position: 'insideLeft', fontSize: 11 }}
            />
            <Tooltip
              contentStyle={TOOLTIP_STYLE}
              labelStyle={TOOLTIP_LABEL_STYLE}
              formatter={(value, name) => [formatCurrency(typeof value === 'number' ? value : 0), String(name)]}
              labelFormatter={(label) => `${t('retention.month')} ${label}`}
            />
            <Legend
              verticalAlign="top"
              height={36}
              wrapperStyle={{ fontSize: 11 }}
            />
            {visibleCohorts.map((cohort, index) => (
              <Line
                key={cohort.month}
                type="monotone"
                dataKey={cohort.month}
                name={cohort.month}
                stroke={COHORT_COLORS[index % COHORT_COLORS.length]}
                strokeWidth={2}
                // A cohort one month old is one point: no line shows it.
                dot={cohort.cumulativeRevenue.length === 1 ? { r: 3 } : false}
                activeDot={{ r: 4 }}
              />
            ))}
          </LineChart>
        </ResponsiveContainer>
      </div>

      {/* Info */}
      <div className="mt-4 p-3 bg-amber-50 border border-amber-200 rounded-lg">
        <p className="text-sm text-amber-800">
          <strong>{t('retention.howToRead')}</strong> {t('retention.ltvHowToRead')}
        </p>
      </div>
    </div>
  )
})
