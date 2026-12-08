import { memo, useCallback, useEffect, useMemo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import {
  ComposedChart,
  Bar,
  Line,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  ResponsiveContainer,
  Legend,
  LabelList,
  Cell,
  Rectangle,
} from 'recharts'
import { ChartContainer } from './ChartContainer'
import { CHART_THEME, GRID_PROPS, X_AXIS_PROPS, Y_AXIS_PROPS } from './chartConfig'
import { useMonthForecastOutlook, usePermission, useRevenueCustomerSplit, useRevenueTrend } from '../hooks'
import { useFilterStore } from '../store/filterStore'
import { getComparisonLabel, getPeriodLabels } from './revenueTrendHelpers'
import { PREV_MONTH_BAR_COLOR, type ChartDataPoint, type CompareType } from './revenueTrendTypes'
import { useChartData } from './useRevenueTrendChartData'
import { hasUnsplitDays, withCustomerSplit } from './revenueTrendSplit'
import { RevenueTrendTooltip } from './RevenueTrendTooltip'
import { RevenueTrendLegend } from './RevenueTrendLegend'
import { RevenueTrendGradients } from './RevenueTrendGradients'
import { RevenueTrendActions } from './RevenueTrendActions'
import { RevenueTrendInfo } from './RevenueTrendInfo'
import { hasComparison as periodCompares } from '../utils/periodDates'
import { CUSTOMER_SPLIT_COLORS } from '../utils/colors'
import { getStoredTrendCustomerSplit, setStoredTrendCustomerSplit } from '../utils/localStorage'

// A split bar's two parts, returning under new, stand apart by this much of
// the card's own colour (the owner's variant A).
const SPLIT_GAP = 1.5
const TOP_RADIUS: [number, number, number, number] = [4, 4, 0, 0]

/** One part of a split bar, drawn by the Bar it belongs to: the top part of
 *  the day's sold bar takes the rounded corners, and new leaves the gap
 *  under itself where returning sits beneath it. */
function splitSegment(part: 'returning' | 'new') {
  return function SplitSegment(props: unknown) {
    const { x, y, width, height, fill, payload } = props as {
      x: number; y: number; width: number; height: number; fill: string; payload: ChartDataPoint
    }
    const newAbove = part === 'returning' && (payload.newRevenue ?? 0) > 0
    const returningBelow = part === 'new' && (payload.returningRevenue ?? 0) > 0
    return (
      <Rectangle
        x={x}
        y={y}
        width={width}
        height={returningBelow ? Math.max(0, height - SPLIT_GAP) : height}
        fill={fill}
        radius={newAbove ? 0 : TOP_RADIUS}
      />
    )
  }
}

const RETURNING_SEGMENT = splitSegment('returning')
const NEW_SEGMENT = splitSegment('new')

export const RevenueTrendChart = memo(function RevenueTrendChart() {
  const { t } = useTranslation()
  const [compareType, setCompareType] = useState<CompareType>('year_ago')
  const { data, isLoading, error, refetch, dataUpdatedAt: trendUpdatedAt } = useRevenueTrend(compareType)
  const { period } = useFilterStore()

  // «Постоянные и новые»: off unless this viewer turned it on, and asked for
  // only while it is on. The bars stay whole until the split has answered
  // for the same filters, so loading and a failure show the chart as it is.
  const [customerSplit, setCustomerSplit] = useState(getStoredTrendCustomerSplit)
  const toggleCustomerSplit = useCallback(() => {
    const next = !customerSplit
    setCustomerSplit(next)
    setStoredTrendCustomerSplit(next)
  }, [customerSplit])
  const {
    data: splitAnswer,
    isError: splitFailed,
    isFetching: splitFetching,
    dataUpdatedAt: splitUpdatedAt,
    refetch: refetchSplit,
  } = useRevenueCustomerSplit(customerSplit)
  const split = customerSplit ? splitAnswer : undefined

  const allPeriodLabels = getPeriodLabels(t)
  const basePeriodLabels = allPeriodLabels[period] || allPeriodLabels.custom

  const periodLabels = useMemo(
    () => ({
      current: basePeriodLabels.current,
      previous: getComparisonLabel(compareType, basePeriodLabels.previous, t),
    }),
    [basePeriodLabels, compareType, t],
  )

  const growthData = data?.comparison?.totals
  const forecast = data?.forecast
  // The month's badge says its 80% range and, in a month whose last year had
  // Black Friday ahead, what that would add (`/api/revenue/forecast`), and a
  // line per promotion planned for the rest of it, with «+ акція» for whoever
  // may add one. The week and a custom range show the point alone.
  const isMonth = period === 'month'
  const { monthRange, blackFriday, plannedPromotions } = useMonthForecastOutlook(isMonth)
  const { canEdit: canEditMarketing } = usePermission('marketing')

  const { chartData, hasComparison, hasPrevMonthDays, hasForecast } = useChartData(data, period)
  const monthly = data?.granularity === 'monthly'
  const drawn = useMemo(
    () => (split ? withCustomerSplit(chartData, split, monthly) : chartData),
    [chartData, split, monthly],
  )
  // A day the trend saw sell after the split was read is drawn whole; the
  // split is asked again, once, rather than waiting out its cache.
  const behindTheTrend = Boolean(split) && hasUnsplitDays(drawn) && splitUpdatedAt < trendUpdatedAt
  useEffect(() => {
    if (behindTheTrend && !splitFetching) void refetchSplit()
  }, [behindTheTrend, splitFetching, refetchSplit])

  const isEmpty = !isLoading && chartData.length === 0

  // A category or brand filter cannot be answered with grand_total, so the
  // series becomes the value of the goods instead. Retitling is the point: the
  // chart is answering a different question, and the numbers step by ~1.5%
  // because gift-certificate goods were paid for before this order.
  const showsGoods = data?.measure === 'goods_value'
  const baseTitle = t(showsGoods ? 'chart.goodsTrend' : 'chart.revenueTrend')
  const chartTitle = data?.granularity === 'monthly' ? `${baseTitle} · ${t('chart.byMonth')}` : baseTitle

  return (
    <ChartContainer
      title={chartTitle}
      titleExtra={
        <RevenueTrendInfo
          title={chartTitle}
          hasForecast={hasForecast}
          showsGoods={showsGoods}
          t={t}
        />
      }
      isLoading={isLoading}
      error={error as Error | null}
      onRetry={refetch}
      isEmpty={isEmpty}
      height="xl"
      ariaLabel={t('chart.revenueTrend')}
      action={
        <RevenueTrendActions
          forecast={forecast}
          monthRange={isMonth ? monthRange : null}
          blackFriday={isMonth ? blackFriday : null}
          plannedPromotions={isMonth ? plannedPromotions : null}
          canAddPromotion={isMonth && canEditMarketing}
          growthData={growthData}
          isLoading={isLoading}
          compareType={compareType}
          canCompare={periodCompares(period)}
          onCompareTypeChange={setCompareType}
          customerSplit={{
            on: customerSplit,
            onToggle: toggleCustomerSplit,
            share: split?.returning_share ?? null,
            previousShare: split?.previous_returning_share ?? null,
            failed: splitFailed && !splitAnswer,
          }}
          t={t}
        />
      }
    >
      <div className="flex flex-col h-[350px] sm:h-[400px] lg:h-[450px]">
        <div style={{ flex: 1, minHeight: 0 }}>
          <ResponsiveContainer width="100%" height="100%">
            <ComposedChart
              data={drawn}
              margin={{ top: 25, right: 15, left: 5, bottom: 10 }}
              barGap={0}
              barCategoryGap="8%"
            >
              <RevenueTrendGradients />
              <CartesianGrid {...GRID_PROPS} vertical={false} />

              <XAxis
                dataKey="shortDate"
                {...X_AXIS_PROPS}
                interval={chartData.length > 14 ? Math.floor(chartData.length / 7) : 0}
                angle={chartData.length > 20 ? -45 : 0}
                textAnchor={chartData.length > 20 ? 'end' : 'middle'}
                height={chartData.length > 20 ? 50 : 30}
              />

              <YAxis
                {...Y_AXIS_PROPS}
                hide={true}
                width={0}
                domain={[0, (dataMax: number) => Math.ceil((dataMax * 1.15) / 1000) * 1000]}
              />

              <Tooltip
                content={<RevenueTrendTooltip periodLabels={periodLabels} t={t} />}
                cursor={{ fill: 'rgba(0, 0, 0, 0.04)' }}
              />

              {split ? (
                // The sold part of each bar in two, returning under new; a
                // day the split does not hold yet stays whole beneath them.
                // Drawn in place, never grown: the heights are the trend's.
                [
                  <Bar
                    key="unsplit"
                    dataKey="unsplitRevenue"
                    name={periodLabels.current}
                    stackId="revenue"
                    fill={CHART_THEME.primary}
                    radius={TOP_RADIUS}
                    maxBarSize={50}
                    isAnimationActive={false}
                  >
                    {drawn.map((entry, index) => (
                      <Cell
                        key={`cell-${index}`}
                        fill={entry.isCurrentMonth ? CHART_THEME.primary : PREV_MONTH_BAR_COLOR}
                      />
                    ))}
                  </Bar>,
                  <Bar
                    key="returning"
                    dataKey="returningRevenue"
                    name={t('chart.returningCustomers')}
                    stackId="revenue"
                    fill={CUSTOMER_SPLIT_COLORS.returning}
                    shape={RETURNING_SEGMENT}
                    maxBarSize={50}
                    isAnimationActive={false}
                  />,
                  <Bar
                    key="new"
                    dataKey="newRevenue"
                    name={t('chart.newCustomers')}
                    stackId="revenue"
                    fill={CUSTOMER_SPLIT_COLORS.new}
                    shape={NEW_SEGMENT}
                    maxBarSize={50}
                    isAnimationActive={false}
                  >
                    <LabelList
                      dataKey="peakLabel"
                      position="top"
                      style={{
                        fill: CHART_THEME.primary,
                        fontSize: 11,
                        fontWeight: 600,
                      }}
                    />
                  </Bar>,
                ]
              ) : (
                <Bar
                  dataKey="revenue"
                  name={periodLabels.current}
                  stackId="revenue"
                  fill={CHART_THEME.primary}
                  radius={[4, 4, 0, 0]}
                  maxBarSize={50}
                >
                  {chartData.map((entry, index) => (
                    <Cell
                      key={`cell-${index}`}
                      fill={entry.isCurrentMonth ? CHART_THEME.primary : PREV_MONTH_BAR_COLOR}
                    />
                  ))}
                  <LabelList
                    dataKey="peakLabel"
                    position="top"
                    style={{
                      fill: CHART_THEME.primary,
                      fontSize: 11,
                      fontWeight: 600,
                    }}
                  />
                </Bar>
              )}

              {hasForecast && (
                // Stacked last whichever bars are under it: Recharts stacks
                // in the order its bars mount, so the forecast mounts anew
                // after the split ones (its key), and without growing in.
                <Bar
                  key={split ? 'forecast-split' : 'forecast'}
                  dataKey="forecastRevenue"
                  name={t('chart.predicted')}
                  stackId="revenue"
                  fill="url(#forecastBarGradient)"
                  radius={[4, 4, 0, 0]}
                  maxBarSize={50}
                  isAnimationActive={split ? false : undefined}
                />
              )}

              {hasComparison && (
                <Line
                  type="monotone"
                  dataKey="prevRevenue"
                  name={`${periodLabels.previous} ${t('chart.trendSuffix')}`}
                  stroke={CHART_THEME.muted}
                  strokeWidth={2}
                  strokeDasharray="5 5"
                  dot={false}
                  activeDot={{ r: 4, fill: CHART_THEME.muted, stroke: '#fff', strokeWidth: 2 }}
                />
              )}

              <Legend content={() => null} />
            </ComposedChart>
          </ResponsiveContainer>
        </div>

        <RevenueTrendLegend
          periodLabels={periodLabels}
          hasComparison={hasComparison}
          hasPrevMonthDays={hasPrevMonthDays}
          hasForecast={hasForecast}
          customerSplit={Boolean(split)}
          t={t}
        />
      </div>
    </ChartContainer>
  )
})
