import { memo, useMemo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import {
  Bar, BarChart, CartesianGrid, ReferenceArea, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis,
} from 'recharts'
import { ChartReadout, type ReadoutItem } from './ChartReadout'
import { MonthTick } from './FinancialBankChart'
import { Wrapper } from './Wrapper'
import { FINANCE_COLORS } from '../utils/colors'
import {
  axisMonths, axisTick, moneyShort, monthLabel, monthTitle, niceScale, pointedAt, type FinancialView,
} from '../utils/financial'

// ─── FinancialTrendChart ─────────────────────────────────────────────────────
//
// What was left, month by month — complete months only. A month without a
// remainder (running, without salaries, a source missing) is a short grey
// dash on the zero line, never a bar of nothing: a zero would be a figure.
// A month below zero is rose. A tap or a hover reads another month in the
// line above; the page's month only changes from the chips.

const GRID = '#e2e8f0'
const AXIS_TEXT = '#64748b'

interface FinancialTrendChartProps {
  view: FinancialView
  index: number
}

interface BarDatum {
  key: string
  full: boolean
  value: number
}

/** A bar rounded at its far end, or the dash of a month without one. */
function RemainderBar(props: {
  x?: number; y?: number; width?: number; height?: number; payload?: BarDatum
}) {
  const { x = 0, y = 0, width = 0, height = 0, payload } = props
  const centre = x + width / 2
  if (!payload?.full) {
    return (
      <line
        x1={centre - 4} x2={centre + 4} y1={y + height} y2={y + height}
        stroke={FINANCE_COLORS.stub} strokeWidth={2} strokeLinecap="round"
      />
    )
  }
  const top = Math.min(y, y + height)
  const bottom = Math.max(y, y + height)
  if (bottom - top < 0.5) return <g />
  const r = Math.min(3, bottom - top, width / 2)
  const x0 = x
  const x1 = x + width
  const negative = payload.value < 0
  const d = negative
    ? `M${x0},${top}V${bottom - r}Q${x0},${bottom} ${x0 + r},${bottom}H${x1 - r}Q${x1},${bottom} ${x1},${bottom - r}V${top}Z`
    : `M${x0},${bottom}V${top + r}Q${x0},${top} ${x0 + r},${top}H${x1 - r}Q${x1},${top} ${x1},${top + r}V${bottom}Z`
  return <path d={d} fill={negative ? FINANCE_COLORS.negative : FINANCE_COLORS.inflow} />
}

export const FinancialTrendChart = memo(function FinancialTrendChart({ view, index }: FinancialTrendChartProps) {
  const { t } = useTranslation()
  const [pick, setPick] = useState<{ month: number; at: number } | null>(null)
  const at = pick && pick.month === index ? pick.at : index

  const { rows, scale, anyFull } = useMemo(() => {
    const data: BarDatum[] = view.months.map((m, j) => {
      const fig = view.figures[j]
      const full = fig.completeness.ok && fig.remainder !== null
      return { key: m, full, value: full ? (fig.remainder as number) : 0 }
    })
    const values = data.filter((d) => d.full).map((d) => d.value)
    return {
      rows: data,
      scale: niceScale(Math.min(0, ...values), Math.max(0, ...values), 3),
      anyFull: values.length > 0,
    }
  }, [view])

  const fig = view.figures[at]
  const items: ReadoutItem[] = fig?.completeness.ok && fig.remainder !== null
    ? [{ key: 'r', label: t('financial.trend.remainderWord'), value: moneyShort(fig.remainder) }]
    : [{
        key: 'r',
        label: fig && !fig.completeness.ok && fig.completeness.why === 'nodata'
          ? t('financial.noData')
          : t('financial.trend.notCounted'),
      }]
  const labels = view.months.map((_, j) => monthLabel(view.months, j, view.data.partial_month, t))
  const shown = new Set(axisMonths(view.months.length, index))
  const move = (state: { activeTooltipIndex?: unknown } | null | undefined) => {
    const j = pointedAt(state)
    if (j !== null) setPick({ month: index, at: j })
  }

  return (
    <Wrapper gap="sm">
      <ChartReadout title={monthTitle(view, at, t)} items={items} />
      {anyFull ? (
        <div
          role="img"
          aria-label={t('financial.trend.chartLabel')}
          className="h-[150px] touch-pan-y select-none sm:h-[190px]"
        >
          <ResponsiveContainer width="100%" height="100%">
            <BarChart
              data={rows}
              margin={{ top: 8, right: 4, bottom: 0, left: 0 }}
              barCategoryGap="30%"
              onClick={move}
              onMouseMove={move}
              onMouseLeave={() => setPick(null)}
              accessibilityLayer={false}
            >
              <CartesianGrid vertical={false} stroke={GRID} />
              <XAxis
                dataKey="key"
                interval={0}
                tickLine={false}
                axisLine={false}
                height={22}
                tick={(props) => <MonthTick {...props} labels={labels} shown={shown} selected={index} edges={false} />}
              />
              <YAxis
                domain={[scale.lo, scale.hi]}
                ticks={scale.ticks}
                tickFormatter={(v: number) => axisTick(v, scale.ticks, t)}
                tickLine={false}
                axisLine={false}
                width={scale.lo < 0 ? 58 : 50}
                fontSize={10}
                stroke={AXIS_TEXT}
              />
              <Tooltip content={() => null} cursor={false} isAnimationActive={false} />
              {rows[at] && (
                <ReferenceArea x1={rows[at].key} x2={rows[at].key} fill={FINANCE_COLORS.band} fillOpacity={1} />
              )}
              <Bar dataKey="value" maxBarSize={16} isAnimationActive={false} shape={(p: object) => <RemainderBar {...p} />} />
              <ReferenceLine y={0} stroke="#cbd5e1" />
            </BarChart>
          </ResponsiveContainer>
        </div>
      ) : (
        <p className="py-4 text-[13px] text-slate-500">{t('financial.trend.noFull')}</p>
      )}
    </Wrapper>
  )
})
