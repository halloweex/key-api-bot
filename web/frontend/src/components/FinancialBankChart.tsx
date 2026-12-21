import { memo, useMemo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import {
  CartesianGrid, Line, LineChart, ReferenceDot, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis,
} from 'recharts'
import { ChartReadout, type ReadoutItem } from './ChartReadout'
import { Wrapper } from './Wrapper'
import { FINANCE_COLORS } from '../utils/colors'
import {
  axisMonths, axisTick, dayMonth, moneyShort, monthLabel, monthTitle, niceScale, pointedAt, type FinancialView,
} from '../utils/financial'

// ─── FinancialBankChart ──────────────────────────────────────────────────────
//
// Money in and money out of the accounts KeyCRM sees, month by month, with a
// line over it that reads one month. A tap or a hover moves that line and the
// crosshair, never the page's month — that is the chips' job, at the top. The
// running month's stretch is dashed and its point hollow: it is not over.
// A month the bank import does not reach has no point at all.

const GRID = '#e2e8f0'
const AXIS_TEXT = '#64748b'

interface FinancialBankChartProps {
  view: FinancialView
  /** The page's month: where the readout rests. */
  index: number
}

/** The x-axis label of month `j`: every third and the page's month, the page's
 *  month in bold. Recharts hands it the tick; this draws it or nothing. */
export function MonthTick({ x, y, index, labels, shown, selected, edges }: {
  x?: number | string
  y?: number | string
  index?: number
  labels: readonly string[]
  shown: ReadonlySet<number>
  selected: number
  /** A line chart's first and last labels sit on the edges and lean inwards. */
  edges: boolean
}) {
  if (index === undefined || !shown.has(index)) return <g />
  const anchor = edges && index === 0 ? 'start' : edges && index === labels.length - 1 ? 'end' : 'middle'
  const on = index === selected
  return (
    <text
      x={Number(x)}
      y={Number(y) + 12}
      textAnchor={anchor}
      fontSize={on ? 11 : 10}
      fontWeight={on ? 700 : 400}
      fill={on ? '#0f172a' : AXIS_TEXT}
    >
      {labels[index]}
    </text>
  )
}

export const FinancialBankChart = memo(function FinancialBankChart({ view, index }: FinancialBankChartProps) {
  const { t } = useTranslation()
  const [pick, setPick] = useState<{ month: number; at: number } | null>(null)
  // A pick belongs to the page's month it was made on: choosing another month
  // brings the readout back to it.
  const at = pick && pick.month === index ? pick.at : index
  const current = view.data.partial_month
  const p = view.partialIndex

  const { rows, scale } = useMemo(() => {
    const series = view.months.map((m, j) => {
      const fig = view.figures[j]
      const bank = fig.bankHit ? null : fig.raw?.bank
      return { key: m, inflow: bank?.inflow ?? null, outflow: bank?.outflow ?? null }
    })
    const values = series.flatMap((s) => [s.inflow, s.outflow]).filter((v): v is number => v !== null)
    return {
      // The running month's stretch is drawn apart, dashed, from the month before it.
      rows: series.map((s, j) => ({
        ...s,
        inSolid: j === p ? null : s.inflow,
        outSolid: j === p ? null : s.outflow,
        inPart: j === p || j === p - 1 ? s.inflow : null,
        outPart: j === p || j === p - 1 ? s.outflow : null,
      })),
      scale: niceScale(0, Math.max(0, ...values), 3),
    }
  }, [view, p])

  const labels = view.months.map((_, j) => monthLabel(view.months, j, current, t))
  const shown = new Set(axisMonths(view.months.length, index))
  const row = rows[at]
  const title = monthTitle(view, at, t)
  const items: ReadoutItem[] = row?.inflow == null && row?.outflow == null
    ? [{ key: 'none', label: view.figures[at]?.bankHit && view.health.bank.since
        ? t('financial.noDataSince', { date: dayMonth(view.health.bank.since) })
        : t('financial.noData') }]
    : [
        { key: 'in', label: t('financial.bank.inflowWord'), value: moneyShort(row.inflow), swatch: FINANCE_COLORS.inflow },
        { key: 'out', label: t('financial.bank.outflowWord'), value: moneyShort(row.outflow), swatch: FINANCE_COLORS.outflow },
      ]
  const move = (state: { activeTooltipIndex?: unknown } | null | undefined) => {
    const j = pointedAt(state)
    if (j !== null) setPick({ month: index, at: j })
  }
  const hollow = at === p

  return (
    <Wrapper gap="sm">
      <ChartReadout title={title} items={items} />
      <div
        role="img"
        aria-label={t('financial.bank.chartLabel')}
        className="h-[150px] touch-pan-y select-none sm:h-[190px]"
      >
        <ResponsiveContainer width="100%" height="100%">
          <LineChart
            data={rows}
            margin={{ top: 8, right: 6, bottom: 0, left: 0 }}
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
              axisLine={{ stroke: '#cbd5e1' }}
              padding={{ left: 6, right: 6 }}
              height={22}
              tick={(props) => <MonthTick {...props} labels={labels} shown={shown} selected={index} edges />}
            />
            <YAxis
              domain={[scale.lo, scale.hi]}
              ticks={scale.ticks}
              tickFormatter={(v: number) => axisTick(v, scale.ticks, t)}
              tickLine={false}
              axisLine={false}
              width={46}
              fontSize={10}
              stroke={AXIS_TEXT}
            />
            <Tooltip content={() => null} cursor={false} isAnimationActive={false} />
            {row && <ReferenceLine x={row.key} stroke="#cbd5e1" />}
            <Line dataKey="inSolid" stroke={FINANCE_COLORS.inflow} strokeWidth={2} dot={false} activeDot={false} isAnimationActive={false} connectNulls={false} />
            <Line dataKey="outSolid" stroke={FINANCE_COLORS.outflow} strokeWidth={2} dot={false} activeDot={false} isAnimationActive={false} connectNulls={false} />
            <Line dataKey="inPart" stroke={FINANCE_COLORS.inflow} strokeWidth={2} strokeDasharray="4 4" dot={false} activeDot={false} isAnimationActive={false} connectNulls={false} />
            <Line dataKey="outPart" stroke={FINANCE_COLORS.outflow} strokeWidth={2} strokeDasharray="4 4" dot={false} activeDot={false} isAnimationActive={false} connectNulls={false} />
            {row?.inflow != null && (
              <ReferenceDot
                x={row.key} y={row.inflow} r={4}
                fill={hollow ? '#ffffff' : FINANCE_COLORS.inflow}
                stroke={hollow ? FINANCE_COLORS.inflow : '#ffffff'} strokeWidth={2}
              />
            )}
            {row?.outflow != null && (
              <ReferenceDot
                x={row.key} y={row.outflow} r={4}
                fill={hollow ? '#ffffff' : FINANCE_COLORS.outflow}
                stroke={hollow ? FINANCE_COLORS.outflow : '#ffffff'} strokeWidth={2}
              />
            )}
          </LineChart>
        </ResponsiveContainer>
      </div>
    </Wrapper>
  )
})
