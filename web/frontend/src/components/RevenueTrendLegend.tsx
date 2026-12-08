import { CHART_THEME } from './chartConfig'
import { FORECAST_BAR_COLOR, PREV_MONTH_BAR_COLOR, type PeriodLabels } from './revenueTrendTypes'
import { CUSTOMER_SPLIT_COLORS } from '../utils/colors'

interface LegendProps {
  periodLabels: PeriodLabels
  hasComparison: boolean
  hasPrevMonthDays: boolean
  hasForecast: boolean
  /** The sold bars are split (the toggle «Постоянные и новые»): returning
   *  and new replace the period's own entry. */
  customerSplit?: boolean
  t: (key: string) => string
}

export function RevenueTrendLegend({
  periodLabels,
  hasComparison,
  hasPrevMonthDays,
  hasForecast,
  customerSplit = false,
  t,
}: LegendProps) {
  const localeMap: Record<string, string> = { en: 'en-US', uk: 'uk-UA', ru: 'ru-RU' }
  const lang = (typeof window !== 'undefined' && localStorage.getItem('ks_language')) || 'en'
  const currentMonthName = new Date().toLocaleString(localeMap[lang] || 'en-US', { month: 'short' })

  return (
    <div
      style={{
        display: 'flex',
        justifyContent: 'center',
        flexWrap: 'wrap',
        gap: '16px',
        paddingTop: '8px',
        fontSize: '12px',
      }}
    >
      {customerSplit ? (
        [
          { color: CUSTOMER_SPLIT_COLORS.returning, label: t('chart.returningCustomers') },
          { color: CUSTOMER_SPLIT_COLORS.new, label: t('chart.newCustomers') },
        ].map(({ color, label }) => (
          <div key={label} style={{ display: 'flex', alignItems: 'center', gap: '6px' }}>
            <div style={{ width: '14px', height: '14px', borderRadius: '3px', background: color, flexShrink: 0 }} />
            <span style={{ color: CHART_THEME.text, fontWeight: 500, whiteSpace: 'nowrap' }}>{label}</span>
          </div>
        ))
      ) : (
        <div style={{ display: 'flex', alignItems: 'center', gap: '6px' }}>
          <div
            style={{
              width: '14px',
              height: '14px',
              borderRadius: '3px',
              background: CHART_THEME.primary,
              flexShrink: 0,
            }}
          />
          <span style={{ color: CHART_THEME.text, fontWeight: 500, whiteSpace: 'nowrap' }}>
            {hasPrevMonthDays ? `${currentMonthName} ${t('chart.currentMonthTag')}` : periodLabels.current}
          </span>
        </div>
      )}
      {hasPrevMonthDays && !customerSplit && (
        <div style={{ display: 'flex', alignItems: 'center', gap: '6px' }}>
          <div
            style={{
              width: '14px',
              height: '14px',
              borderRadius: '3px',
              background: PREV_MONTH_BAR_COLOR,
              flexShrink: 0,
            }}
          />
          <span style={{ color: CHART_THEME.muted, whiteSpace: 'nowrap' }}>{t('chart.previousMonth')}</span>
        </div>
      )}
      {hasForecast && (
        <div style={{ display: 'flex', alignItems: 'center', gap: '6px' }}>
          <div
            style={{
              width: '14px',
              height: '14px',
              borderRadius: '3px',
              background: FORECAST_BAR_COLOR,
              opacity: 0.7,
              flexShrink: 0,
            }}
          />
          <span style={{ color: CHART_THEME.muted, whiteSpace: 'nowrap' }}>{t('chart.predicted')}</span>
        </div>
      )}
      {hasComparison && (
        <div style={{ display: 'flex', alignItems: 'center', gap: '6px' }}>
          <div
            style={{
              width: '16px',
              height: '0px',
              borderTop: `2px dashed ${CHART_THEME.muted}`,
              flexShrink: 0,
            }}
          />
          <span style={{ color: CHART_THEME.muted, whiteSpace: 'nowrap' }}>{periodLabels.previous}</span>
        </div>
      )}
    </div>
  )
}
