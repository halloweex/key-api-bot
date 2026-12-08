import { useTranslation } from 'react-i18next'
import { FilterChip } from './FilterChip'
import { Input } from './Input'
import { MultiPick, type PickOption } from './MultiPick'
import { NumberWithUnit } from './NumberWithUnit'
import { PeriodControl } from './PeriodControl'
import { SegmentedControl } from './SegmentedControl'
import { Select } from './Select'
import { Wrapper } from './Wrapper'
import {
  EXCLUSION_DAY_CHIPS, isCampaignExclusion, MAX_SMS_DAYS, SMS_DAY_CHIPS, SOURCES,
  type BoughtExclusion, type ExclusionRule,
} from '../utils/smsConditions'
import { plural, sourceLabel } from '../utils/smsConditionText'
import { formatDay, kyivToday, lastDays, rangeEnds } from '../utils/smsDates'
import { formatNumber } from '../utils/formatters'

// ─── SmsExclusionEditor ──────────────────────────────────────────────────────
//
// The inputs of one exclusion rule — what the blanks of its sentence are made
// of — as `SmsConditionEditor` is for a group's condition: drawn under the
// sentence on desktop and inside a bottom sheet on a phone, the same inputs
// either way, each passed up as it is made.
//
// «Купил(а)»: when (all time, the last N days, between dates) and, if it
// matters, what — a brand, a category, a promo code, a channel — all of ONE
// purchase, as the server asks them. «Получил(а) SMS»: in the last N days, or
// in one sent campaign picked from the list.
//
// Under each, the one rule that makes it differ from a group's condition, in
// words: purchases count on every sales type; an SMS counts once the gateway
// took it, and a control group never got one.

/** A sent campaign, as the picker offers it. */
export interface SentCampaignOption {
  campaign: string
  /** When it went out, an ISO instant. */
  sentAt: string
  /** How many it went to, where known. */
  recipients?: number | null
}

function Field({ label, children }: { label: string; children: React.ReactNode }) {
  return (
    <Wrapper dir="column" gap="xs">
      <span className="text-xs font-medium text-slate-500">{label}</span>
      {children}
    </Wrapper>
  )
}

function BoughtEditor({
  rule, onChange, brandOptions, categoryOptions, today,
}: {
  rule: BoughtExclusion
  onChange: (next: ExclusionRule) => void
  brandOptions: PickOption[]
  categoryOptions: PickOption[]
  today: string
}) {
  const { t } = useTranslation()
  const pickProps = {
    emptyText: t('sms.cond.edit.nothingFound'),
    removeLabel: (label: string) => t('sms.cond.edit.remove', { name: label }),
  }
  return (
    <Wrapper dir="column" gap="md">
      <Field label={t('sms.cond.edit.when')}>
        <PeriodControl
          ariaLabel={t('sms.cond.edit.when')}
          value={rule.period}
          onChange={(period) => onChange({ ...rule, period })}
          dayChips={EXCLUSION_DAY_CHIPS}
          today={today}
        />
      </Field>
      <Field label={t('sms.excl.edit.brands')}>
        <MultiPick
          ariaLabel={t('sms.excl.edit.brands')}
          placeholder={t('sms.cond.edit.searchBrand')}
          options={brandOptions}
          values={rule.brands}
          onChange={(brands) => onChange({ ...rule, brands })}
          {...pickProps}
        />
      </Field>
      <Field label={t('sms.excl.edit.categories')}>
        <MultiPick
          ariaLabel={t('sms.excl.edit.categories')}
          placeholder={t('sms.cond.edit.searchCategory')}
          options={categoryOptions}
          values={rule.categoryIds.map(String)}
          onChange={(ids) => onChange({ ...rule, categoryIds: ids.map(Number) })}
          {...pickProps}
        />
      </Field>
      <Field label={t('sms.excl.edit.promocode')}>
        <Input
          type="text" width="full" placeholder="KS-BF" maxLength={100}
          aria-label={t('sms.excl.edit.promocode')}
          value={rule.promocode}
          onChange={(promocode) => onChange({ ...rule, promocode })}
        />
      </Field>
      <Field label={t('sms.excl.edit.channel')}>
        <div role="group" aria-label={t('sms.excl.edit.channel')}>
          <Wrapper dir="row" gap="xs" wrap>
            {SOURCES.map((id) => (
              <FilterChip
                key={id} size="md" tone="rose"
                active={rule.sourceIds.includes(id)}
                onClick={() => onChange({
                  ...rule,
                  sourceIds: rule.sourceIds.includes(id)
                    ? rule.sourceIds.filter((x) => x !== id)
                    : [...rule.sourceIds, id],
                })}
              >
                {sourceLabel(id, t)}
              </FilterChip>
            ))}
          </Wrapper>
        </div>
      </Field>
      <p className="text-xs text-slate-500">{t('sms.excl.edit.boughtHint')}</p>
    </Wrapper>
  )
}

function SmsEditor({
  rule, onChange, campaigns, today,
}: {
  rule: Extract<ExclusionRule, { kind: 'sms' }>
  onChange: (next: ExclusionRule) => void
  campaigns: SentCampaignOption[]
  today: string
}) {
  const { t } = useTranslation()
  const byCampaign = isCampaignExclusion(rule)
  const days = byCampaign ? null : rule.days
  const valid = typeof days === 'number' && Number.isInteger(days) && days >= 1 && days <= MAX_SMS_DAYS

  return (
    <Wrapper dir="column" gap="md">
      <SegmentedControl
        ariaLabel={t('sms.excl.edit.smsMode')}
        size="sm"
        value={byCampaign ? 'campaign' : 'days'}
        onChange={(mode) => {
          if (mode === (byCampaign ? 'campaign' : 'days')) return
          onChange(mode === 'campaign'
            ? { id: rule.id, kind: 'sms', campaign: '' }
            : { id: rule.id, kind: 'sms', days: null })
        }}
        options={[
          { value: 'days', label: t('sms.excl.edit.smsDays') },
          { value: 'campaign', label: t('sms.excl.edit.smsCampaign') },
        ]}
      />
      {!byCampaign && (
        <Wrapper dir="column" gap="sm">
          <Wrapper dir="row" gap="sm" align="center" wrap>
            <NumberWithUnit
              ariaLabel={t('periodControl.days')}
              min={1}
              max={MAX_SMS_DAYS}
              value={days}
              onChange={(next) => onChange({ id: rule.id, kind: 'sms', days: next })}
              unit={plural(t, 'word.days', days ?? 5)}
            />
            <Wrapper dir="row" gap="xs" wrap>
              {SMS_DAY_CHIPS.map((d) => (
                <FilterChip
                  key={d} size="md" tone="rose" active={days === d}
                  onClick={() => onChange({ id: rule.id, kind: 'sms', days: d })}
                >
                  {d}
                </FilterChip>
              ))}
            </Wrapper>
          </Wrapper>
          {valid && (
            <p className="text-xs text-slate-500 tabular-nums">
              {t('periodControl.resolved', rangeEnds(lastDays(days, today).from, today))}
            </p>
          )}
        </Wrapper>
      )}
      {byCampaign && (campaigns.length === 0 ? (
        <p className="text-xs text-slate-500">{t('sms.excl.edit.noSent')}</p>
      ) : (
        <Select
          aria-label={t('sms.excl.edit.smsCampaign')}
          fullWidth
          placeholder={t('sms.excl.edit.pickCampaign')}
          value={rule.campaign || null}
          onChange={(v) => onChange({ id: rule.id, kind: 'sms', campaign: v ?? '' })}
          options={campaigns.map((c) => ({
            value: c.campaign,
            label: c.recipients != null
              ? t('sms.excl.edit.campaignOption', {
                  campaign: c.campaign,
                  date: formatDay(kyivToday(new Date(c.sentAt))),
                  n: formatNumber(c.recipients),
                })
              : `${c.campaign} · ${formatDay(kyivToday(new Date(c.sentAt)))}`,
          }))}
        />
      ))}
      <p className="text-xs text-slate-500">{t('sms.excl.edit.smsHint')}</p>
    </Wrapper>
  )
}

export function SmsExclusionEditor({
  rule,
  onChange,
  brandOptions,
  categoryOptions,
  campaigns,
  today = kyivToday(),
}: {
  rule: ExclusionRule
  onChange: (next: ExclusionRule) => void
  brandOptions: PickOption[]
  categoryOptions: PickOption[]
  /** Sent campaigns, newest first, for «в кампании …». */
  campaigns: SentCampaignOption[]
  /** Kyiv's today unless pinned (stories). */
  today?: string
}) {
  return rule.kind === 'bought' ? (
    <BoughtEditor
      rule={rule} onChange={onChange} today={today}
      brandOptions={brandOptions} categoryOptions={categoryOptions}
    />
  ) : (
    <SmsEditor rule={rule} onChange={onChange} campaigns={campaigns} today={today} />
  )
}
