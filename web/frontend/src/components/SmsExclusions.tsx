import { useEffect, useRef, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { MessageSquare, Plus, ShoppingBag } from 'lucide-react'
import { AddConditionMenu, type ConditionMenuFamily } from './AddConditionMenu'
import { BottomSheet } from './BottomSheet'
import { Button } from './Button'
import { ConditionRow } from './ConditionRow'
import { FilterChip } from './FilterChip'
import { SmsExclusionEditor, type SentCampaignOption } from './SmsExclusionEditor'
import { Wrapper } from './Wrapper'
import type { PickOption } from './MultiPick'
import type { IconComponent } from './icons'
import {
  exclusionDays, exclusionProblem, MAX_EXCLUSION_RULES, newExclusion, newId, sameExclusion,
  type ExclusionKind, type ExclusionRule, type QuickExclusionKey,
} from '../utils/smsConditions'
import { exclusionNamed, exclusionSentence, plural } from '../utils/smsConditionText'
import { formatDay, formatSpan, kyivToday, lastDays, rangeEnds } from '../utils/smsDates'
import { formatNumber } from '../utils/formatters'
import type { SmsExclusionShare } from '../types/api'

// ─── SmsExclusions ───────────────────────────────────────────────────────────
//
// «Кроме тех, кто…»: who is taken out of the audience the groups above built.
// The owner asked for it on 2026-11-30 — "exclude the ones who bought in a
// period, and other filters" — and approved this block as a mockup.
//
// Each exclusion is ONE sentence, a rule, not a group: «Купил(а) что-нибудь
// за последние 7 дней», «Получил(а) SMS в кампании «black-friday»». A phone
// number that matches any rule gets no SMS, in neither the target arm nor the
// control; nothing is ANDed between rules. At most three.
//
// A rule is a sentence card like a group's condition — the same row, in the
// block's rose (`ConditionRow tone="exclude"`), edited the same way: inline on
// desktop, in a bottom sheet on a phone, where the change counts when the
// sheet closes. Under it, the dates a relative period means today, and what
// it removes from this audience, from the latest preview: «уберёт 449
// номеров, из них 405 из рассылки», and «только из-за этого 126» once another
// rule removes some of the same numbers. A rule not filled in is left out of
// the count and holds the step, as an unfinished condition does.
//
// The quick picks under the block add a whole rule in one tap, each with what
// it would remove ON TOP of the rules already set. Those counts are previews
// of other audiences, asked by the caller one at a time once the row is on
// screen (`onQuickVisible`), the way the template chips' are.

const ICONS: Record<ExclusionKind, IconComponent> = { bought: ShoppingBag, sms: MessageSquare }

/** From this share of the audience removed, the block says how few are left. */
const ALMOST_ALL = 0.8

export interface QuickExclusion {
  key: QuickExclusionKey
  /** The rule the pick adds. */
  rule: ExclusionRule
  /** What it would remove on top of the rules set; `loading` while asked;
   *  absent when unknown. Unused while the pick is on (its share says it). */
  count?: number | 'loading'
}

export function SmsExclusions({
  rules,
  onChange,
  shares,
  reach,
  counting,
  quick,
  onQuickVisible,
  campaigns,
  editingId,
  onEditingChange,
  phone,
  brandOptions,
  categoryOptions,
  categoryName,
  today = kyivToday(),
}: {
  rules: ExclusionRule[]
  onChange: (next: ExclusionRule[]) => void
  /** One per finished rule, in order, from the latest preview — absent while
   *  that preview is not this audience's. */
  shares?: SmsExclusionShare[]
  /** The audience's numbers before the exclusions and after them, from the
   *  same preview. */
  reach?: { before: number; after: number }
  /** A preview of this audience is on its way. */
  counting: boolean
  quick: QuickExclusion[]
  /** Called once, when the quick picks first come into view. */
  onQuickVisible?: () => void
  /** Sent campaigns, newest first, for «Получил(а) SMS в кампании …». */
  campaigns: SentCampaignOption[]
  /** One rule or condition is edited at a time, across the whole audience. */
  editingId: string | null
  onEditingChange: (id: string | null) => void
  phone: boolean
  brandOptions: PickOption[]
  categoryOptions: PickOption[]
  categoryName?: (id: number) => string | undefined
  /** Kyiv's today unless pinned (stories). */
  today?: string
}) {
  const { t } = useTranslation()
  // On a phone the sheet edits a copy; it becomes the rule when it closes.
  const [sheetDraft, setSheetDraft] = useState<ExclusionRule | null>(null)
  const ctx = { categoryName }

  const applied = rules.filter((r) => exclusionProblem(r) === null)
  // Shares belong to the rules they were counted for: by position among the
  // finished ones, and only while the counts line up.
  const aligned = !counting && shares && shares.length === applied.length ? shares : undefined
  const shareOf = (r: ExclusionRule) => {
    const i = applied.indexOf(r)
    return i >= 0 ? aligned?.[i] : undefined
  }
  const atLimit = rules.length >= MAX_EXCLUSION_RULES

  const editing = rules.find((r) => r.id === editingId) ?? null
  const sheetRule = phone && editing
    ? (sheetDraft && sheetDraft.id === editing.id ? sheetDraft : editing)
    : null

  function replace(next: ExclusionRule) {
    onChange(rules.map((r) => (r.id === next.id ? next : r)))
  }

  function remove(id: string) {
    if (editingId === id) onEditingChange(null)
    onChange(rules.filter((r) => r.id !== id))
  }

  function add(kind: string) {
    const r = newExclusion(kind as ExclusionKind)
    onChange([...rules, r])
    setSheetDraft(null)
    onEditingChange(r.id)
  }

  function closeSheet() {
    if (sheetRule) replace(sheetRule)
    setSheetDraft(null)
    onEditingChange(null)
  }

  function toggleQuick(q: QuickExclusion) {
    const existing = rules.find((r) => sameExclusion(r, q.rule))
    if (existing) return remove(existing.id)
    if (atLimit) return
    onChange([...rules, { ...q.rule, id: newId('x') }])
  }

  // The quick picks' counts cost a preview each; they are asked once the row
  // has been seen. Where nothing can say what is on screen, it counts as seen.
  const row = useRef<HTMLDivElement>(null)
  const seen = useRef(onQuickVisible)
  useEffect(() => { seen.current = onQuickVisible }, [onQuickVisible])
  const hasQuick = quick.length > 0
  useEffect(() => {
    const node = row.current
    if (!node || !seen.current) return
    if (typeof IntersectionObserver === 'undefined') {
      seen.current()
      return
    }
    const observer = new IntersectionObserver((entries) => {
      if (entries.some((e) => e.isIntersecting)) {
        seen.current?.()
        observer.disconnect()
      }
    })
    observer.observe(node)
    return () => observer.disconnect()
  }, [hasQuick])

  const numbers = (n: number) => ({ n: formatNumber(n), word: plural(t, 'word.numbers', n) })

  /** What a rule removes from this audience, in one line. */
  function countLine(r: ExclusionRule): string | null {
    if (exclusionProblem(r)) return null
    if (counting) return t('sms.excl.counting')
    const share = shareOf(r)
    if (!share) return null
    if (share.removed === 0) return t('sms.excl.countNone')
    const only = share.onlyHere < share.removed ? formatNumber(share.onlyHere) : null
    // Without a control every removed number is an SMS not sent, and "of
    // which 449 would get it" would only repeat the first number.
    if (share.removedTarget >= share.removed) {
      return only
        ? t('sms.excl.countAllOnly', { ...numbers(share.removed), only })
        : t('sms.excl.countAll', numbers(share.removed))
    }
    return only
      ? t('sms.excl.countOnly', {
          ...numbers(share.removed), target: formatNumber(share.removedTarget), only,
        })
      : t('sms.excl.count', { ...numbers(share.removed), target: formatNumber(share.removedTarget) })
  }

  /** The dates behind a rule that is not dates already. */
  function datesLine(r: ExclusionRule): string | null {
    const days = exclusionDays(r)
    if (days !== null) return t('periodControl.resolved', rangeEnds(lastDays(days, today).from, today))
    if (r.kind === 'sms' && 'campaign' in r && r.campaign) {
      const sent = campaigns.find((c) => c.campaign === r.campaign)?.sentAt
      if (sent) return t('sms.excl.campaignSent', { date: formatDay(kyivToday(new Date(sent))) })
    }
    return null
  }

  const problemFor = (r: ExclusionRule) => {
    const problem = exclusionProblem(r)
    return problem ? t(`sms.excl.problem.${problem}`) : null
  }

  // The rule that removes the most, for a block whose rules took nearly
  // everybody — the first thing to loosen.
  const most = aligned && aligned.length
    ? applied[aligned.reduce((best, s, i) => (s.removed > aligned[best].removed ? i : best), 0)]
    : null
  const removedAll = Boolean(aligned && reach && reach.before > 0 && reach.after === 0)
  const almostAll = Boolean(aligned && reach && reach.before > 0 && reach.after > 0
    && (reach.before - reach.after) / reach.before >= ALMOST_ALL)

  const families: ConditionMenuFamily[] = [{
    title: t('sms.excl.menuTitle'),
    items: (['bought', 'sms'] as const).map((kind) => ({
      key: kind,
      icon: ICONS[kind],
      label: t(`sms.excl.menu.${kind}`),
      example: t(`sms.excl.example.${kind}`),
    })),
  }]

  // Which dates the relative picks mean today, said once under the row.
  const quickDates = quick.map((q) => {
    const days = exclusionDays(q.rule)
    if (days !== null) {
      return t('sms.excl.quickSpan', {
        n: days, word: plural(t, 'word.days', days),
        span: formatSpan(lastDays(days, today).from, today, { withYear: false }),
      })
    }
    if (q.rule.kind === 'bought' && q.rule.period.kind === 'range' && q.rule.period.from) {
      return t('sms.excl.quickSince', {
        date: formatDay(q.rule.period.from, { withYear: false, month: 'long' }),
      })
    }
    return null
  }).filter(Boolean).join(', ')

  const title = t('sms.excl.title')

  return (
    <section aria-label={title} className="rounded-xl border border-rose-200 bg-rose-50/50 p-3 sm:p-4">
      <Wrapper dir="column" gap="md">
        <div className="min-w-0">
          <h3 className="text-sm font-semibold text-rose-800">{title}</h3>
          <p className="mt-0.5 text-xs text-slate-600">{t('sms.excl.hint')}</p>
        </div>

        {rules.length > 0 && (
          <ol className="flex flex-col">
            {rules.map((r, i) => {
              const { label, blanks } = exclusionSentence(r, t, ctx)
              const isEditing = editingId === r.id
              const dates = datesLine(r)
              const count = countLine(r)
              return (
                <li key={r.id} className="flex flex-col">
                  {i > 0 && (
                    <span className="py-1 pl-7 text-[11px] font-semibold uppercase tracking-wide
                                     text-rose-400" aria-hidden>
                      {t('sms.excl.or')}
                    </span>
                  )}
                  <ConditionRow
                    tone="exclude"
                    icon={ICONS[r.kind]}
                    label={label}
                    blanks={blanks}
                    editing={isEditing}
                    onEdit={() => {
                      setSheetDraft(null)
                      onEditingChange(isEditing && !phone ? null : r.id)
                    }}
                    onDone={() => onEditingChange(null)}
                    onRemove={() => remove(r.id)}
                    removeLabel={t('sms.excl.remove', { what: exclusionNamed(r, t, ctx) })}
                    editLabel={(b) => t('sms.cond.change', { what: b })}
                    doneLabel={t('sms.cond.done')}
                    problem={problemFor(r)}
                    hint={dates || count ? (
                      <Wrapper dir="column" gap="xs">
                        {dates && <span className="text-xs tabular-nums text-slate-500">{dates}</span>}
                        {count && (
                          <span className="text-xs tabular-nums text-slate-700" aria-live="polite">
                            {count}
                          </span>
                        )}
                      </Wrapper>
                    ) : undefined}
                  >
                    {!phone && isEditing && (
                      <SmsExclusionEditor
                        rule={r}
                        onChange={replace}
                        brandOptions={brandOptions}
                        categoryOptions={categoryOptions}
                        campaigns={campaigns}
                        today={today}
                      />
                    )}
                  </ConditionRow>
                </li>
              )
            })}
          </ol>
        )}

        {removedAll && most && (
          <p className="rounded-md border border-rose-200 bg-white px-3 py-2 text-xs font-medium
                        text-rose-800" role="status">
            {t('sms.excl.removesAll', { rule: exclusionNamed(most, t, ctx) })}
          </p>
        )}
        {almostAll && most && reach && (
          <p className="rounded-md bg-amber-50 px-3 py-2 text-xs text-amber-800" role="status">
            {t('sms.excl.removesAlmostAll', {
              ...numbers(reach.after), before: formatNumber(reach.before),
              rule: exclusionNamed(most, t, ctx),
            })}
          </p>
        )}

        <Wrapper dir="row" gap="sm" align="center" wrap>
          {atLimit ? (
            <Button variant="ghost" size="sm" disabled>
              <Plus className="h-4 w-4" aria-hidden /> {t('sms.excl.add')}
            </Button>
          ) : (
            <AddConditionMenu
              families={families}
              onPick={add}
              triggerLabel={t(rules.length ? 'sms.excl.addMore' : 'sms.excl.add')}
              menuTitle={t('sms.excl.menuTitle')}
              phone={phone}
              closeLabel={t('sms.cond.close')}
            />
          )}
          {atLimit && <span className="text-xs text-slate-500">{t('sms.excl.limit')}</span>}
        </Wrapper>

        {hasQuick && (
          <Wrapper dir="column" gap="xs">
            <div ref={row} role="group" aria-label={t('sms.excl.quickTitle')}>
              <Wrapper dir="row" gap="xs" wrap>
                {quick.map((q) => {
                  const on = rules.find((r) => sameExclusion(r, q.rule))
                  const own = on ? shareOf(on)?.onlyHere : undefined
                  const count = on ? own : q.count
                  return (
                    <FilterChip
                      key={q.key}
                      size="md"
                      tone="rose"
                      active={Boolean(on)}
                      disabled={!on && atLimit}
                      onClick={() => toggleQuick(q)}
                    >
                      {t(`sms.excl.quick.${q.key}`)}
                      {/* Bound to the last word, so a narrow screen never
                          leaves the number alone on a line of its own. */}
                      {count === 'loading' && '\u00a0·\u00a0…'}
                      {typeof count === 'number' && `\u00a0·\u00a0−${formatNumber(count)}`}
                    </FilterChip>
                  )
                })}
              </Wrapper>
            </div>
            <p className="text-[11px] text-slate-500">
              {t('sms.excl.quickHint', { dates: quickDates })}
            </p>
          </Wrapper>
        )}

        {rules.length > 0 && (
          <p className="text-[11px] text-slate-500">{t('sms.excl.atFreeze')}</p>
        )}
      </Wrapper>

      {sheetRule && (
        <BottomSheet
          open
          title={exclusionSentence(sheetRule, t, ctx).label}
          onClose={closeSheet}
          closeLabel={t('sms.cond.close')}
          footer={<Button fullWidth variant="primary" onClick={closeSheet}>{t('sms.cond.done')}</Button>}
        >
          <Wrapper dir="column" gap="md">
            <SmsExclusionEditor
              rule={sheetRule}
              onChange={setSheetDraft}
              brandOptions={brandOptions}
              categoryOptions={categoryOptions}
              campaigns={campaigns}
              today={today}
            />
            {problemFor(sheetRule) && (
              <p className="text-xs text-amber-800">{problemFor(sheetRule)}</p>
            )}
          </Wrapper>
        </BottomSheet>
      )}
    </section>
  )
}
