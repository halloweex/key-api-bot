import { afterEach, beforeEach, describe, it, expect } from 'vitest'
import i18n from '../../lib/i18n'
import {
  appliedExclusions, applyTemplate, definitionFromFrozen, definitionFromPreset, definitionToCriteria,
  definitionToPreset, emptyDefinition, exclusionDays, exclusionProblem, exclusionToParam,
  hasAbsoluteDates, lastSentDate, MAX_EXCLUSION_RULES, newExclusion, QUICK_EXCLUSIONS,
  quickExclusion, sameExclusion, shiftDates, unfinishedExclusions,
  type AudienceDefinition, type BoughtExclusion, type ExclusionRule,
} from '../smsConditions'
import { audienceToParams } from '../smsAudience'
import {
  audienceSentence, describeExcludeRules, describeFrozenCriteria, exclusionNamed,
} from '../smsConditionText'
import { loadDraft, saveDraft, emptyDraft } from '../smsDraft'
import { diagnoseGroup, diagnosisProbes, EXCLUDED } from '../smsGroupDiagnosis'

// Every relative date below is resolved against this day.
const TODAY = '2026-11-30'

const bought = (over: Partial<BoughtExclusion> = {}): BoughtExclusion => ({
  id: 'b', kind: 'bought', period: { kind: 'last', days: 7 },
  brands: [], categoryIds: [], promocode: '', sourceIds: [], ...over,
})
const smsDays = (days: number | null, id = 's'): ExclusionRule => ({ id, kind: 'sms', days })
const smsCampaign = (campaign: string, id = 'c'): ExclusionRule => ({ id, kind: 'sms', campaign })

const withRules = (...exclusions: ExclusionRule[]): AudienceDefinition => ({
  ...emptyDefinition(),
  groups: [{ id: 'g', conditions: [{ id: 'o', type: 'orders', op: 'atLeast', count: 1, countMax: null, period: { kind: 'all' } }] }],
  exclusions,
})

function params(d: AudienceDefinition): URLSearchParams {
  return new URLSearchParams(audienceToParams(definitionToCriteria(d, TODAY)))
}
function excludeOf(d: AudienceDefinition): unknown {
  const raw = params(d).get('exclude')
  return raw === null ? null : JSON.parse(raw)
}
/** A rule without its id, which is the page's and never stored. */
const shape = (r: ExclusionRule) => {
  const rest: Record<string, unknown> = { ...r }
  delete rest.id
  return rest
}

describe('an exclusion to the server', () => {
  it('sends each period form of "bought" in the server shape', () => {
    expect(exclusionToParam(bought())).toEqual({ kind: 'bought', period_days: 7 })
    expect(exclusionToParam(bought({ period: { kind: 'range', from: '2026-11-26', to: '2026-11-30' } })))
      .toEqual({ kind: 'bought', period_from: '2026-11-26', period_to: '2026-11-30' })
    // Either end of a range may be open, never both.
    expect(exclusionToParam(bought({ period: { kind: 'range', from: '2026-11-26', to: '' } })))
      .toEqual({ kind: 'bought', period_from: '2026-11-26' })
    expect(exclusionToParam(bought({ period: { kind: 'range', from: '', to: '2026-11-25' } })))
      .toEqual({ kind: 'bought', period_to: '2026-11-25' })
    // All time sends no period at all.
    expect(exclusionToParam(bought({ period: { kind: 'all' }, brands: ['Anua'] })))
      .toEqual({ kind: 'bought', brands: ['Anua'] })
  })

  it('sends what was bought and where, snake case, and nothing that was not set', () => {
    expect(exclusionToParam(bought({
      brands: ['Anua', 'COSRX'], categoryIds: [10], promocode: '  KS-BF ', sourceIds: [1, 7],
    }))).toEqual({
      kind: 'bought', period_days: 7, brands: ['Anua', 'COSRX'], category_ids: [10],
      promocode: 'KS-BF', source_ids: [1, 7],
    })
  })

  it('sends "got an SMS" as days or as a campaign, never both', () => {
    expect(exclusionToParam(smsDays(3))).toEqual({ kind: 'sms', days: 3 })
    expect(exclusionToParam(smsCampaign(' black-friday '))).toEqual({ kind: 'sms', campaign: 'black-friday' })
  })

  it('rides the query as one JSON array beside the groups', () => {
    const d = withRules(bought(), smsDays(3))
    expect(excludeOf(d)).toEqual([{ kind: 'bought', period_days: 7 }, { kind: 'sms', days: 3 }])
    // The CSV and the freeze are the same query string, campaign name aside.
    expect(new URLSearchParams(audienceToParams(definitionToCriteria(d, TODAY), { campaign: 'bf' }))
      .get('exclude')).toBe(params(d).get('exclude'))
  })

  it('asks exactly what it asked before exclusions when there are none', () => {
    const none = withRules()
    expect(params(none).has('exclude')).toBe(false)
    expect('exclude' in definitionToCriteria(none, TODAY)).toBe(false)
    // An audience object from before the field existed asks the same.
    const { exclusions: _gone, ...legacy } = none
    void _gone
    expect(audienceToParams(definitionToCriteria(legacy as AudienceDefinition, TODAY)))
      .toBe(audienceToParams(definitionToCriteria(none, TODAY)))
  })
})

describe('an unfinished exclusion', () => {
  it('is left out of the query, by position, and holds the step', () => {
    const d = withRules(bought({ id: 'a', period: { kind: 'last', days: null } }), smsDays(3, 'z'))
    expect(excludeOf(d)).toEqual([{ kind: 'sms', days: 3 }])
    expect(unfinishedExclusions(d)).toEqual([{ rule: 1, id: 'a', problem: 'incomplete' }])
    expect(appliedExclusions(d).map((r) => r.id)).toEqual(['z'])
  })

  it('starts unfinished: nothing is excluded by a default nobody picked', () => {
    expect(exclusionProblem(newExclusion('bought'))).toBe('incomplete')
    expect(exclusionProblem(newExclusion('sms'))).toBe('incomplete')
    expect(excludeOf(withRules(newExclusion('bought'), newExclusion('sms')))).toBeNull()
  })

  it('names what is wrong with it', () => {
    expect(exclusionProblem(bought({ period: { kind: 'range', from: '2026-11-30', to: '2026-11-01' } })))
      .toBe('inverted')
    expect(exclusionProblem(bought({ period: { kind: 'range', from: '', to: '' } }))).toBe('incomplete')
    expect(exclusionProblem(bought({ period: { kind: 'last', days: 0 } }))).toBe('incomplete')
    expect(exclusionProblem(smsDays(0))).toBe('incomplete')
    expect(exclusionProblem(smsDays(366))).toBe('incomplete')
    expect(exclusionProblem(smsDays(365))).toBeNull()
    expect(exclusionProblem(smsCampaign('  '))).toBe('incomplete')
  })

  it('refuses "bought anything, ever" — every buyer here has', () => {
    expect(exclusionProblem(bought({ period: { kind: 'all' } }))).toBe('everyone')
    // Anything named makes it a real rule.
    expect(exclusionProblem(bought({ period: { kind: 'all' }, sourceIds: [7] }))).toBeNull()
    expect(exclusionProblem(bought({ period: { kind: 'all' }, promocode: 'KS' }))).toBeNull()
  })
})

describe('presets and drafts carry the exclusions', () => {
  it('stores the page shape, without ids, and reads it back as it was', () => {
    const rules = [
      bought({ id: 'b1', period: { kind: 'range', from: '2026-11-26', to: '2026-11-30' }, brands: ['Anua'] }),
      smsDays(3, 's1'),
      smsCampaign('black-friday', 'c1'),
    ]
    const stored = JSON.parse(JSON.stringify(definitionToPreset(withRules(...rules), TODAY)))
    expect(stored.exclusions).toEqual(rules.map(shape))
    // The server's shape is not stored beside it.
    expect(stored).not.toHaveProperty('exclude')
    const back = definitionFromPreset(stored)
    expect(back.exclusions.map(shape)).toEqual(rules.map(shape))
    // Relative stays relative: "the last 7 days" is still 7, not dates.
    const relative = definitionFromPreset(JSON.parse(JSON.stringify(
      definitionToPreset(withRules(bought()), TODAY))))
    expect(relative.exclusions[0]).toMatchObject({ kind: 'bought', period: { kind: 'last', days: 7 } })
    expect(back.exclusions[0].id).not.toBe('b1')
  })

  it('keeps an unfinished rule unfinished, so a reload does not apply it', () => {
    const stored = definitionToPreset(withRules(bought({ period: { kind: 'last', days: null } })), TODAY)
    const back = definitionFromPreset(JSON.parse(JSON.stringify(stored)))
    expect(back.exclusions).toHaveLength(1)
    expect(exclusionProblem(back.exclusions[0])).toBe('incomplete')
  })

  it('stores an audience without exclusions exactly as before them', () => {
    const stored = definitionToPreset(withRules(), TODAY)
    expect(stored).not.toHaveProperty('exclusions')
    expect(stored).not.toHaveProperty('exclude')
  })

  it('opens presets from before exclusions with none', () => {
    // Before conditions and groups.
    expect(definitionFromPreset({ grouping: 'single', filters: { brands: ['Anua'] } }).exclusions)
      .toEqual([])
    // With conditions, before exclusions.
    expect(definitionFromPreset({
      groups: [{ maxRecencyDays: 3650, filters: {}, conditions: [{ type: 'city', cities: ['Київ'] }] }],
    }).exclusions).toEqual([])
    expect(definitionFromPreset(null).exclusions).toEqual([])
  })

  it('reads the server shape if that is all a preset has, and drops what it does not know', () => {
    const back = definitionFromPreset({
      grouping: 'single',
      exclude: [{ kind: 'bought', period_days: 14, brands: ['Anua'] }, { kind: 'astrology' }],
    })
    expect(back.exclusions.map(shape)).toEqual([shape(bought({ period: { kind: 'last', days: 14 }, brands: ['Anua'] }))])
    const garbage = definitionFromPreset({
      exclusions: [null, 7, { kind: 'sms', days: 3 }, { kind: 'sms', campaign: 'x' },
        { kind: 'bought', period: { kind: 'all' }, brands: ['A'] }, { kind: 'sms', days: 1 }],
    })
    // At most three, the server's limit.
    expect(garbage.exclusions).toHaveLength(MAX_EXCLUSION_RULES)
    expect(garbage.exclusions.map(shape)).toEqual([
      { kind: 'sms', days: 3 }, { kind: 'sms', campaign: 'x' },
      shape(bought({ period: { kind: 'all' }, brands: ['A'] })),
    ])
  })

  describe('the session draft', () => {
    beforeEach(() => sessionStorage.clear())

    it('survives a reload with its exclusions, under the same key', () => {
      const draft = emptyDraft()
      draft.audience = withRules(bought(), smsCampaign('black-friday'))
      saveDraft(draft)
      expect(sessionStorage.getItem('sms.campaignDraft.v2')).not.toBeNull()
      expect(loadDraft().audience.exclusions.map(shape))
        .toEqual([shape(bought()), shape(smsCampaign('black-friday'))])
    })

    it('opens a draft from before exclusions with none', () => {
      sessionStorage.setItem('sms.campaignDraft.v2', JSON.stringify({
        campaign: 'old', audience: { grouping: 'single', groups: [{ maxRecencyDays: 3650, filters: {}, conditions: [] }] },
      }))
      expect(loadDraft().audience.exclusions).toEqual([])
      sessionStorage.clear()
      sessionStorage.setItem('sms.campaignDraft.v1', JSON.stringify({ audience: { grouping: 'single' } }))
      expect(loadDraft().audience.exclusions).toEqual([])
    })
  })
})

describe('a frozen campaign', () => {
  const frozen = {
    grouping: 'single', ltvBasis: 'margin', holdoutPct: 10,
    groups: [{ maxRecencyDays: 3650, filters: { orders_min: 1 } }],
    exclude: [
      { kind: 'bought', period_days: 7, resolved: { from: '2026-11-23', to: '2026-11-30' } },
      { kind: 'sms', days: 3, resolved: { since: '2026-11-27' } },
      { kind: 'sms', campaign: 'black-friday' },
    ],
  }

  it('loads its exclusions as the same question asked today', () => {
    expect(definitionFromFrozen(frozen).exclusions.map(shape)).toEqual([
      shape(bought()), { kind: 'sms', days: 3 }, { kind: 'sms', campaign: 'black-friday' },
    ])
  })

  it('reads dates and every content field, in either case', () => {
    const loaded = definitionFromFrozen({
      exclude: [
        { kind: 'bought', period_from: '2026-11-26', category_ids: [10], source_ids: [7], promocode: 'KS' },
        { kind: 'bought', periodFrom: '2026-11-01', periodTo: '2026-11-15', categoryIds: [3], sourceIds: [1] },
      ],
    })
    expect(loaded.exclusions.map(shape)).toEqual([
      shape(bought({ period: { kind: 'range', from: '2026-11-26', to: '' }, categoryIds: [10], sourceIds: [7], promocode: 'KS' })),
      shape(bought({ period: { kind: 'range', from: '2026-11-01', to: '2026-11-15' }, categoryIds: [3], sourceIds: [1] })),
    ])
  })

  it('from before exclusions loads with none', () => {
    expect(definitionFromFrozen({ grouping: 'single', groups: [] }).exclusions).toEqual([])
    expect(definitionFromFrozen(undefined).exclusions).toEqual([])
  })

  afterEach(() => { void i18n.changeLanguage('en') })
  const t = (key: string, opts?: Record<string, unknown>) => i18n.t(key, opts) as string
  const plain = (s: string) => s.replace(/[\u00a0\u202f]/g, ' ')

  it('says each exclusion with the dates it was frozen with', async () => {
    await i18n.changeLanguage('ru')
    expect(describeExcludeRules(frozen.exclude, t).map(plain)).toEqual([
      'купил(а) что-нибудь с 23 нояб по 30 нояб 2026',
      'получил(а) SMS с 27 нояб 2026',
      'получил(а) SMS в кампании «black-friday»',
    ])
    const lines = describeFrozenCriteria(frozen, t).map(plain)
    expect(lines.slice(-3)).toEqual([
      'Кроме: купил(а) что-нибудь с 23 нояб по 30 нояб 2026',
      'Кроме: получил(а) SMS с 27 нояб 2026',
      'Кроме: получил(а) SMS в кампании «black-friday»',
    ])
    // The audience line itself does not say them a second time, relatively.
    expect(lines[1]).not.toContain('кроме')
  })

  it('says a rule recorded without dates as it was set', () => {
    expect(describeExcludeRules([{ kind: 'bought', period_days: 7 }], t))
      .toEqual(['bought anything in the last 7 days'])
    expect(describeExcludeRules(undefined, t)).toEqual([])
  })
})

describe('the words', () => {
  afterEach(() => { void i18n.changeLanguage('en') })
  const t = (key: string, opts?: Record<string, unknown>) => i18n.t(key, opts) as string
  const plain = (s: string) => s.replace(/[\u00a0\u202f]/g, ' ')

  it('says each rule as one sentence', async () => {
    await i18n.changeLanguage('ru')
    expect(exclusionNamed(bought(), t)).toBe('Купил(а) что-нибудь за последние 7 дней')
    expect(plain(exclusionNamed(bought({
      brands: ['Anua'], period: { kind: 'range', from: '2026-11-26', to: '2026-11-30' },
    }), t))).toBe('Купил(а) бренд Anua с 26 нояб по 30 нояб 2026')
    expect(exclusionNamed(bought({ sourceIds: [7] }), t))
      .toBe('Купил(а) что-нибудь в канале Офлайн-магазин за последние 7 дней')
    expect(exclusionNamed(smsDays(3), t)).toBe('Получил(а) SMS за последние 3 дня')
    expect(exclusionNamed(smsCampaign('black-friday'), t)).toBe('Получил(а) SMS в кампании «black-friday»')
  })

  it('closes the audience sentence with the finished rules, ORed', async () => {
    await i18n.changeLanguage('ru')
    const d = withRules(bought(), smsDays(null), smsDays(3, 'z'))
    expect(audienceSentence(d, t, { count: 8856 }).replace(/\u00a0/g, ' ')).toBe(
      'Клиенты, у которых 1+ заказ за всё время, кроме тех, кто купил(а) что-нибудь '
      + 'за последние 7 дней или получил(а) SMS за последние 3 дня — 8 856 человек',
    )
    expect(audienceSentence(withRules(), t)).toBe('Клиенты, у которых 1+ заказ за всё время')
  })
})

describe('quick exclusions', () => {
  it('are the three the owner approved, the last campaign one only once a campaign went out', () => {
    expect(QUICK_EXCLUSIONS).toEqual(['bought7', 'boughtSinceLast', 'sms3'])
    expect(quickExclusion('bought7', null)).toMatchObject({ kind: 'bought', period: { kind: 'last', days: 7 } })
    expect(quickExclusion('sms3', null)).toMatchObject({ kind: 'sms', days: 3 })
    expect(quickExclusion('boughtSinceLast', null)).toBeNull()
    expect(quickExclusion('boughtSinceLast', '2026-11-26'))
      .toMatchObject({ kind: 'bought', period: { kind: 'range', from: '2026-11-26', to: '' } })
  })

  it('date "after the last campaign" by the Kyiv day it went out', () => {
    expect(lastSentDate([
      { sentAt: '2026-11-20T10:00:00Z' },
      // 22:30 UTC on the 25th is already the 26th in Kyiv.
      { sentAt: '2026-11-25T22:30:00Z' },
      { sentAt: null },
    ])).toBe('2026-11-26')
    expect(lastSentDate([{ sentAt: null }])).toBeNull()
  })

  it('know a rule already set, whatever its id', () => {
    const pick = quickExclusion('bought7', null)!
    expect(sameExclusion(pick, bought({ id: 'other' }))).toBe(true)
    expect(sameExclusion(pick, bought({ period: { kind: 'last', days: 8 } }))).toBe(false)
    // An unfinished rule is the same as nothing.
    expect(sameExclusion(newExclusion('bought'), newExclusion('bought'))).toBe(false)
    expect(exclusionDays(pick)).toBe(7)
    expect(exclusionDays(smsCampaign('x'))).toBeNull()
  })
})

describe('the rest of the audience keeps them', () => {
  it('a template replaces the groups and keeps the exclusions', () => {
    const { definition } = applyTemplate('repeat', withRules(bought()))
    expect(definition.exclusions.map(shape)).toEqual([shape(bought())])
  })

  it('a past campaign moved to today moves its exclusion dates too', () => {
    const d = withRules(bought({ period: { kind: 'range', from: '2026-11-26', to: '2026-11-30' } }), smsDays(3))
    expect(hasAbsoluteDates(d)).toBe(true)
    expect(hasAbsoluteDates(withRules(bought(), smsDays(3)))).toBe(false)
    expect(shiftDates(d, 7).exclusions.map(shape)).toEqual([
      shape(bought({ period: { kind: 'range', from: '2026-12-03', to: '2026-12-07' } })),
      { kind: 'sms', days: 3 },
    ])
  })
})

describe('which condition emptied a group, with exclusions', () => {
  const emptyGroup = (...exclusions: ExclusionRule[]): AudienceDefinition => ({
    ...emptyDefinition(),
    groups: [{ id: 'g', conditions: [
      { id: 'a', type: 'orders', op: 'atLeast', count: 2, countMax: null, period: { kind: 'all' } },
      { id: 'l', type: 'lastOrder', when: { kind: 'within', days: 30 } },
    ] }],
    exclusions,
  })

  it('asks "nobody" without the exclusions, which change nothing it reads', () => {
    for (const probe of diagnosisProbes(emptyGroup(bought()), 0, 'nobody', TODAY)) {
      expect(new URLSearchParams(probe.params).has('exclude')).toBe(false)
    }
  })

  it('asks "unreachable" with them, and once without them', () => {
    const probes = diagnosisProbes(emptyGroup(bought()), 0, 'unreachable', TODAY)
    expect(probes.map((p) => p.without)).toEqual(['a', 'l', EXCLUDED])
    expect(probes.slice(0, 2).every((p) => new URLSearchParams(p.params).has('exclude'))).toBe(true)
    expect(new URLSearchParams(probes[2].params).has('exclude')).toBe(false)
  })

  it('names the exclusions when they take everybody the group reaches', () => {
    const d = emptyGroup(bought())
    expect(diagnoseGroup(d, 0, 'unreachable', { a: 0, l: 0, [EXCLUDED]: 312 }))
      .toEqual({ kind: 'excluded', without: 312 })
    expect(diagnoseGroup(d, 0, 'unreachable', { a: 0, l: 0 })).toBe('pending')
  })
})
