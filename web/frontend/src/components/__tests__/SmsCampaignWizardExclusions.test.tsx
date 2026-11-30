import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { SmsCampaignWizard } from '../SmsCampaignWizard'
import { definitionToPreset, emptyDefinition, type AudienceDefinition } from '../../utils/smsConditions'
import type { SmsSegmentsResponse } from '../../types/api'

// The wizard with exclusions, against a fake server that applies them — the
// same arrangement as SmsCampaignWizard.test.tsx, cut to what this needs.

vi.hoisted(() => {
  const store = new Map<string, string>()
  Object.defineProperty(globalThis, 'localStorage', {
    configurable: true,
    value: {
      getItem: (k: string) => store.get(k) ?? null,
      setItem: (k: string, v: string) => void store.set(k, String(v)),
      removeItem: (k: string) => void store.delete(k),
      clear: () => store.clear(),
    },
  })
})

vi.mock('react-i18next', () => ({
  initReactI18next: { type: '3rdParty', init: () => {} },
  useTranslation: () => ({
    t: (key: string, opts?: Record<string, unknown>) =>
      opts ? `${key}(${JSON.stringify(opts)})` : key,
  }),
}))

const base: SmsSegmentsResponse = {
  campaign: 'default', salesType: 'retail', ltvBasis: 'margin',
  criteria: {
    maxRecencyDays: 3650, ltvBasis: 'margin', vipLtv: 5500, coreLtv: 2750,
    coreMinOrders: 2, reactivationMaxRecency: 120, holdoutPct: 10,
  },
  funnel: [
    { stage: 'customers', remaining: 20000 },
    { stage: 'uniquePhone', remaining: 9305 },
  ],
  segments: [{ tier: 'ALL', total: 9305, target: 8450, holdout: 855, totalLtv: 0, avgLtv: 1,
    totalRevenue: 0, totalMargin: 0, marginPct: 50, avgOrders: 2, avgRecencyDays: 60 }],
  groups: [{ group: 1, matched: 9878, recipients: 9305, onlyHere: 9305 }],
  totals: { customers: 9305, target: 8450, holdout: 855 },
  truncated: false,
}

// Whether the fake server knows `exclude`. One that does not drops it, as
// FastAPI drops any parameter it was not told about.
let serverKnowsExclude = true
const segmentParams: string[] = []

function answer(params: string): SmsSegmentsResponse {
  const q = new URLSearchParams(params)
  if (q.has('follow_up_of')) {
    return { ...base, followUpOf: q.get('follow_up_of'), groups: undefined }
  }
  const raw = q.get('exclude')
  if (!raw || !serverKnowsExclude) return base
  const rules = JSON.parse(raw) as unknown[]
  // Each rule takes 449 numbers, 405 of them targets; none shared.
  const removed = 449 * rules.length
  const after = 9305 - removed
  return {
    ...base,
    exclusions: rules.map((_, i) => ({ rule: i + 1, matched: 539, removed: 449, removedTarget: 405, onlyHere: 449 })),
    funnel: [...base.funnel, { stage: 'notExcluded', remaining: after }],
    totals: { customers: after, target: 8450 - 405 * rules.length, holdout: 855 - 44 * rules.length },
  }
}

const createMutate = vi.fn()
const hoursAgo = (h: number) => new Date(Date.now() - h * 3600 * 1000).toISOString()
const campaigns = [{
  campaign: 'bf-push', ltvBasis: 'margin' as const, salesType: 'retail', holdoutPct: 10,
  promocode: null, exportedAt: hoursAgo(20), sentAt: hoursAgo(20), notes: null,
  members: 1000, target: 900, holdout: 100, recipientsSent: 880, followUpOf: null,
}]

vi.mock('../../hooks/useApi', () => ({
  useSmsSegments: (params: string) => {
    segmentParams.push(params)
    return { data: answer(params), isLoading: false, error: null, refetch: vi.fn() }
  },
  useSmsAudienceCounts: (items: Array<{ key: string; params: string | null }>) =>
    Object.fromEntries(items.filter((i) => i.params != null)
      .map((i) => [i.key, { status: 'done', data: answer(i.params!) }])),
  useSmsCampaigns: () => ({ data: { campaigns } }),
  useSmsAudiencePresets: () => ({ data: { presets: [] } }),
  useSaveSmsAudiencePreset: () => ({ mutate: vi.fn(), isPending: false }),
  useDeleteSmsAudiencePreset: () => ({ mutate: vi.fn(), isPending: false }),
  useCreateSmsCampaign: () => ({ mutate: createMutate, isPending: false }),
  useBrands: () => ({ data: [{ name: 'Anua' }] }),
  useCategories: () => ({ data: [{ id: 10, name: 'Face care' }] }),
  useSmsChannels: () => ({
    data: { sms: true, viber: false, smsSender: 'KoreanStory', viberSender: null, pricePerPart: 1.28 },
  }),
  useSendTestSms: () => ({ mutate: vi.fn(), isPending: false }),
  useSendSmsCampaign: () => ({ mutate: vi.fn(), isPending: false }),
  useSmsSendProgress: () => ({ data: undefined }),
  useSendRestOfSmsCampaign: () => ({ mutate: vi.fn(), isPending: false }),
  useSmsBalance: () => ({ data: undefined, isLoading: false }),
}))

vi.mock('../Toast', () => ({ useToast: () => ({ addToast: vi.fn() }) }))

beforeEach(() => {
  segmentParams.length = 0
  createMutate.mockClear()
  serverKnowsExclude = true
  sessionStorage.clear()
})

/** Open the wizard on an audience, the way a reload does: from the draft. */
function openOn(audience: AudienceDefinition, followUpOf = '') {
  sessionStorage.setItem('sms.campaignDraft.v2', JSON.stringify({
    audience: definitionToPreset(audience), campaign: 'bf-rest', promocode: '', text: '',
    presetName: '', followUp: Boolean(followUpOf), followUpOf,
  }))
  render(<SmsCampaignWizard onClose={vi.fn()} />)
}

const lastPreview = () => new URLSearchParams(segmentParams[segmentParams.length - 1])
const nextButton = () => screen.getByRole('button', { name: /^sms\.wizardNext/ })
const everyone: AudienceDefinition = {
  ...emptyDefinition(),
  groups: [{ id: 'g', conditions: [{ id: 'o', type: 'orders', op: 'atLeast', count: 1, countMax: null, period: { kind: 'all' } }] }],
}
const lastWeek: AudienceDefinition = {
  ...everyone,
  exclusions: [{ id: 'x', kind: 'bought', period: { kind: 'last', days: 7 },
    brands: [], categoryIds: [], promocode: '', sourceIds: [] }],
}

describe('the wizard with exclusions', () => {
  it('asks the preview with them, and counts every number after them', async () => {
    openOn(lastWeek)
    await waitFor(() => expect(lastPreview().get('exclude')).toBe('[{"kind":"bought","period_days":7}]'),
      { timeout: 2000 })
    // The bar says how many numbers they took, and Next counts what is left.
    await waitFor(() => expect(screen.getByText(/sms\.bar\.excluded\(\{"n":"449"/)).toBeTruthy(),
      { timeout: 2000 })
    expect(nextButton().textContent).toContain('"n":"8,045"')
    // Under the rule, what it removes.
    expect(screen.getByText(/^sms\.excl\.count\(.*"n":"449".*"target":"405"/)).toBeTruthy()
  })

  it('adds a quick pick to the query in one tap', async () => {
    openOn(everyone)
    await waitFor(() => expect(lastPreview().has('max_recency_days')).toBe(true), { timeout: 2000 })
    expect(lastPreview().has('exclude')).toBe(false)
    await userEvent.click(screen.getByRole('button', { name: /^sms\.excl\.quick\.sms3/ }))
    await waitFor(() => expect(lastPreview().get('exclude')).toBe('[{"kind":"sms","days":3}]'),
      { timeout: 2000 })
  })

  it('leaves an unfinished rule out of the query and holds the step on it', async () => {
    openOn(everyone)
    const region = screen.getByRole('region', { name: 'sms.excl.title' })
    await userEvent.click(within(region).getByRole('button', { name: 'sms.excl.add' }))
    await userEvent.click(screen.getByRole('button', { name: /^sms\.excl\.menu\.bought/ }))
    await waitFor(() => expect(screen.getByText('sms.blocked.exclusion')).toBeTruthy(), { timeout: 2000 })
    expect(lastPreview().has('exclude')).toBe(false)
    expect(nextButton().hasAttribute('disabled')).toBe(true)
  })

  it('will not pass a preview that came back without counting the rules it was sent', async () => {
    serverKnowsExclude = false
    openOn(lastWeek)
    await waitFor(() => expect(screen.getByText('sms.blocked.exclusionsIgnored')).toBeTruthy(),
      { timeout: 2000 })
    expect(nextButton().hasAttribute('disabled')).toBe(true)
  })

  it('freezes the same exclusions the preview counted', async () => {
    openOn(lastWeek)
    const next = async () => {
      await waitFor(() => expect(nextButton().hasAttribute('disabled')).toBe(false), { timeout: 2000 })
      await userEvent.click(nextButton())
    }
    await next()                                        // → control
    await next()                                        // → message
    await userEvent.type(screen.getByRole('textbox', { name: /sms\.messageText/ }), 'Знижка')
    await next()                                        // → launch
    expect(screen.getByText('sms.excl.atFreeze')).toBeTruthy()
    await userEvent.click(screen.getByRole('button', { name: 'sms.createCampaign' }))
    const frozen = new URLSearchParams(createMutate.mock.calls[0][0] as string)
    expect(frozen.get('exclude')).toBe('[{"kind":"bought","period_days":7}]')
    expect(frozen.get('campaign')).toBe('bf-rest')
  })

  it('has no block in a follow-up, and sends none of the draft’s rules', async () => {
    openOn(lastWeek, 'bf-push')
    await waitFor(() => expect(lastPreview().get('follow_up_of')).toBe('bf-push'), { timeout: 2000 })
    expect([...lastPreview().keys()]).toEqual(['follow_up_of'])
    expect(screen.queryByRole('region', { name: 'sms.excl.title' })).toBeNull()
  })
})
