import { describe, it, expect, vi } from 'vitest'
import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import type { SmsCampaignResultsResponse, SmsComparison, SmsGroupStats } from '../../types/api'

// src/lib/i18n.ts reads localStorage while the module is being imported, and
// jsdom here exposes the object without its methods.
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

const results = vi.hoisted(() => ({
  current: null as SmsCampaignResultsResponse | null,
  /** The campaign name each read asked for, in order. */
  asked: [] as (string | null)[],
}))

vi.mock('../../hooks/useApi', () => ({
  useSmsCampaigns: () => ({
    data: { campaigns: [{ campaign: 'aug-promo', sentAt: '2026-08-05T15:03:00Z' }] },
  }),
  useSmsCampaignResults: (campaign: string | null) => {
    results.asked.push(campaign)
    // Data comes back only for the campaign it belongs to, as the server does.
    const data = results.current && results.current.campaign === campaign
      ? results.current : null
    return { data, isLoading: false, error: null }
  },
}))

import { SmsCampaignResults } from '../SmsCampaignResults'

function stats(over: Partial<SmsGroupStats> = {}): SmsGroupStats {
  return {
    contacts: 1000, converted: 40, orders: 45, revenue: 90000, margin: 30000,
    promoOrders: 0, delivered: 990, undelivered: 10, notSent: 0, ...over,
  }
}

function comparison(over: Partial<SmsComparison> = {}): SmsComparison {
  return {
    conversionTarget: 4, conversionHoldout: 3, liftPp: 1,
    liftRelativePct: 33, ci95Pp: [-0.6, 2.6], pValue: 0.21, significant: false,
    verdictReady: true, eventsTarget: 40, eventsHoldout: 4, minEvents: 5,
    incrementalRevenuePerContact: 12, incrementalMarginPerContact: 4,
    incrementalRevenueTotal: 12000, incrementalMarginTotal: 4000, ...over,
  }
}

function response(over: Partial<SmsCampaignResultsResponse> = {}): SmsCampaignResultsResponse {
  return {
    campaign: 'aug-promo', sentAt: '2026-08-05T15:03:00Z', windowDays: 30,
    ltvBasis: 'margin', holdoutPct: 10, promocode: null, costTotal: null,
    overall: { target: stats(), holdout: stats({ contacts: 120, converted: 4 }), comparison: comparison() },
    segments: [
      { tier: 'VIP', target: stats(), holdout: stats({ contacts: 40, converted: 2 }), comparison: comparison() },
      { tier: 'CORE', target: stats(), holdout: stats({ contacts: 40, converted: 1 }), comparison: comparison() },
    ],
    ...over,
  }
}

function renderWith(data: SmsCampaignResultsResponse) {
  results.current = data
  results.asked.length = 0
  return render(<SmsCampaignResults />)
}

describe('SmsCampaignResults', () => {
  it('puts every arm on one row, totals first', () => {
    renderWith(response())

    const rows = screen.getAllByRole('row')
    // header + overall + two tiers
    expect(rows).toHaveLength(4)
    expect(within(rows[1]).getByText('sms.overall')).toBeTruthy()
    expect(within(rows[2]).getByText('sms.tier.VIP')).toBeTruthy()
  })

  it('prints each rate over the counts it came from', () => {
    renderWith(response())

    const overall = screen.getAllByRole('row')[1]
    expect(within(overall).getByText('4.0%')).toBeTruthy()   // 40 / 1000 messaged
    expect(within(overall).getByText('3.3%')).toBeTruthy()   // 4 / 120 control
    // Buyers out of the arm, said as such: "21 / 8 403" read as 21 recipients.
    expect(within(overall).getByText('sms.boughtOf({"bought":"40","of":"1,000"})')).toBeTruthy()
    // Each arm's own revenue, in both cells (the fixture gives both ₴90 000).
    expect(within(overall).getAllByText('sms.armRevenue({"revenue":"₴90,000"})')).toHaveLength(2)
  })

  it('says the campaign is unmeasured when no interval clears zero', () => {
    // Said once, in the lead. It used to be said again in a banner, again in
    // a badge on the totals row, and again under all four money cells.
    renderWith(response())
    expect(screen.getByText(/sms\.headlineWhyWide/)).toBeTruthy()
  })

  it('drops that notice as soon as one arm shows an effect', () => {
    renderWith(response({
      overall: {
        target: stats(),
        holdout: stats({ contacts: 120, converted: 4 }),
        comparison: comparison({ ci95Pp: [0.4, 3.1], pValue: 0.01, significant: true }),
      },
    }))

    expect(screen.queryByText(/sms\.headlineWhy(Wide|Early)/)).toBeNull()
    expect(screen.getByText(/sms\.headlineWhyProven/)).toBeTruthy()
  })

  it('marks a proven lift and leaves an unproven one plain', () => {
    const { container } = renderWith(response({
      overall: {
        target: stats(),
        holdout: stats({ contacts: 120, converted: 4 }),
        comparison: comparison({ ci95Pp: [0.4, 3.1], significant: true }),
      },
    }))

    const overall = screen.getAllByRole('row')[1]
    expect(within(overall).getByText('+1.0').className).toContain('emerald')
    // The tiers below are still unproven, so nothing there may read as a win.
    expect(container.querySelectorAll('td .text-emerald-700')).toHaveLength(1)
  })

  it('says so in the row when a segment has no control to compare against', () => {
    renderWith(response({
      segments: [
        { tier: 'VIP', target: stats(), holdout: stats({ contacts: 0, converted: 0 }), comparison: null },
        { tier: 'CORE', target: stats(), holdout: stats({ contacts: 40, converted: 1 }), comparison: comparison() },
      ],
    }))

    expect(screen.getByText('sms.noControlInSegment')).toBeTruthy()
  })

  it('shows the totals with the per-contact figure they scale from', () => {
    renderWith(response())

    const overall = screen.getAllByRole('row')[1]
    expect(within(overall).getByText('₴12,000')).toBeTruthy()
    expect(within(overall).getByText('12.00 sms.perContact')).toBeTruthy()
    expect(within(overall).getByText('₴4,000')).toBeTruthy()
  })

  it('says "too early" rather than "no effect" while the control is thin', () => {
    renderWith(response({
      overall: {
        target: stats(),
        holdout: stats({ contacts: 120, converted: 1 }),
        comparison: comparison({ verdictReady: false, eventsHoldout: 1 }),
      },
    }))

    // The weaker sentence, and the count that explains it.
    expect(screen.getByText(/sms\.headlineWhyEarly.*"n":1/)).toBeTruthy()
    expect(screen.queryByText(/sms\.headlineWhyWide/)).toBeNull()
  })

  it('picks the banner that matches why nothing is proven', () => {
    const thin = { verdictReady: false, eventsHoldout: 1 }
    renderWith(response({
      overall: {
        target: stats(), holdout: stats({ contacts: 120, converted: 1 }),
        comparison: comparison(thin),
      },
      segments: [{
        tier: 'VIP', target: stats(), holdout: stats({ contacts: 40, converted: 0 }),
        comparison: comparison({ verdictReady: false, eventsHoldout: 0 }),
      }],
    }))
    expect(screen.getByText(/sms\.headlineWhyEarly/)).toBeTruthy()
    expect(screen.queryByText(/sms\.headlineWhyWide/)).toBeNull()
  })

  it('falls back to the wider-interval wording once the arms have bought', () => {
    renderWith(response())   // verdictReady, nothing significant
    expect(screen.getByText(/sms\.headlineWhyWide/)).toBeTruthy()
    expect(screen.queryByText(/sms\.headlineWhyEarly/)).toBeNull()
  })

  it('never paints a lift green while the verdict is withheld', () => {
    const { container } = renderWith(response({
      overall: {
        target: stats(),
        holdout: stats({ contacts: 120, converted: 0 }),
        // An interval clear of zero, but on an arm that has not bought.
        comparison: comparison({
          ci95Pp: [0.4, 3.1], significant: false,
          verdictReady: false, eventsHoldout: 0,
        }),
      },
    }))

    expect(container.querySelectorAll('td .text-emerald-700')).toHaveLength(0)
  })

  it('marks the money as an estimate while the verdict is withheld', () => {
    renderWith(response({
      overall: {
        target: stats(),
        holdout: stats({ contacts: 120, converted: 1 }),
        comparison: comparison({ verdictReady: false, eventsHoldout: 1 }),
      },
    }))

    const overall = screen.getAllByRole('row')[1]
    // Still printed — watching it move is the point — but greyed, with the
    // caveat carried once by the lead rather than captioned four times.
    expect(within(overall).getByText('₴12,000').className).toContain('slate-400')
    expect(screen.getByText(/sms\.headlineWhyEarly/)).toBeTruthy()
  })

  it('gives the money its full weight once a verdict is offered', () => {
    renderWith(response())

    const overall = screen.getAllByRole('row')[1]
    expect(within(overall).getByText('₴12,000').className).toContain('slate-800')
    expect(within(overall).getByText('12.00 sms.perContact')).toBeTruthy()
  })

  it('states whether the campaign covered what it cost', () => {
    renderWith(response({ costTotal: 5000 }))
    // 4 000 added margin against 5 000 spent — it did not. Said in the lead,
    // where the money is, instead of on a line of its own below the table.
    expect(screen.getByText(/sms\.headlineShort.*1,000/)).toBeTruthy()
  })

  it('says nothing about payback when no cost was recorded', () => {
    renderWith(response())          // costTotal: null
    expect(screen.queryByText(/sms\.headlinePaidBack|sms\.headlineShort/)).toBeNull()
  })

  it('marks the payback as an estimate while the verdict is withheld', () => {
    renderWith(response({
      costTotal: 1000,
      overall: {
        target: stats(), holdout: stats({ contacts: 120, converted: 1 }),
        comparison: comparison({ verdictReady: false, eventsHoldout: 1 }),
      },
    }))
    expect(screen.getByText(/sms\.headlineWhyEarly/)).toBeTruthy()
  })

  it('draws no table at all until the results have loaded', () => {
    results.current = null
    render(<SmsCampaignResults />)
    expect(screen.queryByRole('table')).toBeNull()
  })
})

// ─── What the block says before the apparatus ───────────────────────────────

describe('SmsCampaignResults, read by someone who is not a statistician', () => {
  it('answers in a sentence before showing any table', () => {
    renderWith(response({ costTotal: 5374.72 }))
    // The lead line names the money, not the percentage points it came from.
    expect(screen.getByText(/sms\.headlineApparent/)).toBeInTheDocument()
  })

  it('calls the money proven only once the comparison is', () => {
    renderWith(response({
      overall: {
        target: stats(), holdout: stats({ contacts: 120, converted: 4 }),
        comparison: comparison({ significant: true }),
      },
    }))
    expect(screen.getByText(/sms\.headlineProven/)).toBeInTheDocument()
  })

  it('says why it cannot be proven, in the same breath as the number', () => {
    renderWith(response({
      overall: {
        target: stats(), holdout: stats({ contacts: 472, converted: 1 }),
        comparison: comparison({ verdictReady: false, eventsHoldout: 1, minEvents: 5 }),
      },
    }))
    // The reason travels with the figure — this is the line most likely to be
    // quoted at somebody.
    expect(screen.getByText(/sms\.headlineWhyEarly.*"n":1.*"min":5/)).toBeInTheDocument()
  })

  it('says whether the send covered its own cost, in the lead', () => {
    renderWith(response({ costTotal: 1000 }))   // margin 4000 against cost 1000
    expect(screen.getByText(/sms\.headlinePaidBack/)).toBeInTheDocument()
  })

  it('does not claim payback when it lost money', () => {
    renderWith(response({ costTotal: 9000 }))   // margin 4000 against cost 9000
    expect(screen.getByText(/sms\.headlineShort/)).toBeInTheDocument()
  })

  it('states no payback at all while the verdict is withheld', () => {
    // 2026-11-26, an hour after the send: "did not pay back by ₴10 756" in
    // red, the cost subtracted from a margin nobody had had time to make.
    renderWith(response({
      costTotal: 10756,
      overall: {
        target: stats({ converted: 3 }), holdout: stats({ contacts: 926, converted: 0 }),
        comparison: comparison({ verdictReady: false, eventsTarget: 3, eventsHoldout: 0 }),
      },
    }))
    expect(screen.queryByText(/sms\.headlineShort|sms\.headlinePaidBack/)).toBeNull()
    expect(screen.getByText(/sms\.headlinePaybackPending/)).toBeInTheDocument()
    expect(screen.getByText(/sms\.headlineSpent/)).toBeInTheDocument()
  })

  it('says nothing has been bought yet, instead of "₴0 above the control"', () => {
    renderWith(response({
      costTotal: 10756,
      overall: {
        target: stats({ converted: 0 }), holdout: stats({ contacts: 926, converted: 0 }),
        comparison: comparison({
          verdictReady: false, eventsTarget: 0, eventsHoldout: 0,
          incrementalRevenueTotal: 0, incrementalMarginTotal: 0,
        }),
      },
    }))
    expect(screen.getByText(/sms\.headlineNothingYet/)).toBeInTheDocument()
    expect(screen.queryByText(/sms\.headlineApparent/)).toBeNull()
  })

  it('says how much less than the control it brought, not "brought in ₴-338"', () => {
    renderWith(response({
      costTotal: 100,
      overall: {
        target: stats(), holdout: stats({ contacts: 120, converted: 6 }),
        comparison: comparison({ incrementalRevenueTotal: -12000, incrementalMarginTotal: -4000 }),
      },
    }))
    expect(screen.getByText('sms.headlineBelow({"revenue":"₴12,000"})')).toBeInTheDocument()
    expect(screen.getByText(/sms\.headlineMarginBelow\(\{"margin":"₴4,000"\}\)/)).toBeInTheDocument()
    expect(screen.queryByText(/sms\.headlineApparent/)).toBeNull()
  })

  it('gives each arm its own money per person', () => {
    // The one comparison a reader makes unaided — ₴90 a head against ₴750 —
    // and it was on the page nowhere: arms carried a conversion rate only.
    renderWith(response())
    const overall = screen.getAllByRole('row')[1]
    // Both arms earned 90 000: over 1 000 messaged, over 120 held back.
    expect(within(overall).getByText('₴90')).toBeInTheDocument()
    expect(within(overall).getByText('₴750')).toBeInTheDocument()
  })

  it('keeps the statistics one click away rather than first', () => {
    renderWith(response())
    // Folded: no p-value column, no forest plot heading.
    expect(screen.queryByText('sms.pValue')).not.toBeInTheDocument()
    expect(screen.queryAllByRole('heading', { name: 'sms.forestTitle' })).toHaveLength(0)
    expect(screen.getByText('sms.statsToggle')).toBeInTheDocument()
  })

  it('shows them in full once asked', async () => {
    const { default: userEvent } = await import('@testing-library/user-event')
    renderWith(response())
    await userEvent.click(screen.getByText('sms.statsToggle'))
    expect(screen.getByText('sms.pValue')).toBeInTheDocument()
    // The guide names the plot too, so the heading is not unique once open.
    expect(screen.getAllByText('sms.forestTitle').length).toBeGreaterThan(0)
  })

  it('reads the campaign it is told to read', () => {
    // The list drives this from above; without the prop the block still picks
    // its own, which is what every test above relies on.
    results.current = response({ campaign: 'jul-promo' })
    results.asked.length = 0
    render(<SmsCampaignResults campaign="jul-promo" />)
    // The list's own first campaign is aug-promo; the prop must win over it.
    expect(new Set(results.asked)).toEqual(new Set(['jul-promo']))
    expect(screen.getByText(/sms\.headlineApparent/)).toBeInTheDocument()
  })
})

describe('SmsCampaignResults, for a follow-up and the campaign it followed', () => {
  it('says a follow-up has no control and where its effect is read', () => {
    const onCampaignChange = vi.fn()
    results.current = response({
      campaign: 'aug-last-day', followUpOf: 'aug-promo', followUps: [],
      overall: { target: stats(), holdout: stats({ contacts: 0, converted: 0 }),
                 comparison: null },
      segments: [{ tier: 'ALL', target: stats(),
                   holdout: stats({ contacts: 0, converted: 0 }), comparison: null }],
    })
    render(<SmsCampaignResults campaign="aug-last-day" onCampaignChange={onCampaignChange} />)

    expect(screen.getByText(/sms\.followUpResultsNote/)).toBeTruthy()
    // The way to the reading that means something is one click.
    screen.getByRole('button', { name: /sms\.followUpOpenRoot/ }).click()
    expect(onCampaignChange).toHaveBeenCalledWith('aug-promo')
  })

  it('lists the follow-ups on the campaign whose lift now includes them', () => {
    renderWith(response({
      followUps: [{ campaign: 'aug-last-day', sentAt: '2026-08-05T18:00:00Z',
                    recipients: 4900 }],
    }))

    expect(screen.getByText('sms.followUpsTitle')).toBeTruthy()
    expect(screen.getByText(/sms\.followUpsItem.*aug-last-day/)).toBeTruthy()
    expect(screen.getByText('sms.followUpsNote')).toBeTruthy()
  })

  it('says neither for a campaign that was never followed up', () => {
    renderWith(response({ followUps: [] }))

    expect(screen.queryByText('sms.followUpsTitle')).toBeNull()
    expect(screen.queryByText(/sms\.followUpResultsNote/)).toBeNull()
  })
})

// ─── One arm, or several ────────────────────────────────────────────────────
//
// sms-2026-10-17 was measured as one arm (grouping single, arm ALL), and its
// table printed «Все группы» and «Аудитория» with the same figures twice. A
// row is a measurement segment, never an audience group.

describe('the rows are segments', () => {
  const single = () => response({
    overall: {
      target: stats({ contacts: 3635, converted: 40 }),
      holdout: stats({ contacts: 429, converted: 0 }),
      comparison: comparison({ liftPp: 1.1 }),
    },
    segments: [{
      tier: 'ALL',
      target: stats({ contacts: 3635, converted: 40 }),
      holdout: stats({ contacts: 429, converted: 0 }),
      comparison: comparison({ liftPp: 1.1 }),
    }],
  })

  it('prints a single-arm campaign once, named after its arm', () => {
    renderWith(single())

    const rows = screen.getAllByRole('row')
    expect(rows).toHaveLength(2)                       // header + the one arm
    expect(within(rows[1]).getByText('sms.tier.ALL')).toBeTruthy()
    expect(within(rows[1]).getByText('sms.boughtOf({"bought":"40","of":"3,635"})')).toBeTruthy()
    expect(screen.queryByText('sms.overall')).toBeNull()
    expect(screen.getAllByText('+1.1')).toHaveLength(1)
  })

  it('keeps the whole campaign above each segment when there are several', () => {
    renderWith(response({
      segments: ['VIP', 'CORE', 'REACTIVATION'].map((tier) => ({
        tier: tier as 'VIP' | 'CORE' | 'REACTIVATION',
        target: stats(), holdout: stats({ contacts: 40, converted: 1 }), comparison: comparison(),
      })),
    }))

    const rows = screen.getAllByRole('row')
    expect(rows).toHaveLength(5)                       // header + whole + three
    expect(within(rows[1]).getByText('sms.overall')).toBeTruthy()
    expect(['VIP', 'CORE', 'REACTIVATION'].map((tier, i) =>
      within(rows[i + 2]).queryByText(`sms.tier.${tier}`) != null)).toEqual([true, true, true])
  })

  it('names the column a segment, not an audience group', () => {
    renderWith(response())

    expect(screen.getByRole('columnheader', { name: 'sms.colSegment' })).toBeTruthy()
    expect(screen.queryByText('sms.colGroup')).toBeNull()
  })

  it('titles the statistics for one arm or for several', async () => {
    const { unmount } = renderWith(single())
    await userEvent.click(screen.getByRole('button', { name: /sms\.statsToggle/ }))
    expect(screen.getByRole('heading', { name: 'sms.forestTitleSingle' })).toBeTruthy()
    expect(screen.getByText('sms.forestDescSingle')).toBeTruthy()
    unmount()

    renderWith(response())
    await userEvent.click(screen.getByRole('button', { name: /sms\.statsToggle/ }))
    expect(screen.getByRole('heading', { name: 'sms.forestTitle' })).toBeTruthy()
  })
})

