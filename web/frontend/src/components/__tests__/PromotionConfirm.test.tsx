import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { Promotion } from '../../types/api'
import { addDays, kyivToday } from '../../utils/smsDates'

// An unconfirmed promotion (the server made it from an SMS send,
// `source: 'sms_auto'`): its line and three actions, «Верно» confirming it
// through `POST /api/promotions/{id}/confirm`, and `?promotion=<id>` opening
// its form. Real hooks and API client; only `fetch` is stood in for.

let canEdit = true
vi.mock('../../hooks/useAuth', () => ({
  usePermission: (feature: string) => ({
    canView: feature === 'marketing',
    canEdit: feature === 'marketing' && canEdit,
    canDelete: false,
    isLoading: false,
  }),
}))

const toasts = vi.hoisted(() => ({ add: vi.fn() }))
vi.mock('../Toast', () => ({ useToast: () => ({ addToast: toasts.add }) }))

import { PromotionCalendar } from '../PromotionCalendar'

const today = kyivToday()

function promotion(over: Partial<Promotion>): Promotion {
  return {
    id: 1, version: 1, name: 'Весна', starts_on: addDays(today, 5), ends_on: addDays(today, 7),
    start_time: null, kind: 'other', discount_pct: 20, scope: 'store', scope_items: [],
    channels: ['sms'], sms_campaign: null, note: null, status: 'planned',
    created_at: '2026-11-19T10:12:03+02:00', updated_at: '2026-11-19T10:12:03+02:00',
    source: 'form', ...over,
  }
}

const json = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } })

let listed: Promotion[] = []
let posts: string[] = []
/** What the confirm answers. */
let confirmAnswer: () => Response

beforeEach(() => {
  canEdit = true
  listed = [
    promotion({ id: 1, name: 'Весна' }),
    promotion({ id: 7, name: 'black-friday-2026-11-26', source: 'sms_auto', sms_campaign: 'black-friday-2026-11-26' }),
  ]
  posts = []
  confirmAnswer = () => {
    listed = listed.map((p) => (p.id === 7 ? { ...p, version: 2, source: 'form_from_sms' } : p))
    return json(listed[1])
  }
  toasts.add.mockReset()
  window.history.replaceState(null, '', '/marketing')
  vi.stubGlobal('fetch', vi.fn((url: string, init?: RequestInit) => {
    const path = new URL(url, 'https://dashboard.test').pathname
    if ((init?.method ?? 'GET') === 'POST') {
      posts.push(path)
      if (path === '/api/promotions/7/confirm') return Promise.resolve(confirmAnswer())
      return Promise.resolve(json({ detail: 'Not Found' }, 404))
    }
    if (path === '/api/promotions') return Promise.resolve(json({ promotions: listed }))
    if (path === '/api/brands' || path === '/api/categories') return Promise.resolve(json([]))
    return Promise.resolve(json({ detail: 'Not Found' }, 404))
  }))
})

afterEach(() => {
  vi.unstubAllGlobals()
  window.history.replaceState(null, '', '/')
})

function renderCalendar() {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  })
  render(<QueryClientProvider client={client}><PromotionCalendar /></QueryClientProvider>)
}

const row = (name: string) => screen.getByText(name).closest('li') as HTMLElement
const button = (name: string, label: string) => within(row(name)).getByRole('button', { name: label })

describe('an unconfirmed promotion', () => {
  it('says so and offers the three actions; a confirmed one does not', async () => {
    renderCalendar()
    await screen.findByText('Весна')
    const r = row('black-friday-2026-11-26')
    expect(within(r).getByText('promo.unconfirmed')).toBeInTheDocument()
    expect(button('black-friday-2026-11-26', 'promo.confirm')).toBeEnabled()
    expect(button('black-friday-2026-11-26', 'promo.edit')).toBeEnabled()
    expect(button('black-friday-2026-11-26', 'promo.notPromo')).toBeEnabled()
    expect(within(row('Весна')).queryByText('promo.unconfirmed')).not.toBeInTheDocument()
    expect(within(row('Весна')).queryByRole('button', { name: 'promo.confirm' })).not.toBeInTheDocument()
  })

  it('shows the line but no actions to a reader who may not edit', async () => {
    canEdit = false
    renderCalendar()
    await screen.findByText('Весна')
    expect(within(row('black-friday-2026-11-26')).getByText('promo.unconfirmed')).toBeInTheDocument()
    expect(within(row('black-friday-2026-11-26')).queryByRole('button')).not.toBeInTheDocument()
  })

  it('«Верно» posts the confirm, refreshes the list and drops the line', async () => {
    renderCalendar()
    await screen.findByText('Весна')
    await userEvent.click(button('black-friday-2026-11-26', 'promo.confirm'))
    await waitFor(() => expect(posts).toEqual(['/api/promotions/7/confirm']))
    await waitFor(() => expect(toasts.add).toHaveBeenCalledWith(expect.objectContaining({
      type: 'success', title: 'promo.confirmed',
    })))
    await waitFor(() => expect(within(row('black-friday-2026-11-26')).queryByText('promo.unconfirmed'))
      .not.toBeInTheDocument())
    expect(within(row('black-friday-2026-11-26')).queryByRole('button', { name: 'promo.confirm' }))
      .not.toBeInTheDocument()
  })

  it('says a 409 as it came and asks the list again', async () => {
    confirmAnswer = () => {
      listed = listed.map((p) => (p.id === 7 ? { ...p, version: 2, source: 'form_from_sms' } : p))
      return json({ detail: 'promotion: nothing to confirm' }, 409)
    }
    renderCalendar()
    await screen.findByText('Весна')
    await userEvent.click(button('black-friday-2026-11-26', 'promo.confirm'))
    await waitFor(() => expect(toasts.add).toHaveBeenCalledWith(expect.objectContaining({
      type: 'error', title: 'promo.confirmFailed', message: 'promotion: nothing to confirm',
    })))
    // The refresh shows what the server holds: confirmed already.
    await waitFor(() => expect(within(row('black-friday-2026-11-26')).queryByText('promo.unconfirmed'))
      .not.toBeInTheDocument())
  })

  it('«Не акція» is the cancel', async () => {
    renderCalendar()
    await screen.findByText('Весна')
    await userEvent.click(button('black-friday-2026-11-26', 'promo.notPromo'))
    await waitFor(() => expect(posts).toEqual(['/api/promotions/7/cancel']))
  })
})

describe('?promotion=<id>', () => {
  it('opens that promotion\'s form, and leaves the address when the form closes', async () => {
    window.history.replaceState(null, '', '/marketing?promotion=7&x=1#promotions')
    renderCalendar()
    await waitFor(() => expect(screen.getByLabelText('promo.field.name')).toHaveValue('black-friday-2026-11-26'))
    expect(window.location.search).toBe('?promotion=7&x=1')

    await userEvent.click(screen.getByRole('button', { name: 'promo.close' }))
    await waitFor(() => expect(screen.queryByLabelText('promo.field.name')).not.toBeInTheDocument())
    expect(window.location.search).toBe('?x=1')
    expect(window.location.hash).toBe('#promotions')
  })

  it('does not reopen after it was closed', async () => {
    window.history.replaceState(null, '', '/marketing?promotion=7')
    renderCalendar()
    await screen.findByLabelText('promo.field.name')
    await userEvent.click(screen.getByRole('button', { name: 'promo.close' }))
    await waitFor(() => expect(window.location.search).toBe(''))
    await new Promise((r) => setTimeout(r, 30))
    expect(screen.queryByLabelText('promo.field.name')).not.toBeInTheDocument()
  })

  it('opens nothing for an id the list lacks, for a reader who may not edit, and clears it', async () => {
    window.history.replaceState(null, '', '/marketing?promotion=99')
    renderCalendar()
    await screen.findByText('Весна')
    await waitFor(() => expect(window.location.search).toBe(''))
    expect(screen.queryByLabelText('promo.field.name')).not.toBeInTheDocument()
  })

  it('does not open the form for a reader who may not edit', async () => {
    canEdit = false
    window.history.replaceState(null, '', '/marketing?promotion=7')
    renderCalendar()
    await screen.findByText('Весна')
    await waitFor(() => expect(window.location.search).toBe(''))
    expect(screen.queryByLabelText('promo.field.name')).not.toBeInTheDocument()
  })
})
