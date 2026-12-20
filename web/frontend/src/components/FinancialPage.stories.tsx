import type { Meta, StoryObj } from '@storybook/react-vite'
import { useState, type ReactNode } from 'react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { FinancialPage } from './FinancialPage'
import {
  BANK_FAILING, JOURNAL_FAILING, STOCK_STALE, financialFixture, installFinancialApi, withImports,
  type FinancialAnswer,
} from '../test/financialFixtures'

// The whole page from an invented answer (`test/financialFixtures`): every
// figure and type name is made up. The page asks the server as it does in
// production, and a fake answers. One state per story; the month is the one
// the address names (#m=…), as a link would open it.

function Served({ answer, month, children }: {
  answer: FinancialAnswer
  /** The month in the address, `YYYY-MM`; none opens the default one. */
  month?: string
  children: ReactNode
}) {
  const [client] = useState(() => {
    installFinancialApi(answer)
    const { pathname, search } = window.location
    window.history.replaceState(window.history.state, '', `${pathname}${search}${month ? `#m=${month}` : ''}`)
    return new QueryClient({ defaultOptions: { queries: { retry: false, refetchOnWindowFocus: false } } })
  })
  return <QueryClientProvider client={client}>{children}</QueryClientProvider>
}

const meta = {
  title: 'Financial/FinancialPage',
  component: FinancialPage,
  parameters: { layout: 'fullscreen' },
} satisfies Meta<typeof FinancialPage>

export default meta
type Story = StoryObj<typeof meta>

const PHONE = { viewport: { value: 'mobile2', isRotated: false } }

const show = (answer: FinancialAnswer, month?: string) => () => (
  <Served answer={answer} month={month}><FinancialPage /></Served>
)
const ok = (data = financialFixture()): FinancialAnswer => ({ data })

/** Opens on the last closed month: complete, so it flows down to what is left. */
export const Default: Story = { render: show(ok()) }

/** The same on a phone: tiles two by two, chips scrolling, nothing sideways. */
export const OnAPhone: Story = { render: show(ok()), globals: PHONE }

/** The running month: how far it goes, no comparison, no remainder. */
export const RunningMonth: Story = { render: show(ok(), '2026-12') }

/** No salaries in the journal: said once at the top, and no remainder anywhere. */
export const NoSalaries: Story = { render: show(ok(), '2026-09') }

/** Few salaries. */
export const FewSalaries: Story = { render: show(ok(), '2026-08') }

/** A month that ended below zero. */
export const BelowZero: Story = { render: show(ok(), '2026-06') }

/** The journal failing since the 18th: December says so wherever the journal counts. */
export const JournalFailing: Story = {
  render: show(ok(withImports(financialFixture(), JOURNAL_FAILING)), '2026-12'),
}

/** The stock not read for days, and the bank failing: their blocks say since when. */
export const StockStaleBankFailing: Story = {
  render: show(ok(withImports(financialFixture(), { ...STOCK_STALE, ...BANK_FAILING })), '2026-12'),
}

/** While the answer is on its way. */
export const Loading: Story = { render: show('hang') }

/** Postgres did not answer: the server refused rather than guess (503, surface "financial"). */
export const Refused: Story = {
  render: show({ status: 503, body: { detail: 'read refused', surface: 'financial' } }),
}
