import type { Meta, StoryObj } from '@storybook/react-vite'
import { CohortLTVChart } from './CohortLTVChart'
import { cohortLtv } from '../test/cohortFixtures'

// A line ends at the last month its cohort has finished, one month old is a
// dot, and the average is over the cohorts old enough for all of it.
const meta = {
  title: 'Cohorts/CohortLTVChart',
  component: CohortLTVChart,
  args: { data: cohortLtv(6) },
} satisfies Meta<typeof CohortLTVChart>

export default meta
type Story = StoryObj<typeof meta>

/** January's cohort alone has lived all six: an average, and no best. */
export const SixMonths: Story = {}

/** Four have lived three, and the best of them is named. */
export const ThreeMonths: Story = { args: { data: cohortLtv(3) } }

/** This month's cohort alone: nothing is finished, so nothing is claimed. */
export const NothingFinished: Story = {
  args: {
    data: {
      cohorts: cohortLtv(6).cohorts.slice(0, 1),
      summary: { avgLTV: null, throughMonth: null, cohortsCompared: 0, bestCohort: null, bestCohortLTV: null },
    },
  },
}
