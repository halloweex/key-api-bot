import { memo, useLayoutEffect, useRef, type KeyboardEvent } from 'react'

// ─── MonthChips ──────────────────────────────────────────────────────────────
//
// A year of months as a row of chips, one chosen: the page under it shows that
// month. On a phone the row scrolls sideways and keeps the chosen chip in the
// middle of the view; every chip is a 44 px target. A tablist to assistive
// technology, with the arrow keys moving the choice and one tab stop for the
// row (WAI-ARIA tabs, selection follows focus). Visuals are owned here: the
// chosen chip is the brand's bordeaux.

export interface MonthChip {
  value: string
  /** «ноя», «дек 2025». */
  label: string
  /** Said after the label, lighter: «· по 21» on the month still running. */
  note?: string
}

interface MonthChipsProps {
  chips: readonly MonthChip[]
  value: string
  onChange: (value: string) => void
  ariaLabel: string
}

export const MonthChips = memo(function MonthChips({ chips, value, onChange, ariaLabel }: MonthChipsProps) {
  const row = useRef<HTMLDivElement>(null)
  const refs = useRef<Array<HTMLButtonElement | null>>([])
  const first = useRef(true)
  const at = chips.findIndex((c) => c.value === value)

  // The chosen chip in the middle of the row: at once when the page opens,
  // smoothly after that.
  useLayoutEffect(() => {
    const box = row.current
    const chip = refs.current[at]
    if (!box || !chip || typeof box.scrollTo !== 'function') return
    box.scrollTo({
      left: chip.offsetLeft - (box.clientWidth - chip.offsetWidth) / 2,
      behavior: first.current ? 'auto' : 'smooth',
    })
    first.current = false
  }, [at])

  function move(e: KeyboardEvent, from: number) {
    const to = e.key === 'ArrowRight' ? from + 1
      : e.key === 'ArrowLeft' ? from - 1
      : e.key === 'Home' ? 0
      : e.key === 'End' ? chips.length - 1
      : null
    if (to === null) return
    e.preventDefault()
    const next = Math.max(0, Math.min(chips.length - 1, to))
    onChange(chips[next].value)
    refs.current[next]?.focus()
  }

  return (
    <div
      ref={row}
      role="tablist"
      aria-label={ariaLabel}
      className="scrollbar-hide flex gap-1.5 overflow-x-auto py-1"
    >
      {chips.map((chip, i) => {
        const on = i === at
        return (
          <button
            key={chip.value}
            ref={(el) => { refs.current[i] = el }}
            type="button"
            role="tab"
            aria-selected={on}
            tabIndex={on || (at < 0 && i === 0) ? 0 : -1}
            onClick={() => onChange(chip.value)}
            onKeyDown={(e) => move(e, i)}
            className={`min-h-11 min-w-11 shrink-0 whitespace-nowrap rounded-full border px-3.5 text-sm font-medium
                        transition-colors focus:outline-none focus-visible:ring-2 focus-visible:ring-[#821532]/40 ${
              on
                ? 'border-[#821532] bg-[#821532] text-white'
                : 'border-slate-200 bg-white text-slate-800 hover:border-slate-300'
            }`}
          >
            {chip.label}
            {chip.note && (
              <span className={`font-normal ${on ? 'text-[#f7c9df]' : 'text-slate-500'}`}> · {chip.note}</span>
            )}
          </button>
        )
      })}
    </div>
  )
})
