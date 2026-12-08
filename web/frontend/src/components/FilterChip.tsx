import { memo, type ReactNode } from 'react'

// ─── FilterChip ──────────────────────────────────────────────────────────────
//
// Toggleable pill used in segmented controls / source filters. Visual is owned
// here — consumers pass `active` state, an optional `tone`, and the label
// (children). No className/style escape. `rose` is the SMS audience's
// exclusion block: a chip there takes people out.

type Tone = 'purple' | 'slate' | 'blue' | 'rose'
/** `md` is a thumb-sized chip (36px) for forms used on a phone. `touch` is
 *  the `sm` chip in a 44px target on a phone, for a toggle in a chart's
 *  header in the Telegram Mini App: the target grows, the 28px chip does not,
 *  and the row grows by the chip's height and no more (`ChoiceChip`'s
 *  measure). From `sm` up it is the `sm` chip. */
type Size = 'sm' | 'md' | 'touch'

interface FilterChipProps {
  active: boolean
  onClick: () => void
  children: ReactNode
  tone?: Tone
  size?: Size
  disabled?: boolean
}

const activeClass: Record<Tone, string> = {
  purple: 'bg-purple-100 text-purple-700',
  slate: 'bg-slate-700 text-white',
  blue: 'bg-blue-100 text-blue-700',
  rose: 'bg-rose-100 text-rose-800',
}

const sizeClass: Record<Size, string> = {
  sm: 'px-2.5 py-1 text-xs',
  md: 'px-3 py-1.5 text-sm min-h-[36px]',
  touch: 'px-2.5 py-1.5 text-xs sm:py-1',
}

export const FilterChip = memo(function FilterChip({
  active,
  onClick,
  children,
  tone = 'purple',
  size = 'sm',
  disabled = false,
}: FilterChipProps) {
  const state = active ? activeClass[tone] : 'bg-slate-100 text-slate-600 hover:bg-slate-200'
  if (size === 'touch') {
    return (
      <button
        type="button"
        onClick={onClick}
        disabled={disabled}
        aria-pressed={active}
        className="group -my-2 inline-flex min-h-11 items-center disabled:cursor-not-allowed sm:my-0 sm:min-h-0"
      >
        <span
          className={`${sizeClass.touch} whitespace-nowrap rounded-lg font-medium tabular-nums transition-colors group-disabled:opacity-50 ${state}`}
        >
          {children}
        </span>
      </button>
    )
  }
  return (
    <button
      type="button"
      onClick={onClick}
      disabled={disabled}
      aria-pressed={active}
      className={`${sizeClass[size]} rounded-lg font-medium tabular-nums transition-colors disabled:opacity-50 disabled:cursor-not-allowed ${state}`}
    >
      {children}
    </button>
  )
})
