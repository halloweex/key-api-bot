import { memo, useId, useState, type ReactNode } from 'react'
import { ChevronDown } from 'lucide-react'

// ─── Disclosure ──────────────────────────────────────────────────────────────
//
// What a block keeps folded under it until asked: a full-width button that
// names it («Таблица») and opens it in place. Closed by default — the block
// already says what most readers need, and the figures behind a chart are for
// the one who wants them. A 44 px target; the button says whether it is open.

interface DisclosureProps {
  label: string
  children: ReactNode
}

export const Disclosure = memo(function Disclosure({ label, children }: DisclosureProps) {
  const [open, setOpen] = useState(false)
  const id = useId()
  return (
    <div>
      <button
        type="button"
        aria-expanded={open}
        aria-controls={id}
        onClick={() => setOpen((v) => !v)}
        className="flex min-h-11 w-full items-center justify-center gap-1.5 rounded-lg border border-slate-200 bg-white
                   text-[13px] font-medium text-slate-600 hover:bg-slate-50 focus:outline-none
                   focus-visible:ring-2 focus-visible:ring-slate-400/50"
      >
        {label}
        <ChevronDown className={`h-4 w-4 transition-transform ${open ? 'rotate-180' : ''}`} aria-hidden />
      </button>
      <div id={id} hidden={!open} className="pt-2">
        {open && children}
      </div>
    </div>
  )
})
