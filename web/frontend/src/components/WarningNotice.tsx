import { memo } from 'react'
import type { IconComponent } from './icons'

// ─── WarningNotice ───────────────────────────────────────────────────────────
//
// One amber line with its sign: what changes how the figures under it read
// («Журнал неполный: нет зарплат»), or what a block cannot show in place of
// figures it would otherwise draw as zeros («нет данных с 18.12»). A status
// region, so a screen reader hears it when the month changes it. Frame and
// colour are owned here; the caller names the sign and the words.

interface WarningNoticeProps {
  icon: IconComponent
  text: string
}

export const WarningNotice = memo(function WarningNotice({ icon: Icon, text }: WarningNoticeProps) {
  return (
    <div
      role="status"
      className="flex items-center gap-2 rounded-xl border border-amber-200 bg-amber-50 px-3 py-2
                 text-[13px] font-semibold leading-snug text-amber-900"
    >
      <Icon className="h-4 w-4 shrink-0 text-amber-700" aria-hidden />
      <span className="min-w-0">{text}</span>
    </div>
  )
})
