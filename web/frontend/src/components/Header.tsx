import { FilterBar } from './FilterBar'
import { useRouter } from '../hooks/useRouter'
import { showsHeaderFilters } from '../utils/pageFilters'

export function Header() {
  const path = useRouter()
  // A page that reads no header filter gets no filter bar. A phone still
  // needs the band: the menu and chat buttons float at its top, and the page
  // scrolls under it as it does everywhere else. A wider screen has the rail.
  if (!showsHeaderFilters(path)) {
    return (
      <header
        aria-hidden="true"
        className="sticky top-0 z-50 h-14 bg-white/90 backdrop-blur-xl border-b border-slate-200 shadow-sm sm:hidden"
      />
    )
  }
  return (
    <header className="sticky top-0 z-50 bg-white/90 backdrop-blur-xl border-b border-slate-200 py-2 px-3 shadow-sm">
      <div className="max-w-[1800px]">
        <FilterBar />
      </div>
    </header>
  )
}
