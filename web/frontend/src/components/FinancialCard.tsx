import { memo, type ReactNode } from 'react'
import { Badge } from './Badge'
import { Card, CardContent, CardHeader, CardTitle } from './Card'
import { Wrapper } from './Wrapper'

// ─── FinancialCard ───────────────────────────────────────────────────────────
//
// The frame of each block on /financial: its title, and in the corner how far
// its data goes — «по 20.12» in the running month, «данные по 17.12» in amber
// when the import feeding it stopped. The page puts each in a <ChartSection>.

export interface CardAside {
  text: string
  warn: boolean
}

interface FinancialCardProps {
  title: string
  aside?: CardAside | null
  children: ReactNode
}

export const FinancialCard = memo(function FinancialCard({ title, aside, children }: FinancialCardProps) {
  return (
    <Card>
      <CardHeader>
        <Wrapper dir="row" align="center" justify="between" gap="sm" wrap>
          <CardTitle>{title}</CardTitle>
          {aside && <Badge tone={aside.warn ? 'orange' : 'neutral'}>{aside.text}</Badge>}
        </Wrapper>
      </CardHeader>
      <CardContent>{children}</CardContent>
    </Card>
  )
})
