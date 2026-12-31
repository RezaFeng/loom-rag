import type { ReactNode } from 'react';
import { Badge } from '@/components/ui/badge';
import { cn } from '@/lib/utils';

export type BadgeTone = 'success' | 'warning' | 'danger' | 'violet' | 'info' | 'neutral';

export interface StatusBadgeProps {
  tone?: BadgeTone;
  dense?: boolean;
  className?: string;
  children: ReactNode;
}

const toneClasses: Record<BadgeTone, string> = {
  success: 'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)]',
  warning:
    'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]',
  danger: 'border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] text-[var(--nw-error)]',
  violet: 'border-[var(--nw-private-border)] bg-[var(--nw-private-bg)] text-[var(--nw-private)]',
  info: 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]',
  neutral: 'border-[var(--nw-border-strong)] bg-secondary text-muted-foreground',
};

/** 语义状态三元组徽章（统一 6px 圆角），复用 base-nova Badge 原语。 */
export function StatusBadge({
  tone = 'neutral',
  dense = false,
  className,
  children,
}: StatusBadgeProps) {
  return (
    <Badge
      variant="outline"
      className={cn(
        'gap-1 rounded-md leading-none font-medium',
        dense ? 'h-[18px] px-1.5 text-[10px]' : 'h-[22px] px-2 text-[11px]',
        toneClasses[tone],
        className,
      )}
    >
      {children}
    </Badge>
  );
}
