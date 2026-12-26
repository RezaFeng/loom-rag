import type { ReactNode } from 'react';
import { cn } from '@/lib/utils';

export type BadgeTone = 'success' | 'warning' | 'danger' | 'violet' | 'info' | 'neutral';

export interface AppBadgeProps {
  tone?: BadgeTone;
  dense?: boolean;
  className?: string;
  children: ReactNode;
}

const toneClasses: Record<BadgeTone, string> = {
  success: 'bg-semantic-success-bg text-semantic-success-ink border border-semantic-success-border',
  warning: 'bg-semantic-warning-bg text-semantic-warning-ink border border-semantic-warning-border',
  danger: 'bg-semantic-danger-bg text-semantic-danger-ink border border-semantic-danger-border',
  violet: 'bg-semantic-violet-bg text-semantic-violet-ink border border-semantic-violet-border',
  info: 'bg-nw-soft text-nw-type-accent border border-border-accent-soft',
  neutral: 'bg-surface-readonly text-nw-type-muted border border-border-control',
};

export function AppBadge({ tone = 'neutral', dense = false, className, children }: AppBadgeProps) {
  return (
    <span
      className={cn(
        'inline-flex items-center gap-1 whitespace-nowrap shrink-0 rounded-[6px] font-medium leading-none',
        dense ? 'h-[18px] px-1.5 text-[10px]' : 'h-[22px] px-2 text-[11px]',
        toneClasses[tone],
        className,
      )}
    >
      {children}
    </span>
  );
}
