'use client';

import { Progress as ProgressPrimitive } from '@animate-ui/react/primitives/base-ui/progress';
import { cn } from '@/lib/utils';

function Progress({
  className,
  indicatorClassName,
  locale = 'zh-CN',
  ...props
}: ProgressPrimitive.Root.Props & {
  indicatorClassName?: string;
}) {
  return (
    <ProgressPrimitive.Root
      data-slot="progress"
      locale={locale}
      className={cn('flex w-full flex-col', className)}
      {...props}
    >
      <ProgressPrimitive.Track
        data-slot="progress-track"
        className="h-1.5 w-full overflow-hidden rounded-full bg-muted"
      >
        <ProgressPrimitive.Indicator
          data-slot="progress-indicator"
          className={cn('h-full rounded-full bg-primary', indicatorClassName)}
        />
      </ProgressPrimitive.Track>
    </ProgressPrimitive.Root>
  );
}

export { Progress };
