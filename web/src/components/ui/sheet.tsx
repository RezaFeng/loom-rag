'use client';

import { Drawer as SheetPrimitive } from '@animate-ui/react/primitives/base-ui/drawer';
import { XIcon } from 'lucide-react';
import * as React from 'react';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';

type SheetSide = 'top' | 'right' | 'bottom' | 'left';
type SheetSwipeDirection = NonNullable<SheetPrimitive.Root.Props['swipeDirection']>;

function sideToSwipeDirection(side: SheetSide): SheetSwipeDirection {
  switch (side) {
    case 'right':
      return 'right';
    case 'left':
      return 'left';
    case 'top':
      return 'up';
    case 'bottom':
      return 'down';
  }
}

interface SheetSideContextValue {
  rootSide: SheetSide | undefined;
  setSide: (side: SheetSide) => void;
}

const SheetSideContext = React.createContext<SheetSideContextValue | null>(null);

function Sheet({
  side,
  swipeDirection,
  ...props
}: SheetPrimitive.Root.Props & {
  side?: SheetSide;
}) {
  const [contentSide, setContentSide] = React.useState<SheetSide | null>(null);
  const effectiveSide: SheetSide = contentSide ?? side ?? 'right';
  const contextValue = React.useMemo<SheetSideContextValue>(
    () => ({ rootSide: side, setSide: setContentSide }),
    [side],
  );

  return (
    <SheetSideContext.Provider value={contextValue}>
      <SheetPrimitive.Root
        swipeDirection={swipeDirection ?? sideToSwipeDirection(effectiveSide)}
        {...props}
      />
    </SheetSideContext.Provider>
  );
}

function SheetTrigger({ ...props }: SheetPrimitive.Trigger.Props) {
  return <SheetPrimitive.Trigger data-slot="sheet-trigger" {...props} />;
}

function SheetClose({ ...props }: SheetPrimitive.Close.Props) {
  return <SheetPrimitive.Close data-slot="sheet-close" {...props} />;
}

function SheetPortal({ ...props }: SheetPrimitive.Portal.Props) {
  return <SheetPrimitive.Portal data-slot="sheet-portal" {...props} />;
}

function SheetOverlay({ className, ...props }: SheetPrimitive.Backdrop.Props) {
  return (
    <SheetPrimitive.Backdrop
      data-slot="sheet-overlay"
      className={cn('fixed inset-0 z-40 bg-[var(--nw-scrim)]', className)}
      {...props}
    />
  );
}

function SheetContent({
  className,
  children,
  side,
  showCloseButton = true,
  initialFocus,
  ref,
  ...props
}: SheetPrimitive.Popup.Props & {
  side?: SheetSide;
  showCloseButton?: boolean;
}) {
  const sideCtx = React.useContext(SheetSideContext);
  const resolvedSide: SheetSide = side ?? sideCtx?.rootSide ?? 'right';

  React.useLayoutEffect(() => {
    if (side !== undefined) {
      sideCtx?.setSide(side);
    }
  }, [side, sideCtx]);

  const popupRef = React.useRef<HTMLDivElement>(null);
  const mergedRef = React.useCallback(
    (node: HTMLDivElement | null) => {
      popupRef.current = node;
      if (typeof ref === 'function') ref(node);
      else if (ref) ref.current = node;
    },
    [ref],
  );

  return (
    <SheetPortal>
      <SheetOverlay />
      <SheetPrimitive.Viewport className="fixed inset-0 z-50">
        <SheetPrimitive.Popup
          ref={mergedRef}
          data-slot="sheet-content"
          data-side={resolvedSide}
          // 默认聚焦抽屉容器本身，避免跳过禁用输入框后误弹提示
          initialFocus={initialFocus ?? popupRef}
          className={cn(
            'fixed z-50 flex flex-col bg-popover bg-clip-padding text-sm text-popover-foreground shadow-[var(--nw-drawer-shadow)] outline-none contain-layout contain-style',
            resolvedSide === 'right' &&
              'inset-y-0 right-0 h-dvh w-full border-l border-border sm:max-w-[640px]',
            resolvedSide === 'left' &&
              'inset-y-0 left-0 h-dvh w-full border-r border-border sm:max-w-xs',
            resolvedSide === 'top' && 'inset-x-0 top-0 h-auto border-b border-border',
            resolvedSide === 'bottom' && 'inset-x-0 bottom-0 h-auto border-t border-border',
            className,
          )}
          {...props}
        >
          <SheetPrimitive.Content className="contents">{children}</SheetPrimitive.Content>
          {showCloseButton && (
            <SheetPrimitive.Close
              data-slot="sheet-close"
              aria-label="关闭抽屉"
              render={<Button variant="ghost" className="absolute top-3 right-3" size="icon-sm" />}
            >
              <XIcon />
              <span className="sr-only">关闭抽屉</span>
            </SheetPrimitive.Close>
          )}
        </SheetPrimitive.Popup>
      </SheetPrimitive.Viewport>
    </SheetPortal>
  );
}

function SheetHeader({ className, ...props }: React.ComponentProps<'div'>) {
  return (
    <div
      data-slot="sheet-header"
      className={cn(
        'flex shrink-0 flex-col gap-1 border-b border-border px-6 py-4 pr-14',
        className,
      )}
      {...props}
    />
  );
}

function SheetFooter({ className, ...props }: React.ComponentProps<'div'>) {
  return (
    <div
      data-slot="sheet-footer"
      className={cn(
        'mt-auto flex shrink-0 flex-wrap items-center justify-end gap-2 border-t border-border px-6 py-3.5',
        className,
      )}
      {...props}
    />
  );
}

function SheetTitle({ className, ...props }: SheetPrimitive.Title.Props) {
  return (
    <SheetPrimitive.Title
      data-slot="sheet-title"
      className={cn('truncate text-base font-semibold text-foreground', className)}
      {...props}
    />
  );
}

function SheetDescription({ className, ...props }: SheetPrimitive.Description.Props) {
  return (
    <SheetPrimitive.Description
      data-slot="sheet-description"
      className={cn('truncate text-xs text-muted-foreground', className)}
      {...props}
    />
  );
}

export {
  Sheet,
  SheetTrigger,
  SheetClose,
  SheetContent,
  SheetHeader,
  SheetFooter,
  SheetTitle,
  SheetDescription,
};
