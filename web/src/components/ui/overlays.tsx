import type { ReactNode } from 'react';
import { Dialog as BaseDialog } from '@base-ui/react/dialog';
import { AnimatePresence, motion } from 'motion/react';
import { X } from 'lucide-react';
import {
  spring,
  transition,
  useShouldReduceMotion,
  useTempoTransition,
} from '@animate-ui/react/utils/motion';
import { cn } from '@/lib/utils';

export interface AppDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  title: string;
  description?: string;
  width?: 'sm' | 'md' | 'lg';
  footer?: ReactNode;
  children: ReactNode;
}

const dialogWidthMap = {
  sm: 'w-[min(460px,calc(100vw-32px))]',
  md: 'w-[min(500px,calc(100vw-32px))]',
  lg: 'w-[min(520px,calc(100vw-32px))]',
};

export function AppDialog({
  open,
  onOpenChange,
  title,
  description,
  width = 'md',
  footer,
  children,
}: AppDialogProps) {
  const reduceMotion = useShouldReduceMotion();
  const enterTransition = useTempoTransition(spring.dialog);
  const exitTransition = useTempoTransition(transition.dismiss);
  const overlayTransition = useTempoTransition(transition.overlay);

  return (
    <BaseDialog.Root open={open} onOpenChange={onOpenChange}>
      <AnimatePresence>
        {open && (
          <BaseDialog.Portal keepMounted>
            <BaseDialog.Backdrop
              render={
                <motion.div
                  initial={{ opacity: 0 }}
                  animate={{ opacity: 1 }}
                  exit={{ opacity: 0, transition: exitTransition }}
                  transition={overlayTransition}
                  className="fixed inset-0 z-40 bg-scrim"
                />
              }
            />
            <BaseDialog.Viewport inert={!open || undefined} className="fixed inset-0 z-50 flex items-center justify-center p-4">
              <BaseDialog.Popup
                render={
                  <motion.div
                    initial={reduceMotion ? { opacity: 0 } : { opacity: 0, scale: 0.96 }}
                    animate={reduceMotion ? { opacity: 1 } : { opacity: 1, scale: 1 }}
                    exit={
                      reduceMotion
                        ? { opacity: 0, transition: exitTransition }
                        : { opacity: 0, scale: 0.96, transition: exitTransition }
                    }
                    transition={enterTransition}
                    className={cn(
                      'bg-canvas border border-border-control rounded-[12px] shadow-[0_12px_36px_rgba(16,31,69,0.12)] flex flex-col max-h-[calc(100vh-48px)] overflow-hidden',
                      dialogWidthMap[width],
                    )}
                  />
                }
              >
                <div className="h-[54px] shrink-0 px-[22px] border-b border-nw-line flex items-center justify-between gap-3">
                  <BaseDialog.Title className="text-[16px] font-semibold text-nw-ink leading-[1.4]">
                    {title}
                  </BaseDialog.Title>
                  <BaseDialog.Close
                    aria-label="关闭弹窗"
                    className="h-8 w-8 rounded-[8px] inline-flex items-center justify-center text-nw-muted [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-muted [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-ink transition-colors"
                  >
                    <X className="w-4 h-4" strokeWidth={1.75} />
                  </BaseDialog.Close>
                </div>
                {description && (
                  <BaseDialog.Description className="px-[22px] pt-3 text-[12px] text-nw-muted">
                    {description}
                  </BaseDialog.Description>
                )}
                <div className="px-[22px] py-5 overflow-y-auto scrollbar-thin flex flex-col gap-4">
                  {children}
                </div>
                {footer && (
                  <div className="h-[60px] shrink-0 px-[22px] border-t border-nw-line flex items-center justify-end gap-2 bg-canvas">
                    {footer}
                  </div>
                )}
              </BaseDialog.Popup>
            </BaseDialog.Viewport>
          </BaseDialog.Portal>
        )}
      </AnimatePresence>
    </BaseDialog.Root>
  );
}

export interface AppSheetProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  title: string;
  description?: string;
  width?: 'sm' | 'md' | 'xl';
  footer?: ReactNode;
  children: ReactNode;
}

const sheetWidthMap = {
  sm: 'w-[min(520px,100vw)]',
  md: 'w-[min(580px,100vw)]',
  xl: 'w-[min(760px,100vw)]',
};

export function AppSheet({
  open,
  onOpenChange,
  title,
  description,
  width = 'md',
  footer,
  children,
}: AppSheetProps) {
  const reduceMotion = useShouldReduceMotion();
  const enterTransition = useTempoTransition(transition.sheet);
  const exitTransition = useTempoTransition(transition.dismiss);
  const overlayTransition = useTempoTransition(transition.overlay);

  return (
    <BaseDialog.Root open={open} onOpenChange={onOpenChange}>
      <AnimatePresence>
        {open && (
          <BaseDialog.Portal keepMounted>
            <BaseDialog.Backdrop
              render={
                <motion.div
                  initial={{ opacity: 0 }}
                  animate={{ opacity: 1 }}
                  exit={{ opacity: 0, transition: exitTransition }}
                  transition={overlayTransition}
                  className="fixed inset-0 z-40 bg-scrim"
                />
              }
            />
            <BaseDialog.Viewport inert={!open || undefined} className="fixed inset-0 z-50 flex justify-end">
              <BaseDialog.Popup
                render={
                  <motion.div
                    initial={reduceMotion ? { opacity: 0 } : { opacity: 0.92, x: '100%' }}
                    animate={reduceMotion ? { opacity: 1 } : { opacity: 1, x: '0%' }}
                    exit={
                      reduceMotion
                        ? { opacity: 0, transition: exitTransition }
                        : { opacity: 0.92, x: '100%', transition: exitTransition }
                    }
                    transition={enterTransition}
                    className={cn(
                      'h-full bg-canvas border-l border-border-control flex flex-col shadow-[-8px_0_28px_rgba(16,31,69,0.08)]',
                      sheetWidthMap[width],
                    )}
                  />
                }
              >
                <div className="h-[54px] shrink-0 px-[22px] border-b border-nw-line flex items-center justify-between gap-3">
                  <div className="min-w-0">
                    <BaseDialog.Title className="text-[16px] font-semibold text-nw-ink leading-[1.4] truncate">
                      {title}
                    </BaseDialog.Title>
                    {description && (
                      <BaseDialog.Description className="text-[12px] text-nw-muted truncate">
                        {description}
                      </BaseDialog.Description>
                    )}
                  </div>
                  <BaseDialog.Close
                    aria-label="关闭抽屉"
                    className="h-8 w-8 rounded-[8px] shrink-0 inline-flex items-center justify-center text-nw-muted [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-muted [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-ink transition-colors"
                  >
                    <X className="w-4 h-4" strokeWidth={1.75} />
                  </BaseDialog.Close>
                </div>
                <div className="flex-1 min-h-0 overflow-y-auto scrollbar-thin px-[22px] py-5 flex flex-col gap-4">
                  {children}
                </div>
                {footer && (
                  <div className="h-[60px] shrink-0 px-[22px] border-t border-nw-line flex items-center justify-between gap-3 bg-canvas">
                    {footer}
                  </div>
                )}
              </BaseDialog.Popup>
            </BaseDialog.Viewport>
          </BaseDialog.Portal>
        )}
      </AnimatePresence>
    </BaseDialog.Root>
  );
}
