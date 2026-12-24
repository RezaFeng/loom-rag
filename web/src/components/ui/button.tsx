import { Button as AnimatedButton, type ButtonProps as AnimatedButtonProps } from '@animate-ui/react/primitives/buttons/button';
import { scale, spring, useTempoTransition } from '@animate-ui/react/utils/motion';
import { cn } from '@/lib/utils';

export type ButtonVariant = 'primary' | 'outline' | 'ghost' | 'danger' | 'danger-solid' | 'link';
export type ButtonSize = 'sm' | 'md' | 'icon';

export interface AppButtonProps
  extends Omit<AnimatedButtonProps, 'hoverScale' | 'tapScale' | 'asChild'> {
  variant?: ButtonVariant;
  size?: ButtonSize;
  asChild?: false;
}

const variantClasses: Record<ButtonVariant, string> = {
  primary:
    'bg-nw-accent text-white border border-nw-accent [@media(hover:hover)_and_(pointer:fine)]:hover:bg-nw-accent-hover [@media(hover:hover)_and_(pointer:fine)]:hover:border-nw-accent-hover active:bg-nw-accent-active disabled:bg-nw-accent-disabled disabled:border-nw-accent-disabled disabled:opacity-65 font-medium',
  outline:
    'bg-canvas text-nw-ink border border-border-control [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-subtle [@media(hover:hover)_and_(pointer:fine)]:hover:border-border-control-hover active:bg-[#EEF2F7] disabled:bg-surface-readonly disabled:text-nw-placeholder disabled:border-nw-line font-medium',
  ghost:
    'bg-transparent text-nw-type-muted border border-transparent [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-muted [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-ink active:bg-nav-active-bg active:text-nw-type-accent disabled:text-nw-placeholder disabled:opacity-50 font-medium',
  danger:
    'bg-transparent text-semantic-danger-ink border border-transparent [@media(hover:hover)_and_(pointer:fine)]:hover:bg-semantic-danger-bg active:bg-[#FECACA] disabled:opacity-50 font-medium',
  'danger-solid':
    'bg-semantic-danger-ink text-white border border-semantic-danger-ink [@media(hover:hover)_and_(pointer:fine)]:hover:bg-semantic-danger-hover disabled:opacity-50 font-medium',
  link:
    'bg-transparent text-nw-type-accent border border-transparent p-0 h-auto [@media(hover:hover)_and_(pointer:fine)]:hover:underline disabled:text-nw-placeholder font-medium',
};

const sizeClasses: Record<ButtonSize, string> = {
  sm: 'h-8 px-3 text-[13px] rounded-[8px] gap-1.5',
  md: 'h-9 px-3.5 text-[13px] rounded-[8px] gap-1.5',
  icon: 'h-8 w-8 p-0 rounded-[8px] justify-center',
};

export function AppButton({
  className,
  variant = 'outline',
  size = 'sm',
  type = 'button',
  ...props
}: AppButtonProps) {
  const pressTransition = useTempoTransition(spring.press);

  return (
    <AnimatedButton
      type={type}
      hoverScale={1}
      tapScale={variant === 'link' ? 1 : scale.press}
      transition={pressTransition}
      className={cn(
        'inline-flex items-center justify-center whitespace-nowrap shrink-0 select-none transition-[color,background-color,border-color]',
        variant === 'link' ? 'rounded-[4px] text-[13px]' : sizeClasses[size],
        variantClasses[variant],
        className,
      )}
      {...props}
    />
  );
}
