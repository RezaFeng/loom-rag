import { CopyButton, CopyButtonIcon } from '@animate-ui/react/primitives/buttons/copy';
import type { VariantProps } from 'class-variance-authority';
import { Check, Copy } from 'lucide-react';
import type { MouseEvent } from 'react';
import { buttonVariants } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { useCopyState } from '@/hooks/useCopyState';
import { cn } from '@/lib/utils';
import { copyText } from '@/utils/clipboard';

interface Props {
  text: string;
  label?: string;
  buttonText?: string;
  copiedText?: string;
  onCopied?: () => void;
  variant?: VariantProps<typeof buttonVariants>['variant'];
  size?: VariantProps<typeof buttonVariants>['size'];
  className?: string;
}

/** 带 Animate UI 图标切换的复制按钮，支持局域网明文 HTTP 选区复制回退。 */
export function CopyActionButton({
  text,
  label = '复制',
  buttonText,
  copiedText = '已复制',
  onCopied,
  variant = 'outline',
  size = 'xs',
  className,
}: Props) {
  const { copied, runCopy } = useCopyState(3000);

  const handleClick = (event: MouseEvent<HTMLButtonElement>) => {
    event.preventDefault();
    if (!text) return;
    void runCopy(() => copyText(text), onCopied);
  };

  const isDisabled = !text;

  if (buttonText !== undefined) {
    const iconClass = size === 'xs' || size === 'icon-xs' ? 'size-3' : 'size-3.5';
    return (
      <CopyButton
        type="button"
        content={text}
        copied={copied}
        disabled={isDisabled}
        onClick={handleClick}
        hoverScale={1}
        tapScale={0.97}
        aria-label={copied ? copiedText : label}
        className={cn(
          buttonVariants({ variant, size }),
          'disabled:pointer-events-none disabled:opacity-40',
          className,
        )}
      >
        <CopyButtonIcon
          icon={<Copy className={iconClass} />}
          copiedIcon={<Check className={cn(iconClass, 'text-[var(--nw-success)]')} />}
        />
        <span>{copied ? copiedText : buttonText}</span>
      </CopyButton>
    );
  }

  return (
    <Tooltip>
      <TooltipTrigger
        render={
          <CopyButton
            type="button"
            content={text}
            copied={copied}
            disabled={isDisabled}
            onClick={handleClick}
            hoverScale={1}
            tapScale={0.97}
            aria-label={copied ? copiedText : label}
            className={cn(
              'inline-flex size-7 cursor-pointer items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none disabled:pointer-events-none disabled:opacity-40',
              className,
            )}
          />
        }
      >
        <CopyButtonIcon
          icon={<Copy className="size-3.5" />}
          copiedIcon={<Check className="size-3.5 text-[var(--nw-success)]" />}
        />
      </TooltipTrigger>
      <TooltipContent>{copied ? copiedText : label}</TooltipContent>
    </Tooltip>
  );
}
