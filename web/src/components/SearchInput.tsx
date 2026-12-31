import { Search, X } from 'lucide-react';
import type { KeyboardEvent } from 'react';
import { Input } from '@/components/ui/input';
import { cn } from '@/lib/utils';

interface Props {
  value: string;
  onChange: (value: string) => void;
  onClear?: () => void;
  onEnter?: () => void;
  placeholder?: string;
  compact?: boolean;
  className?: string;
  inputClassName?: string;
  disabled?: boolean;
  'aria-label'?: string;
}

/** 带前置搜索图标、一键清除按钮与 IME 安全回车的输入框。 */
export function SearchInput({
  value,
  onChange,
  onClear,
  onEnter,
  placeholder = '搜索...',
  compact = true,
  className,
  inputClassName,
  disabled,
  'aria-label': ariaLabel,
}: Props) {
  const handleKeyDown = (event: KeyboardEvent<HTMLInputElement>) => {
    if (event.key !== 'Enter' || !onEnter) return;
    event.preventDefault();
    // 兼容 Safari 组合结束事件时序问题，防止中文输入法选词回车误触发提交
    if (event.nativeEvent.isComposing || event.keyCode === 229) return;
    onEnter();
  };

  return (
    <div className={cn('min-w-0', className)}>
      <div className="relative flex w-full items-center">
        <Search
          className="pointer-events-none absolute top-1/2 left-3 size-3.5 -translate-y-1/2 text-[var(--nw-text-tertiary)]"
          aria-hidden="true"
        />
        <Input
          type="search"
          value={value}
          disabled={disabled}
          placeholder={placeholder}
          aria-label={ariaLabel ?? placeholder}
          onChange={(e) => onChange(e.target.value)}
          onKeyDown={onEnter ? handleKeyDown : undefined}
          className={cn(
            'pl-8',
            compact && 'h-8 text-ui md:text-ui',
            value && !disabled && 'pr-8',
            inputClassName,
          )}
        />
        {value && !disabled && (
          <button
            type="button"
            onClick={() => {
              onChange('');
              onClear?.();
            }}
            aria-label="清空搜索"
            className="absolute top-1/2 right-2 inline-flex size-5 -translate-y-1/2 cursor-pointer items-center justify-center rounded-sm text-[var(--nw-text-tertiary)] transition-colors hover:bg-accent hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
          >
            <X className="size-3" />
          </button>
        )}
      </div>
    </div>
  );
}
