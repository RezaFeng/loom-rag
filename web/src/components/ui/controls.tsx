import { useEffect, useRef, useState, type InputHTMLAttributes, type ReactNode } from 'react';
import { Select } from '@base-ui/react/select';
import { Switch } from '@base-ui/react/switch';
import { Checkbox } from '@base-ui/react/checkbox';
import { Progress } from '@base-ui/react/progress';
import { Tooltip } from '@base-ui/react/tooltip';
import { Tabs } from '@base-ui/react/tabs';
import { Check, ChevronsUpDown, Copy, Search, X } from 'lucide-react';
import { cn } from '@/lib/utils';

export interface AppInputProps extends InputHTMLAttributes<HTMLInputElement> {
  hasError?: boolean;
  compact?: boolean;
}

export function AppInput({ className, hasError, compact, ...props }: AppInputProps) {
  return (
    <input
      className={cn(
        'w-full bg-canvas text-nw-ink text-[13px] rounded-[8px] border border-border-control px-3 placeholder:text-nw-placeholder transition-[border-color,background-color]',
        '[@media(hover:hover)_and_(pointer:fine)]:hover:border-border-control-hover',
        'focus:border-nw-accent focus:outline-none focus:shadow-[0_0_0_2px_#EAF1FF]',
        'disabled:bg-surface-readonly disabled:text-nw-placeholder disabled:border-nw-line',
        hasError && 'border-semantic-danger-ink focus:border-semantic-danger-ink focus:shadow-[0_0_0_2px_#FEECEC]',
        compact ? 'h-8' : 'h-9',
        className,
      )}
      {...props}
    />
  );
}

export interface SearchInputProps extends Omit<AppInputProps, 'onChange'> {
  value: string;
  onChange: (value: string) => void;
  onClear?: () => void;
}

export function SearchInput({ value, onChange, onClear, className, compact = true, placeholder = '搜索...', ...props }: SearchInputProps) {
  return (
    <div className={cn('relative flex items-center', className)}>
      <Search className="w-3.5 h-3.5 text-nw-muted absolute left-3 pointer-events-none" strokeWidth={1.75} />
      <AppInput
        type="search"
        value={value}
        onChange={(e) => onChange(e.target.value)}
        placeholder={placeholder}
        compact={compact}
        className={cn('pl-8', value && 'pr-8')}
        {...props}
      />
      {value && (
        <button
          type="button"
          aria-label="清空搜索"
          onClick={() => {
            onChange('');
            onClear?.();
          }}
          className="absolute right-2 h-5 w-5 rounded-[4px] inline-flex items-center justify-center text-nw-muted [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-muted [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-ink"
        >
          <X className="w-3 h-3" strokeWidth={1.75} />
        </button>
      )}
    </div>
  );
}

export interface SelectOption {
  value: string;
  label: string;
}

export interface AppSelectProps {
  value: string;
  onValueChange: (value: string) => void;
  options: SelectOption[];
  placeholder?: string;
  compact?: boolean;
  className?: string;
  ariaLabel?: string;
}

export function AppSelect({
  value,
  onValueChange,
  options,
  placeholder = '请选择',
  compact = false,
  className,
  ariaLabel,
}: AppSelectProps) {
  const selectedLabel = options.find((opt) => opt.value === value)?.label ?? placeholder;

  return (
    <Select.Root
      modal={false}
      value={value}
      onValueChange={(val) => {
        if (typeof val === 'string') onValueChange(val);
      }}
    >
      <Select.Trigger
        aria-label={ariaLabel}
        className={cn(
          'inline-flex max-w-full items-center justify-between gap-2 bg-canvas text-nw-ink text-[13px] rounded-[8px] border border-border-control px-2.5 transition-[border-color,background-color] whitespace-nowrap shrink-0',
          '[@media(hover:hover)_and_(pointer:fine)]:hover:border-border-control-hover [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-subtle',
          compact ? 'h-8' : 'h-9 w-full px-3',
          className,
        )}
      >
        <span className="truncate">{selectedLabel}</span>
        <Select.Icon className="text-nw-muted shrink-0">
          <ChevronsUpDown className="w-3.5 h-3.5" strokeWidth={1.75} />
        </Select.Icon>
      </Select.Trigger>
      <Select.Portal>
        <Select.Positioner sideOffset={4} className="z-[70]">
          <Select.Popup
            style={{ transformOrigin: 'var(--transform-origin)' }}
            className="min-w-[var(--anchor-width)] max-h-[260px] overflow-y-auto scrollbar-thin bg-canvas border border-border-control rounded-[8px] shadow-[0_8px_24px_rgba(16,31,69,0.1)] p-1 transition-[opacity,transform] duration-150 data-[starting-style]:opacity-0 data-[starting-style]:scale-95"
          >
            {options.map((opt) => (
              <Select.Item
                key={opt.value}
                value={opt.value}
                className="flex items-center justify-between gap-2 h-8 px-2.5 rounded-[6px] text-[13px] text-nw-ink select-none data-[highlighted]:bg-surface-muted data-[selected]:bg-nw-soft data-[selected]:text-nw-type-accent data-[selected]:font-medium cursor-pointer"
              >
                <Select.ItemText className="truncate">{opt.label}</Select.ItemText>
                <Select.ItemIndicator>
                  <Check className="w-3.5 h-3.5 text-nw-accent shrink-0" strokeWidth={1.75} />
                </Select.ItemIndicator>
              </Select.Item>
            ))}
          </Select.Popup>
        </Select.Positioner>
      </Select.Portal>
    </Select.Root>
  );
}

export interface AppSwitchProps {
  checked: boolean;
  onCheckedChange: (checked: boolean) => void;
  disabled?: boolean;
  ariaLabel?: string;
}

export function AppSwitch({ checked, onCheckedChange, disabled, ariaLabel }: AppSwitchProps) {
  return (
    <Switch.Root
      checked={checked}
      onCheckedChange={onCheckedChange}
      disabled={disabled}
      aria-label={ariaLabel}
      className={cn(
        'relative inline-flex h-[22px] w-[38px] shrink-0 items-center rounded-full p-[2px] transition-colors duration-150 disabled:opacity-50',
        checked ? 'bg-nw-accent' : 'bg-switch-off-bg',
      )}
    >
      <Switch.Thumb
        className={cn(
          'block h-[18px] w-[18px] rounded-full bg-canvas shadow-[0_1px_2px_rgba(16,31,69,0.18)] transition-transform duration-150',
          checked ? 'translate-x-4' : 'translate-x-0',
        )}
      />
    </Switch.Root>
  );
}

export function AppCheckbox({
  checked,
  onCheckedChange,
  ariaLabel,
  id,
}: {
  checked: boolean;
  onCheckedChange: (checked: boolean) => void;
  ariaLabel?: string;
  id?: string;
}) {
  return (
    <Checkbox.Root
      id={id}
      checked={checked}
      onCheckedChange={onCheckedChange}
      aria-label={ariaLabel}
      className={cn(
        'h-4 w-4 shrink-0 rounded-[4px] border inline-flex items-center justify-center transition-colors',
        checked ? 'bg-nw-accent border-nw-accent text-white' : 'bg-canvas border-border-control',
      )}
    >
      <Checkbox.Indicator className="inline-flex items-center justify-center">
        <Check className="w-3 h-3" strokeWidth={2.25} />
      </Checkbox.Indicator>
    </Checkbox.Root>
  );
}

export function AppProgress({
  value,
  indicatorClassName,
  ariaLabel,
}: {
  value: number;
  indicatorClassName?: string;
  ariaLabel?: string;
}) {
  const clamped = Math.max(0, Math.min(100, value));
  return (
    <Progress.Root
      value={clamped}
      locale="zh-CN"
      aria-label={ariaLabel}
      className="flex flex-col w-full"
    >
      <Progress.Track className="h-1 w-full rounded-full bg-surface-readonly overflow-hidden">
        <Progress.Indicator
          style={{ width: `${clamped}%` }}
          className={cn('h-full rounded-full bg-nw-accent transition-[width] duration-200 ease-out', indicatorClassName)}
        />
      </Progress.Track>
    </Progress.Root>
  );
}

export function AppTooltip({ content, children }: { content: string; children: ReactNode }) {
  return (
    <Tooltip.Root>
      <Tooltip.Trigger render={<span className="inline-flex">{children}</span>} />
      <Tooltip.Portal>
        <Tooltip.Positioner side="right" sideOffset={8} className="z-[70]">
          <Tooltip.Popup
            style={{ transformOrigin: 'var(--transform-origin)' }}
            className="bg-nw-nav text-white text-[12px] font-medium px-2.5 py-1 rounded-[6px] shadow-[0_6px_18px_rgba(16,31,69,0.2)] whitespace-nowrap"
          >
            {content}
          </Tooltip.Popup>
        </Tooltip.Positioner>
      </Tooltip.Portal>
    </Tooltip.Root>
  );
}

export function AppCopyButton({ content, label = '复制' }: { content: string; label?: string }) {
  const [copied, setCopied] = useState(false);
  const timerRef = useRef<number | null>(null);

  useEffect(() => {
    return () => {
      if (timerRef.current !== null) window.clearTimeout(timerRef.current);
    };
  }, []);

  const handleCopy = () => {
    if (typeof navigator !== 'undefined' && navigator.clipboard) {
      void navigator.clipboard.writeText(content).catch(() => {});
    }
    setCopied(true);
    if (timerRef.current !== null) window.clearTimeout(timerRef.current);
    timerRef.current = window.setTimeout(() => setCopied(false), 1500);
  };

  return (
    <button
      type="button"
      onClick={handleCopy}
      aria-label={label}
      className="inline-flex items-center gap-1.5 h-7 px-2.5 rounded-[6px] border border-border-control bg-canvas text-[12px] text-nw-body font-medium [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-subtle [@media(hover:hover)_and_(pointer:fine)]:hover:border-border-control-hover active:scale-[0.98] transition-[color,background-color,border-color,transform] duration-100"
    >
      {copied ? (
        <Check className="w-3 h-3 text-semantic-success-ink" strokeWidth={2} />
      ) : (
        <Copy className="w-3 h-3" strokeWidth={1.75} />
      )}
      <span>{copied ? '已复制' : label}</span>
    </button>
  );
}

export interface TabItemDef {
  value: string;
  label: string;
}

export function UnderlineTabs({
  value,
  onValueChange,
  items,
  className,
}: {
  value: string;
  onValueChange: (value: string) => void;
  items: TabItemDef[];
  className?: string;
}) {
  return (
    <Tabs.Root
      value={value}
      onValueChange={(next) => {
        if (typeof next === 'string') onValueChange(next);
      }}
    >
      <Tabs.List
        className={cn(
          'relative flex items-center gap-4 sm:gap-6 h-[42px] px-3.5 sm:px-5 bg-canvas border-b border-nw-line overflow-x-auto no-scrollbar',
          className,
        )}
      >
        {items.map((item) => (
          <Tabs.Tab
            key={item.value}
            value={item.value}
            className="relative h-full inline-flex items-center text-[13px] font-medium text-nw-muted data-[active]:text-nw-accent data-[active]:font-semibold data-[active]:after:content-[''] data-[active]:after:absolute data-[active]:after:inset-x-0 data-[active]:after:bottom-0 data-[active]:after:h-[2px] data-[active]:after:bg-nw-accent data-[active]:after:rounded-t-[2px] [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-ink whitespace-nowrap shrink-0 transition-colors"
          >
            {item.label}
          </Tabs.Tab>
        ))}
      </Tabs.List>
    </Tabs.Root>
  );
}
