import { CircleHelp } from 'lucide-react';
import type { ReactNode } from 'react';
import { Field, FieldError } from '@/components/ui/field';
import { Label } from '@/components/ui/label';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';

/** 编码、路径、密钥等标识类输入：关闭自动纠错与首字母大写。 */
export const IDENTIFIER_INPUT_PROPS = {
  autoComplete: 'off',
  autoCorrect: 'off',
  autoCapitalize: 'none',
  spellCheck: false,
} as const;

interface FieldLabelProps {
  htmlFor?: string;
  label: ReactNode;
  hint?: string;
  required?: boolean;
  className?: string;
}

/** 通用表单字段标签，可选必填星号与问号悬停说明。 */
export function FieldLabel({ htmlFor, label, hint, required, className }: FieldLabelProps) {
  return (
    <div className={cn('inline-flex shrink-0 items-center gap-1.5', className)}>
      <Label
        htmlFor={htmlFor}
        className="text-xs font-medium whitespace-nowrap text-muted-foreground"
      >
        <span>{label}</span>
        {required && (
          <span aria-hidden="true" className="text-destructive">
            *
          </span>
        )}
      </Label>
      {hint && (
        <Tooltip>
          <TooltipTrigger
            render={
              <button
                type="button"
                aria-label={typeof label === 'string' ? `${label}说明` : '字段说明'}
                className="inline-flex size-4 cursor-help items-center justify-center rounded-full text-[var(--nw-text-tertiary)] transition-colors hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
              />
            }
          >
            <CircleHelp className="size-3.5" />
          </TooltipTrigger>
          <TooltipContent className="max-w-xs">{hint}</TooltipContent>
        </Tooltip>
      )}
    </div>
  );
}

interface FormFieldProps {
  id: string;
  label: ReactNode;
  hint?: string;
  required?: boolean;
  error?: string;
  action?: ReactNode;
  className?: string;
  children: ReactNode;
}

/** 表单项：基于 Base UI Field 的标签 + 控件 + 按需出现的校验提示。 */
export function FormField({
  id,
  label,
  hint,
  required,
  error,
  action,
  className,
  children,
}: FormFieldProps) {
  return (
    <Field invalid={Boolean(error)} className={cn('flex flex-col gap-1.5', className)}>
      <div className="flex items-center justify-between gap-2">
        <FieldLabel htmlFor={id} label={label} hint={hint} required={required} />
        {action}
      </div>
      {children}
      {error && (
        <FieldError id={`${id}-error`} match={true}>
          {error}
        </FieldError>
      )}
    </Field>
  );
}
