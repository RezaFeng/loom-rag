import { Check, Plus, X } from 'lucide-react';
import { useMemo, useState } from 'react';
import { toast } from 'sonner';
import { SearchInput } from '@/components/SearchInput';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';

export interface TagGroup {
  groupLabel: string;
  options: string[];
}

export interface TagPickerProps {
  inheritedTags?: string[];
  selectedTags: string[];
  onChange: (next: string[]) => void;
  groups: TagGroup[];
  onEditInherited?: () => void;
  placeholder?: string;
}

export function TagPicker({
  inheritedTags = [],
  selectedTags,
  onChange,
  groups,
  onEditInherited,
  placeholder = '搜索或输入新标签名称...',
}: TagPickerProps) {
  const [query, setQuery] = useState('');

  const trimmed = query.trim();
  const filteredGroups = useMemo(() => {
    if (!trimmed) return groups;
    return groups
      .map((g) => ({
        groupLabel: g.groupLabel,
        options: g.options.filter((opt) => opt.toLowerCase().includes(trimmed.toLowerCase())),
      }))
      .filter((g) => g.options.length > 0);
  }, [groups, trimmed]);

  const toggleTag = (tag: string) => {
    if (inheritedTags.includes(tag)) {
      toast.info(`「${tag}」已从所属目录继承，无需重复添加`);
      return;
    }
    if (selectedTags.includes(tag)) {
      onChange(selectedTags.filter((t) => t !== tag));
    } else {
      onChange([...selectedTags, tag]);
    }
  };

  const addCustom = () => {
    if (!trimmed) return;
    if (inheritedTags.includes(trimmed)) {
      toast.info(`「${trimmed}」已从所属目录继承`);
    } else if (selectedTags.includes(trimmed)) {
      toast.info(`「${trimmed}」已存在`);
    } else {
      onChange([...selectedTags, trimmed]);
    }
    setQuery('');
  };

  return (
    <div className="flex flex-col gap-4">
      {inheritedTags.length > 0 && (
        <div className="flex flex-col gap-2">
          <div className="flex items-center justify-between gap-2">
            <span className="text-xs font-medium text-muted-foreground">继承自目录（只读）</span>
            {onEditInherited && (
              <Button variant="link" size="xs" onClick={onEditInherited} className="h-auto p-0">
                修改目录标签
              </Button>
            )}
          </div>
          <div className="flex flex-wrap gap-1.5">
            {inheritedTags.map((tag) => (
              <span
                key={tag}
                className="inline-flex h-6 items-center rounded-md border border-[var(--nw-border-strong)] bg-secondary px-2 text-[11px] font-medium text-muted-foreground"
              >
                {tag}
              </span>
            ))}
          </div>
        </div>
      )}

      <div className="flex flex-col gap-2">
        <span className="text-xs font-medium text-muted-foreground">专属业务标签</span>
        <div className="flex min-h-6.5 flex-wrap gap-1.5">
          {selectedTags.length === 0 ? (
            <span className="text-xs text-muted-foreground">暂未添加专属标签</span>
          ) : (
            selectedTags.map((tag) => (
              <span
                key={tag}
                className="inline-flex h-6 items-center gap-1 rounded-md border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-2 text-[11px] font-medium text-[var(--nw-type-accent)]"
              >
                <span>{tag}</span>
                <button
                  type="button"
                  aria-label={`移除标签 ${tag}`}
                  onClick={() => onChange(selectedTags.filter((t) => t !== tag))}
                  className="inline-flex cursor-pointer items-center justify-center rounded-sm transition-colors hover:bg-[var(--nw-nav-active-bg)]"
                >
                  <X className="size-2.5" />
                </button>
              </span>
            ))
          )}
        </div>
      </div>

      <div className="flex flex-col gap-2.5">
        <span className="text-xs font-medium text-muted-foreground">添加既有标签或自定义标签</span>
        <div className="flex items-center gap-2">
          <SearchInput
            value={query}
            onChange={setQuery}
            onEnter={addCustom}
            placeholder={placeholder}
            className="flex-1"
          />
          <Button variant="outline" size="sm" onClick={addCustom} disabled={!trimmed}>
            <Plus className="size-3.5" />
            <span>添加</span>
          </Button>
        </div>

        <div className="flex flex-col gap-2.5 pt-1">
          {filteredGroups.length === 0 && trimmed && (
            <p className="text-xs text-muted-foreground">
              未找到已有标签，按回车或点击「添加」创建新标签
            </p>
          )}
          {filteredGroups.map((group) => (
            <div key={group.groupLabel} className="flex items-start gap-3">
              <span className="w-16 shrink-0 pt-1 text-xs text-muted-foreground">
                {group.groupLabel}
              </span>
              <div className="flex flex-1 flex-wrap gap-1.5">
                {group.options.map((opt) => {
                  const inherited = inheritedTags.includes(opt);
                  const active = selectedTags.includes(opt);
                  return (
                    <button
                      key={opt}
                      type="button"
                      aria-pressed={active || inherited}
                      disabled={inherited}
                      title={inherited ? '已从所属目录继承' : undefined}
                      onClick={() => toggleTag(opt)}
                      className={cn(
                        'inline-flex h-6 items-center gap-1 rounded-md border px-2 text-[11px] font-medium transition-colors',
                        inherited
                          ? 'cursor-not-allowed border-[var(--nw-border-strong)] bg-secondary text-muted-foreground opacity-80'
                          : active
                            ? 'cursor-pointer border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]'
                            : 'cursor-pointer border-[var(--nw-border-strong)] bg-card text-foreground hover:bg-muted',
                      )}
                    >
                      {(active || inherited) && <Check className="size-2.5" />}
                      <span>{opt}</span>
                    </button>
                  );
                })}
              </div>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}
