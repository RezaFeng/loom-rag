import { useMemo, useState } from 'react';
import { Check, Plus, X } from 'lucide-react';
import { AppButton } from '@/components/ui/button';
import { SearchInput } from '@/components/ui/controls';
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
    if (selectedTags.includes(tag)) {
      onChange(selectedTags.filter((t) => t !== tag));
    } else {
      onChange([...selectedTags, tag]);
    }
  };

  const addCustom = () => {
    if (!trimmed) return;
    if (!selectedTags.includes(trimmed) && !inheritedTags.includes(trimmed)) {
      onChange([...selectedTags, trimmed]);
    }
    setQuery('');
  };

  return (
    <div className="flex flex-col gap-4">
      {inheritedTags.length > 0 && (
        <div className="flex flex-col gap-2">
          <div className="flex items-center justify-between gap-2">
            <span className="text-[12px] font-medium text-nw-muted">继承自目录（只读）</span>
            {onEditInherited && (
              <AppButton variant="link" onClick={onEditInherited} className="text-[12px]">
                修改目录标签
              </AppButton>
            )}
          </div>
          <div className="flex flex-wrap gap-1.5">
            {inheritedTags.map((tag) => (
              <span
                key={tag}
                className="inline-flex items-center h-6 px-2 rounded-[6px] bg-surface-readonly border border-border-control text-[11px] font-medium text-nw-type-muted"
              >
                {tag}
              </span>
            ))}
          </div>
        </div>
      )}

      <div className="flex flex-col gap-2">
        <span className="text-[12px] font-medium text-nw-muted">专属业务标签</span>
        <div className="flex flex-wrap gap-1.5 min-h-[26px]">
          {selectedTags.length === 0 ? (
            <span className="text-[12px] text-nw-muted">暂未添加专属标签</span>
          ) : (
            selectedTags.map((tag) => (
              <span
                key={tag}
                className="inline-flex items-center gap-1 h-6 px-2 rounded-[6px] bg-nw-soft border border-border-accent-soft text-[11px] font-medium text-nw-type-accent"
              >
                <span>{tag}</span>
                <button
                  type="button"
                  aria-label={`移除标签 ${tag}`}
                  onClick={() => onChange(selectedTags.filter((t) => t !== tag))}
                  className="inline-flex items-center justify-center rounded-[3px] [@media(hover:hover)_and_(pointer:fine)]:hover:bg-[#DCE8FF]"
                >
                  <X className="w-2.5 h-2.5" strokeWidth={2} />
                </button>
              </span>
            ))
          )}
        </div>
      </div>

      <div className="flex flex-col gap-2.5">
        <span className="text-[12px] font-medium text-nw-muted">添加既有标签或自定义标签</span>
        <div className="flex items-center gap-2">
          <SearchInput
            value={query}
            onChange={setQuery}
            placeholder={placeholder}
            className="flex-1"
            onKeyDown={(e) => {
              if (e.key === 'Enter') {
                e.preventDefault();
                addCustom();
              }
            }}
          />
          <AppButton variant="outline" size="sm" onClick={addCustom} disabled={!trimmed}>
            <Plus className="w-3.5 h-3.5" strokeWidth={1.75} />
            <span>添加</span>
          </AppButton>
        </div>

        <div className="flex flex-col gap-2.5 pt-1">
          {filteredGroups.map((group) => (
            <div key={group.groupLabel} className="flex items-start gap-3">
              <span className="w-16 shrink-0 text-[12px] text-nw-muted pt-1">{group.groupLabel}</span>
              <div className="flex flex-wrap gap-1.5 flex-1">
                {group.options.map((opt) => {
                  const active = selectedTags.includes(opt);
                  return (
                    <button
                      key={opt}
                      type="button"
                      onClick={() => toggleTag(opt)}
                      className={cn(
                        'inline-flex items-center gap-1 h-6 px-2 rounded-[6px] border text-[11px] font-medium transition-colors',
                        active
                          ? 'bg-nw-soft border-border-accent-soft text-nw-type-accent'
                          : 'bg-canvas border-border-control text-nw-body [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-subtle [@media(hover:hover)_and_(pointer:fine)]:hover:border-border-control-hover',
                      )}
                    >
                      {active && <Check className="w-2.5 h-2.5" strokeWidth={2.25} />}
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
