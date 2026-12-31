export const PREDICATE_LABELS: Record<string, string> = {
  APPLIES_TO: '适用于',
  REQUIRES: '要求',
  EXCLUDES: '排除',
  AMENDS: '修订',
  SUPERSEDES: '替代',
};

export const OVERALL_STATUS_LABELS: Record<string, string> = {
  applicable: '规则适用',
  excluded: '命中例外排除',
  mismatched: '条件不匹配',
  pending_confirmation: '待补充条件确认',
  conflict: '存在条款冲突',
  no_rules: '暂无匹配规则',
};

export function formatConditionItem(item: unknown): string {
  if (typeof item === 'string') return item;
  if (!item || typeof item !== 'object') return String(item);
  const obj = item as Record<string, unknown>;
  const field = String(obj.field ?? obj.slot ?? '');
  const op = String(obj.op ?? 'eq');
  const val = String(obj.value ?? '');
  const opLabel =
    op === 'gt'
      ? '大于'
      : op === 'gte'
        ? '不小于'
        : op === 'lt'
          ? '小于'
          : op === 'lte'
            ? '不大于'
            : op === 'ne'
              ? '不等于'
              : '=';
  return field ? `${field}${opLabel}${val}` : JSON.stringify(obj);
}

export function summarizeSchemaAttrs(raw: unknown): Record<string, string> {
  if (!raw || typeof raw !== 'object') return {};
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(raw as Record<string, unknown>)) {
    if (v && typeof v === 'object') {
      const def = v as Record<string, unknown>;
      const typeStr = def.type ? String(def.type) : '对象属性';
      const enumStr = Array.isArray(def.enum) ? ` (${def.enum.join('/')})` : '';
      out[k] = `${typeStr}${enumStr}`;
    } else {
      out[k] = String(v ?? '');
    }
  }
  return out;
}

export function observeNonZeroElementRect<T extends Element>(
  instance: { scrollElement: T | null },
  cb: (rect: { width: number; height: number }) => void,
) {
  const el = instance.scrollElement;
  if (!el) return;
  const emit = () => {
    const rect = el.getBoundingClientRect();
    if (rect.height > 0 && rect.width > 0) {
      cb({ width: rect.width, height: rect.height });
    }
  };
  emit();
  if (typeof ResizeObserver === 'undefined') return;
  const ro = new ResizeObserver(emit);
  ro.observe(el);
  return () => ro.disconnect();
}
