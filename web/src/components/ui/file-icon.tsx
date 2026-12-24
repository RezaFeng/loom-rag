import type { FileExtKind } from '@/types/console';
import { cn } from '@/lib/utils';

const FILE_TILE_MAP: Record<FileExtKind, { label: string; bg: string; ink: string }> = {
  pdf: { label: 'PDF', bg: 'bg-file-pdf-bg', ink: 'text-file-pdf-ink' },
  ofd: { label: 'OFD', bg: 'bg-file-ofd-bg', ink: 'text-file-ofd-ink' },
  xlsx: { label: 'XLS', bg: 'bg-file-xls-bg', ink: 'text-file-xls-ink' },
  docx: { label: 'DOC', bg: 'bg-file-doc-bg', ink: 'text-file-doc-ink' },
  md: { label: 'MD', bg: 'bg-surface-muted', ink: 'text-nw-type-muted' },
  txt: { label: 'TXT', bg: 'bg-surface-muted', ink: 'text-nw-type-muted' },
};

export function FileTypeIcon({ ext, compact = false }: { ext: FileExtKind; compact?: boolean }) {
  const meta = FILE_TILE_MAP[ext] ?? FILE_TILE_MAP.pdf;
  return (
    <span
      aria-hidden="true"
      className={cn(
        'inline-flex items-center justify-center shrink-0 font-semibold tracking-tight select-none',
        compact ? 'w-8 h-8 rounded-[6px] text-[10px]' : 'w-[34px] h-[34px] rounded-[8px] text-[10px]',
        meta.bg,
        meta.ink,
      )}
    >
      {meta.label}
    </span>
  );
}
