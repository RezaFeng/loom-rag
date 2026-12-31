import { cn } from '@/lib/utils';
import type { FileExtKind } from '@/types/console';

const FILE_TILE_MAP: Record<FileExtKind, { label: string; className: string }> = {
  pdf: {
    label: 'PDF',
    className: 'bg-[var(--nw-file-pdf-bg)] text-[var(--nw-file-pdf-fg)]',
  },
  ofd: {
    label: 'OFD',
    className: 'bg-[var(--nw-file-ofd-bg)] text-[var(--nw-file-ofd-fg)]',
  },
  xlsx: {
    label: 'XLS',
    className: 'bg-[var(--nw-file-xls-bg)] text-[var(--nw-file-xls-fg)]',
  },
  docx: {
    label: 'DOC',
    className: 'bg-[var(--nw-file-doc-bg)] text-[var(--nw-file-doc-fg)]',
  },
  md: {
    label: 'MD',
    className: 'bg-muted text-muted-foreground',
  },
  txt: {
    label: 'TXT',
    className: 'bg-muted text-muted-foreground',
  },
};

export function FileTypeIcon({ ext, compact = false }: { ext: FileExtKind; compact?: boolean }) {
  const meta = FILE_TILE_MAP[ext] ?? FILE_TILE_MAP.pdf;
  return (
    <span
      aria-hidden="true"
      className={cn(
        'inline-flex shrink-0 items-center justify-center text-[10px] font-semibold tracking-tight select-none',
        compact ? 'size-8 rounded-md' : 'size-8.5 rounded-lg',
        meta.className,
      )}
    >
      {meta.label}
    </span>
  );
}
