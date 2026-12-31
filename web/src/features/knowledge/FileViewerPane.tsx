import {
  setDefaultFileViewerAssetBaseUrl,
  type FileRenderHandler,
  type FileViewerRenderedInstance,
  type FileViewerRendererPlugin,
} from '@file-viewer/core';
import {
  FileViewer,
  useFileViewerState,
  type FileViewerHandle,
  type ViewerOptions,
} from '@file-viewer/react';
import {
  AlertTriangle,
  ChevronDown,
  ChevronUp,
  Loader2,
  Minimize2,
  RefreshCw,
  Search,
  X,
} from 'lucide-react';
import {
  useCallback,
  useEffect,
  useImperativeHandle,
  useMemo,
  useRef,
  useState,
  type Ref,
} from 'react';
import { toast } from 'sonner';
import { Button } from '@/components/ui/button';
import {
  ensureOfficeFonts,
  ensureOfficeFontsForDocxNames,
  isDocxFile,
  observeOfficeFontFallbacks,
  supportsOnDemandOfficeFonts,
} from '@/lib/office-fonts';
import type { ProvBox } from '@/types/console';
import {
  anchorChunkInStage,
  anchorOfficeTargetsInStage,
  clearChunkDomHighlight,
  detectViewerFormat,
  queryAllAcrossShadow,
  type ChunkDomTarget,
  type ViewerFormat,
} from './file-viewer-dom-anchor';

// 离线 Worker / WASM / 字体由 assets:viewer 预置在 public/file-viewer 下
setDefaultFileViewerAssetBaseUrl(`${import.meta.env.BASE_URL}file-viewer/`);

type RendererPlugin = FileViewerRendererPlugin<
  FileRenderHandler<FileViewerRenderedInstance, HTMLDivElement>
>;

const rendererCache = new Map<ViewerFormat, Promise<RendererPlugin>>();

function isNativeTextFormat(format: ViewerFormat): boolean {
  return format === 'text' || format === 'markdown';
}

function loadRendererForFormat(format: ViewerFormat): Promise<RendererPlugin> {
  const cached = rendererCache.get(format);
  if (cached) return cached;

  const loader = (async (): Promise<RendererPlugin> => {
    switch (format) {
      case 'pdf': {
        // @ts-expect-error Resolved by Vite alias from @file-viewer/preset-office
        const mod = await import('@file-viewer/renderer-pdf');
        return (mod.pdfRenderer ?? mod.default) as RendererPlugin;
      }
      case 'ofd': {
        // @ts-expect-error Resolved by Vite alias from @file-viewer/preset-office
        const mod = await import('@file-viewer/renderer-ofd');
        return (mod.ofdRenderer ?? mod.default) as RendererPlugin;
      }
      case 'docx': {
        // @ts-expect-error Resolved by Vite alias from @file-viewer/preset-office
        const mod = await import('@file-viewer/renderer-word');
        return (mod.wordRenderer ?? mod.default) as RendererPlugin;
      }
      case 'pptx': {
        // @ts-expect-error Resolved by Vite alias from @file-viewer/preset-office
        const mod = await import('@file-viewer/renderer-presentation');
        return (mod.presentationRenderer ?? mod.default) as RendererPlugin;
      }
      case 'spreadsheet': {
        // @ts-expect-error Resolved by Vite alias from @file-viewer/preset-office
        const mod = await import('@file-viewer/renderer-spreadsheet');
        return (mod.spreadsheetRenderer ?? mod.default) as RendererPlugin;
      }
      case 'image': {
        // @ts-expect-error Resolved by Vite alias from @file-viewer/preset-lite
        const mod = await import('@file-viewer/renderer-image');
        return (mod.imageRenderer ?? mod.default) as RendererPlugin;
      }
      default: {
        // @ts-expect-error Resolved by Vite alias from @file-viewer/preset-office
        const mod = await import('@file-viewer/renderer-pdf');
        return (mod.pdfRenderer ?? mod.default) as RendererPlugin;
      }
    }
  })();

  rendererCache.set(format, loader);
  loader.catch(() => {
    rendererCache.delete(format);
  });
  return loader;
}

const SEARCH_DEBOUNCE_MS = 250;

export interface FileViewerJumpRequest {
  tick: number;
  pageNo: number;
  pageNumbers?: number[];
  provBoxes?: ProvBox[];
  target: ChunkDomTarget;
}

export interface FileViewerMeta {
  ready: boolean;
  loading: boolean;
  page?: number;
  zoomPercent: number;
  canZoomIn: boolean;
  canZoomOut: boolean;
  canResetZoom: boolean;
  searchTotal: number;
  searchIndex: number;
  fullscreen: boolean;
  error: string | null;
}

export interface FileViewerPaneControls {
  zoomIn: () => void;
  zoomOut: () => void;
  resetZoom: () => void;
  goToPage: (page: number) => void;
  toggleSearch: () => void;
  toggleFullscreen: () => void;
  reload: () => void;
}

export interface FileViewerPaneProps {
  file: File;
  jumpRequest: FileViewerJumpRequest | null;
  onMetaChange?: (meta: FileViewerMeta) => void;
  onRetry?: () => void;
  onFallbackStructure?: () => void;
  controlRef?: Ref<FileViewerPaneControls>;
}

function readFileAsText(file: File): Promise<string> {
  if (typeof file.text === 'function') {
    return file.text();
  }
  return new Promise<string>((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(typeof reader.result === 'string' ? reader.result : '');
    reader.onerror = () => reject(reader.error ?? new Error('文本原件读取失败'));
    reader.readAsText(file);
  });
}

function findTextMatchIndices(text: string, query: string): number[] {
  const needle = query.trim().toLowerCase();
  if (!needle) return [];
  const hay = text.toLowerCase();
  const hits: number[] = [];
  let pos = 0;
  while (pos <= hay.length - needle.length) {
    const idx = hay.indexOf(needle, pos);
    if (idx < 0) break;
    hits.push(idx);
    pos = idx + needle.length;
    if (hits.length >= 1000) break;
  }
  return hits;
}

export default function FileViewerPane({
  file,
  jumpRequest,
  onMetaChange,
  onRetry,
  onFallbackStructure,
  controlRef,
}: FileViewerPaneProps) {
  const stageRef = useRef<HTMLDivElement>(null);
  const nativeScrollRef = useRef<HTMLDivElement>(null);
  const viewerRef = useRef<FileViewerHandle>(null);
  const searchInputRef = useRef<HTMLInputElement>(null);
  const searchDebounceRef = useRef<number | null>(null);
  const isComposingRef = useRef(false);

  const { state, onStateChange } = useFileViewerState();
  const [searching, setSearching] = useState(false);
  const [searchQuery, setSearchQuery] = useState('');
  const [debouncedNativeQuery, setDebouncedNativeQuery] = useState('');
  const [nativeSearchIndex, setNativeSearchIndex] = useState(-1);
  const [fullscreen, setFullscreen] = useState(false);

  const format = detectViewerFormat(file.name, file.type);
  const useNativePreview = isNativeTextFormat(format);

  const [nativeState, setNativeState] = useState<{
    file: File | null;
    text: string;
    loading: boolean;
    error: string | null;
  }>({
    file: null,
    text: '',
    loading: false,
    error: null,
  });
  const [nativeZoom, setNativeZoom] = useState(100);
  const [nativeReloadTick, setNativeReloadTick] = useState(0);

  const [rendererState, setRendererState] = useState<{
    format: ViewerFormat | null;
    plugin: RendererPlugin | null;
    error: string | null;
  }>({
    format: null,
    plugin: null,
    error: null,
  });

  const activeRenderer =
    !useNativePreview && rendererState.format === format ? rendererState.plugin : null;
  const rendererError =
    !useNativePreview && rendererState.format === format ? rendererState.error : null;

  useEffect(() => {
    if (useNativePreview) return;
    let cancelled = false;
    loadRendererForFormat(format)
      .then((plugin) => {
        if (!cancelled) {
          setRendererState({ format, plugin, error: null });
        }
      })
      .catch((err) => {
        if (!cancelled) {
          setRendererState({
            format,
            plugin: null,
            error: err instanceof Error ? err.message : '渲染器模块加载失败',
          });
        }
      });
    return () => {
      cancelled = true;
    };
  }, [format, useNativePreview]);

  useEffect(() => {
    if (!useNativePreview) return;
    let cancelled = false;
    readFileAsText(file)
      .then((text) => {
        if (!cancelled) {
          setNativeState({ file, text, loading: false, error: null });
        }
      })
      .catch((err) => {
        if (!cancelled) {
          setNativeState({
            file,
            text: '',
            loading: false,
            error: err instanceof Error ? err.message : '文本原件读取失败',
          });
        }
      });
    return () => {
      cancelled = true;
    };
  }, [file, useNativePreview, nativeReloadTick]);

  const nativeReady = useNativePreview && nativeState.file === file && nativeState.error === null;
  const nativeLoading = useNativePreview && nativeState.file !== file;
  const nativeError = useNativePreview && nativeState.file === file ? nativeState.error : null;

  const nativeMatches = useMemo(
    () =>
      nativeReady && debouncedNativeQuery
        ? findTextMatchIndices(nativeState.text, debouncedNativeQuery)
        : [],
    [nativeReady, nativeState.text, debouncedNativeQuery],
  );

  const viewerOptions = useMemo<ViewerOptions | null>(() => {
    if (!activeRenderer) return null;
    return {
      renderers: [activeRenderer],
      autoRenderers: false,
      theme: 'light',
      locale: 'zh-CN',
      toolbar: false,
      search: true,
      docx: {
        exposeDisplayTargets: true,
        worker: true,
        awaitLayout: false,
        visualPagination: false,
        reviewMode: 'final',
        progressive: true,
        renderYieldEveryMs: 16,
      },
      pdf: { toolbar: false, zoomToolbar: false },
      image: { rotation: false },
    };
  }, [activeRenderer]);

  const clearPendingSearchTimer = useCallback(() => {
    if (searchDebounceRef.current !== null) {
      window.clearTimeout(searchDebounceRef.current);
      searchDebounceRef.current = null;
    }
  }, []);

  const executeSearch = useCallback(
    (rawQuery: string) => {
      const trimmed = rawQuery.trim();
      if (useNativePreview) {
        setDebouncedNativeQuery(trimmed);
        setNativeSearchIndex(trimmed ? 0 : -1);
        return;
      }
      if (trimmed) {
        void viewerRef.current?.searchDocument(trimmed);
      } else {
        void viewerRef.current?.clearDocumentSearch();
      }
    },
    [useNativePreview],
  );

  const scheduleDebouncedSearch = useCallback(
    (rawQuery: string) => {
      clearPendingSearchTimer();
      searchDebounceRef.current = window.setTimeout(() => {
        searchDebounceRef.current = null;
        executeSearch(rawQuery);
      }, SEARCH_DEBOUNCE_MS);
    },
    [clearPendingSearchTimer, executeSearch],
  );

  useEffect(() => {
    const syncFullscreen = () => {
      setFullscreen(document.fullscreenElement === stageRef.current);
    };
    document.addEventListener('fullscreenchange', syncFullscreen);
    return () => {
      document.removeEventListener('fullscreenchange', syncFullscreen);
      clearPendingSearchTimer();
      clearChunkDomHighlight();
    };
  }, [clearPendingSearchTimer]);

  useEffect(() => {
    clearChunkDomHighlight();
  }, [file]);

  // 按需注入自托管公文字体表：DOCX 通过补丁派发的 nw-docx-fonts 精确按需加载，
  // PDF/XLSX/PPTX/OFD 等不再预注入全量 12 套字体，仅在缺失回退族触发时按需注入
  useEffect(() => {
    const el = stageRef.current;
    const isDocxExt = isDocxFile(file.name);
    if (isDocxExt) {
      ensureOfficeFonts(['times-new-roman']);
    } else if (supportsOnDemandOfficeFonts(file.name)) {
      observeOfficeFontFallbacks();
    }
    if (format === 'docx' && el) {
      const onDocxFonts = (event: Event) => {
        const detail = (event as CustomEvent<{ fonts?: string[] }>).detail;
        if (Array.isArray(detail?.fonts)) {
          ensureOfficeFontsForDocxNames(detail.fonts);
        }
      };
      el.addEventListener('nw-docx-fonts', onDocxFonts);
      return () => el.removeEventListener('nw-docx-fonts', onDocxFonts);
    }
    return undefined;
  }, [file.name, format]);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'f') {
        const stage = stageRef.current;
        if (!stage) return;
        e.preventDefault();
        setSearching(true);
        window.requestAnimationFrame(() => searchInputRef.current?.focus());
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, []);

  useEffect(() => {
    if (searching) {
      window.requestAnimationFrame(() => searchInputRef.current?.focus());
    }
  }, [searching]);

  const effectiveReady = useNativePreview ? nativeReady : state.ready;
  const effectiveLoading = useNativePreview
    ? nativeLoading
    : (!activeRenderer && !rendererError) || state.loading;
  const effectiveError = useNativePreview
    ? nativeError
    : (rendererError ??
      (state.error
        ? state.error instanceof Error
          ? state.error.message
          : String(state.error)
        : null));

  const searchTotal = useNativePreview ? nativeMatches.length : (state.search?.total ?? 0);
  const searchIndex = useNativePreview
    ? nativeMatches.length > 0
      ? Math.min(Math.max(0, nativeSearchIndex), nativeMatches.length - 1)
      : -1
    : (state.search?.currentIndex ?? -1);

  useEffect(() => {
    if (!onMetaChange) return;
    if (useNativePreview) {
      onMetaChange({
        ready: nativeReady,
        loading: nativeLoading,
        page: 1,
        zoomPercent: nativeZoom,
        canZoomIn: nativeZoom < 200,
        canZoomOut: nativeZoom > 60,
        canResetZoom: nativeZoom !== 100,
        searchTotal,
        searchIndex,
        fullscreen,
        error: nativeError,
      });
      return;
    }
    const rawPage = state.viewState?.page;
    const page =
      typeof rawPage === 'number' && Number.isInteger(rawPage) && rawPage >= 1
        ? rawPage
        : undefined;
    const zoomPercent = state.zoom ? Math.round(state.zoom.scale * 100) : 100;
    onMetaChange({
      ready: state.ready,
      loading: effectiveLoading,
      page,
      zoomPercent,
      canZoomIn: state.zoom?.canZoomIn ?? false,
      canZoomOut: state.zoom?.canZoomOut ?? false,
      canResetZoom: state.zoom?.canReset ?? false,
      searchTotal,
      searchIndex,
      fullscreen,
      error: effectiveError,
    });
  }, [
    useNativePreview,
    nativeReady,
    nativeLoading,
    nativeZoom,
    nativeError,
    state,
    effectiveLoading,
    effectiveError,
    searchTotal,
    searchIndex,
    fullscreen,
    onMetaChange,
  ]);

  const stepNativeSearch = useCallback(
    (delta: number) => {
      if (nativeMatches.length === 0) return;
      setNativeSearchIndex((prev) => {
        const base = prev < 0 ? 0 : prev;
        return (base + delta + nativeMatches.length) % nativeMatches.length;
      });
    },
    [nativeMatches.length],
  );

  useEffect(() => {
    if (!useNativePreview || searchIndex < 0) return;
    const mark = stageRef.current?.querySelector<HTMLElement>(
      `[data-native-match-index="${searchIndex}"]`,
    );
    if (mark && typeof mark.scrollIntoView === 'function') {
      mark.scrollIntoView({ behavior: 'smooth', block: 'center' });
    }
  }, [useNativePreview, searchIndex, debouncedNativeQuery]);

  useImperativeHandle(
    controlRef,
    () => ({
      zoomIn: () => {
        if (useNativePreview) {
          setNativeZoom((z) => Math.min(200, z + 10));
          return;
        }
        void viewerRef.current?.zoomIn();
      },
      zoomOut: () => {
        if (useNativePreview) {
          setNativeZoom((z) => Math.max(60, z - 10));
          return;
        }
        void viewerRef.current?.zoomOut();
      },
      resetZoom: () => {
        if (useNativePreview) {
          setNativeZoom(100);
          return;
        }
        void viewerRef.current?.resetZoom();
      },
      goToPage: (page: number) => {
        if (useNativePreview) {
          nativeScrollRef.current?.scrollTo({ top: 0, behavior: 'smooth' });
          return;
        }
        const target = Math.max(1, page);
        void viewerRef.current?.applyViewState({ page: target }).catch(() => {
          const stage = stageRef.current;
          if (!stage) return;
          const pageEl = queryAllAcrossShadow<HTMLElement>(
            stage,
            `.pdfViewer .page[data-page-number="${target}"]`,
          )[0];
          pageEl?.scrollIntoView({ behavior: 'smooth', block: 'start' });
        });
      },
      toggleSearch: () => {
        setSearching((prev) => {
          if (prev) {
            clearPendingSearchTimer();
            if (useNativePreview) {
              setDebouncedNativeQuery('');
              setNativeSearchIndex(-1);
            } else {
              void viewerRef.current?.clearDocumentSearch();
            }
            setSearchQuery('');
          }
          return !prev;
        });
      },
      toggleFullscreen: () => {
        if (document.fullscreenElement === stageRef.current) {
          void document.exitFullscreen();
        } else {
          void stageRef.current?.requestFullscreen?.();
        }
      },
      reload: () => {
        if (useNativePreview) {
          setNativeReloadTick((n) => n + 1);
          return;
        }
        void viewerRef.current?.reload();
      },
    }),
    [useNativePreview, clearPendingSearchTimer],
  );

  // 响应右侧切片 / 大纲点击：优先走 @file-viewer 原生能力（PDF bbox / XLSX range / DOCX data-office-target），再回退结构化 DOM 匹配
  useEffect(() => {
    if (!effectiveReady || !jumpRequest || jumpRequest.tick <= 0) return;
    const stage = stageRef.current;
    if (!stage) return;

    let cancelled = false;
    const timers: number[] = [];

    const runJump = async () => {
      const targetPage = Math.max(1, jumpRequest.pageNo);
      const provBoxes = jumpRequest.provBoxes ?? [];
      const pageNumbers =
        jumpRequest.pageNumbers && jumpRequest.pageNumbers.length > 0
          ? jumpRequest.pageNumbers
          : [targetPage];

      // 1) PDF 原生 bbox 高亮框（自动翻页、支持多页多框与页面旋转）
      if (format === 'pdf' && viewerRef.current) {
        const pdfBoxes = provBoxes
          .filter((b) => {
            if (!b.hasRealBbox) return false;
            const [x0, y0, x1, y1] = b.bbox;
            return (
              Number.isFinite(x0) &&
              Number.isFinite(y0) &&
              Number.isFinite(x1) &&
              Number.isFinite(y1) &&
              x1 > x0 &&
              y1 > y0
            );
          })
          .map((b, idx) => {
            const [x0, y0, x1, y1] = b.bbox;
            return {
              id: `${b.chunkUid ?? 'chunk'}-${b.pageNo}-${idx}`,
              page: Math.max(1, b.pageNo),
              x: Math.max(0, Math.min(1, x0 / 1000)),
              y: Math.max(0, Math.min(1, y0 / 1000)),
              width: Math.max(0.001, Math.min(1, (x1 - x0) / 1000)),
              height: Math.max(0.001, Math.min(1, (y1 - y0) / 1000)),
              unit: 'ratio' as const,
              origin: 'top-left' as const,
              color: '#2264e5',
            };
          });

        if (pdfBoxes.length > 0) {
          clearChunkDomHighlight();
          try {
            await viewerRef.current.applyViewState({
              page: Math.max(1, pdfBoxes[0].page),
              extra: { bbox: pdfBoxes },
            });
            return;
          } catch {
            // 若渲染器状态接口异常，回退至翻页 + 文本定位
          }
        } else {
          try {
            await viewerRef.current.applyViewState({
              page: targetPage,
              extra: { bbox: [] },
            });
          } catch {
            const pageEl = queryAllAcrossShadow<HTMLElement>(
              stage,
              `.pdfViewer .page[data-page-number="${targetPage}"]`,
            )[0];
            pageEl?.scrollIntoView({ behavior: 'smooth', block: 'start' });
          }
        }
      } else if (format === 'spreadsheet' && viewerRef.current) {
        // 2) XLSX/CSV 原生单元格矩形选区高亮
        const sheetRange = provBoxes.find((b) => b.sheetRange)?.sheetRange;
        if (sheetRange) {
          clearChunkDomHighlight();
          try {
            await viewerRef.current.applyViewState({
              spreadsheet: {
                sheetId: sheetRange.sheetId,
                range: sheetRange,
              },
            });
            return;
          } catch {
            // 回退至文本兜底搜索
          }
        }
      } else if ((format === 'ofd' || format === 'pptx') && viewerRef.current) {
        try {
          await viewerRef.current.applyViewState({ page: targetPage });
        } catch {
          const pageEl = queryAllAcrossShadow<HTMLElement>(
            stage,
            `.pdfViewer .page[data-page-number="${targetPage}"]`,
          )[0];
          pageEl?.scrollIntoView({ behavior: 'smooth', block: 'start' });
        }
      }

      if (cancelled) return;

      const officeTargets = Array.from(
        new Set(provBoxes.flatMap((b) => b.targets ?? []).filter(Boolean)),
      );

      let hasScrolled = false;
      let hasMatched = false;

      const tryAnchor = (attempt: number) => {
        if (cancelled) return;

        // 3) DOCX 原生 data-office-target 精确元素定位
        if (format === 'docx' && officeTargets.length > 0) {
          const nativeRes = anchorOfficeTargetsInStage(stage, officeTargets, !hasScrolled);
          if (nativeRes.matched) {
            hasMatched = true;
            hasScrolled = true;
            return;
          }
        }

        const result = anchorChunkInStage(
          stage,
          format,
          pageNumbers,
          jumpRequest.target,
          !hasScrolled,
        );
        if (result.matched) {
          hasMatched = true;
          hasScrolled = true;
          if (result.coverage >= 0.9) return;
        }

        if (attempt === 0) {
          timers.push(window.setTimeout(() => tryAnchor(1), 160));
        } else if (attempt === 1) {
          timers.push(window.setTimeout(() => tryAnchor(2), 380));
        } else if (!hasMatched) {
          const fallbackQuery = jumpRequest.target.fallbackSearchQuery;
          if (!useNativePreview && viewerRef.current && fallbackQuery.length >= 2) {
            void viewerRef.current.searchDocument(fallbackQuery).catch(() => {
              toast.info(`已跳转至第 ${targetPage} 页，未能精确高亮对应段落`);
            });
          } else {
            toast.info(`已跳转至第 ${targetPage} 页，未能精确高亮对应段落`);
          }
        }
      };

      tryAnchor(0);
    };

    void runJump();

    return () => {
      cancelled = true;
      for (const t of timers) window.clearTimeout(t);
    };
  }, [effectiveReady, jumpRequest, format, useNativePreview]);

  const renderedNativeContent = useMemo(() => {
    if (!nativeReady) return null;
    const text = nativeState.text;
    const qLen = debouncedNativeQuery.length;
    if (!qLen || nativeMatches.length === 0) {
      return text;
    }
    const parts: Array<string | { key: number; value: string; active: boolean }> = [];
    let cursor = 0;
    for (let i = 0; i < nativeMatches.length; i += 1) {
      const start = nativeMatches[i];
      if (start > cursor) {
        parts.push(text.slice(cursor, start));
      }
      parts.push({ key: i, value: text.slice(start, start + qLen), active: i === searchIndex });
      cursor = start + qLen;
    }
    if (cursor < text.length) {
      parts.push(text.slice(cursor));
    }
    return parts.map((part, idx) =>
      typeof part === 'string' ? (
        part
      ) : (
        <mark
          key={idx}
          data-native-match-index={part.key}
          className={
            part.active
              ? 'rounded-sm bg-primary/25 text-foreground'
              : 'rounded-sm bg-[var(--nw-warning-bg)] text-foreground'
          }
        >
          {part.value}
        </mark>
      ),
    );
  }, [nativeReady, nativeState.text, debouncedNativeQuery, nativeMatches, searchIndex]);

  const closeSearch = () => {
    clearPendingSearchTimer();
    if (useNativePreview) {
      setDebouncedNativeQuery('');
      setNativeSearchIndex(-1);
    } else {
      void viewerRef.current?.clearDocumentSearch();
    }
    setSearchQuery('');
    setSearching(false);
  };

  return (
    <div
      ref={stageRef}
      className="relative h-full min-h-0 w-full flex-1 overflow-hidden bg-[var(--nw-page-bg)]"
    >
      {useNativePreview ? (
        <div
          ref={nativeScrollRef}
          className="flex h-full w-full justify-center overflow-auto overscroll-contain p-4 sm:p-6"
        >
          <div
            style={{ fontSize: `${Math.round((13 * nativeZoom) / 100)}px` }}
            className="min-h-full w-full max-w-[820px] rounded-lg border border-[var(--nw-border-strong)] bg-card p-5 shadow-[var(--nw-floating-shadow)] sm:p-8"
          >
            <pre className="m-0 font-sans leading-[1.75] whitespace-pre-wrap break-words text-foreground">
              {renderedNativeContent}
            </pre>
          </div>
        </div>
      ) : viewerOptions ? (
        <FileViewer
          ref={viewerRef}
          className="h-full w-full"
          file={file}
          options={viewerOptions}
          onStateChange={onStateChange}
        />
      ) : null}

      {effectiveLoading && !effectiveReady && effectiveError === null && (
        <div
          data-viewer-overlay="true"
          className="absolute inset-0 z-10 flex flex-col items-center justify-center gap-2 bg-[var(--nw-page-bg)]/95"
        >
          <Loader2 className="size-5 animate-spin text-primary" />
          <span className="text-ui font-medium text-foreground">
            {useNativePreview ? '正在读取文本原件...' : '正在加载原件预览...'}
          </span>
          <span className="text-[11px] text-muted-foreground">{file.name}</span>
        </div>
      )}

      {effectiveError !== null && (
        <div
          data-viewer-overlay="true"
          className="absolute inset-0 z-10 flex flex-col items-center justify-center gap-3 bg-[var(--nw-page-bg)] p-6 text-center"
        >
          <AlertTriangle className="size-7 text-[var(--nw-warning)]" />
          <div className="flex flex-col gap-1">
            <span className="text-sm font-semibold text-foreground">原件渲染失败</span>
            <span className="max-w-[360px] text-xs text-muted-foreground">
              {effectiveError || '可点击重试，或切换至「解析结构」查看正文与切片'}
            </span>
          </div>
          <div className="flex items-center gap-2">
            <Button
              variant="outline"
              size="sm"
              onClick={() => {
                if (onRetry) onRetry();
                else if (useNativePreview) setNativeReloadTick((n) => n + 1);
                else void viewerRef.current?.reload();
              }}
            >
              <RefreshCw className="size-3.5" />
              重新加载
            </Button>
            {onFallbackStructure && (
              <Button variant="outline" size="sm" onClick={onFallbackStructure}>
                切换至解析结构
              </Button>
            )}
          </div>
        </div>
      )}

      {fullscreen && effectiveReady && (
        <div
          data-viewer-overlay="true"
          className="absolute top-3 left-3 z-20 flex h-9 items-center gap-2 rounded-lg border border-[var(--nw-border-strong)] bg-card/95 px-2.5 text-xs shadow-[var(--nw-floating-shadow)]"
        >
          <span className="tabular-nums text-muted-foreground">
            {typeof state.viewState?.page === 'number'
              ? `第 ${state.viewState.page} 页`
              : file.name}
          </span>
          <span className="tabular-nums text-foreground">
            {useNativePreview
              ? `${nativeZoom}%`
              : `${state.zoom ? Math.round(state.zoom.scale * 100) : 100}%`}
          </span>
          <Button
            variant="outline"
            size="xs"
            className="h-6"
            onClick={() => void document.exitFullscreen()}
          >
            <Minimize2 className="size-3" />
            退出全屏
          </Button>
        </div>
      )}

      {searching && effectiveReady && (
        <div
          data-viewer-overlay="true"
          className="absolute top-3 right-3 z-20 flex h-10 w-[min(320px,calc(100%-24px))] items-center gap-1 rounded-xl border border-[var(--nw-border-strong)] bg-card/95 px-2.5 shadow-[var(--nw-floating-shadow)]"
        >
          <Search className="size-3.5 shrink-0 text-muted-foreground" />
          <input
            ref={searchInputRef}
            type="text"
            value={searchQuery}
            placeholder="在原件中搜索..."
            aria-label="在原件中搜索"
            onCompositionStart={() => {
              isComposingRef.current = true;
              clearPendingSearchTimer();
            }}
            onCompositionEnd={(e) => {
              isComposingRef.current = false;
              const q = e.currentTarget.value;
              setSearchQuery(q);
              scheduleDebouncedSearch(q);
            }}
            onChange={(e) => {
              const q = e.target.value;
              setSearchQuery(q);
              const nativeEvt = e.nativeEvent as InputEvent | undefined;
              if (isComposingRef.current || nativeEvt?.isComposing) {
                clearPendingSearchTimer();
                return;
              }
              scheduleDebouncedSearch(q);
            }}
            onKeyDown={(e) => {
              if (isComposingRef.current || e.nativeEvent.isComposing || e.keyCode === 229) return;
              if (e.key === 'Enter') {
                if (useNativePreview) {
                  stepNativeSearch(e.shiftKey ? -1 : 1);
                } else if (e.shiftKey) {
                  void viewerRef.current?.previousSearchResult();
                } else {
                  void viewerRef.current?.nextSearchResult();
                }
              } else if (e.key === 'Escape') {
                closeSearch();
              }
            }}
            className="h-7 min-w-0 flex-1 bg-transparent px-1 text-xs text-foreground outline-none placeholder:text-muted-foreground"
          />
          <span
            aria-live="polite"
            className="min-w-12 shrink-0 text-center text-[11px] text-muted-foreground tabular-nums"
          >
            {(useNativePreview ? debouncedNativeQuery.trim() : Boolean(state.search?.query)) &&
            !searchTotal
              ? '未找到'
              : searchTotal
                ? `${searchIndex + 1}/${useNativePreview && searchTotal >= 1000 ? '1000+' : searchTotal}`
                : '0/0'}
          </span>
          {searchQuery && (
            <button
              type="button"
              onClick={() => {
                clearPendingSearchTimer();
                setSearchQuery('');
                executeSearch('');
                searchInputRef.current?.focus();
              }}
              aria-label="清空搜索词"
              className="inline-flex size-5 cursor-pointer items-center justify-center rounded-sm text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
            >
              <X className="size-3" />
            </button>
          )}
          <button
            type="button"
            disabled={!searchTotal}
            onClick={() => {
              if (useNativePreview) stepNativeSearch(-1);
              else void viewerRef.current?.previousSearchResult();
            }}
            aria-label="上一个匹配"
            className="inline-flex size-6 cursor-pointer items-center justify-center rounded-sm text-muted-foreground transition-colors hover:bg-muted hover:text-foreground disabled:opacity-40"
          >
            <ChevronUp className="size-3.5" />
          </button>
          <button
            type="button"
            disabled={!searchTotal}
            onClick={() => {
              if (useNativePreview) stepNativeSearch(1);
              else void viewerRef.current?.nextSearchResult();
            }}
            aria-label="下一个匹配"
            className="inline-flex size-6 cursor-pointer items-center justify-center rounded-sm text-muted-foreground transition-colors hover:bg-muted hover:text-foreground disabled:opacity-40"
          >
            <ChevronDown className="size-3.5" />
          </button>
          <button
            type="button"
            onClick={closeSearch}
            aria-label="关闭原件搜索"
            className="inline-flex size-6 cursor-pointer items-center justify-center rounded-sm text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
          >
            <X className="size-3.5" />
          </button>
        </div>
      )}
    </div>
  );
}
