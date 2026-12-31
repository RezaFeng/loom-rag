import type { DocumentChunkView } from '@/types/console';

export type ViewerFormat =
  'pdf' | 'ofd' | 'docx' | 'pptx' | 'spreadsheet' | 'markdown' | 'image' | 'text';

const HIGHLIGHT_NAME = 'kb-chunk-active';
const TABLE_DIVIDER_RE = /^\s*\|?(?:\s*:?-{2,}:?\s*\|)+\s*:?-{2,}:?\s*\|?\s*$/;
const INLINE_SUBSECTION_RE = /^【(.+)】$/;
const SYNTHETIC_META_LINE_RE = /^\[(?:表头上下文|图表占位|视觉跳过|续表)[^\]]*\]/;
const TOC_DOT_LEADER_RE = /\.{4,}/;
const SENTENCE_SPLIT_RE = /(?<=[。！？；!?;])/;
const LIST_MARKER_PREFIX_RE =
  /^(?:(?:\d+[.、．)）](?!\d))|(?:[a-zA-Z][.、．)）](?!\w))|(?:[一二三四五六七八九十百千万]+[、.．)）])|(?:[（(](?:\d+|[a-zA-Z]|[一二三四五六七八九十]+)[)）])|(?:[-*+]\s+)|(?:[•▪●◦]\s*))\s*/;

function stripListMarkerPrefix(raw: string): string {
  return raw.replace(LIST_MARKER_PREFIX_RE, '').trim();
}

export interface ChunkDomTarget {
  /** 剥离首行面包屑后的完整正文（用于单 Range 全量精确匹配） */
  fullBodyText: string;
  /** 按段落 / 表格单元格拆分的有序片段（用于跨页打断、TOC 点线与合并单元格场景） */
  segments: string[];
  /** 是否为 Markdown 表格切片 */
  isTableChunk: boolean;
  /** 表格表头单元格列表 */
  tableHeaderCells: string[];
  /** 表格数据行单元格二维数组 */
  tableDataRows: string[][];
  /** 标题路径末级（仅当切片正文为空或点击目录大纲时兜底） */
  headingLeaf: string;
  /** 画布型格式（如电子表格）无法遍历 DOM Text 时的兜底检索短语 */
  fallbackSearchQuery: string;
}

export interface ChunkAnchorResult {
  matched: boolean;
  coverage: number;
  rangeCount: number;
}

interface CachedNormalizedTextNode {
  rawData: string;
  compact: string;
  /** null 表示 1:1 恒等映射（startOffset = localIdx, endOffset = localIdx + 1） */
  startOffsets: Int32Array | null;
  /** null 表示每个码元长度为 1（endOffset = startOffset + 1） */
  endOffsets: Int32Array | null;
}

interface CompactCharMap {
  text: string;
  lowerCache: string | null;
  nodes: Text[];
  nodeEntries: CachedNormalizedTextNode[];
  /** prefixSums[i] 为 nodes[i] 在 text 中的起始偏移，长度 nodes.length + 1，严格递增 */
  prefixSums: Int32Array;
}

interface CharInterval {
  start: number;
  end: number;
}

const normalizedTextNodeCache = new WeakMap<Text, CachedNormalizedTextNode>();

function isJsWhitespaceCode(code: number): boolean {
  return (
    code === 0x20 ||
    (code >= 0x09 && code <= 0x0d) ||
    code === 0xa0 ||
    code === 0x1680 ||
    (code >= 0x2000 && code <= 0x200a) ||
    code === 0x2028 ||
    code === 0x2029 ||
    code === 0x202f ||
    code === 0x205f ||
    code === 0x3000 ||
    code === 0xfeff
  );
}

function isGuaranteed1To1Nfkc(code: number): boolean {
  return (
    code <= 0x007f ||
    code === 0x00a0 ||
    code === 0x00b7 ||
    (code >= 0x2010 && code <= 0x2022 && code !== 0x2017) ||
    (code >= 0x3000 && code <= 0x303f) ||
    (code >= 0x4e00 && code <= 0x9fff) ||
    (code >= 0xff01 && code <= 0xff5e)
  );
}

function getNormalizedTextNode(node: Text): CachedNormalizedTextNode {
  const data = node.data;
  const cached = normalizedTextNodeCache.get(node);
  if (cached && cached.rawData === data) {
    return cached;
  }

  let entry: CachedNormalizedTextNode;
  if (data.length === 0) {
    entry = { rawData: data, compact: '', startOffsets: null, endOffsets: null };
    normalizedTextNodeCache.set(node, entry);
    return entry;
  }

  let allOneToOne = true;
  let hasWhitespace = false;
  let needsNfkc = false;
  for (let i = 0; i < data.length; i += 1) {
    const code = data.charCodeAt(i);
    if (!isGuaranteed1To1Nfkc(code)) {
      allOneToOne = false;
      break;
    }
    if (!hasWhitespace && isJsWhitespaceCode(code)) {
      hasWhitespace = true;
    }
    if (!needsNfkc && (code === 0x00a0 || code === 0x3000 || (code >= 0xff01 && code <= 0xff5e))) {
      needsNfkc = true;
    }
  }

  if (allOneToOne) {
    const norm = needsNfkc ? data.normalize('NFKC') : data;
    if (!hasWhitespace) {
      // 最常见热路径：整段无空白、严格 1:1 映射，直接零偏移表
      entry = { rawData: data, compact: norm, startOffsets: null, endOffsets: null };
    } else {
      // 仅剥离空白，单次线性扫描构建 Int32Array 偏移表
      const starts = new Int32Array(norm.length);
      const parts: string[] = [];
      let count = 0;
      let runStart = -1;
      for (let i = 0; i < norm.length; i += 1) {
        if (isJsWhitespaceCode(norm.charCodeAt(i))) {
          if (runStart >= 0) {
            parts.push(norm.slice(runStart, i));
            runStart = -1;
          }
        } else {
          if (runStart < 0) runStart = i;
          starts[count] = i;
          count += 1;
        }
      }
      if (runStart >= 0) {
        parts.push(norm.slice(runStart));
      }
      entry = {
        rawData: data,
        compact: count === 0 ? '' : parts.length === 1 ? parts[0] : parts.join(''),
        startOffsets: count === 0 ? null : starts.subarray(0, count),
        endOffsets: null,
      };
    }
  } else {
    // 含 NFKC 长度变化（如 ㎡/²/ﬁ/℃/…）或代理对/组合符的稀有节点：按码点精确映射并缓存至 WeakMap
    const parts: string[] = [];
    const startList: number[] = [];
    const endList: number[] = [];
    for (let i = 0; i < data.length;) {
      const cp = data.codePointAt(i)!;
      const len = cp > 0xffff ? 2 : 1;
      const rawCh = data.slice(i, i + len);
      const norm = rawCh.normalize('NFKC');
      let normStart = -1;
      for (let k = 0; k < norm.length; k += 1) {
        if (isJsWhitespaceCode(norm.charCodeAt(k))) {
          if (normStart >= 0) {
            parts.push(norm.slice(normStart, k));
            normStart = -1;
          }
        } else {
          if (normStart < 0) normStart = k;
          startList.push(i);
          endList.push(i + len);
        }
      }
      if (normStart >= 0) {
        parts.push(norm.slice(normStart));
      }
      i += len;
    }
    entry = {
      rawData: data,
      compact: parts.join(''),
      startOffsets: startList.length > 0 ? Int32Array.from(startList) : null,
      endOffsets: endList.length > 0 ? Int32Array.from(endList) : null,
    };
  }

  normalizedTextNodeCache.set(node, entry);
  return entry;
}

export function detectViewerFormat(filename: string, mediaType?: string): ViewerFormat {
  if (/\.pdf$/i.test(filename) || mediaType === 'application/pdf') return 'pdf';
  if (/\.ofd$/i.test(filename)) return 'ofd';
  if (/\.(docx|docm|dotx|dotm|doc|odt|rtf|wps)$/i.test(filename)) return 'docx';
  if (/\.(pptx|pptm|ppt|odp)$/i.test(filename)) return 'pptx';
  if (/\.(xlsx?|xlsm|csv|tsv|ods)$/i.test(filename)) return 'spreadsheet';
  if (/\.(md|markdown)$/i.test(filename)) return 'markdown';
  if (/\.(png|jpe?g|gif|webp|bmp|svg|tiff?)$/i.test(filename) || mediaType?.startsWith('image/'))
    return 'image';
  return 'text';
}

function normalizeInline(value: string): string {
  return value.replace(/\s+/g, ' ').trim();
}

function toNfkcCompact(value: string): string {
  return value.normalize('NFKC').replace(/\s+/g, '');
}

function extractHeadingLeaf(headingPath: string): string {
  const segments = headingPath
    .split('>')
    .map((s) => s.trim())
    .filter(Boolean);
  if (segments.length > 1) {
    return segments[segments.length - 1];
  }
  return '';
}

function stripSyntheticHeadingPrefix(rawText: string, headingPath: string): string {
  const body = rawText.replace(/\r\n?/g, '\n').trim();
  const trimmedHeading = headingPath.trim();

  if (trimmedHeading && body.startsWith(trimmedHeading)) {
    const rest = body.slice(trimmedHeading.length).replace(/^\n+/, '').trim();
    if (rest.length > 0) return rest;
  }

  const lines = body.split('\n');
  if (lines.length > 1) {
    const firstLine = lines[0].trim();
    const rest = lines.slice(1).join('\n').trim();
    if (rest.length > 0) {
      // 后端 chunker 在首行注入完整或折叠后的 `A > B > C` / `A > … > C` 面包屑前缀
      if (firstLine.includes(' > ')) {
        return rest;
      }
      if (trimmedHeading && toNfkcCompact(firstLine) === toNfkcCompact(trimmedHeading)) {
        return rest;
      }
    }
  }

  return body;
}

function parsePipeCells(line: string): string[] {
  const trimmed = line.trim().replace(/^\|/, '').replace(/\|$/, '');
  return trimmed
    .split('|')
    .map((c) => normalizeInline(c))
    .filter((c) => c.length > 0 && c !== '^' && !/^[-:]+$/.test(c));
}

function isPipeTableLine(line: string): boolean {
  const trimmed = line.trim();
  if (trimmed.startsWith('|') && trimmed.endsWith('|')) return true;
  const pipeCount = (trimmed.match(/\|/g) ?? []).length;
  return pipeCount >= 2;
}

/**
 * 将后端切片转换为全量原件 DOM 定位目标：
 * - 精确剥离首行合成面包屑（含 `…` 折叠前缀）
 * - 保留完整多段落正文，不再截断为 56 字短探针
 * - 兼容 Markdown 表格（过滤 `---` 分隔行与 `^` 纵向合并占位符）与 `【子标题】` 内联合并标记
 */
export function buildChunkDomTarget(
  chunk: Pick<DocumentChunkView, 'headingPath' | 'chunkText' | 'tableSummary'>,
): ChunkDomTarget {
  const headingPath = (chunk.headingPath ?? '').trim();
  const headingLeaf = extractHeadingLeaf(headingPath);
  const rawBody = stripSyntheticHeadingPrefix(chunk.chunkText ?? '', headingPath);

  const rawLines = rawBody
    .split('\n')
    .map((l) => l.trim())
    .filter((l) => l.length > 0 && !TABLE_DIVIDER_RE.test(l) && !SYNTHETIC_META_LINE_RE.test(l));

  const pipeLines = rawLines.filter(isPipeTableLine);
  const isTableChunk =
    pipeLines.length >= 2 || (pipeLines.length >= 1 && Boolean(chunk.tableSummary));

  const tableHeaderCells: string[] = [];
  const tableDataRows: string[][] = [];
  const segments: string[] = [];

  if (isTableChunk) {
    let seenHeader = false;
    for (const line of rawLines) {
      if (isPipeTableLine(line)) {
        const cells = parsePipeCells(line);
        if (cells.length === 0) continue;
        if (!seenHeader) {
          seenHeader = true;
          tableHeaderCells.push(...cells);
        } else {
          tableDataRows.push(cells);
        }
        segments.push(...cells);
      } else if (!/^记录\d+[:：]/.test(line)) {
        segments.push(line);
      }
    }
  } else {
    for (const line of rawLines) {
      const subMatch = INLINE_SUBSECTION_RE.exec(line);
      if (subMatch) {
        const innerParts = subMatch[1]
          .split(/\s+\/\s+/)
          .map((p) => p.trim())
          .filter(Boolean);
        segments.push(...innerParts);
        continue;
      }
      const cleaned = line.replace(/^#{1,6}\s+/, '').trim();
      if (cleaned.length > 0) {
        segments.push(cleaned);
      }
    }
  }

  const fullBodyText = segments.join('\n');

  let fallbackSearchQuery = '';
  if (isTableChunk) {
    const firstRowCell = tableDataRows.flat().find((c) => c.length >= 3);
    fallbackSearchQuery = (firstRowCell ?? tableHeaderCells[0] ?? headingLeaf).slice(0, 32);
  } else {
    const firstSubstantive =
      segments.find((s) => toNfkcCompact(s).length >= 4) ?? segments[0] ?? headingLeaf;
    fallbackSearchQuery = normalizeInline(firstSubstantive.replace(TOC_DOT_LEADER_RE, ' ')).slice(
      0,
      32,
    );
  }

  return {
    fullBodyText,
    segments,
    isTableChunk,
    tableHeaderCells,
    tableDataRows,
    headingLeaf,
    fallbackSearchQuery,
  };
}

/** 从目录大纲节点与关联切片构建原件定位目标。 */
export function buildOutlineDomTarget(
  nodeTitle: string | undefined,
  matchedChunk?: Pick<DocumentChunkView, 'headingPath' | 'chunkText' | 'tableSummary'>,
): ChunkDomTarget {
  const cleanTitle = normalizeInline(nodeTitle ?? '');
  if (cleanTitle.length >= 2) {
    return {
      fullBodyText: cleanTitle,
      segments: [cleanTitle],
      isTableChunk: false,
      tableHeaderCells: [],
      tableDataRows: [],
      headingLeaf: cleanTitle,
      fallbackSearchQuery: cleanTitle.slice(0, 32),
    };
  }
  if (matchedChunk) {
    return buildChunkDomTarget(matchedChunk);
  }
  return {
    fullBodyText: '',
    segments: [],
    isTableChunk: false,
    tableHeaderCells: [],
    tableDataRows: [],
    headingLeaf: '',
    fallbackSearchQuery: '',
  };
}

/** 兼容旧调用与单测：返回剥离 headingPath 后的干净探针列表。 */
export function extractChunkSearchProbes(
  chunk: Pick<DocumentChunkView, 'headingPath' | 'chunkText' | 'tableSummary'>,
): string[] {
  const target = buildChunkDomTarget(chunk);
  const out: string[] = [];
  const push = (val: string) => {
    const cleaned = normalizeInline(val);
    if (cleaned.length >= 2 && !out.includes(cleaned)) out.push(cleaned);
  };
  for (const seg of target.segments.slice(0, 6)) {
    push(seg);
  }
  if (target.headingLeaf) push(target.headingLeaf);
  return out;
}

/** 收集容器内全部 open ShadowRoot（@file-viewer 默认启用 Shadow DOM 隔离）。 */
export function collectOpenShadowRoots(root: Element): ShadowRoot[] {
  const found: ShadowRoot[] = [];
  const queue: ParentNode[] = [root];
  const seen = new Set<ShadowRoot>();

  while (queue.length > 0) {
    const current = queue.shift()!;
    if (current instanceof Element && current.shadowRoot && !seen.has(current.shadowRoot)) {
      seen.add(current.shadowRoot);
      found.push(current.shadowRoot);
      queue.push(current.shadowRoot);
    }
    for (const el of current.querySelectorAll('*')) {
      if (el.shadowRoot && !seen.has(el.shadowRoot)) {
        seen.add(el.shadowRoot);
        found.push(el.shadowRoot);
        queue.push(el.shadowRoot);
      }
    }
  }
  return found;
}

/** 在容器自身与全部 open ShadowRoot 中查询匹配元素。 */
export function queryAllAcrossShadow<T extends Element>(root: ParentNode, selector: string): T[] {
  const results: T[] = [];
  const visited = new Set<ParentNode>();
  const queue: ParentNode[] = [root];

  while (queue.length > 0) {
    const current = queue.shift()!;
    if (visited.has(current)) continue;
    visited.add(current);
    results.push(...current.querySelectorAll<T>(selector));
    if (current instanceof Element && current.shadowRoot) {
      queue.push(current.shadowRoot);
    }
    for (const el of current.querySelectorAll('*')) {
      if (el.shadowRoot) queue.push(el.shadowRoot);
    }
  }
  return results;
}

/** 按根节点分组收集全部可见文本节点（穿透 open ShadowRoot）。 */
export function collectTextNodesByRoot(container: Node): Map<Node, Text[]> {
  const byRoot = new Map<Node, Text[]>();
  const visited = new Set<Node>();
  const queue: Node[] = [container];

  while (queue.length > 0) {
    const current = queue.shift()!;
    if (visited.has(current)) continue;
    visited.add(current);

    if (current instanceof Element) {
      if (current.getAttribute('data-viewer-overlay') === 'true') continue;
      if (current.shadowRoot) {
        queue.push(current.shadowRoot);
      }
    }

    const ownerDoc = current.ownerDocument ?? document;
    const walker = ownerDoc.createTreeWalker(current, NodeFilter.SHOW_TEXT);
    let node = walker.nextNode();
    while (node) {
      const parentTag = node.parentElement?.tagName;
      if (
        node.nodeType === Node.TEXT_NODE &&
        (node.textContent?.length ?? 0) > 0 &&
        parentTag !== 'STYLE' &&
        parentTag !== 'SCRIPT'
      ) {
        const root = node.getRootNode();
        let list = byRoot.get(root);
        if (!list) {
          list = [];
          byRoot.set(root, list);
        }
        list.push(node as Text);
      }
      node = walker.nextNode();
    }

    if (current instanceof Element || current instanceof ShadowRoot) {
      for (const el of current.querySelectorAll('*')) {
        if (el.shadowRoot && !visited.has(el.shadowRoot)) {
          queue.push(el.shadowRoot);
        }
      }
    }
  }
  return byRoot;
}

function buildCompactCharMap(nodes: Text[]): CompactCharMap {
  const chunks: string[] = [];
  const activeNodes: Text[] = [];
  const activeEntries: CachedNormalizedTextNode[] = [];
  const prefixSums = new Int32Array(nodes.length + 1);
  let totalLen = 0;
  let activeCount = 0;

  for (let i = 0; i < nodes.length; i += 1) {
    const node = nodes[i];
    const entry = getNormalizedTextNode(node);
    if (entry.compact.length === 0) continue;
    prefixSums[activeCount] = totalLen;
    activeNodes.push(node);
    activeEntries.push(entry);
    chunks.push(entry.compact);
    totalLen += entry.compact.length;
    activeCount += 1;
  }
  prefixSums[activeCount] = totalLen;

  return {
    text: chunks.join(''),
    lowerCache: null,
    nodes: activeNodes,
    nodeEntries: activeEntries,
    prefixSums: prefixSums.subarray(0, activeCount + 1),
  };
}

function locateCharPosition(
  map: CompactCharMap,
  charIdx: number,
): { node: Text; startOffset: number; endOffset: number } | null {
  const count = map.nodes.length;
  if (count === 0 || charIdx < 0 || charIdx >= map.prefixSums[count]) {
    return null;
  }
  let lo = 0;
  let hi = count - 1;
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1;
    if (map.prefixSums[mid] <= charIdx) {
      lo = mid;
    } else {
      hi = mid - 1;
    }
  }
  const node = map.nodes[lo];
  const entry = map.nodeEntries[lo];
  const localIdx = charIdx - map.prefixSums[lo];
  const startOffset = entry.startOffsets ? entry.startOffsets[localIdx] : localIdx;
  const endOffset = entry.endOffsets
    ? entry.endOffsets[localIdx]
    : entry.startOffsets
      ? startOffset + 1
      : localIdx + 1;
  return { node, startOffset, endOffset };
}

function buildRangeFromInterval(
  map: CompactCharMap,
  startIdx: number,
  endIdxExclusive: number,
): Range | null {
  if (startIdx < 0 || endIdxExclusive <= startIdx || endIdxExclusive > map.text.length) {
    return null;
  }
  const startPos = locateCharPosition(map, startIdx);
  const endPos = locateCharPosition(map, endIdxExclusive - 1);
  if (!startPos || !endPos) return null;
  try {
    const ownerDoc = startPos.node.ownerDocument ?? document;
    const range = ownerDoc.createRange();
    range.setStart(startPos.node, startPos.startOffset);
    range.setEnd(endPos.node, Math.min(endPos.node.data.length, endPos.endOffset));
    return range;
  } catch {
    return null;
  }
}

function indexOfInWindow(
  map: CompactCharMap,
  needle: string,
  fromIdx: number,
  maxIdxExclusive?: number,
): number {
  if (!needle) return -1;
  const limit =
    maxIdxExclusive !== undefined ? Math.min(maxIdxExclusive, map.text.length) : map.text.length;
  if (fromIdx < 0 || fromIdx >= limit) return -1;

  const exact = map.text.indexOf(needle, fromIdx);
  if (exact >= 0 && exact + needle.length <= limit) return exact;

  const lowerNeedle = needle.toLowerCase();
  if (map.lowerCache === null) {
    map.lowerCache = map.text.toLowerCase();
  }
  const ci = map.lowerCache.indexOf(lowerNeedle, fromIdx);
  if (ci >= 0 && ci + lowerNeedle.length <= limit) return ci;

  return -1;
}

function mergeIntervals(intervals: CharInterval[]): CharInterval[] {
  if (intervals.length <= 1) return intervals;
  const sorted = intervals.toSorted((a, b) => a.start - b.start);
  const merged: CharInterval[] = [{ ...sorted[0] }];
  for (let i = 1; i < sorted.length; i += 1) {
    const cur = sorted[i];
    const prev = merged[merged.length - 1];
    if (cur.start <= prev.end) {
      prev.end = Math.max(prev.end, cur.end);
    } else {
      merged.push({ ...cur });
    }
  }
  return merged;
}

function intervalsToRanges(map: CompactCharMap, intervals: CharInterval[]): Range[] {
  const merged = mergeIntervals(intervals);
  const ranges: Range[] = [];
  for (const iv of merged) {
    const r = buildRangeFromInterval(map, iv.start, iv.end);
    if (r) ranges.push(r);
  }
  return ranges;
}

function expandSegmentIntoUnits(segment: string): string[] {
  const units: string[] = [];
  if (TOC_DOT_LEADER_RE.test(segment)) {
    const parts = segment
      .split(TOC_DOT_LEADER_RE)
      .map((p) => p.trim())
      .filter((p) => toNfkcCompact(p).length > 0);
    if (parts.length > 0) return parts;
  }
  const sentences = segment
    .split(SENTENCE_SPLIT_RE)
    .map((s) => s.trim())
    .filter((s) => toNfkcCompact(s).length > 0);
  if (sentences.length > 1) {
    return sentences;
  }
  units.push(segment);
  return units;
}

function findTableIntervals(
  map: CompactCharMap,
  target: ChunkDomTarget,
): { intervals: CharInterval[]; matchedChars: number; totalChars: number } {
  const allRows: string[][] = [];
  if (target.tableHeaderCells.length > 0) allRows.push(target.tableHeaderCells);
  allRows.push(...target.tableDataRows);

  const allCellsCompact = allRows.flat().map(toNfkcCompact).filter(Boolean);
  const dataCellsCompact = target.tableDataRows.flat().map(toNfkcCompact).filter(Boolean);
  const totalChars = Math.max(
    1,
    allCellsCompact.reduce((s, c) => s + c.length, 0),
  );

  // 1) 整表全量连续匹配（表头 + 数据行）
  const fullTableConcat = allCellsCompact.join('');
  if (fullTableConcat.length >= 2) {
    const fullIdx = indexOfInWindow(map, fullTableConcat, 0);
    if (fullIdx >= 0) {
      return {
        intervals: [{ start: fullIdx, end: fullIdx + fullTableConcat.length }],
        matchedChars: fullTableConcat.length,
        totalChars,
      };
    }
  }

  // 2) 仅数据行连续匹配（适用于跨页续表切片，表头在上一页而数据行在当前页）
  const dataConcat = dataCellsCompact.join('');
  if (dataConcat.length >= 4) {
    const dataIdx = indexOfInWindow(map, dataConcat, 0);
    if (dataIdx >= 0) {
      return {
        intervals: [{ start: dataIdx, end: dataIdx + dataConcat.length }],
        matchedChars: dataConcat.length,
        totalChars: Math.max(1, dataConcat.length),
      };
    }
  }

  // 3) 逐行/逐单元格顺序前向匹配（兼容 rowspan 前向填充重复值与合并单元格）
  const rowStrings = target.tableDataRows
    .map((row) => row.map(toNfkcCompact).filter(Boolean))
    .filter((row) => row.length > 0);

  let anchorIdx = -1;
  let anchorRowIndex = 0;

  // 先用首行整行或最长唯一单元格锚定表格起点
  for (let r = 0; r < rowStrings.length; r += 1) {
    const rowJoin = rowStrings[r].join('');
    if (rowJoin.length >= 4) {
      const idx = indexOfInWindow(map, rowJoin, 0);
      if (idx >= 0) {
        anchorIdx = idx;
        anchorRowIndex = r;
        break;
      }
    }
    const longestCell = rowStrings[r].toSorted((a, b) => b.length - a.length)[0];
    if (longestCell && longestCell.length >= 4) {
      const idx = indexOfInWindow(map, longestCell, 0);
      if (idx >= 0) {
        anchorIdx = Math.max(0, idx - 80);
        anchorRowIndex = r;
        break;
      }
    }
  }

  if (anchorIdx < 0 && target.tableHeaderCells.length > 0) {
    const hdrJoin = target.tableHeaderCells.map(toNfkcCompact).join('');
    if (hdrJoin.length >= 2) {
      anchorIdx = indexOfInWindow(map, hdrJoin, 0);
    }
  }

  if (anchorIdx < 0) {
    return { intervals: [], matchedChars: 0, totalChars };
  }

  const intervals: CharInterval[] = [];
  let matchedChars = 0;

  // 若表头紧邻首行数据之前，则一并纳入高亮范围
  if (target.tableHeaderCells.length > 0 && anchorRowIndex === 0) {
    const hdrJoin = target.tableHeaderCells.map(toNfkcCompact).join('');
    if (hdrJoin.length >= 2) {
      const lookBack = Math.max(0, anchorIdx - hdrJoin.length - 40);
      const hdrIdx = indexOfInWindow(map, hdrJoin, lookBack, anchorIdx + hdrJoin.length + 12);
      if (hdrIdx >= 0) {
        intervals.push({ start: hdrIdx, end: hdrIdx + hdrJoin.length });
        matchedChars += hdrJoin.length;
      }
    }
  }

  let cursor = anchorIdx;
  const maxCellGap = 320;

  for (let r = anchorRowIndex; r < rowStrings.length; r += 1) {
    for (const cell of rowStrings[r]) {
      const hit = indexOfInWindow(map, cell, cursor, cursor + maxCellGap + cell.length);
      if (hit >= 0) {
        intervals.push({ start: hit, end: hit + cell.length });
        matchedChars += cell.length;
        cursor = hit + cell.length;
      }
    }
  }

  return { intervals, matchedChars, totalChars };
}

function findProseIntervals(
  map: CompactCharMap,
  target: ChunkDomTarget,
): { intervals: CharInterval[]; matchedChars: number; totalChars: number } {
  const normFull = toNfkcCompact(target.fullBodyText);
  const totalChars = Math.max(1, normFull.length);

  // Pass 1: 整块正文单次连续匹配（覆盖单段与多段相邻正文，含 NFKC 归一）
  if (normFull.length >= 2) {
    const fullIdx = indexOfInWindow(map, normFull, 0);
    if (fullIdx >= 0) {
      return {
        intervals: [{ start: fullIdx, end: fullIdx + normFull.length }],
        matchedChars: normFull.length,
        totalChars,
      };
    }
  }

  // Pass 2: 按段落/句子顺序前向匹配（兼容跨页页眉页脚打断、TOC 点线、Word 自动编号与轻微字符差异）
  const segmentCompacts = target.segments
    .map((seg) => {
      const compact = toNfkcCompact(seg);
      const strippedRaw = stripListMarkerPrefix(seg);
      const candidateStripped = strippedRaw !== seg ? toNfkcCompact(strippedRaw) : '';
      const strippedCompact =
        candidateStripped.length >= 2 && candidateStripped !== compact ? candidateStripped : '';
      return {
        raw: seg,
        compact,
        strippedRaw,
        strippedCompact,
      };
    })
    .filter((s) => s.compact.length > 0);

  if (segmentCompacts.length === 0) {
    return { intervals: [], matchedChars: 0, totalChars };
  }

  // 定位首个高区分度锚点，避免单字碎片（如 "况"）误命中无关位置
  let anchorPos = -1;
  let anchorSegIdx = 0;

  for (let i = 0; i < segmentCompacts.length; i += 1) {
    const seg = segmentCompacts[i];
    if (seg.compact.length >= 4) {
      const idx = indexOfInWindow(map, seg.compact, 0);
      if (idx >= 0) {
        anchorPos = idx;
        anchorSegIdx = i;
        break;
      }
      if (seg.strippedCompact.length >= 4) {
        const strippedIdx = indexOfInWindow(map, seg.strippedCompact, 0);
        if (strippedIdx >= 0) {
          anchorPos = strippedIdx;
          anchorSegIdx = i;
          break;
        }
      }
      // 尝试拆分 TOC 点线或句子，依次检查全部长度 >= 4 的子句作为锚点
      const subUnits = expandSegmentIntoUnits(seg.strippedCompact ? seg.strippedRaw : seg.raw)
        .map(toNfkcCompact)
        .filter((u) => u.length >= 4);
      let foundSub = false;
      for (const subUnit of subUnits) {
        const subIdx = indexOfInWindow(map, subUnit, 0);
        if (subIdx >= 0) {
          anchorPos = subIdx;
          anchorSegIdx = i;
          foundSub = true;
          break;
        }
      }
      if (foundSub) break;
    } else if (i + 1 < segmentCompacts.length) {
      const pair = seg.compact + segmentCompacts[i + 1].compact;
      if (pair.length >= 4) {
        const idx = indexOfInWindow(map, pair, 0);
        if (idx >= 0) {
          anchorPos = idx;
          anchorSegIdx = i;
          break;
        }
      }
    }
  }

  // 首尾锚点包络（应对单段落中间个别符号差异）
  if (anchorPos < 0 && normFull.length >= 24) {
    const headNeedle = normFull.slice(0, Math.min(24, Math.floor(normFull.length / 2)));
    const tailNeedle = normFull.slice(-Math.min(20, Math.floor(normFull.length / 2)));
    const headIdx = indexOfInWindow(map, headNeedle, 0);
    if (headIdx >= 0) {
      const maxEnd = headIdx + Math.ceil(normFull.length * 1.35) + 40;
      const tailIdx = indexOfInWindow(map, tailNeedle, headIdx + headNeedle.length, maxEnd);
      if (tailIdx >= 0) {
        return {
          intervals: [{ start: headIdx, end: tailIdx + tailNeedle.length }],
          matchedChars: normFull.length,
          totalChars,
        };
      }
      return {
        intervals: [{ start: headIdx, end: headIdx + headNeedle.length }],
        matchedChars: headNeedle.length,
        totalChars,
      };
    }
  }

  if (anchorPos < 0) {
    return { intervals: [], matchedChars: 0, totalChars };
  }

  const intervals: CharInterval[] = [];
  let matchedChars = 0;

  // 回溯检查锚点前一个短片段（例如拆字残留）是否紧贴锚点
  if (anchorSegIdx > 0) {
    const prevCompact = segmentCompacts[anchorSegIdx - 1].compact;
    const lookBack = Math.max(0, anchorPos - prevCompact.length - 16);
    const prevIdx = indexOfInWindow(map, prevCompact, lookBack, anchorPos);
    if (prevIdx >= 0) {
      intervals.push({ start: prevIdx, end: prevIdx + prevCompact.length });
      matchedChars += prevCompact.length;
    }
  }

  let cursor = anchorPos;
  const maxGap = 800;

  for (let i = anchorSegIdx; i < segmentCompacts.length; i += 1) {
    const seg = segmentCompacts[i];
    const directHit = indexOfInWindow(
      map,
      seg.compact,
      cursor,
      cursor + maxGap + seg.compact.length,
    );
    if (directHit >= 0) {
      intervals.push({ start: directHit, end: directHit + seg.compact.length });
      matchedChars += seg.compact.length;
      cursor = directHit + seg.compact.length;
      continue;
    }

    if (seg.strippedCompact.length > 0) {
      const strippedHit = indexOfInWindow(
        map,
        seg.strippedCompact,
        cursor,
        cursor + maxGap + seg.strippedCompact.length,
      );
      if (strippedHit >= 0) {
        intervals.push({ start: strippedHit, end: strippedHit + seg.strippedCompact.length });
        matchedChars += seg.strippedCompact.length;
        cursor = strippedHit + seg.strippedCompact.length;
        continue;
      }
    }

    // 段落未能整体命中时，按 TOC 点线 / 句子拆分逐句前向匹配
    const subUnits = expandSegmentIntoUnits(seg.strippedCompact ? seg.strippedRaw : seg.raw)
      .map(toNfkcCompact)
      .filter((u) => u.length >= 1);
    for (const unit of subUnits) {
      const unitGap = unit.length <= 2 ? 40 : maxGap;
      const hit = indexOfInWindow(map, unit, cursor, cursor + unitGap + unit.length);
      if (hit >= 0) {
        intervals.push({ start: hit, end: hit + unit.length });
        matchedChars += unit.length;
        cursor = hit + unit.length;
      }
    }
  }

  return { intervals, matchedChars, totalChars };
}

/**
 * 在同一根节点的一组 Text 节点中查找切片完整文本对应的 DOM Range 列表。
 */
export function findChunkRangesInTextNodes(
  nodes: Text[],
  target: ChunkDomTarget,
): { ranges: Range[]; coverage: number } {
  if (nodes.length === 0) return { ranges: [], coverage: 0 };
  const map = buildCompactCharMap(nodes);
  if (map.text.length === 0) return { ranges: [], coverage: 0 };

  const result = target.isTableChunk
    ? findTableIntervals(map, target)
    : findProseIntervals(map, target);

  if (result.intervals.length > 0) {
    const ranges = intervalsToRanges(map, result.intervals);
    const coverage = Math.min(1, result.matchedChars / Math.max(1, result.totalChars));
    return { ranges, coverage };
  }

  // 兜底：无正文或仅命中章节末级标题时匹配 headingLeaf
  const leafCompact = toNfkcCompact(target.headingLeaf);
  if (leafCompact.length >= 2) {
    const leafIdx = indexOfInWindow(map, leafCompact, 0);
    if (leafIdx >= 0) {
      const r = buildRangeFromInterval(map, leafIdx, leafIdx + leafCompact.length);
      if (r) return { ranges: [r], coverage: 0.5 };
    }
  }

  return { ranges: [], coverage: 0 };
}

/**
 * 兼容函数：在 Text 节点中查找单个短语 Range（内部走 NFKC + 空白无关索引）。
 */
export function findRangeInTextNodes(nodes: Text[], probe: string): Range | null {
  const norm = toNfkcCompact(probe);
  if (norm.length < 2 || nodes.length === 0) return null;
  const map = buildCompactCharMap(nodes);
  const idx = indexOfInWindow(map, norm, 0);
  if (idx < 0) return null;
  return buildRangeFromInterval(map, idx, idx + norm.length);
}

interface CssHighlightLike {
  add?: (range: AbstractRange) => void;
}

interface CssHighlightRegistryLike {
  set: (name: string, highlight: CssHighlightLike) => void;
  delete: (name: string) => boolean;
}

const styledShadowRoots = new WeakSet<ShadowRoot>();
let sharedShadowHighlightSheet: CSSStyleSheet | null = null;
let documentStyleInjected = false;

const HIGHLIGHT_CSS = [
  `::highlight(${HIGHLIGHT_NAME}) { background-color: rgba(34, 100, 229, 0.24); color: inherit; }`,
  `[data-kb-anchor-active="true"] { background-color: rgba(34, 100, 229, 0.16) !important; outline: 1px solid rgba(34, 100, 229, 0.35); outline-offset: -1px; border-radius: 2px; }`,
].join('\n');

function ensureHighlightStyles(stage: HTMLElement): void {
  if (!documentStyleInjected && typeof document !== 'undefined' && document.head) {
    documentStyleInjected = true;
    const style = document.createElement('style');
    style.setAttribute('data-kb-chunk-highlight', 'true');
    style.textContent = HIGHLIGHT_CSS;
    document.head.appendChild(style);
  }

  const shadowRoots = collectOpenShadowRoots(stage);
  if (shadowRoots.length === 0) return;

  if (!sharedShadowHighlightSheet && typeof CSSStyleSheet !== 'undefined') {
    try {
      const sheet = new CSSStyleSheet();
      sheet.replaceSync(HIGHLIGHT_CSS);
      sharedShadowHighlightSheet = sheet;
    } catch {
      sharedShadowHighlightSheet = null;
    }
  }

  for (const sr of shadowRoots) {
    if (styledShadowRoots.has(sr)) continue;
    styledShadowRoots.add(sr);
    if (sharedShadowHighlightSheet && 'adoptedStyleSheets' in sr) {
      try {
        sr.adoptedStyleSheets = [...sr.adoptedStyleSheets, sharedShadowHighlightSheet];
        continue;
      } catch {
        // Fallback to inline style element
      }
    }
    const style = document.createElement('style');
    style.setAttribute('data-kb-chunk-highlight', 'true');
    style.textContent = HIGHLIGHT_CSS;
    sr.appendChild(style);
  }
}

function getCssHighlightRuntime(): {
  registry: CssHighlightRegistryLike;
  HighlightCtor: new (...ranges: AbstractRange[]) => CssHighlightLike;
} | null {
  if (typeof CSS === 'undefined') return null;
  const registry = (CSS as unknown as { highlights?: CssHighlightRegistryLike }).highlights;
  const HighlightCtor = (
    globalThis as unknown as {
      Highlight?: new (...ranges: AbstractRange[]) => CssHighlightLike;
    }
  ).Highlight;
  if (!registry || !HighlightCtor) return null;
  return { registry, HighlightCtor };
}

let activeFallbackRestore: (() => void) | null = null;
let activeFallbackTimer: number | null = null;
const activeAnchorElements = new Set<HTMLElement>();

function clearActiveAnchorElements(): void {
  for (const el of activeAnchorElements) {
    el.removeAttribute('data-kb-anchor-active');
  }
  activeAnchorElements.clear();
}

function highlightElementsInStage(
  stage: HTMLElement,
  elements: HTMLElement[],
  shouldScroll = true,
): void {
  const connected = elements.filter((el) => el.isConnected);
  if (connected.length === 0) return;

  ensureHighlightStyles(stage);
  clearChunkDomHighlight();

  for (const el of connected) {
    el.setAttribute('data-kb-anchor-active', 'true');
    activeAnchorElements.add(el);
  }

  if (shouldScroll) {
    const first = connected[0];
    if (typeof first.scrollIntoView === 'function') {
      first.scrollIntoView({ behavior: 'smooth', block: 'center' });
    }
  }
}

const CONTAINER_TARGET_SUFFIX_RE = /\/w:(?:tr|tbl)(?:\[\d+\])?$/;

/**
 * 原生 DOCX 结构锚点定位：直接命中 @file-viewer/docx (exposeDisplayTargets: true)
 * 输出的 `data-office-target` 属性，彻底消除自动编号 / 合并单元格 / 重复正文文本失配。
 */
export function anchorOfficeTargetsInStage(
  stage: HTMLElement,
  targets: string[],
  shouldScroll = true,
): ChunkAnchorResult {
  const cleanTargets = Array.from(new Set(targets.map((t) => t.trim()).filter(Boolean)));
  if (cleanTargets.length === 0) {
    return { matched: false, coverage: 0, rangeCount: 0 };
  }

  const exactSet = new Set<string>();
  const prefixList: string[] = [];
  for (const t of cleanTargets) {
    if (CONTAINER_TARGET_SUFFIX_RE.test(t)) {
      prefixList.push(t);
    } else {
      exactSet.add(t);
    }
  }

  const targetEls = queryAllAcrossShadow<HTMLElement>(stage, '[data-office-target]');
  if (targetEls.length === 0) {
    return { matched: false, coverage: 0, rangeCount: 0 };
  }

  const matched = new Set<HTMLElement>();
  for (const el of targetEls) {
    const attr = el.getAttribute('data-office-target') ?? '';
    if (!attr) continue;
    if (exactSet.has(attr)) {
      matched.add(el);
      continue;
    }
    if (prefixList.some((prefix) => attr === prefix || attr.startsWith(`${prefix}/`))) {
      const cell = el.closest('td, th') as HTMLElement | null;
      if (cell && cell.closest('table')) {
        matched.add(cell);
      } else {
        matched.add(el);
      }
    }
  }

  if (matched.size === 0) {
    return { matched: false, coverage: 0, rangeCount: 0 };
  }

  const ordered = Array.from(matched);
  highlightElementsInStage(stage, ordered, shouldScroll);
  return { matched: true, coverage: 1, rangeCount: ordered.length };
}

function getDirectTableRows(table: HTMLTableElement): HTMLTableRowElement[] {
  const rows: HTMLTableRowElement[] = [];
  for (const child of Array.from(table.children)) {
    if (child.tagName === 'TR') {
      rows.push(child as HTMLTableRowElement);
    } else if (
      child.tagName === 'THEAD' ||
      child.tagName === 'TBODY' ||
      child.tagName === 'TFOOT'
    ) {
      for (const grand of Array.from(child.children)) {
        if (grand.tagName === 'TR') rows.push(grand as HTMLTableRowElement);
      }
    }
  }
  return rows;
}

function getDirectRowCells(row: HTMLTableRowElement): HTMLTableCellElement[] {
  return Array.from(row.children).filter(
    (c): c is HTMLTableCellElement => c.tagName === 'TD' || c.tagName === 'TH',
  );
}

/**
 * 存量无 `targets` 表格切片的结构级 `<table>/<tr>` 回退定位：
 * - 跨页拆分表格聚合（按文档序收集所有命中候选表）
 * - TF-IDF 词频加权 + 高区分度单元格门控，杜绝「坍塌」「C/黄色」等高频重复值误配导致游标漂移
 * - 兼容跨页截断单行（如下一页首行续接上页尾行）与 rowspan 前向填充
 */
function anchorTableElementFallback(
  stage: HTMLElement,
  target: ChunkDomTarget,
  shouldScroll: boolean,
): ChunkAnchorResult {
  const tables = queryAllAcrossShadow<HTMLTableElement>(stage, 'table');
  if (tables.length === 0) {
    return { matched: false, coverage: 0, rangeCount: 0 };
  }

  const allChunkCells = Array.from(
    new Set(
      [...target.tableHeaderCells, ...target.tableDataRows.flat()]
        .map(toNfkcCompact)
        .filter((c) => c.length >= 2),
    ),
  );
  if (allChunkCells.length === 0) {
    return { matched: false, coverage: 0, rangeCount: 0 };
  }

  // 按文档阅读序收集所有包含当前切片内容的表格分片（应对长表跨页拆分为多个 <table>）
  const candidateTables: HTMLTableElement[] = [];
  for (const tbl of tables) {
    const tblCompact = toNfkcCompact(tbl.textContent ?? '');
    if (!tblCompact) continue;
    let score = 0;
    let longHit = false;
    for (const cell of allChunkCells) {
      if (tblCompact.includes(cell)) {
        score += 1;
        if (cell.length >= 6) longHit = true;
      }
    }
    if (score >= 2 || longHit) {
      candidateTables.push(tbl);
    }
  }

  if (candidateTables.length === 0) {
    return { matched: false, coverage: 0, rangeCount: 0 };
  }

  interface TrEntry {
    table: HTMLTableElement;
    localRowIdx: number;
    tr: HTMLTableRowElement;
    cells: HTMLTableCellElement[];
    compacts: string[];
    compactSet: Set<string>;
    spanningCells: HTMLTableCellElement[];
  }

  const trEntries: TrEntry[] = [];
  for (const tbl of candidateTables) {
    const trList = getDirectTableRows(tbl);
    const localCells = trList.map((tr) => getDirectRowCells(tr));
    const spanningByRow: HTMLTableCellElement[][] = trList.map(() => []);
    for (let rIdx = 0; rIdx < localCells.length; rIdx += 1) {
      for (const cell of localCells[rIdx]) {
        const rSpan = Math.max(1, Number(cell.rowSpan) || 1);
        for (let k = 0; k < rSpan && rIdx + k < trList.length; k += 1) {
          spanningByRow[rIdx + k].push(cell);
        }
      }
    }
    for (let rIdx = 0; rIdx < trList.length; rIdx += 1) {
      const cells = localCells[rIdx];
      const compacts = cells.map((c) => toNfkcCompact(c.textContent ?? ''));
      trEntries.push({
        table: tbl,
        localRowIdx: rIdx,
        tr: trList[rIdx],
        cells,
        compacts,
        compactSet: new Set(compacts.filter(Boolean)),
        spanningCells: spanningByRow[rIdx],
      });
    }
  }

  if (trEntries.length === 0) {
    return { matched: false, coverage: 0, rangeCount: 0 };
  }

  // 统计候选行内每个单元格文本的文档频率（DF），抑制跨行高频重复值对打分的干扰
  const cellFreq = new Map<string, number>();
  for (const entry of trEntries) {
    for (const c of entry.compactSet) {
      cellFreq.set(c, (cellFreq.get(c) ?? 0) + 1);
    }
  }

  const scoreRowMatch = (
    trIdx: number,
    chunkRowCells: string[],
  ): { score: number; distinctiveHit: boolean; matchedChars: number } => {
    const entry = trEntries[trIdx];
    let score = 0;
    let distinctiveHit = false;
    let matchedChars = 0;
    for (const c of chunkRowCells) {
      if (!c) continue;
      if (entry.compactSet.has(c)) {
        const df = cellFreq.get(c) ?? 1;
        score += (c.length >= 4 ? c.length * 2 : c.length) / df;
        matchedChars += c.length;
        if ((c.length >= 4 && df <= 2) || (c.length >= 1 && df === 1)) {
          distinctiveHit = true;
        }
        continue;
      }
      if (c.length >= 4) {
        let bestPartial: { overlap: number; df: number } | null = null;
        for (const d of entry.compacts) {
          if (d.length >= 3 && (c.includes(d) || d.includes(c))) {
            const overlap = Math.min(c.length, d.length);
            if (!bestPartial || overlap > bestPartial.overlap) {
              bestPartial = { overlap, df: cellFreq.get(d) ?? 1 };
            }
          }
        }
        if (bestPartial) {
          score += (bestPartial.overlap * 1.5) / bestPartial.df;
          matchedChars += bestPartial.overlap;
          if (bestPartial.overlap >= 4 && bestPartial.df <= 2) {
            distinctiveHit = true;
          }
        }
      }
    }
    return { score, distinctiveHit, matchedChars };
  };

  const passesRowGate = (res: { score: number; distinctiveHit: boolean; matchedChars: number }) =>
    res.distinctiveHit || (res.matchedChars >= 8 && res.score >= 6);

  const dataRowCompactsList = target.tableDataRows.map((row) =>
    row.map(toNfkcCompact).filter(Boolean),
  );
  const matchedTrIndices: number[] = [];
  let rowCursor = 0;

  for (let dIdx = 0; dIdx < dataRowCompactsList.length; dIdx += 1) {
    const rowCompacts = dataRowCompactsList[dIdx];
    if (rowCompacts.length === 0) continue;

    let chosenIdx = -1;
    let chosenScore = 0;
    for (let rIdx = rowCursor; rIdx < trEntries.length; rIdx += 1) {
      const res = scoreRowMatch(rIdx, rowCompacts);
      if (passesRowGate(res) && res.score > chosenScore) {
        chosenScore = res.score;
        chosenIdx = rIdx;
      }
    }
    if (chosenIdx < 0) continue;

    matchedTrIndices.push(chosenIdx);
    rowCursor = chosenIdx + 1;

    // 跨页截断单行续接：若紧邻的下一条 <tr> 是另一张 <table> 的首行且同样属于当前数据行，一并高亮
    const nextIdx = chosenIdx + 1;
    if (
      nextIdx < trEntries.length &&
      trEntries[nextIdx].table !== trEntries[chosenIdx].table &&
      trEntries[nextIdx].localRowIdx === 0
    ) {
      const contRes = scoreRowMatch(nextIdx, rowCompacts);
      if (passesRowGate(contRes)) {
        const nextRowRes =
          dIdx + 1 < dataRowCompactsList.length
            ? scoreRowMatch(nextIdx, dataRowCompactsList[dIdx + 1])
            : { score: 0, distinctiveHit: false, matchedChars: 0 };
        if (contRes.score >= nextRowRes.score) {
          matchedTrIndices.push(nextIdx);
          rowCursor = nextIdx + 1;
        }
      }
    }
  }

  if (matchedTrIndices.length === 0) {
    return { matched: false, coverage: 0, rangeCount: 0 };
  }

  const highlightedCells = new Set<HTMLElement>();
  // 若表头行紧邻首条命中行且在同一张 <table> 内匹配表头单元格，一并纳入高亮
  const headerCompacts = target.tableHeaderCells.map(toNfkcCompact).filter(Boolean);
  if (headerCompacts.length > 0 && matchedTrIndices[0] > 0) {
    const candidateHdrIdx = matchedTrIndices[0] - 1;
    if (trEntries[candidateHdrIdx].table === trEntries[matchedTrIndices[0]].table) {
      if (scoreRowMatch(candidateHdrIdx, headerCompacts).matchedChars >= 4) {
        for (const cell of trEntries[candidateHdrIdx].cells) {
          highlightedCells.add(cell);
        }
      }
    }
  }

  for (const rIdx of matchedTrIndices) {
    const entry = trEntries[rIdx];
    for (const cell of entry.cells) {
      highlightedCells.add(cell);
    }
    for (const spanCell of entry.spanningCells) {
      highlightedCells.add(spanCell);
    }
  }

  const cellsArr = Array.from(highlightedCells);
  if (cellsArr.length === 0) {
    return { matched: false, coverage: 0, rangeCount: 0 };
  }

  highlightElementsInStage(stage, cellsArr, shouldScroll);
  const coverage = Math.min(1, matchedTrIndices.length / Math.max(1, target.tableDataRows.length));
  return { matched: true, coverage, rangeCount: cellsArr.length };
}

function restoreFallbackHighlight(): void {
  if (activeFallbackRestore) {
    activeFallbackRestore();
    activeFallbackRestore = null;
  }
  if (activeFallbackTimer !== null) {
    window.clearTimeout(activeFallbackTimer);
    activeFallbackTimer = null;
  }
}

/**
 * 使用 CSS Custom Highlight API 零侵入高亮切片对应的全部 Range，并平滑滚动至切片起点。
 * 当浏览器支持 CSS.highlights 时不再叠加单段落 outline 框，避免单元素框选与多段/全量高亮文本不一致。
 */
export function highlightRangesInShadowDom(
  stage: HTMLElement,
  ranges: Range[],
  shouldScroll = true,
): void {
  const connectedRanges = ranges.filter(
    (r) => r.startContainer.isConnected && r.endContainer.isConnected,
  );
  if (connectedRanges.length === 0) return;

  ensureHighlightStyles(stage);
  clearActiveAnchorElements();
  restoreFallbackHighlight();

  const runtime = getCssHighlightRuntime();
  if (runtime) {
    runtime.registry.set(HIGHLIGHT_NAME, new runtime.HighlightCtor(...connectedRanges));
  } else {
    // 仅在不支持 CSS Custom Highlight API 的环境回退为多块背景高亮
    const touchedBlocks = new Set<HTMLElement>();
    for (const r of connectedRanges) {
      const el =
        r.startContainer instanceof Element ? r.startContainer : r.startContainer.parentElement;
      const block =
        (el?.closest(
          'p, tr, td, li, h1, h2, h3, h4, h5, h6, pre, blockquote',
        ) as HTMLElement | null) ?? (el as HTMLElement | null);
      if (block) touchedBlocks.add(block);
    }
    const prevStyles = Array.from(touchedBlocks).map((el) => ({
      el,
      bg: el.style.backgroundColor,
    }));
    for (const { el } of prevStyles) {
      el.style.backgroundColor = 'rgba(34, 100, 229, 0.16)';
    }
    const restore = () => {
      for (const { el, bg } of prevStyles) {
        el.style.backgroundColor = bg;
      }
    };
    activeFallbackRestore = restore;
    activeFallbackTimer = window.setTimeout(() => {
      restore();
      activeFallbackRestore = null;
      activeFallbackTimer = null;
    }, 2400);
  }

  if (shouldScroll) {
    const first = connectedRanges[0];
    const startEl =
      first.startContainer instanceof Element
        ? first.startContainer
        : first.startContainer.parentElement;
    if (startEl && typeof startEl.scrollIntoView === 'function') {
      startEl.scrollIntoView({ behavior: 'smooth', block: 'center' });
    }
  }
}

export function highlightRangeInShadowDom(stage: HTMLElement, range: Range): void {
  highlightRangesInShadowDom(stage, [range], true);
}

export function clearChunkDomHighlight(): void {
  const runtime = getCssHighlightRuntime();
  runtime?.registry.delete(HIGHLIGHT_NAME);
  clearActiveAnchorElements();
  restoreFallbackHighlight();
}

function collectScopedPdfTextNodes(stage: HTMLElement, pageNumbers: number[]): Map<Node, Text[]> {
  const merged = new Map<Node, Text[]>();
  const uniquePages = Array.from(new Set(pageNumbers.filter((p) => Number.isInteger(p) && p >= 1)));
  if (uniquePages.length > 0) {
    const lastPage = uniquePages[uniquePages.length - 1];
    if (!uniquePages.includes(lastPage + 1)) {
      uniquePages.push(lastPage + 1);
    }
  }

  for (const pageNo of uniquePages) {
    const pageEl = queryAllAcrossShadow<HTMLElement>(
      stage,
      `.pdfViewer .page[data-page-number="${pageNo}"]`,
    )[0];
    if (!pageEl) continue;
    const byRoot = collectTextNodesByRoot(pageEl);
    for (const [root, list] of byRoot.entries()) {
      const existing = merged.get(root);
      if (existing) existing.push(...list);
      else merged.set(root, [...list]);
    }
  }
  return merged;
}

/** 在预览舞台中按格式与页码优先定位切片完整文本并高亮全部命中 Range。 */
export function anchorChunkInStage(
  stage: HTMLElement,
  format: ViewerFormat,
  pageNumbers: number[],
  target: ChunkDomTarget,
  shouldScroll = true,
): ChunkAnchorResult {
  if (!target.fullBodyText && !target.headingLeaf) {
    return { matched: false, coverage: 0, rangeCount: 0 };
  }

  // 存量无 targets 表格优先走结构级 <table>/<tr> 匹配，兼容合并单元格与前向填充值
  if (target.isTableChunk) {
    const tblRes = anchorTableElementFallback(stage, target, shouldScroll);
    if (tblRes.matched) {
      return tblRes;
    }
  }

  let bestRanges: Range[] = [];
  let bestCoverage = 0;

  const scanNodeMap = (byRoot: Map<Node, Text[]>) => {
    for (const nodes of byRoot.values()) {
      const { ranges, coverage } = findChunkRangesInTextNodes(nodes, target);
      if (ranges.length > 0 && coverage > bestCoverage) {
        bestRanges = ranges;
        bestCoverage = coverage;
        if (bestCoverage >= 0.98) break;
      }
    }
  };

  if (format === 'pdf' && pageNumbers.length > 0) {
    const pdfScoped = collectScopedPdfTextNodes(stage, pageNumbers);
    if (pdfScoped.size > 0) {
      scanNodeMap(pdfScoped);
    }
  }

  // 仅当 PDF 页级局部定位覆盖率不足 0.98 时才惰性遍历整个舞台 DOM 文本节点
  if (bestCoverage < 0.98) {
    scanNodeMap(collectTextNodesByRoot(stage));
  }

  if (bestRanges.length > 0) {
    highlightRangesInShadowDom(stage, bestRanges, shouldScroll);
    return { matched: true, coverage: bestCoverage, rangeCount: bestRanges.length };
  }

  return { matched: false, coverage: 0, rangeCount: 0 };
}
