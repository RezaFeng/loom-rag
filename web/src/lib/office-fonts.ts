export const OFFICE_FONT_SLUGS = [
  'fangsong-gb2312',
  'kaiti-gb2312',
  'fangsong',
  'kaiti',
  'simsun',
  'simhei',
  'fz-xiaobiaosong',
  'fz-dabiaosong',
  'fz-fangsong',
  'fz-kaiti',
  'fz-hei',
  'times-new-roman',
] as const;

export type OfficeFontSlug = (typeof OFFICE_FONT_SLUGS)[number];

export const isDocxFile = (name: string) => /\.(docx|docm|dotx|dotm)$/i.test(name);

/** 需要监听渲染器动态 CJK 回退样式或按需注入公文字体的文档后缀（不再预注入全量 12 套字体表）。 */
export const supportsOnDemandOfficeFonts = (name: string) =>
  /\.(pdf|doc|ppt|pptx|xls|xlsx|xlsm|odt|ods|odp|rtf|ofd|wps)$/i.test(name);

const EXACT_ALIAS_MAP = new Map<string, OfficeFontSlug>([
  ['仿宋_gb2312', 'fangsong-gb2312'],
  ['fangsong_gb2312', 'fangsong-gb2312'],
  ['仿宋gb2312', 'fangsong-gb2312'],
  ['fangsonggb2312', 'fangsong-gb2312'],

  ['楷体_gb2312', 'kaiti-gb2312'],
  ['kaiti_gb2312', 'kaiti-gb2312'],
  ['楷体gb2312', 'kaiti-gb2312'],
  ['kaitigb2312', 'kaiti-gb2312'],

  ['仿宋', 'fangsong'],
  ['fangsong', 'fangsong'],
  ['stfangsong', 'fangsong'],

  ['楷体', 'kaiti'],
  ['kaiti', 'kaiti'],
  ['stkaiti', 'kaiti'],
  ['kaiti sc', 'kaiti'],

  ['宋体', 'simsun'],
  ['simsun', 'simsun'],
  ['nsimsun', 'simsun'],
  ['新宋体', 'simsun'],
  ['songti sc', 'simsun'],
  ['stsong', 'simsun'],

  ['黑体', 'simhei'],
  ['simhei', 'simhei'],
  ['heiti sc', 'simhei'],
  ['stheiti', 'simhei'],

  ['times new roman', 'times-new-roman'],
  ['timesnewromanpsmt', 'times-new-roman'],
  ['timesnewromanps-boldmt', 'times-new-roman'],
  ['timesnewromanps-italicmt', 'times-new-roman'],
  ['timesnewromanps-bolditalicmt', 'times-new-roman'],
]);

const FANGZHENG_PATTERNS: ReadonlyArray<readonly [RegExp, OfficeFontSlug]> = [
  [/方正小标宋|fangzhengxiaobiaosong|fzxiaobiaosong|fzxbs/, 'fz-xiaobiaosong'],
  [/方正大标宋|fangzhengdabiaosong|fzdabiaosong|fzdbs/, 'fz-dabiaosong'],
  [/方正仿宋|fangzhengfangsong|fzfangsong|fzfs/, 'fz-fangsong'],
  [/方正楷体|fangzhengkai|fzkai|fzkt/, 'fz-kaiti'],
  [/方正黑体|fangzhenghei|fzhei|fzht/, 'fz-hei'],
];

const OFFICE_FONT_ATTR = 'data-nw-office-font';
let officeFontsObserver: MutationObserver | null = null;

function matchSingleFontName(raw: string): OfficeFontSlug | null {
  const cleaned = raw
    .normalize('NFKC')
    .trim()
    .replace(/^['"]+|['"]+$/g, '')
    .trim()
    .toLowerCase();
  if (!cleaned || cleaned.startsWith('var(')) return null;

  const exact = EXACT_ALIAS_MAP.get(cleaned);
  if (exact) return exact;

  const compact = cleaned.replace(/[\s_-]+/g, '');
  const compactExact = EXACT_ALIAS_MAP.get(compact);
  if (compactExact) return compactExact;

  for (const [pattern, slug] of FANGZHENG_PATTERNS) {
    if (pattern.test(compact)) return slug;
  }

  return null;
}

/** 将文档中出现的字体名或 CSS font-family 栈解析为已自托管的字体族 slug。 */
export function resolveOfficeFontSlugs(fontNames: Iterable<string>): OfficeFontSlug[] {
  const matched = new Set<OfficeFontSlug>();
  for (const raw of fontNames) {
    if (!raw) continue;
    for (const part of raw.split(',')) {
      const slug = matchSingleFontName(part);
      if (slug) matched.add(slug);
    }
  }
  return Array.from(matched);
}

function handlePdfFallbackStyle(head: HTMLHeadElement, node: HTMLStyleElement) {
  const family = node.dataset.fileViewerPdfCjkFallbackFamily;
  if (family) {
    const matchedSlugs = resolveOfficeFontSlugs([family]);
    if (matchedSlugs.length > 0) {
      ensureOfficeFonts(matchedSlugs);
    }
  }
  const firstFontLink = head.querySelector<HTMLLinkElement>(`link[${OFFICE_FONT_ATTR}]`);
  if (
    firstFontLink &&
    !(node.compareDocumentPosition(firstFontLink) & Node.DOCUMENT_POSITION_FOLLOWING)
  ) {
    // 仅当回退 style 尚未位于首个公文字体 <link> 之前时前移，避免 MutationObserver 自触发无限微任务循环
    head.insertBefore(node, firstFontLink);
  }
}

function ensurePdfFallbackOrderObserver(head: HTMLHeadElement) {
  if (officeFontsObserver || typeof MutationObserver === 'undefined') return;
  officeFontsObserver = new MutationObserver((mutations) => {
    for (const mutation of mutations) {
      for (const node of mutation.addedNodes) {
        if (
          node instanceof HTMLStyleElement &&
          node.dataset.fileViewerPdfCjkFallbackFamily !== undefined
        ) {
          handlePdfFallbackStyle(head, node);
        }
      }
    }
  });
  officeFontsObserver.observe(head, { childList: true });
}

/**
 * 启动 PDF / 办公文档 CJK 回退字体按需监听：不预先注入全量 12 套字体样式表，
 * 仅在检测到缺失 PDF CJK 回退字体族时注入匹配的公文字体，并保证回退 style 位于公文字体 link 之前。
 */
export function observeOfficeFontFallbacks() {
  if (typeof document === 'undefined' || !document.head) return;
  const head = document.head;
  ensurePdfFallbackOrderObserver(head);
  for (const style of head.querySelectorAll<HTMLStyleElement>(
    'style[data-file-viewer-pdf-cjk-fallback-family]',
  )) {
    handlePdfFallbackStyle(head, style);
  }
}

/**
 * 按需在宿主页 Light DOM 注入指定公文字体族的独立样式表（穿透 Shadow DOM 与 PDF Canvas），
 * 并确保所有公文字体表始终位于 PDF 渲染器动态追加的 Noto Sans SC 回退样式之后。
 */
export function ensureOfficeFonts(slugs: Iterable<OfficeFontSlug>) {
  if (typeof document === 'undefined' || !document.head) return;
  const head = document.head;

  for (const slug of slugs) {
    const id = `nw-office-font-${slug}`;
    if (document.getElementById(id)) continue;
    const link = document.createElement('link');
    link.id = id;
    link.rel = 'stylesheet';
    link.href = `${import.meta.env.BASE_URL}office-fonts/${slug}.css`;
    link.setAttribute(OFFICE_FONT_ATTR, slug);
    head.appendChild(link);
  }

  ensurePdfFallbackOrderObserver(head);
}

/** 按文档实际声明或检测到的字体名按需注入对应公文字体表（未命中时不发起任何样式表请求）。 */
export function ensureOfficeFontsForNames(fontNames: Iterable<string>) {
  const slugs = resolveOfficeFontSlugs(fontNames);
  if (slugs.length > 0) {
    ensureOfficeFonts(slugs);
  } else {
    observeOfficeFontFallbacks();
  }
}

/** 依据 DOCX 文档声明的字体名按需注入对应公文字体表，始终附带 1.2 KB 的 Times New Roman 覆盖默认西文。 */
export function ensureOfficeFontsForDocxNames(fontNames: Iterable<string>) {
  const slugs = new Set<OfficeFontSlug>(resolveOfficeFontSlugs(fontNames));
  slugs.add('times-new-roman');
  ensureOfficeFonts(slugs);
}
