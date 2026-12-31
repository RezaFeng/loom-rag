import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  ensureOfficeFonts,
  ensureOfficeFontsForDocxNames,
  ensureOfficeFontsForNames,
  isDocxFile,
  observeOfficeFontFallbacks,
  resolveOfficeFontSlugs,
  supportsOnDemandOfficeFonts,
} from '@/lib/office-fonts';

async function flushMicrotasks(ticks: number) {
  for (let i = 0; i < ticks; i += 1) {
    await Promise.resolve();
  }
}

describe('自托管公文字体映射与按需注入', () => {
  afterEach(() => {
    vi.restoreAllMocks();
    document.head
      .querySelectorAll(
        'link[data-nw-office-font], style[data-file-viewer-pdf-cjk-fallback-family]',
      )
      .forEach((el) => {
        el.remove();
      });
  });

  it('正确识别常见中文公文字体、方正族与 Times New Roman', () => {
    const slugs = resolveOfficeFontSlugs([
      '仿宋_GB2312',
      '楷体_GB2312',
      '方正小标宋简体',
      '"SimSun", "Times New Roman", serif',
      '黑体',
      '方正仿宋_GBK',
    ]);

    expect(slugs).toEqual([
      'fangsong-gb2312',
      'kaiti-gb2312',
      'fz-xiaobiaosong',
      'simsun',
      'times-new-roman',
      'simhei',
      'fz-fangsong',
    ]);
  });

  it('按 DOCX 字体表按需注入 link 样式表且幂等不重复', () => {
    ensureOfficeFontsForDocxNames(['仿宋_GB2312', '宋体']);
    ensureOfficeFontsForDocxNames(['仿宋_GB2312', '宋体']);

    const links = Array.from(
      document.head.querySelectorAll<HTMLLinkElement>('link[data-nw-office-font]'),
    );
    const injectedSlugs = links.map((l) => l.getAttribute('data-nw-office-font'));
    expect(injectedSlugs).toEqual(['fangsong-gb2312', 'simsun', 'times-new-roman']);
    expect(links[0].getAttribute('href')).toMatch(/office-fonts\/fangsong-gb2312\.css$/);
  });

  it('PDF/XLSX/PPTX 启动监听时不预注入 12 套字体，仅在缺失 PDF CJK 回退字体出现时按需注入匹配项', async () => {
    observeOfficeFontFallbacks();
    await flushMicrotasks(5);
    expect(document.head.querySelectorAll('link[data-nw-office-font]').length).toBe(0);

    const fallbackStyle = document.createElement('style');
    fallbackStyle.dataset.fileViewerPdfCjkFallbackFamily = 'SimSun';
    document.head.appendChild(fallbackStyle);

    await flushMicrotasks(5);

    const links = Array.from(
      document.head.querySelectorAll<HTMLLinkElement>('link[data-nw-office-font]'),
    );
    expect(links.map((l) => l.getAttribute('data-nw-office-font'))).toEqual(['simsun']);
    expect(
      fallbackStyle.compareDocumentPosition(links[0]) & Node.DOCUMENT_POSITION_FOLLOWING,
    ).toBeTruthy();

    ensureOfficeFontsForNames(['UnknownCustomFont']);
    expect(document.head.querySelectorAll('link[data-nw-office-font]').length).toBe(1);
  });

  it('回归测试：保持 firstFontLink 挂载跨 >=15 个微任务周期，MutationObserver 回调与 insertBefore 稳定归零（无无限循环）', async () => {
    ensureOfficeFonts(['fangsong', 'simsun']);
    const firstFontLink = document.head.querySelector<HTMLLinkElement>('link[data-nw-office-font]');
    expect(firstFontLink).not.toBeNull();

    const insertBeforeSpy = vi.spyOn(document.head, 'insertBefore');
    let probeMutationCallbacks = 0;
    const probeObserver = new MutationObserver(() => {
      probeMutationCallbacks += 1;
    });
    probeObserver.observe(document.head, { childList: true });

    try {
      const fallbackStyle = document.createElement('style');
      fallbackStyle.dataset.fileViewerPdfCjkFallbackFamily = 'Noto Sans SC';
      document.head.appendChild(fallbackStyle);

      // 初始 2 个微任务完成一次前移与自检
      await flushMicrotasks(3);
      expect(firstFontLink!.isConnected).toBe(true);
      expect(
        fallbackStyle.compareDocumentPosition(firstFontLink!) & Node.DOCUMENT_POSITION_FOLLOWING,
      ).toBeTruthy();
      expect(insertBeforeSpy).toHaveBeenCalledTimes(1);

      // 清零计数器，在 firstFontLink 持续挂载的前提下推进 15 个微任务周期，断言彻底稳定归零
      insertBeforeSpy.mockClear();
      probeMutationCallbacks = 0;

      await flushMicrotasks(15);

      expect(firstFontLink!.isConnected).toBe(true);
      expect(insertBeforeSpy).toHaveBeenCalledTimes(0);
      expect(probeMutationCallbacks).toBe(0);
    } finally {
      probeObserver.disconnect();
    }
  });

  it('准确区分 DOCX 与支持按需公文字体监听的文档后缀', () => {
    expect(isDocxFile('规程.docx')).toBe(true);
    expect(isDocxFile('规程.pdf')).toBe(false);
    expect(supportsOnDemandOfficeFonts('条款.pdf')).toBe(true);
    expect(supportsOnDemandOfficeFonts('台账.xlsx')).toBe(true);
    expect(supportsOnDemandOfficeFonts('汇报.pptx')).toBe(true);
    expect(supportsOnDemandOfficeFonts('说明.md')).toBe(false);
  });
});
