import { afterEach, describe, expect, it } from 'vitest';
import {
  ensureAllOfficeFonts,
  ensureOfficeFontsForDocxNames,
  isDocxFile,
  needsAllOfficeFonts,
  OFFICE_FONT_SLUGS,
  resolveOfficeFontSlugs,
} from '@/lib/office-fonts';

describe('自托管公文字体映射与按需注入', () => {
  afterEach(() => {
    document.head.querySelectorAll('link[data-nw-office-font], style[data-file-viewer-pdf-cjk-fallback-family]').forEach((el) => {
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

    const links = Array.from(document.head.querySelectorAll<HTMLLinkElement>('link[data-nw-office-font]'));
    const injectedSlugs = links.map((l) => l.getAttribute('data-nw-office-font'));
    expect(injectedSlugs).toEqual(['fangsong-gb2312', 'simsun', 'times-new-roman']);
    expect(links[0].getAttribute('href')).toMatch(/office-fonts\/fangsong-gb2312\.css$/);
  });

  it('确保 PDF 动态追加的 CJK 回退样式始终位于公文字体 link 之前', async () => {
    ensureAllOfficeFonts();
    const allLinks = document.head.querySelectorAll('link[data-nw-office-font]');
    expect(allLinks.length).toBe(OFFICE_FONT_SLUGS.length);

    const fallbackStyle = document.createElement('style');
    fallbackStyle.dataset.fileViewerPdfCjkFallbackFamily = 'Noto Sans SC';
    document.head.appendChild(fallbackStyle);

    await Promise.resolve();

    const firstFontLink = document.head.querySelector('link[data-nw-office-font]');
    expect(firstFontLink).not.toBeNull();
    expect(fallbackStyle.compareDocumentPosition(firstFontLink!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  it('准确区分 DOCX 与需全量公文字体的文档后缀', () => {
    expect(isDocxFile('规程.docx')).toBe(true);
    expect(isDocxFile('规程.pdf')).toBe(false);
    expect(needsAllOfficeFonts('条款.pdf')).toBe(true);
    expect(needsAllOfficeFonts('台账.xlsx')).toBe(true);
    expect(needsAllOfficeFonts('说明.md')).toBe(false);
  });
});
