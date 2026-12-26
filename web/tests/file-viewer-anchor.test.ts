import { describe, expect, it } from 'vitest';
import { normalizeRawDocumentFile } from '@/lib/api-client';
import {
  buildChunkDomTarget,
  collectTextNodesByRoot,
  extractChunkSearchProbes,
  findChunkRangesInTextNodes,
  findRangeInTextNodes,
  highlightRangesInShadowDom,
} from '@/features/knowledge/file-viewer-dom-anchor';

describe('FileViewer 原件标准化与 Shadow DOM 切片全量定位', () => {
  it('将 PK\\x03\\x04 容器的 .doc 原件自动识别为 .docx', async () => {
    const zipBytes = new Uint8Array([0x50, 0x4b, 0x03, 0x04, 0x14, 0x00, 0x06, 0x00]);
    const blob = new Blob([zipBytes], { type: 'application/msword' });
    const file = await normalizeRawDocumentFile(blob, '电力安全工作规程.doc', 'application/msword');

    expect(file.name).toBe('电力安全工作规程.docx');
    expect(file.type).toBe('application/vnd.openxmlformats-officedocument.wordprocessingml.document');
  });

  it('保留传统 OLE2 .doc 文件名并为 %PDF- 补齐 application/pdf', async () => {
    const oleBytes = new Uint8Array([0xd0, 0xcf, 0x11, 0xe0, 0xa1, 0xb1, 0x1a, 0xe1]);
    const oleFile = await normalizeRawDocumentFile(new Blob([oleBytes]), 'legacy.doc', 'application/msword');
    expect(oleFile.name).toBe('legacy.doc');
    expect(oleFile.type).toBe('application/msword');

    const pdfBytes = new Uint8Array([0x25, 0x50, 0x44, 0x46, 0x2d, 0x31, 0x2e, 0x37]);
    const pdfFile = await normalizeRawDocumentFile(new Blob([pdfBytes]), 'report.pdf', 'application/octet-stream');
    expect(pdfFile.name).toBe('report.pdf');
    expect(pdfFile.type).toBe('application/pdf');
  });

  it('剥离完整或折叠后的首行 headingPath 并提取完整正文片段', () => {
    const probes = extractChunkSearchProbes({
      headingPath: '《中国南方电网有限责任公司电力安全工作规程》.doc > 前 言',
      chunkText:
        '《中国南方电网有限责任公司电力安全工作规程》.doc > 前 言\n本文件主要起草人：陈刚、梁广、崔宫。本文件为第一次修编。',
    });

    expect(probes.length).toBeGreaterThan(0);
    expect(probes[0]).toContain('本文件主要起草人');
    expect(probes.some((p) => p.includes('.doc >'))).toBe(false);

    const collapsed = buildChunkDomTarget({
      headingPath: '施工方案模板.docx > 第1章 > 1.2 > 1.2.1 高大模板确定原则',
      chunkText: '施工方案模板.docx > … > 1.2.1 高大模板确定原则\n根据住建部[2018]37号规定执行。',
    });
    expect(collapsed.fullBodyText).toBe('根据住建部[2018]37号规定执行。');
  });

  it('支持穿透 open ShadowRoot 全量高亮多段落切片（不再截断为 56 字且兼容 NFKC ㎡/m2）', () => {
    const host = document.createElement('div');
    const shadow = host.attachShadow({ mode: 'open' });
    const page = document.createElement('div');
    page.innerHTML = `
      <p>1.2.1 高大模板确定原则</p>
      <p>根据住建部[2018]37 号《危险性较大的分部分项工程安全管理规定》和建质[2018]31 号文《危险性较大的分部分项工程安全管理规定》规定：针对模板工程及支撑 体系，施工总荷载 15kN/m² 及以上，需要施工单 位组织专家对专项方案进行论证。</p>
      <p>1.2.1.1 集中线荷载大于 20kN/m 的梁</p>
      <p>集中线荷载计算公式如下：</p>
      <p>分项系数 永久荷载分项系数取 1.3；施工均布活荷载系数取 1.5</p>
      <p>根据以上计算方法进行反推，当板厚大于 400mm 时为超限板构件。</p>
    `;
    shadow.appendChild(page);
    document.body.appendChild(host);

    try {
      const target = buildChunkDomTarget({
        headingPath: '施工方案模板.docx > 第1章 > 1.2 > 1.2.1 高大模板确定原则',
        chunkText: [
          '施工方案模板.docx > 第1章 > 1.2 > 1.2.1 高大模板确定原则',
          '根据住建部[2018]37 号《危险性较大的分部分项工程安全管理规定》和建质[2018]31 号文《危险性较大的分部分项工程安全管理规定》规定：针对模板工程及支撑体系，施工总荷载 15kN/m2 及以上，需要施工单位组织专家对专项方案进行论证。',
          '1.2.1.1',
          '集中线荷载大于 20kN/m 的梁',
          '集中线荷载计算公式如下：',
          '分项系数 永久荷载分项系数取 1.3；施工均布活荷载系数取 1.5',
        ].join('\n'),
      });

      const byRoot = collectTextNodesByRoot(host);
      const shadowNodes = byRoot.get(shadow) ?? [];
      const { ranges, coverage } = findChunkRangesInTextNodes(shadowNodes, target);

      expect(coverage).toBe(1);
      expect(ranges.length).toBe(1);
      const selectedText = ranges[0].toString().replace(/\s+/g, '');
      expect(selectedText.startsWith('根据住建部[2018]37号')).toBe(true);
      expect(selectedText.endsWith('施工均布活荷载系数取1.5')).toBe(true);
      expect(selectedText).not.toContain('当板厚大于400mm');

      // 模拟 CSS.highlights 存在时，确认不叠加单段落 outline 冲突框
      const registry = new Map<string, unknown>();
      const prevCss = globalThis.CSS;
      const prevHighlight = (globalThis as unknown as { Highlight?: unknown }).Highlight;
      (globalThis as unknown as { CSS: unknown }).CSS = { highlights: registry };
      (globalThis as unknown as { Highlight: unknown }).Highlight = class MockHighlight {
        ranges: unknown[];
        constructor(...r: unknown[]) {
          this.ranges = r;
        }
      };
      try {
        highlightRangesInShadowDom(host, ranges, false);
        expect(registry.has('kb-chunk-active')).toBe(true);
        const firstPara = shadow.querySelectorAll('p')[1] as HTMLElement;
        expect(firstPara.style.outline).toBe('');
      } finally {
        (globalThis as unknown as { CSS: unknown }).CSS = prevCss;
        (globalThis as unknown as { Highlight: unknown }).Highlight = prevHighlight;
      }
    } finally {
      host.remove();
    }
  });

  it('兼容 Markdown 表格切片（含 ^ 纵向合并标记）与 TOC 点线目录行', () => {
    const host = document.createElement('div');
    const shadow = host.attachShadow({ mode: 'open' });
    shadow.innerHTML = `
      <p>第 1 章    工程概况\u00a01</p>
      <p>第 2 章    编制依据......................................................... 7</p>
      <table>
        <tr><td>梁 宽（mm）</td><td>梁 高（mm）</td><td>板 厚（mm）</td></tr>
        <tr><td>200</td><td>500</td><td>120</td></tr>
        <tr><td>250</td><td>600</td></tr>
      </table>
    `;
    document.body.appendChild(host);

    try {
      const nodes = collectTextNodesByRoot(host).get(shadow) ?? [];

      const tocTarget = buildChunkDomTarget({
        headingPath: '方案.docx',
        chunkText: '方案.docx\n第 1 章    工程概况......................................................... 1\n第 2 章    编制依据......................................................... 7',
      });
      const tocRes = findChunkRangesInTextNodes(nodes, tocTarget);
      expect(tocRes.ranges.length).toBeGreaterThan(0);
      expect(tocRes.ranges.map((r) => r.toString()).join('')).toContain('工程概况');

      const tblTarget = buildChunkDomTarget({
        headingPath: '方案.docx > 1.2.2',
        chunkText: '方案.docx > 1.2.2\n| 梁 宽（mm） | 梁 高（mm） | 板 厚（mm） |\n| --- | --- | --- |\n| 200 | 500 | 120 |\n| 250 | 600 | ^ |',
      });
      const tblRes = findChunkRangesInTextNodes(nodes, tblTarget);
      expect(tblRes.coverage).toBe(1);
      expect(tblRes.ranges[0].toString().replace(/\s+/g, '')).toBe('梁宽（mm）梁高（mm）板厚（mm）200500120250600');

      const single = findRangeInTextNodes(nodes, '第 2 章 编制依据');
      expect(single).not.toBeNull();
    } finally {
      host.remove();
    }
  });
});
