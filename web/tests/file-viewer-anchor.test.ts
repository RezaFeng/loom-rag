import { describe, expect, it, vi } from 'vitest';
import { normalizeRawDocumentFile } from '@/api/client';
import {
  anchorChunkInStage,
  anchorOfficeTargetsInStage,
  buildChunkDomTarget,
  clearChunkDomHighlight,
  collectTextNodesByRoot,
  extractChunkSearchProbes,
  findChunkRangesInTextNodes,
  findRangeInTextNodes,
  highlightRangesInShadowDom,
} from '@/features/knowledge/file-viewer-dom-anchor';

/** 测试专用参考实现：旧版逐码点 NFKC + CompactOffset 对象数组算法 */
function referenceBuildCompactCharMap(nodes: Text[]) {
  const chunks: string[] = [];
  const offsets: Array<{ node: Text; startOffset: number; endOffset: number }> = [];
  for (const node of nodes) {
    const data = node.data;
    for (let i = 0; i < data.length;) {
      const cp = data.codePointAt(i)!;
      const len = cp > 0xffff ? 2 : 1;
      const rawCh = data.slice(i, i + len);
      const norm = rawCh.normalize('NFKC').replace(/\s+/g, '');
      if (norm.length > 0) {
        chunks.push(norm);
        for (let k = 0; k < norm.length; k += 1) {
          offsets.push({ node, startOffset: i, endOffset: i + len });
        }
      }
      i += len;
    }
  }
  const text = chunks.join('');
  return { text, lower: text.toLowerCase(), offsets };
}

function referenceFindRange(nodes: Text[], probe: string): Range | null {
  const norm = probe.normalize('NFKC').replace(/\s+/g, '');
  if (norm.length < 2 || nodes.length === 0) return null;
  const map = referenceBuildCompactCharMap(nodes);
  let idx = map.text.indexOf(norm);
  if (idx < 0) idx = map.lower.indexOf(norm.toLowerCase());
  if (idx < 0) return null;
  const startPos = map.offsets[idx];
  const endPos = map.offsets[idx + norm.length - 1];
  const range = document.createRange();
  range.setStart(startPos.node, startPos.startOffset);
  range.setEnd(endPos.node, Math.min(endPos.node.data.length, endPos.endOffset));
  return range;
}

describe('FileViewer 原件标准化与 Shadow DOM 切片全量定位', () => {
  it('将 PK\\x03\\x04 容器的 .doc 原件自动识别为 .docx', async () => {
    const zipBytes = new Uint8Array([0x50, 0x4b, 0x03, 0x04, 0x14, 0x00, 0x06, 0x00]);
    const blob = new Blob([zipBytes], { type: 'application/msword' });
    const file = await normalizeRawDocumentFile(blob, '电力安全工作规程.doc', 'application/msword');

    expect(file.name).toBe('电力安全工作规程.docx');
    expect(file.type).toBe(
      'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
    );
  });

  it('保留传统 OLE2 .doc 文件名并为 %PDF- 补齐 application/pdf', async () => {
    const oleBytes = new Uint8Array([0xd0, 0xcf, 0x11, 0xe0, 0xa1, 0xb1, 0x1a, 0xe1]);
    const oleFile = await normalizeRawDocumentFile(
      new Blob([oleBytes]),
      'legacy.doc',
      'application/msword',
    );
    expect(oleFile.name).toBe('legacy.doc');
    expect(oleFile.type).toBe('application/msword');

    const pdfBytes = new Uint8Array([0x25, 0x50, 0x44, 0x46, 0x2d, 0x31, 0x2e, 0x37]);
    const pdfFile = await normalizeRawDocumentFile(
      new Blob([pdfBytes]),
      'report.pdf',
      'application/octet-stream',
    );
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
        chunkText:
          '方案.docx\n第 1 章    工程概况......................................................... 1\n第 2 章    编制依据......................................................... 7',
      });
      const tocRes = findChunkRangesInTextNodes(nodes, tocTarget);
      expect(tocRes.ranges.length).toBeGreaterThan(0);
      expect(tocRes.ranges.map((r) => r.toString()).join('')).toContain('工程概况');

      const tblTarget = buildChunkDomTarget({
        headingPath: '方案.docx > 1.2.2',
        chunkText:
          '方案.docx > 1.2.2\n| 梁 宽（mm） | 梁 高（mm） | 板 厚（mm） |\n| --- | --- | --- |\n| 200 | 500 | 120 |\n| 250 | 600 | ^ |',
      });
      const tblRes = findChunkRangesInTextNodes(nodes, tblTarget);
      expect(tblRes.coverage).toBe(1);
      expect(tblRes.ranges[0].toString().replace(/\s+/g, '')).toBe(
        '梁宽（mm）梁高（mm）板厚（mm）200500120250600',
      );

      const single = findRangeInTextNodes(nodes, '第 2 章 编制依据');
      expect(single).not.toBeNull();
    } finally {
      host.remove();
    }
  });

  it('新旧算法等价性：多节点、NFKC 展开（㎡/²/ﬁ/全角数字/℃）、全角空格与代理对的 Range 偏移完全一致', () => {
    const container = document.createElement('div');
    container.innerHTML = `
      <p>第一段\u3000含全角空格与\u00a0不换行空格，荷载 15kN/㎡ 及 20kN/m²。</p>
      <p>连字 ﬁle 编号１２３，温度 25℃，生僻字 𠮷野 与表情 📄 跨节点</p>
      <p>延续正文   ASCII MixedCase   结尾条款。</p>
    `;
    document.body.appendChild(container);
    try {
      const nodes = collectTextNodesByRoot(container).get(document) ?? [];
      const probes = [
        '第一段含全角空格',
        '荷载15kN/m2及20kN/m2',
        '连字file编号123',
        '温度25°C，生僻字𠮷野',
        '表情📄跨节点延续正文',
        'ascii mixedcase结尾条款',
      ];

      for (const probe of probes) {
        const expected = referenceFindRange(nodes, probe);
        const actual = findRangeInTextNodes(nodes, probe);
        expect(expected).not.toBeNull();
        expect(actual).not.toBeNull();
        expect(actual!.startContainer).toBe(expected!.startContainer);
        expect(actual!.startOffset).toBe(expected!.startOffset);
        expect(actual!.endContainer).toBe(expected!.endContainer);
        expect(actual!.endOffset).toBe(expected!.endOffset);
      }
    } finally {
      container.remove();
    }
  });

  it('PDF 页级定位覆盖率 >= 0.98 时跳过全舞台 collectTextNodesByRoot 遍历', () => {
    const stage = document.createElement('div');
    stage.innerHTML = `
      <div class="pdfViewer">
        <div class="page" data-page-number="1">
          <p>第 1 页核心条款：施工总荷载 15kN/m2 及以上需要专家论证。</p>
        </div>
        <div class="page" data-page-number="2">
          <p>第 2 页其他无关内容。</p>
        </div>
      </div>
    `;
    document.body.appendChild(stage);
    const treeWalkerSpy = vi.spyOn(document, 'createTreeWalker');
    try {
      const target = buildChunkDomTarget({
        headingPath: '规范.pdf',
        chunkText: '规范.pdf\n第 1 页核心条款：施工总荷载 15kN/m2 及以上需要专家论证。',
      });
      const res = anchorChunkInStage(stage, 'pdf', [1], target, false);
      expect(res.matched).toBe(true);
      expect(res.coverage).toBeGreaterThanOrEqual(0.98);
      // 确认没有对整个 stage 调用 createTreeWalker（仅遍历了局部 page 元素）
      const calledOnStage = treeWalkerSpy.mock.calls.some((call) => call[0] === stage);
      expect(calledOnStage).toBe(false);
    } finally {
      treeWalkerSpy.mockRestore();
      stage.remove();
    }
  });

  it('性能基准：38 万字符文本节点定位较旧逐码点算法显著提速且结果一致', () => {
    const container = document.createElement('div');
    const unit =
      '根据企业信息安全管理规范第六条规定，核心业务系统账号应当按月执行权限复核与审计归档。 ';
    const nodeCount = 800;
    const repeatsPerNode = 10; // ~45 * 10 * 800 ≈ 360,000+ chars
    const blockText = unit.repeat(repeatsPerNode);
    for (let i = 0; i < nodeCount; i += 1) {
      const p = document.createElement('p');
      p.textContent =
        i === nodeCount - 1 ? `${blockText} 终极锚点标记PR25-END-MARKER。` : blockText;
      container.appendChild(p);
    }
    document.body.appendChild(container);
    try {
      const nodes = collectTextNodesByRoot(container).get(document) ?? [];
      const needle = '终极锚点标记PR25-END-MARKER';

      const t0 = performance.now();
      const refRange = referenceFindRange(nodes, needle);
      const oldMs = performance.now() - t0;

      const t1 = performance.now();
      const newRangeCold = findRangeInTextNodes(nodes, needle);
      const newColdMs = performance.now() - t1;

      const t2 = performance.now();
      const newRangeWarm = findRangeInTextNodes(nodes, needle);
      const newWarmMs = performance.now() - t2;

      expect(refRange).not.toBeNull();
      expect(newRangeCold).not.toBeNull();
      expect(newRangeWarm).not.toBeNull();
      expect(newRangeCold!.startContainer).toBe(refRange!.startContainer);
      expect(newRangeCold!.startOffset).toBe(refRange!.startOffset);
      expect(newRangeCold!.endContainer).toBe(refRange!.endContainer);
      expect(newRangeCold!.endOffset).toBe(refRange!.endOffset);

      // 热缓存（WeakMap 命中）与冷启动均应显著快于旧逐码点对象分配算法
      expect(newColdMs).toBeLessThan(oldMs);
      expect(newWarmMs).toBeLessThan(Math.max(oldMs / 3, 50));
    } finally {
      container.remove();
    }
  });

  it('兼容 Word 自动编号（无点号或 ::before 伪元素）与 Markdown 有序/无序列表前缀差异，不再回退仅高亮标题', () => {
    const host = document.createElement('div');
    const shadow = host.attachShadow({ mode: 'open' });
    shadow.innerHTML = `
      <h3>1.3.4模板工程施工要求</h3>
      <p>1 模板及支架应严格按照本工程施工图、相关标准、规范和专项施工方案要求进行安装，确保模板及支架在使用周期内安全、稳定、牢靠。</p>
      <p>模板支架安装前，必须由测量员按施工图进行主要控制轴线和分部轴线放线，重要结构应多设控制点。</p>
      <p>模板支架搭设在地面上时，地基应满足承载力和变形要求，地面采用混凝土硬化。</p>
      <p>预埋件、预留洞以及水电管线必须留置准确，安设牢固。</p>
      <p>模板支架必须在梁板混凝土强度达到设计要求后方可拆除。</p>
    `;
    document.body.appendChild(host);

    try {
      const target = buildChunkDomTarget({
        headingPath: '施工方案.docx > 第1章 工程概况 > 1.3施工要求 > 1.3.4模板工程施工要求',
        chunkText: [
          '施工方案.docx > 第1章 工程概况 > 1.3施工要求 > 1.3.4模板工程施工要求',
          '1. 模板及支架应严格按照本工程施工图、相关标准、规范和专项施工方案要求进行安装，确保模板及支架在使用周期内安全、稳定、牢靠。',
          '2. 模板支架安装前，必须由测量员按施工图进行主要控制轴线和分部轴线放线，重要结构应多设控制点。',
          '3. 模板支架搭设在地面上时，地基应满足承载力和变形要求，地面采用混凝土硬化。',
          '4. 预埋件、预留洞以及水电管线必须留置准确，安设牢固。',
          '- 模板支架必须在梁板混凝土强度达到设计要求后方可拆除。',
        ].join('\n'),
      });

      const nodes = collectTextNodesByRoot(host).get(shadow) ?? [];
      const { ranges, coverage } = findChunkRangesInTextNodes(nodes, target);
      const joined = ranges.map((r) => r.toString().replace(/\s+/g, '')).join('');

      expect(coverage).toBeGreaterThan(0.85);
      expect(joined).toContain('模板及支架应严格按照本工程施工图');
      expect(joined).toContain('模板支架安装前，必须由测量员');
      expect(joined).toContain('预埋件、预留洞以及水电管线');
      expect(joined).toContain('模板支架必须在梁板混凝土强度达到设计要求后方可拆除');
      expect(joined).not.toBe('1.3.4模板工程施工要求');
    } finally {
      host.remove();
    }
  });

  it('首句存在轻微差异时按后续子句锚定正文，且不破坏多级章节号（如 1.3.4）', () => {
    const host = document.createElement('div');
    const shadow = host.attachShadow({ mode: 'open' });
    shadow.innerHTML = `
      <h3>1.3.4模板工程施工要求</h3>
      <p>1 模板及支架应严格按施工图纸要求进行安装。第二句内容与切片完全一致，确保高支模体系安全稳定牢靠。</p>
    `;
    document.body.appendChild(host);

    try {
      const target = buildChunkDomTarget({
        headingPath: '施工方案.docx > 1.3.4模板工程施工要求',
        chunkText: [
          '施工方案.docx > 1.3.4模板工程施工要求',
          '1. 模板及支架应严格按照本工程施工图要求进行安装。第二句内容与切片完全一致，确保高支模体系安全稳定牢靠。',
        ].join('\n'),
      });

      const nodes = collectTextNodesByRoot(host).get(shadow) ?? [];
      const { ranges } = findChunkRangesInTextNodes(nodes, target);
      expect(ranges.length).toBeGreaterThan(0);
      expect(ranges.map((r) => r.toString()).join('')).toContain('第二句内容与切片完全一致');

      const headingTarget = buildChunkDomTarget({
        headingPath: '施工方案.docx',
        chunkText: '施工方案.docx\n1.3.4模板工程施工要求',
      });
      const headingRes = findChunkRangesInTextNodes(nodes, headingTarget);
      expect(headingRes.coverage).toBe(1);
      expect(headingRes.ranges[0].toString().replace(/\s+/g, '')).toBe('1.3.4模板工程施工要求');
    } finally {
      host.remove();
    }
  });

  it('anchorOfficeTargetsInStage 通过原生 data-office-target 精确高亮段落与合并表格单元格并支持清理', () => {
    const host = document.createElement('div');
    const shadow = host.attachShadow({ mode: 'open' });
    shadow.innerHTML = `
      <p data-office-target="word/document.xml#/w:document/w:body/w:p[10]">1 模板及支架安装要求</p>
      <p data-office-target="word/document.xml#/w:document/w:body/w:p[11]">2 模板支架放线复核</p>
      <table>
        <tr>
          <td><p data-office-target="word/document.xml#/w:document/w:body/w:tbl/w:tr[1]/w:tc[1]/w:p">序号</p></td>
          <td><p data-office-target="word/document.xml#/w:document/w:body/w:tbl/w:tr[1]/w:tc[2]/w:p">风险描述</p></td>
        </tr>
        <tr>
          <td><p data-office-target="word/document.xml#/w:document/w:body/w:tbl/w:tr[2]/w:tc[1]/w:p">1</p></td>
          <td rowspan="2"><p data-office-target="word/document.xml#/w:document/w:body/w:tbl/w:tr[2]/w:tc[2]/w:p">施工准备</p></td>
        </tr>
        <tr>
          <td><p data-office-target="word/document.xml#/w:document/w:body/w:tbl/w:tr[3]/w:tc[1]/w:p">2</p></td>
        </tr>
      </table>
    `;
    document.body.appendChild(host);

    try {
      const pRes = anchorOfficeTargetsInStage(
        host,
        ['word/document.xml#/w:document/w:body/w:p[10]'],
        false,
      );
      expect(pRes).toEqual({ matched: true, coverage: 1, rangeCount: 1 });
      expect(
        shadow
          .querySelector('[data-office-target="word/document.xml#/w:document/w:body/w:p[10]"]')
          ?.getAttribute('data-kb-anchor-active'),
      ).toBe('true');

      const rowRes = anchorOfficeTargetsInStage(
        host,
        [
          'word/document.xml#/w:document/w:body/w:tbl/w:tr[2]',
          'word/document.xml#/w:document/w:body/w:tbl/w:tr[3]',
        ],
        false,
      );
      expect(rowRes).toEqual({ matched: true, coverage: 1, rangeCount: 3 });
      // 上一条段落高亮已自动清除
      expect(
        shadow
          .querySelector('[data-office-target="word/document.xml#/w:document/w:body/w:p[10]"]')
          ?.getAttribute('data-kb-anchor-active'),
      ).toBeNull();
      expect(shadow.querySelectorAll('td[data-kb-anchor-active="true"]').length).toBe(3);

      clearChunkDomHighlight();
      expect(shadow.querySelectorAll('[data-kb-anchor-active="true"]').length).toBe(0);
    } finally {
      host.remove();
    }
  });

  it('存量无 targets 的 rowspan=5 合并表格切片走结构级 <table>/<tr> 回退，不再漏选第 3/5/6 行或误选第 7 行', () => {
    const host = document.createElement('div');
    const shadow = host.attachShadow({ mode: 'open' });
    shadow.innerHTML = `
      <table>
        <tr><th>序号</th><th>风险类别</th><th>风险辨识</th><th>事故类型</th></tr>
        <tr><td>1</td><td>施工方案</td><td>专项方案未论证</td><td>坍塌</td></tr>
        <tr><td>2</td><td rowspan="5">施工准备</td><td>材料未经报审</td><td>坍塌、触电</td></tr>
        <tr><td>3</td><td>材料设备装卸不规范</td><td>物体打击</td></tr>
        <tr><td>4</td><td>材料堆放不符合要求</td><td>物体打击、火灾</td></tr>
        <tr><td>5</td><td>临边防护不到位</td><td>高处坠落</td></tr>
        <tr><td>6</td><td>机械设备不符合标准</td><td>触电</td></tr>
        <tr><td>7</td><td>模板</td><td>模板支撑架搭设不符</td><td>坍塌</td></tr>
      </table>
    `;
    document.body.appendChild(host);

    try {
      const target = buildChunkDomTarget({
        headingPath: '施工方案.docx > 第1章 > 1.7 风险辨识与分级',
        chunkText: [
          '施工方案.docx > 第1章 > 1.7 风险辨识与分级',
          '| 序号 | 风险类别 | 风险辨识 | 事故类型 |',
          '| --- | --- | --- | --- |',
          '| 1 | 施工方案 | 专项方案未论证 | 坍塌 |',
          '| 2 | 施工准备 | 材料未经报审 | 坍塌、触电 |',
          '| 3 | 施工准备 | 材料设备装卸不规范 | 物体打击 |',
          '| 4 | 施工准备 | 材料堆放不符合要求 | 物体打击、火灾 |',
          '| 5 | 施工准备 | 临边防护不到位 | 高处坠落 |',
          '| 6 | 施工准备 | 机械设备不符合标准 | 触电 |',
        ].join('\n'),
      });

      const res = anchorChunkInStage(host, 'docx', [3], target, false);
      expect(res.matched).toBe(true);
      expect(res.coverage).toBe(1);

      const rows = Array.from(shadow.querySelectorAll('tr'));
      // 第 1~6 行（索引 1..6）全部单元格高亮
      for (let i = 1; i <= 6; i += 1) {
        const activeCells = rows[i].querySelectorAll('[data-kb-anchor-active="true"]');
        expect(activeCells.length).toBe(rows[i].querySelectorAll('td, th').length);
      }
      // 第 7 行（索引 7）严格不被高亮
      expect(rows[7].querySelectorAll('[data-kb-anchor-active="true"]').length).toBe(0);
    } finally {
      clearChunkDomHighlight();
      host.remove();
    }
  });

  it('跨页拆分表格（第 7 行被分页截断）结合高频重复值时，聚合双表并精确高亮第 7~16 行不漂移', () => {
    const host = document.createElement('div');
    const shadow = host.attachShadow({ mode: 'open' });
    shadow.innerHTML = `
      <table data-testid="tbl-page-3">
        <tr><th>序 号</th><th>风险辨识</th><th>风险辨识</th><th>可能导致 事故类型</th><th>风险分级 /风险标 识</th><th>风险管控措施</th></tr>
        <tr><td>1</td><td>施工方案</td><td>专项方案或未进行专家论证</td><td>坍塌</td><td>C/黄色</td><td>编写专项施工方案，遵守操作规程，进行安全交底</td></tr>
        <tr><td>6</td><td>施工准备</td><td>机械设备不符合标准</td><td>触电</td><td>C/黄色</td><td>遵守操作规程，进行安全交底，加强安全巡查</td></tr>
        <tr><td>7</td><td>模板</td><td>模板支撑架搭设（安装）不符</td><td>坍塌</td><td>C/黄色</td><td>进行安全交底，遵守专项方案</td></tr>
      </table>
      <table data-testid="tbl-page-4">
        <tr><td></td><td>及支架安装</td><td>合要求</td><td></td><td></td><td>或操作规程，加强安全巡查</td></tr>
        <tr><td>8</td><td rowspan="6"></td><td>支架材料不符合要求</td><td>坍塌</td><td>D/蓝色</td><td rowspan="6"></td></tr>
        <tr><td>9</td><td>立柱基础不符合要求</td><td>坍塌</td><td>C/黄色</td></tr>
        <tr><td>10</td><td>模板顶部荷载超过规定值</td><td>坍塌</td><td>B/橙色</td></tr>
        <tr><td>11</td><td>混凝土浇筑顺序未按方案执行</td><td>坍塌</td><td>B/橙色</td></tr>
        <tr><td>12</td><td>模板及支撑系统未设专人监控监测</td><td>坍塌</td><td>D/蓝色</td></tr>
        <tr><td>13</td><td>模板存放无防倾倒措施</td><td>坍塌、物体打击</td><td>D/蓝色</td></tr>
        <tr><td>14</td><td rowspan="3">模板拆除</td><td>拆除顺序不当</td><td>坍塌</td><td>C/黄色</td><td rowspan="3">进行安全交底，遵守专项方案或操作规程，加强旁站与巡查</td></tr>
        <tr><td>15</td><td>拆除区域无警示线或无监护人</td><td>坍塌</td><td>C/黄色</td></tr>
        <tr><td>16</td><td>留有未拆除的悬空模板</td><td>坍塌</td><td>C/黄色</td></tr>
        <tr><td>17</td><td rowspan="3">临时用电</td><td>电缆过路无保护措施</td><td>触电</td><td>C/黄色</td><td rowspan="3">遵守操作规程，进行安全交底，加强安全巡查</td></tr>
        <tr><td>18</td><td>施工用电设备和设施线路裸露，电线老化破皮未包</td><td>触电</td><td>B/橙色</td></tr>
        <tr><td>19</td><td>开关箱无漏电保护器或失灵的，漏电保护装置参数不匹配的</td><td>触电</td><td>C/黄色</td></tr>
        <tr><td>20</td><td rowspan="2">高处作业</td><td>未按高挂低用要求正确使用安全带</td><td>高处坠落</td><td>C/黄色</td><td rowspan="2">遵守操作规程，进行安全交底，加强安全巡查</td></tr>
        <tr><td>21</td><td>上下抛掷传递物件</td><td>物体打击</td><td>C/黄色</td></tr>
      </table>
    `;
    document.body.appendChild(host);

    try {
      const target = buildChunkDomTarget({
        headingPath: '施工方案模板.docx > 第1章 工程概况 > 1.7 风险辨识与分级',
        chunkText: [
          '施工方案模板.docx > 第1章 工程概况 > 1.7 风险辨识与分级',
          '| 序 号 | 风险辨识 | 风险辨识 | 可能导致 事故类型 | 风险分级 /风险标 识 | 风险管控措施 |',
          '| --- | --- | --- | --- | --- | --- |',
          '| 7 | 模板及支架安装 | 模板支撑架搭设（安装）不符合要求 | 坍塌 | C/黄色 | 进行安全交底，遵守专项方案或操作规程，加强安全巡查 |',
          '| 8 | 模板及支架安装 | 支架材料不符合要求 | 坍塌 | D/蓝色 | 进行安全交底，遵守专项方案或操作规程，加强安全巡查 |',
          '| 9 | 模板及支架安装 | 立柱基础不符合要求 | 坍塌 | C/黄色 | 进行安全交底，遵守专项方案或操作规程，加强安全巡查 |',
          '| 10 | 模板及支架安装 | 模板顶部荷载超过规定值 | 坍塌 | B/橙色 | 进行安全交底，遵守专项方案或操作规程，加强安全巡查 |',
          '| 11 | 模板及支架安装 | 混凝土浇筑顺序未按方案执行 | 坍塌 | B/橙色 | 进行安全交底，遵守专项方案或操作规程，加强安全巡查 |',
          '| 12 | 模板及支架安装 | 模板及支撑系统未设专人监控监测 | 坍塌 | D/蓝色 | 进行安全交底，遵守专项方案或操作规程，加强安全巡查 |',
          '| 13 | 模板及支架安装 | 模板存放无防倾倒措施 | 坍塌、物体打击 | D/蓝色 | 进行安全交底，遵守专项方案或操作规程，加强安全巡查 |',
          '| 14 | 模板拆除 | 拆除顺序不当 | 坍塌 | C/黄色 | 进行安全交底，遵守专项方案或操作规程，加强旁站与巡查 |',
          '| 15 | 模板拆除 | 拆除区域无警示线或无监护人 | 坍塌 | C/黄色 | 进行安全交底，遵守专项方案或操作规程，加强旁站与巡查 |',
          '| 16 | 模板拆除 | 留有未拆除的悬空模板 | 坍塌 | C/黄色 | 进行安全交底，遵守专项方案或操作规程，加强旁站与巡查 |',
        ].join('\n'),
      });

      const res = anchorChunkInStage(host, 'docx', [3], target, false);
      expect(res.matched).toBe(true);
      expect(res.coverage).toBe(1);

      const p3Rows = Array.from(shadow.querySelectorAll('[data-testid="tbl-page-3"] tr'));
      const p4Rows = Array.from(shadow.querySelectorAll('[data-testid="tbl-page-4"] tr'));

      // 第 3 页第 1、6 行（索引 1、2）不被高亮；第 7 行上半截（索引 3）高亮
      expect(p3Rows[1].querySelectorAll('[data-kb-anchor-active="true"]').length).toBe(0);
      expect(p3Rows[2].querySelectorAll('[data-kb-anchor-active="true"]').length).toBe(0);
      expect(p3Rows[3].querySelectorAll('[data-kb-anchor-active="true"]').length).toBe(
        p3Rows[3].querySelectorAll('td, th').length,
      );

      // 第 4 页第 7 行下半截（索引 0）与第 8~16 行（索引 1..9）全部高亮
      for (let i = 0; i <= 9; i += 1) {
        expect(p4Rows[i].querySelectorAll('[data-kb-anchor-active="true"]').length).toBe(
          p4Rows[i].querySelectorAll('td, th').length,
        );
      }

      // 第 4 页第 17~21 行（索引 10..14）严格不被高亮
      for (let i = 10; i <= 14; i += 1) {
        expect(p4Rows[i].querySelectorAll('[data-kb-anchor-active="true"]').length).toBe(0);
      }
    } finally {
      clearChunkDomHighlight();
      host.remove();
    }
  });
});
