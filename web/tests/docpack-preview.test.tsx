import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { kbApi } from '@/api/client';
import { SearchInput } from '@/components/SearchInput';
import { DocumentCompareView } from '@/features/knowledge/DocumentCompareView';
import FileViewerPane from '@/features/knowledge/FileViewerPane';
import type { DocumentRecord } from '@/types/console';

const capturedViewerOptions = vi.hoisted(() => ({
  latest: null as Record<string, unknown> | null,
}));

vi.mock('@file-viewer/react', () => ({
  FileViewer: ({ options }: { options: Record<string, unknown> }) => {
    capturedViewerOptions.latest = options;
    return <div data-testid="mock-file-viewer" />;
  },
  useFileViewerState: () => ({
    state: { ready: true, loading: false, error: null, viewState: { page: 1 } },
    onStateChange: () => {},
  }),
}));

vi.mock('@file-viewer/renderer-word', () => ({
  wordRenderer: { id: 'mock-word-renderer', definitions: [], handlers: [] },
}));

vi.mock('@/api/client', async () => {
  const actual = await vi.importActual<typeof import('@/api/client')>('@/api/client');
  return {
    ...actual,
    downloadTextFile: vi.fn(),
    fetchDocumentRawBlob: vi.fn(async () => ({
      blob: new Blob(['fake-doc'], { type: 'application/msword' }),
      contentType: 'application/msword',
    })),
    normalizeRawDocumentFile: vi.fn(
      async () => new File(['fake-doc'], 'sample.doc', { type: 'application/msword' }),
    ),
    kbApi: {
      ...actual.kbApi,
      getDocumentChunks: vi.fn(async () => ({ records: [], now_page: 1, total: 0 })),
      listTables: vi.fn(async () => []),
      getDocument: vi.fn(async () => ({
        pipeline_name: 'office-document',
        operator_traces: [],
      })),
      getDocumentDocpack: vi.fn(),
    },
  };
});

const SAMPLE_DOC: DocumentRecord = {
  docUid: 'doc-archive-001',
  kbId: 'kb-test',
  title: 'sample.doc',
  stdCode: '',
  fileExt: 'docx',
  mimeType: 'application/msword',
  version: 'v1',
  activeVersion: 1,
  latestVersion: 1,
  visible: true,
  lifecycleStatus: 'ACTIVE',
  ingestStatus: 'COMPLETED',
  chunkCount: 0,
  tableCount: 0,
  pageCount: 12,
  totalTokens: 1000,
  tags: [],
  directoryId: '',
  updatedAt: '2026-12-31T10:00:00Z',
};

describe('归档产物图片与 EMF 预览 + 预览性能配置', () => {
  const createObjectUrlSpy = vi.fn(() => 'blob:mock-url');
  const revokeObjectUrlSpy = vi.fn();
  const anchorClickSpy = vi.fn();

  beforeEach(() => {
    capturedViewerOptions.latest = null;
    vi.clearAllMocks();
    Object.defineProperty(URL, 'createObjectURL', {
      configurable: true,
      writable: true,
      value: createObjectUrlSpy,
    });
    Object.defineProperty(URL, 'revokeObjectURL', {
      configurable: true,
      writable: true,
      value: revokeObjectUrlSpy,
    });
    vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(anchorClickSpy);
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('点击 .jpg 归档条目直接通过 <img> 预览 JPEG 图片', async () => {
    const user = userEvent.setup();
    const fakeJpgB64 = btoa('fake-jpeg-bytes');
    vi.mocked(kbApi.getDocumentDocpack).mockImplementation(async (_kbId, _docUid, entry) => {
      if (!entry) {
        return {
          doc_uid: SAMPLE_DOC.docUid,
          docpack_object_key: 'docpacks/sample.zip',
          entries: [{ name: 'assets/photo.jpg', uncompressed_size: 2048 }],
        };
      }
      return {
        doc_uid: SAMPLE_DOC.docUid,
        docpack_object_key: 'docpacks/sample.zip',
        entries: [],
        entry_name: entry,
        content_type: 'application/octet-stream',
        content_encoding: 'base64',
        size_bytes: 2048,
        content: fakeJpgB64,
      };
    });

    render(<DocumentCompareView doc={SAMPLE_DOC} kbId="kb-test" isLiveMode />);
    await user.click(screen.getByRole('tab', { name: '解析诊断' }));
    await user.click(await screen.findByRole('button', { name: /归档产物/ }));
    await user.click(await screen.findByRole('button', { name: '查看' }));

    const img = await screen.findByRole('img', { name: 'assets/photo.jpg' });
    expect(img).toHaveAttribute('src', `data:image/jpeg;base64,${fakeJpgB64}`);
    expect(kbApi.getDocumentDocpack).toHaveBeenCalledWith(
      'kb-test',
      SAMPLE_DOC.docUid,
      'assets/photo.jpg',
      undefined,
    );
  });

  it('点击 .emf 查看传 preview=true 渲染 PNG；弹窗下载文件不传 preview=true 保留原件', async () => {
    const user = userEvent.setup();
    const fakePngB64 = btoa('\x89PNG\r\n\x1a\nfake-png');
    const fakeRawEmfB64 = btoa('raw-emf-bytes');
    vi.mocked(kbApi.getDocumentDocpack).mockImplementation(
      async (_kbId, _docUid, entry, options) => {
        if (!entry) {
          return {
            doc_uid: SAMPLE_DOC.docUid,
            docpack_object_key: 'docpacks/sample.zip',
            entries: [{ name: 'assets/fig1.emf', uncompressed_size: 4096 }],
          };
        }
        if (options?.preview) {
          return {
            doc_uid: SAMPLE_DOC.docUid,
            docpack_object_key: 'docpacks/sample.zip',
            entries: [],
            entry_name: entry,
            content_type: 'image/png',
            content_encoding: 'base64',
            size_bytes: 1200,
            content: fakePngB64,
          };
        }
        return {
          doc_uid: SAMPLE_DOC.docUid,
          docpack_object_key: 'docpacks/sample.zip',
          entries: [],
          entry_name: entry,
          content_type: 'image/x-emf',
          content_encoding: 'base64',
          size_bytes: 4096,
          content: fakeRawEmfB64,
        };
      },
    );

    render(<DocumentCompareView doc={SAMPLE_DOC} kbId="kb-test" isLiveMode />);
    await user.click(screen.getByRole('tab', { name: '解析诊断' }));
    await user.click(await screen.findByRole('button', { name: /归档产物/ }));
    await user.click(await screen.findByRole('button', { name: '查看' }));

    const img = await screen.findByRole('img', { name: 'assets/fig1.emf' });
    expect(img).toHaveAttribute('src', `data:image/png;base64,${fakePngB64}`);
    expect(screen.getByText(/已转为位图预览，下载时保留原始文件/)).toBeInTheDocument();
    expect(kbApi.getDocumentDocpack).toHaveBeenCalledWith(
      'kb-test',
      SAMPLE_DOC.docUid,
      'assets/fig1.emf',
      { preview: true },
    );

    await user.click(screen.getByRole('button', { name: '下载文件' }));
    await waitFor(() => {
      expect(kbApi.getDocumentDocpack).toHaveBeenCalledWith(
        'kb-test',
        SAMPLE_DOC.docUid,
        'assets/fig1.emf',
        undefined,
      );
      expect(anchorClickSpy).toHaveBeenCalledTimes(1);
    });
  });

  it('后端未重启返回原始 EMF 时，前端客户端兜底提取内嵌 PNG 展示', async () => {
    const user = userEvent.setup();
    const emfHeader = new Uint8Array([
      0x01,
      0x00,
      0x00,
      0x00,
      ...new Array(36).fill(0),
      0x20,
      0x45,
      0x4d,
      0x46,
    ]);
    const embeddedPng = new Uint8Array([
      0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44,
      0x52, 0x49, 0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82,
    ]);
    const combined = new Uint8Array(emfHeader.length + embeddedPng.length);
    combined.set(emfHeader, 0);
    combined.set(embeddedPng, emfHeader.length);
    const emfWithPngB64 = btoa(String.fromCharCode(...combined));
    const expectedPngB64 = btoa(String.fromCharCode(...embeddedPng));

    vi.mocked(kbApi.getDocumentDocpack).mockImplementation(async (_kbId, _docUid, entry) => {
      if (!entry) {
        return {
          doc_uid: SAMPLE_DOC.docUid,
          docpack_object_key: 'docpacks/sample.zip',
          entries: [{ name: 'assets/embedded.emf', uncompressed_size: combined.length }],
        };
      }
      return {
        doc_uid: SAMPLE_DOC.docUid,
        docpack_object_key: 'docpacks/sample.zip',
        entries: [],
        entry_name: entry,
        content_type: 'image/x-emf',
        content_encoding: 'base64',
        size_bytes: combined.length,
        content: emfWithPngB64,
      };
    });

    render(<DocumentCompareView doc={SAMPLE_DOC} kbId="kb-test" isLiveMode />);
    await user.click(screen.getByRole('tab', { name: '解析诊断' }));
    await user.click(await screen.findByRole('button', { name: /归档产物/ }));
    await user.click(await screen.findByRole('button', { name: '查看' }));

    const img = await screen.findByRole('img', { name: 'assets/embedded.emf' });
    expect(img).toHaveAttribute('src', `data:image/png;base64,${expectedPngB64}`);
  });

  it('FileViewerPane 传给 FileViewer 的 docx.visualPagination 必须为 false', async () => {
    const file = new File(['fake-doc'], 'legacy.doc', { type: 'application/msword' });
    render(<FileViewerPane file={file} jumpRequest={null} />);
    await screen.findByTestId('mock-file-viewer');
    const docxOpts = capturedViewerOptions.latest?.docx as Record<string, unknown> | undefined;
    expect(docxOpts?.visualPagination).toBe(false);
  });

  it('DocumentCompareView 右栏 Tab 栏与切片搜索框分离，避免折行错位', () => {
    render(<DocumentCompareView doc={SAMPLE_DOC} kbId="kb-test" isLiveMode={false} />);
    const tabList = screen.getByRole('tablist');
    const searchInput = screen.getByPlaceholderText('检索切片内容...');
    expect(tabList.parentElement?.parentElement?.contains(searchInput)).toBe(false);
  });

  it('SearchInput 传入外层水平 padding 时，搜索图标仍锚定在内层 relative 容器中', () => {
    const { container } = render(
      <SearchInput value="abc" onChange={() => {}} placeholder="搜索..." className="px-4" />,
    );
    const outer = container.firstElementChild as HTMLElement;
    expect(outer).toHaveClass('px-4');
    expect(outer).not.toHaveClass('relative');
    const input = screen.getByPlaceholderText('搜索...');
    expect(input.parentElement).toHaveClass('relative');
    expect(input.parentElement?.querySelector('svg')).not.toBeNull();
  });
});
