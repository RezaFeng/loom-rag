import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { TooltipProvider } from '@/components/ui/tooltip';
import { INITIAL_DIRECTORIES, INITIAL_DOCUMENTS, INITIAL_KBS } from '@/data/demo-data';
import { IntegrationsPage } from '@/features/integrations/IntegrationsPage';
import { DocumentCompareView } from '@/features/knowledge/DocumentCompareView';
import { KnowledgeBasePage } from '@/features/knowledge/KnowledgeBasePage';
import { ConsoleLayout } from '@/layouts/ConsoleLayout';

function mockViewportWidth(width: number) {
  Object.defineProperty(window, 'innerWidth', {
    writable: true,
    configurable: true,
    value: width,
  });
  Object.defineProperty(window, 'matchMedia', {
    writable: true,
    configurable: true,
    value: vi.fn((query: string) => {
      const minMatch = query.match(/min-width:\s*(\d+)px/);
      const maxMatch = query.match(/max-width:\s*(\d+)px/);
      let matches = false;
      if (minMatch && maxMatch) {
        matches = width >= Number(minMatch[1]) && width <= Number(maxMatch[1]);
      } else if (minMatch) {
        matches = width >= Number(minMatch[1]);
      } else if (maxMatch) {
        matches = width <= Number(maxMatch[1]);
      }
      return {
        matches,
        media: query,
        onchange: null,
        addListener: vi.fn(),
        removeListener: vi.fn(),
        addEventListener: vi.fn(),
        removeEventListener: vi.fn(),
        dispatchEvent: vi.fn(),
      };
    }),
  });
}

describe('移动端与平板自适应布局行为', () => {
  afterEach(() => {
    mockViewportWidth(1280);
    vi.restoreAllMocks();
  });

  it('ConsoleLayout 在移动端提供汉堡菜单抽屉并支持点击切换一级导航', async () => {
    mockViewportWidth(375);
    const user = userEvent.setup();
    const onSelectNav = vi.fn();

    render(
      <TooltipProvider>
        <ConsoleLayout
          activeNav="home"
          onSelectNav={onSelectNav}
          sidebarExpanded={true}
          onToggleSidebar={() => {}}
          breadcrumbs={[{ label: '首页' }]}
          runtimeStatus={{
            mode: 'offline-demo',
            backendHealthy: false,
            lastCheckedAt: new Date().toISOString(),
          }}
        >
          <div>内容区</div>
        </ConsoleLayout>
      </TooltipProvider>,
    );

    const menuBtn = screen.getByRole('button', { name: '打开主导航菜单' });
    await user.click(menuBtn);

    const mobileNav = await screen.findByRole('navigation', { name: '移动端一级菜单' });
    expect(mobileNav).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: '检索测试' }));
    expect(onSelectNav).toHaveBeenCalledWith('retrieval');
  });

  it('IntegrationsPage 在移动端正常展示目标知识库绑定与 MCP 地址切换', async () => {
    mockViewportWidth(375);
    const user = userEvent.setup();

    render(
      <TooltipProvider>
        <IntegrationsPage
          kbId={INITIAL_KBS[0].kbId}
          kbs={INITIAL_KBS}
          onChangeKb={() => {}}
          isLiveMode={false}
          documents={INITIAL_DOCUMENTS}
          activeTab="mcp"
          keysOpen={false}
          onKeysOpenChange={() => {}}
        />
      </TooltipProvider>,
    );

    expect(screen.getByText('MCP 服务接入与目标知识库绑定')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '授权全部知识库（自动选库）' }));
    expect(screen.getByText(/\/mcp\?kb_id=\*$/)).toBeInTheDocument();
  });

  it('KnowledgeBasePage 在移动端提供目录抽屉入口与卡片视图', async () => {
    mockViewportWidth(375);
    const user = userEvent.setup();

    render(
      <TooltipProvider>
        <KnowledgeBasePage
          kb={INITIAL_KBS[0]}
          isLiveMode={false}
          activeTab="docs"
          directories={INITIAL_DIRECTORIES}
          documents={INITIAL_DOCUMENTS}
          releaseHistory={[]}
          uploadOpen={false}
          onUploadOpenChange={() => {}}
          onViewDocument={() => {}}
          onDocumentsAdded={() => {}}
          onUpdateDocumentTags={() => {}}
          onSaveDirectory={() => {}}
          onCancelRun={() => {}}
          onReparseDocument={() => {}}
          onDeleteDocument={() => {}}
          onPublishRelease={() => {}}
          onRollbackRelease={() => {}}
        />
      </TooltipProvider>,
    );

    const dirTrigger = screen.getByRole('button', { name: '打开知识库目录筛选' });
    await user.click(dirTrigger);
    expect(await screen.findByText('知识库目录', { selector: 'h2' })).toBeInTheDocument();
  });

  it('DocumentCompareView 在移动端支持电子原件与解析结果单栏切换', async () => {
    mockViewportWidth(375);
    const user = userEvent.setup();

    render(
      <TooltipProvider>
        <DocumentCompareView
          doc={INITIAL_DOCUMENTS[0]}
          kbId={INITIAL_KBS[0].kbId}
          isLiveMode={false}
        />
      </TooltipProvider>,
    );

    const analysisSwitchBtn = screen.getByRole('button', { name: /解析结果/ });
    await user.click(analysisSwitchBtn);
    expect(screen.getByRole('tab', { name: /解析切片/ })).toBeInTheDocument();
  });
});
