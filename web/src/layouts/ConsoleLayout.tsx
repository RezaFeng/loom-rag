import {
  Activity,
  ChevronRight,
  FolderTree,
  House,
  Menu,
  Network,
  PanelLeftClose,
  PanelLeftOpen,
  Plug,
  Search,
} from 'lucide-react';
import type { ReactNode } from 'react';
import { StatusBadge } from '@/components/StatusBadge';
import {
  Sidebar,
  SidebarContent,
  SidebarFooter,
  SidebarGroup,
  SidebarGroupContent,
  SidebarHeader,
  SidebarInset,
  SidebarMenu,
  SidebarMenuButton,
  SidebarMenuItem,
  SidebarProvider,
  SidebarTrigger,
  useSidebar,
} from '@/components/ui/sidebar';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import type { NavSection, RuntimeStatus } from '@/types/console';

const NAV_ITEMS: Array<{ key: NavSection; label: string; icon: typeof House }> = [
  { key: 'home', label: '首页', icon: House },
  { key: 'kb', label: '知识库', icon: FolderTree },
  { key: 'retrieval', label: '检索测试', icon: Search },
  { key: 'ontology', label: '本体知识', icon: Network },
  { key: 'integrations', label: '开放接入', icon: Plug },
  { key: 'monitor', label: '系统监控', icon: Activity },
];

export interface BreadcrumbPart {
  label: string;
  onClick?: () => void;
}

export interface ConsoleLayoutProps {
  activeNav: NavSection;
  onSelectNav: (section: NavSection) => void;
  sidebarExpanded: boolean;
  onToggleSidebar: () => void;
  breadcrumbs: BreadcrumbPart[];
  headerBadge?: ReactNode;
  headerActions?: ReactNode;
  tabsBar?: ReactNode;
  runtimeStatus: RuntimeStatus;
  children: ReactNode;
}

function ConsoleSidebarBody({
  activeNav,
  onSelectNav,
  runtimeStatus,
}: {
  activeNav: NavSection;
  onSelectNav: (section: NavSection) => void;
  runtimeStatus: RuntimeStatus;
}) {
  const { isMobile, state, setOpenMobile, toggleSidebar } = useSidebar();
  const expanded = isMobile || state === 'expanded';

  const handleSelect = (section: NavSection) => {
    onSelectNav(section);
    if (isMobile) setOpenMobile(false);
  };

  return (
    <>
      <SidebarHeader className={cn('px-2 pt-3 pb-2', !expanded && 'items-center')}>
        <button
          type="button"
          onClick={() => handleSelect('home')}
          aria-label="返回企业知识库首页"
          className={cn(
            'flex cursor-pointer items-center gap-2.5 rounded-lg p-1 text-left transition-colors hover:bg-accent',
            expanded ? 'w-full' : 'justify-center',
          )}
        >
          <span className="inline-flex size-7 shrink-0 items-center justify-center rounded-lg bg-primary text-primary-foreground">
            <svg viewBox="0 0 20 20" className="size-4" fill="none" aria-hidden="true">
              <rect
                x="3.5"
                y="3.5"
                width="13"
                height="13"
                rx="2"
                stroke="currentColor"
                strokeWidth="1.75"
              />
              <path
                d="M6.5 7.5h7M6.5 10h7M6.5 12.5h4.5"
                stroke="currentColor"
                strokeWidth="1.75"
                strokeLinecap="round"
              />
            </svg>
          </span>
          {expanded && (
            <span className="truncate text-sm font-semibold whitespace-nowrap text-foreground">
              企业知识库控制台
            </span>
          )}
        </button>
      </SidebarHeader>

      <SidebarContent>
        <SidebarGroup className={cn(!expanded && 'items-center px-1.5')}>
          <SidebarGroupContent>
            <nav aria-label={isMobile ? '移动端一级菜单' : '一级菜单'}>
              <SidebarMenu className={cn(!expanded && 'items-center')}>
                {NAV_ITEMS.map((item) => {
                  const Icon = item.icon;
                  const active = activeNav === item.key;
                  return (
                    <SidebarMenuItem key={item.key}>
                      <SidebarMenuButton
                        isActive={active}
                        tooltip={item.label}
                        aria-current={active ? 'page' : undefined}
                        aria-label={expanded ? undefined : item.label}
                        onClick={() => handleSelect(item.key)}
                        className={cn(isMobile && 'h-11 rounded-xl px-3')}
                      >
                        <Icon aria-hidden="true" />
                        {expanded && <span>{item.label}</span>}
                      </SidebarMenuButton>
                    </SidebarMenuItem>
                  );
                })}
              </SidebarMenu>
            </nav>
          </SidebarGroupContent>
        </SidebarGroup>
      </SidebarContent>

      <SidebarFooter className={cn('px-2 pb-3', !expanded && 'items-center')}>
        {!isMobile && (
          <SidebarMenuButton
            tooltip={expanded ? '收起侧边栏' : '展开侧边栏'}
            aria-label={expanded ? '收起侧边栏' : '展开侧边栏'}
            onClick={toggleSidebar}
            size="sm"
          >
            {expanded ? (
              <PanelLeftClose aria-hidden="true" />
            ) : (
              <PanelLeftOpen aria-hidden="true" />
            )}
            {expanded && <span>收起侧边栏</span>}
          </SidebarMenuButton>
        )}

        <div
          className={cn(
            'flex items-center gap-2.5 border-t border-sidebar-border pt-2.5',
            expanded ? 'w-full px-1.5' : 'justify-center',
          )}
        >
          <span
            aria-hidden="true"
            className="inline-flex size-7 shrink-0 items-center justify-center rounded-full bg-[var(--nw-primary-subtle)] text-xs font-semibold text-[var(--nw-type-accent)]"
          >
            管
          </span>
          {expanded && (
            <div className="flex min-w-0 flex-col">
              <span className="truncate text-ui font-medium text-foreground">管理员</span>
              <span className="text-[11px] text-muted-foreground">
                {runtimeStatus.mode === 'live'
                  ? runtimeStatus.backendHealthy
                    ? '服务已连接'
                    : '服务连接异常'
                  : '演示模式'}
              </span>
            </div>
          )}
        </div>
      </SidebarFooter>
    </>
  );
}

export function ConsoleLayout({
  activeNav,
  onSelectNav,
  sidebarExpanded,
  onToggleSidebar,
  breadcrumbs,
  headerBadge,
  headerActions,
  tabsBar,
  runtimeStatus,
  children,
}: ConsoleLayoutProps) {
  return (
    <SidebarProvider
      open={sidebarExpanded}
      onOpenChange={(next) => {
        if (next !== sidebarExpanded) onToggleSidebar();
      }}
    >
      <a href="#main-content" className="visually-hidden">
        跳转到主内容区
      </a>

      <Sidebar collapsible="icon" aria-label="主导航侧栏">
        <ConsoleSidebarBody
          activeNav={activeNav}
          onSelectNav={onSelectNav}
          runtimeStatus={runtimeStatus}
        />
      </Sidebar>

      <SidebarInset className="bg-[var(--nw-page-bg)]">
        <header className="z-20 flex min-h-13 shrink-0 items-center justify-between gap-2 border-b border-border bg-card px-3 py-1.5 pt-[env(safe-area-inset-top)] sm:gap-4 sm:px-5">
          <div className="flex min-w-0 flex-1 items-center gap-2 sm:gap-2.5">
            <SidebarTrigger aria-label="打开主导航菜单" className="size-9 md:hidden">
              <Menu className="size-5" />
            </SidebarTrigger>

            <nav
              aria-label="面包屑导航"
              className="flex min-w-0 items-center gap-1 overflow-hidden sm:gap-1.5"
            >
              {breadcrumbs.map((crumb, idx) => {
                const isLast = idx === breadcrumbs.length - 1;
                const hideOnMobile = breadcrumbs.length > 2 && idx === 0;
                return (
                  <span
                    key={`${crumb.label}-${idx}`}
                    className={cn(
                      'flex min-w-0 items-center gap-1 sm:gap-1.5',
                      hideOnMobile && 'hidden sm:flex',
                    )}
                  >
                    {idx > 0 && (
                      <ChevronRight
                        className={cn(
                          'size-3.5 shrink-0 text-[var(--nw-folder)]',
                          breadcrumbs.length > 2 && idx === 1 && 'hidden sm:inline-block',
                        )}
                        aria-hidden="true"
                      />
                    )}
                    {crumb.onClick && !isLast ? (
                      <button
                        type="button"
                        onClick={crumb.onClick}
                        className="max-w-[110px] cursor-pointer truncate text-ui font-medium whitespace-nowrap text-muted-foreground underline-offset-4 transition-colors hover:text-foreground hover:underline sm:max-w-none"
                      >
                        {crumb.label}
                      </button>
                    ) : (
                      <span
                        className={cn(
                          'truncate text-sm whitespace-nowrap',
                          isLast
                            ? 'font-semibold text-foreground'
                            : 'font-medium text-muted-foreground',
                        )}
                      >
                        {crumb.label}
                      </span>
                    )}
                  </span>
                );
              })}
            </nav>

            <span className="inline-flex shrink-0 items-center gap-1.5">{headerBadge}</span>
            {runtimeStatus.mode === 'offline-demo' && (
              <Tooltip>
                <TooltipTrigger
                  render={
                    <span className="hidden shrink-0 sm:inline-flex">
                      <StatusBadge tone="warning">离线演示模式</StatusBadge>
                    </span>
                  }
                />
                <TooltipContent>
                  当前使用本地示例数据，不会修改后端服务；移除 URL 中的 demo=1 参数可切回在线模式
                </TooltipContent>
              </Tooltip>
            )}
          </div>

          {headerActions && (
            <div className="no-scrollbar flex max-w-[58%] shrink-0 items-center gap-1.5 overflow-x-auto sm:max-w-none sm:gap-2">
              {headerActions}
            </div>
          )}
        </header>

        {tabsBar}

        <main
          id="main-content"
          tabIndex={-1}
          className="flex min-h-0 flex-1 flex-col overflow-hidden overscroll-contain outline-none"
        >
          {children}
        </main>
      </SidebarInset>
    </SidebarProvider>
  );
}
