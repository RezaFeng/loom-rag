import { useState, type ReactNode } from 'react';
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
import { AppTooltip } from '@/components/ui/controls';
import { AppBadge } from '@/components/ui/badge';
import { AppSheet } from '@/components/ui/overlays';
import type { NavSection, RuntimeStatus } from '@/types/console';
import { cn } from '@/lib/utils';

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

export interface AppShellProps {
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

export function AppShell({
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
}: AppShellProps) {
  const [mobileNavOpen, setMobileNavOpen] = useState(false);

  const handleMobileNavSelect = (section: NavSection) => {
    onSelectNav(section);
    setMobileNavOpen(false);
  };

  return (
    <div className="h-dvh w-full overflow-hidden flex bg-page-bg text-nw-ink">
      <a href="#main-content" className="visually-hidden">
        跳转到主内容区
      </a>

      {/* 桌面/平板常驻可折叠左侧主导航 */}
      <aside
        aria-label="主导航侧栏"
        style={{ width: sidebarExpanded ? 200 : 48 }}
        className="hidden md:flex h-full shrink-0 bg-rail-bg border-r border-nw-line flex-col justify-between py-3 z-20 overflow-x-clip transition-[width] duration-200 ease-out"
      >
        <div className={cn('flex flex-col gap-4', sidebarExpanded ? 'px-2.5' : 'items-center')}>
          <div className={cn('flex items-center gap-2.5 h-8', sidebarExpanded ? 'px-1.5' : 'justify-center')}>
            <button
              type="button"
              onClick={() => onSelectNav('home')}
              aria-label="返回企业知识库首页"
              className="w-7 h-7 rounded-[8px] bg-nw-accent text-white inline-flex items-center justify-center shrink-0"
            >
              <svg viewBox="0 0 20 20" className="w-4 h-4" fill="none" aria-hidden="true">
                <rect x="3.5" y="3.5" width="13" height="13" rx="2" stroke="currentColor" strokeWidth="1.75" />
                <path d="M6.5 7.5h7M6.5 10h7M6.5 12.5h4.5" stroke="currentColor" strokeWidth="1.75" strokeLinecap="round" />
              </svg>
            </button>
            {sidebarExpanded && (
              <span className="text-[14px] font-semibold text-nw-ink whitespace-nowrap truncate">
                企业知识库
              </span>
            )}
          </div>

          <nav aria-label="一级菜单" className={cn('flex flex-col gap-1', !sidebarExpanded && 'items-center w-full')}>
            {NAV_ITEMS.map((item) => {
              const Icon = item.icon;
              const active = activeNav === item.key;
              const btn = (
                <button
                  key={item.key}
                  type="button"
                  aria-current={active ? 'page' : undefined}
                  aria-label={sidebarExpanded ? undefined : item.label}
                  onClick={() => onSelectNav(item.key)}
                  className={cn(
                    'flex items-center rounded-[8px] transition-[color,background-color] whitespace-nowrap',
                    sidebarExpanded ? 'w-full h-9 px-2.5 gap-2.5 text-[14px]' : 'w-8 h-8 justify-center',
                    active
                      ? 'bg-nav-active-bg text-nw-accent font-semibold'
                      : 'text-nw-type-muted font-medium [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-muted [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-ink',
                  )}
                >
                  <Icon className="w-4 h-4 shrink-0" strokeWidth={1.75} />
                  {sidebarExpanded && (
                    <span className="truncate">
                      {item.label}
                    </span>
                  )}
                </button>
              );

              if (sidebarExpanded) return btn;
              return (
                <AppTooltip key={item.key} content={item.label}>
                  {btn}
                </AppTooltip>
              );
            })}
          </nav>
        </div>

        <div className={cn('flex flex-col gap-2.5', sidebarExpanded ? 'px-2.5' : 'items-center')}>
          {(() => {
            const toggleBtn = (
              <button
                type="button"
                aria-label={sidebarExpanded ? '收起侧边栏' : '展开侧边栏'}
                onClick={onToggleSidebar}
                className={cn(
                  'flex items-center rounded-[8px] text-nw-type-muted [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-muted [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-ink transition-colors',
                  sidebarExpanded ? 'w-full h-8 px-2.5 gap-2.5 text-[13px]' : 'w-8 h-8 justify-center',
                )}
              >
                {sidebarExpanded ? (
                  <PanelLeftClose className="w-4 h-4 shrink-0" strokeWidth={1.75} />
                ) : (
                  <PanelLeftOpen className="w-4 h-4 shrink-0" strokeWidth={1.75} />
                )}
                {sidebarExpanded && <span className="truncate">收起侧栏</span>}
              </button>
            );
            return sidebarExpanded ? toggleBtn : <AppTooltip content="展开侧边栏">{toggleBtn}</AppTooltip>;
          })()}

          <div className={cn('flex items-center gap-2.5 pt-1 border-t border-nw-line/80', sidebarExpanded ? 'px-1.5' : 'justify-center')}>
            <span
              aria-hidden="true"
              className="w-7 h-7 rounded-full bg-nw-soft text-nw-type-accent text-[12px] font-semibold inline-flex items-center justify-center shrink-0"
            >
              管
            </span>
            {sidebarExpanded && <span className="text-[13px] font-medium text-nw-ink truncate">管理员</span>}
          </div>
        </div>
      </aside>

      {/* 移动端滑出主导航抽屉 */}
      <AppSheet
        open={mobileNavOpen}
        onOpenChange={setMobileNavOpen}
        title="企业知识库"
        side="left"
        width="xs"
        noBodyPadding
      >
        <div className="flex flex-1 flex-col justify-between bg-rail-bg p-3">
          <nav aria-label="移动端一级菜单" className="flex flex-col gap-1">
            {NAV_ITEMS.map((item) => {
              const Icon = item.icon;
              const active = activeNav === item.key;
              return (
                <button
                  key={item.key}
                  type="button"
                  aria-current={active ? 'page' : undefined}
                  onClick={() => handleMobileNavSelect(item.key)}
                  className={cn(
                    'flex w-full h-11 items-center gap-3 rounded-[10px] px-3 text-[14px] transition-[color,background-color]',
                    active
                      ? 'bg-nav-active-bg text-nw-accent font-semibold'
                      : 'text-nw-type-muted font-medium active:bg-surface-muted',
                  )}
                >
                  <Icon className="w-4 h-4 shrink-0" strokeWidth={1.75} />
                  <span className="truncate">{item.label}</span>
                </button>
              );
            })}
          </nav>

          <div className="flex items-center gap-2.5 pt-3 pb-[max(0.25rem,env(safe-area-inset-bottom))] border-t border-nw-line/80 px-2">
            <span
              aria-hidden="true"
              className="w-8 h-8 rounded-full bg-nw-soft text-nw-type-accent text-[12px] font-semibold inline-flex items-center justify-center shrink-0"
            >
              管
            </span>
            <div className="min-w-0 flex flex-col">
              <span className="text-[13px] font-medium text-nw-ink truncate">管理员</span>
              <span className="text-[11px] text-nw-muted">
                {runtimeStatus.mode === 'live' ? '在线服务已连接' : '离线演示模式'}
              </span>
            </div>
          </div>
        </div>
      </AppSheet>

      <div className="flex-1 min-w-0 h-full flex flex-col overflow-hidden">
        <header className="min-h-[52px] shrink-0 bg-canvas border-b border-nw-line px-3 sm:px-5 pt-[env(safe-area-inset-top)] py-1.5 flex items-center justify-between gap-2 sm:gap-4 z-20">
          <div className="flex items-center gap-2 sm:gap-2.5 min-w-0 flex-1">
            <button
              type="button"
              onClick={() => setMobileNavOpen(true)}
              aria-label="打开主导航菜单"
              className="md:hidden inline-flex h-9 w-9 shrink-0 items-center justify-center rounded-[8px] text-nw-type-muted active:bg-surface-muted transition-colors"
            >
              <Menu className="w-5 h-5" strokeWidth={1.8} />
            </button>
            <nav aria-label="面包屑导航" className="flex items-center gap-1 sm:gap-1.5 min-w-0 overflow-hidden">
              {breadcrumbs.map((crumb, idx) => {
                const isLast = idx === breadcrumbs.length - 1;
                const hideOnMobile = breadcrumbs.length > 2 && idx === 0;
                return (
                  <span
                    key={`${crumb.label}-${idx}`}
                    className={cn(
                      'flex items-center gap-1 sm:gap-1.5 min-w-0',
                      hideOnMobile && 'hidden sm:flex',
                    )}
                  >
                    {idx > 0 && (
                      <ChevronRight
                        className={cn(
                          'w-3.5 h-3.5 text-nw-placeholder shrink-0',
                          breadcrumbs.length > 2 && idx === 1 && 'hidden sm:inline-block',
                        )}
                        strokeWidth={1.75}
                        aria-hidden="true"
                      />
                    )}
                    {crumb.onClick && !isLast ? (
                      <button
                        type="button"
                        onClick={crumb.onClick}
                        className="text-[13px] font-medium text-nw-muted [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-ink whitespace-nowrap truncate max-w-[110px] sm:max-w-none"
                      >
                        {crumb.label}
                      </button>
                    ) : (
                      <span
                        className={cn(
                          'text-[14px] whitespace-nowrap truncate',
                          isLast ? 'font-semibold text-nw-ink' : 'font-medium text-nw-muted',
                        )}
                      >
                        {crumb.label}
                      </span>
                    )}
                  </span>
                );
              })}
            </nav>
            <span className="hidden sm:inline-flex items-center gap-1.5 shrink-0">
              {headerBadge}
            </span>
            {runtimeStatus.mode === 'offline-demo' && (
              <AppBadge tone="warning" className="hidden sm:inline-flex shrink-0">离线演示模式</AppBadge>
            )}
          </div>

          {headerActions && (
            <div className="flex items-center gap-1.5 sm:gap-2 shrink-0 max-w-[58%] sm:max-w-none overflow-x-auto no-scrollbar">
              {headerActions}
            </div>
          )}
        </header>

        {tabsBar}

        <main id="main-content" tabIndex={-1} className="flex-1 min-h-0 overflow-hidden flex flex-col outline-none">
          {children}
        </main>
      </div>
    </div>
  );
}
