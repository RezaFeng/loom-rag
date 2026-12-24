import { type ReactNode } from 'react';
import { motion } from 'motion/react';
import {
  Activity,
  ChevronRight,
  FolderTree,
  House,
  Network,
  PanelLeftClose,
  PanelLeftOpen,
  Plug,
  Search,
} from 'lucide-react';
import { transition, useShouldReduceMotion, useTempoTransition } from '@animate-ui/react/utils/motion';
import { AppTooltip } from '@/components/ui/controls';
import { AppBadge } from '@/components/ui/badge';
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
  const reduceMotion = useShouldReduceMotion();
  const collapseTransition = useTempoTransition(transition.collapse);
  const labelTransition = useTempoTransition(transition.collapseLabel);

  return (
    <div className="h-screen w-screen overflow-hidden flex bg-page-bg text-nw-ink">
      <a href="#main-content" className="visually-hidden">
        跳转到主内容区
      </a>

      <motion.aside
        aria-label="主导航侧栏"
        initial={false}
        animate={{ width: sidebarExpanded ? 200 : 48 }}
        transition={reduceMotion ? { duration: 0.01 } : collapseTransition}
        className="h-full shrink-0 bg-rail-bg border-r border-nw-line flex flex-col justify-between py-3 z-20 overflow-x-clip"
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
              <motion.span
                initial={false}
                animate={{ opacity: 1 }}
                transition={labelTransition}
                className="text-[14px] font-semibold text-nw-ink whitespace-nowrap truncate"
              >
                企业知识库
              </motion.span>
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
                    <motion.span
                      initial={false}
                      animate={{ opacity: 1 }}
                      transition={labelTransition}
                      className="truncate"
                    >
                      {item.label}
                    </motion.span>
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
      </motion.aside>

      <div className="flex-1 min-w-0 h-full flex flex-col overflow-hidden">
        <header className="h-[52px] shrink-0 bg-canvas border-b border-nw-line px-5 flex items-center justify-between gap-4 z-20">
          <div className="flex items-center gap-2.5 min-w-0">
            <nav aria-label="面包屑导航" className="flex items-center gap-1.5 min-w-0">
              {breadcrumbs.map((crumb, idx) => {
                const isLast = idx === breadcrumbs.length - 1;
                return (
                  <span key={`${crumb.label}-${idx}`} className="flex items-center gap-1.5 min-w-0">
                    {idx > 0 && (
                      <ChevronRight className="w-3.5 h-3.5 text-nw-placeholder shrink-0" strokeWidth={1.75} aria-hidden="true" />
                    )}
                    {crumb.onClick && !isLast ? (
                      <button
                        type="button"
                        onClick={crumb.onClick}
                        className="text-[13px] font-medium text-nw-muted [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-ink whitespace-nowrap truncate"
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
            {headerBadge}
            {runtimeStatus.mode === 'offline-demo' && (
              <AppBadge tone="warning">离线演示模式</AppBadge>
            )}
          </div>

          <div className="flex items-center gap-2 shrink-0">{headerActions}</div>
        </header>

        {tabsBar}

        <main id="main-content" tabIndex={-1} className="flex-1 min-h-0 overflow-hidden flex flex-col outline-none">
          {children}
        </main>
      </div>
    </div>
  );
}
