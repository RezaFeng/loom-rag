import {
  Activity,
  Download,
  GitBranch,
  KeyRound,
  Plus,
  RefreshCw,
  Scale,
  Search,
  ShieldAlert,
  Upload,
} from 'lucide-react';
import { lazy, Suspense, useCallback, useEffect, useRef, useState } from 'react';
import { toast } from 'sonner';
import {
  ApiClientError,
  downloadJsonFile,
  extractErrorTraceId,
  formatApiError,
  kbApi,
  mapDocumentRecord,
  mapKbSummary,
  mapReleaseHistoryRow,
} from '@/api/client';
import { CopyActionButton } from '@/components/CopyActionButton';
import { EmptyState } from '@/components/EmptyState';
import { FormField } from '@/components/FieldLabel';
import { StatusBadge } from '@/components/StatusBadge';
import { Alert, AlertDescription } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Skeleton } from '@/components/ui/skeleton';
import { Switch } from '@/components/ui/switch';
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { ConsoleLayout, type BreadcrumbPart } from '@/layouts/ConsoleLayout';
import { useUiStore } from '@/layouts/uiStore';
import { getIngestStatusDisplay } from '@/lib/status-labels';
import type {
  DirectoryNode,
  DocumentRecord,
  KnowledgeBaseSummary,
  NavSection,
  ReleaseHistoryRow,
  RetrievalResponseView,
  RuntimeStatus,
  TrackedActiveRun,
} from '@/types/console';

const HomePage = lazy(() =>
  import('@/features/home/HomePage').then((m) => ({ default: m.HomePage })),
);
const KnowledgeBasePage = lazy(() =>
  import('@/features/knowledge/KnowledgeBasePage').then((m) => ({ default: m.KnowledgeBasePage })),
);
const DocumentCompareView = lazy(() =>
  import('@/features/knowledge/DocumentCompareView').then((m) => ({
    default: m.DocumentCompareView,
  })),
);
const RetrievalPage = lazy(() =>
  import('@/features/retrieval/RetrievalPage').then((m) => ({ default: m.RetrievalPage })),
);
const OntologyPage = lazy(() =>
  import('@/features/ontology/OntologyPage').then((m) => ({ default: m.OntologyPage })),
);
const IntegrationsPage = lazy(() =>
  import('@/features/integrations/IntegrationsPage').then((m) => ({ default: m.IntegrationsPage })),
);
const MonitorPage = lazy(() =>
  import('@/features/monitor/MonitorPage').then((m) => ({ default: m.MonitorPage })),
);

const ACTIVE_RUNS_STORAGE_KEY = 'loom_rag_active_runs_v1';
const DEMO_MODE_STORAGE_KEY = 'loom_rag_demo_mode';

function isExplicitDemoMode(): boolean {
  if (typeof window === 'undefined') return false;
  try {
    const params = new URLSearchParams(window.location.search);
    if (params.get('demo') === '1' || params.get('demo') === 'true') {
      return true;
    }
    return window.localStorage.getItem(DEMO_MODE_STORAGE_KEY) === '1';
  } catch {
    return false;
  }
}

function loadTrackedActiveRuns(): TrackedActiveRun[] {
  try {
    const raw = window.localStorage.getItem(ACTIVE_RUNS_STORAGE_KEY);
    if (!raw) return [];
    const parsed = JSON.parse(raw);
    if (!Array.isArray(parsed)) return [];
    return parsed.filter(
      (item): item is TrackedActiveRun =>
        Boolean(item) &&
        typeof item === 'object' &&
        typeof item.kbId === 'string' &&
        typeof item.docUid === 'string' &&
        typeof item.runUid === 'string' &&
        typeof item.title === 'string',
    );
  } catch {
    return [];
  }
}

function saveTrackedActiveRuns(runs: TrackedActiveRun[]): void {
  try {
    if (runs.length === 0) {
      window.localStorage.removeItem(ACTIVE_RUNS_STORAGE_KEY);
    } else {
      window.localStorage.setItem(ACTIVE_RUNS_STORAGE_KEY, JSON.stringify(runs));
    }
  } catch {
    // ignore storage errors in restricted contexts
  }
}

const PAGE_TITLES: Record<NavSection, string> = {
  home: '首页 | 企业知识库服务控制台',
  kb: '知识库 | 企业知识库服务控制台',
  retrieval: '检索测试 | 企业知识库服务控制台',
  ontology: '本体知识 | 企业知识库服务控制台',
  integrations: '开放接入 | 企业知识库服务控制台',
  monitor: '系统监控 | 企业知识库服务控制台',
};

const VALID_NAV_SECTIONS: NavSection[] = [
  'home',
  'kb',
  'retrieval',
  'ontology',
  'integrations',
  'monitor',
];

const KB_TEMPLATE_OPTIONS = [
  '制度标准解析模板',
  '技术规范解析模板',
  '表格台账解析模板',
  '通用问答解析模板',
];

const KB_MODEL_OPTIONS = ['中文通用向量模型 v1', '多语言语义向量模型 v1'];

function readNavFromPath(): NavSection {
  if (typeof window === 'undefined') return 'home';
  const stripped = window.location.pathname.replace(/^\/console\/?/, '').split('/')[0];
  if (VALID_NAV_SECTIONS.includes(stripped as NavSection)) return stripped as NavSection;
  return 'home';
}

function insertDirectoryNode(
  nodes: DirectoryNode[],
  parentId: string,
  created: DirectoryNode,
): [DirectoryNode[], boolean] {
  let inserted = false;
  const next = nodes.map((node) => {
    if (node.id === parentId) {
      inserted = true;
      return { ...node, children: [...(node.children ?? []), created] };
    }
    if (node.children && node.children.length > 0) {
      const [sub, found] = insertDirectoryNode(node.children, parentId, created);
      if (found) {
        inserted = true;
        return { ...node, children: sub };
      }
    }
    return node;
  });
  return [next, inserted];
}

function removeDirectoryById(
  nodes: DirectoryNode[],
  id: string,
): [DirectoryNode[], DirectoryNode | null] {
  let removed: DirectoryNode | null = null;
  const next: DirectoryNode[] = [];
  for (const node of nodes) {
    if (node.id === id) {
      removed = node;
      continue;
    }
    if (node.children && node.children.length > 0) {
      const [sub, found] = removeDirectoryById(node.children, id);
      if (found) removed = found;
      next.push({ ...node, children: sub });
    } else {
      next.push(node);
    }
  }
  return [next, removed];
}

function HeaderTabsBar({
  value,
  onValueChange,
  items,
}: {
  value: string;
  onValueChange: (next: string) => void;
  items: Array<{ value: string; label: string }>;
}) {
  return (
    <Tabs
      value={value}
      onValueChange={(next) => {
        if (typeof next === 'string') onValueChange(next);
      }}
      className="gap-0"
    >
      <TabsList
        variant="line"
        className="no-scrollbar h-[42px] overflow-x-auto bg-card px-4 sm:px-5"
      >
        {items.map((item) => (
          <TabsTrigger key={item.value} value={item.value} className="h-full pt-0 pb-0">
            {item.label}
          </TabsTrigger>
        ))}
      </TabsList>
    </Tabs>
  );
}

export function ConsoleApp() {
  const sidebarExpanded = useUiStore((s) => s.sidebarOpen);
  const toggleSidebar = useUiStore((s) => s.toggleSidebar);
  const [explicitDemo] = useState<boolean>(() => isExplicitDemoMode());
  const [activeNav, setActiveNav] = useState<NavSection>(() => readNavFromPath());

  const [kbs, setKbs] = useState<KnowledgeBaseSummary[]>([]);
  const [activeKbId, setActiveKbId] = useState<string>('');
  const [directories, setDirectories] = useState<DirectoryNode[]>([]);
  const [documents, setDocuments] = useState<DocumentRecord[]>([]);
  const [recentDocuments, setRecentDocuments] = useState<DocumentRecord[]>([]);
  const [releaseHistory, setReleaseHistory] = useState<ReleaseHistoryRow[]>([]);
  const [onlineEngineText, setOnlineEngineText] = useState<string>(() =>
    explicitDemo ? '4/4 在线' : '检测中',
  );
  const [liveError, setLiveError] = useState<{ message: string; traceId?: string } | null>(null);
  const [ontologyRefreshTick, setOntologyRefreshTick] = useState(0);

  const [kbTab, setKbTab] = useState<'docs' | 'config'>('docs');
  const [viewingDoc, setViewingDoc] = useState<DocumentRecord | null>(null);
  const [ontologyTab, setOntologyTab] = useState<'graph' | 'rules' | 'lexicon' | 'versions'>(
    'graph',
  );
  const [integrationsTab, setIntegrationsTab] = useState<'mcp' | 'rest' | 'events'>('mcp');
  const [monitorTab, setMonitorTab] = useState<'engines' | 'queues' | 'components'>('engines');

  const [createKbOpen, setCreateKbOpen] = useState(false);
  const [newKbName, setNewKbName] = useState('');
  const [newKbTemplate, setNewKbTemplate] = useState(KB_TEMPLATE_OPTIONS[0]);
  const [newKbModel, setNewKbModel] = useState(KB_MODEL_OPTIONS[0]);
  const [newKbOntology, setNewKbOntology] = useState(true);
  const [newKbNameError, setNewKbNameError] = useState('');
  const [creatingKb, setCreatingKb] = useState(false);
  const [initialLoading, setInitialLoading] = useState<boolean>(() => !explicitDemo);
  const [uploadOpen, setUploadOpen] = useState(false);
  const [compareOpen, setCompareOpen] = useState(false);
  const [createRelationOpen, setCreateRelationOpen] = useState(false);
  const [registerSupersedeOpen, setRegisterSupersedeOpen] = useState(false);
  const [keysOpen, setKeysOpen] = useState(false);
  const [degradeOpen, setDegradeOpen] = useState(false);
  const [probeTick, setProbeTick] = useState(0);
  const [latestRetrieval, setLatestRetrieval] = useState<RetrievalResponseView | null>(null);

  const [runtimeStatus, setRuntimeStatus] = useState<RuntimeStatus>(() => ({
    mode: explicitDemo ? 'offline-demo' : 'live',
    backendHealthy: false,
    lastCheckedAt: new Date().toISOString(),
  }));

  const isLiveMode = runtimeStatus.mode === 'live';

  useEffect(() => {
    const onPopState = () => {
      setViewingDoc(null);
      setActiveNav(readNavFromPath());
    };
    window.addEventListener('popstate', onPopState);
    return () => window.removeEventListener('popstate', onPopState);
  }, []);

  useEffect(() => {
    document.title = viewingDoc
      ? `${viewingDoc.title} | 企业知识库服务控制台`
      : PAGE_TITLES[activeNav];
  }, [activeNav, viewingDoc]);

  const loadLiveGlobalData = useCallback(async (preferredKbId?: string) => {
    const [kbsRes, recentRes, monRes] = await Promise.allSettled([
      kbApi.listKbs(),
      kbApi.listDocuments(preferredKbId || 'default-kb', { allKbs: true, page: 1, size: 30 }),
      kbApi.getMonitorOverview(),
    ]);
    let resolvedKbId = preferredKbId;
    let firstError: unknown = null;
    if (kbsRes.status === 'fulfilled') {
      const mappedKbs = kbsRes.value.map(mapKbSummary);
      setKbs(mappedKbs);
      if (mappedKbs.length > 0) {
        const currentExists = resolvedKbId && mappedKbs.some((k) => k.kbId === resolvedKbId);
        if (!currentExists) {
          resolvedKbId = mappedKbs.find((k) => k.docCount > 0)?.kbId ?? mappedKbs[0].kbId;
        }
        setActiveKbId(resolvedKbId!);
      }
    } else {
      firstError = kbsRes.reason;
      setKbs([]);
    }
    if (recentRes.status === 'fulfilled') {
      setRecentDocuments(recentRes.value.records.map(mapDocumentRecord));
    } else {
      firstError = firstError ?? recentRes.reason;
      setRecentDocuments([]);
    }
    if (monRes.status === 'fulfilled') {
      setOnlineEngineText(
        `${monRes.value.online_engine_count}/${monRes.value.total_engine_count} 在线`,
      );
    } else {
      setOnlineEngineText('不可用');
    }
    if (firstError) {
      setLiveError({
        message: formatApiError(firstError, '加载知识库数据失败'),
        traceId: extractErrorTraceId(firstError),
      });
    } else {
      setLiveError(null);
    }
  }, []);

  const loadLiveKbData = useCallback(async (targetKbId: string) => {
    const [docsRes, dirsRes, relRes] = await Promise.allSettled([
      kbApi.listDocuments(targetKbId, { page: 1, size: 100 }),
      kbApi.getKbDirectories(targetKbId),
      kbApi.listKbReleases(targetKbId),
    ]);
    if (docsRes.status === 'fulfilled') {
      const mappedDocs = docsRes.value.records.map(mapDocumentRecord);
      setDocuments(mappedDocs);
      setViewingDoc((prev) => {
        if (!prev) return prev;
        const fresh = mappedDocs.find((d) => d.docUid === prev.docUid);
        return fresh ?? prev;
      });
      setLiveError(null);
    } else {
      setDocuments([]);
      setLiveError({
        message: formatApiError(docsRes.reason, '加载文档列表失败'),
        traceId: extractErrorTraceId(docsRes.reason),
      });
    }
    if (dirsRes.status === 'fulfilled') {
      setDirectories(Array.isArray(dirsRes.value) ? dirsRes.value : []);
    } else {
      setDirectories([]);
    }
    if (relRes.status === 'fulfilled') {
      setReleaseHistory(relRes.value.items.map(mapReleaseHistoryRow));
    } else {
      setReleaseHistory([]);
    }
  }, []);

  useEffect(() => {
    if (!explicitDemo) return;
    let active = true;
    import('@/data/demo-data').then((demo) => {
      if (!active) return;
      setKbs(demo.INITIAL_KBS);
      setActiveKbId(demo.INITIAL_KBS[0]?.kbId ?? 'default-kb');
      setDirectories(demo.INITIAL_DIRECTORIES);
      setDocuments(demo.INITIAL_DOCUMENTS);
      setRecentDocuments(demo.INITIAL_DOCUMENTS);
      setReleaseHistory(demo.INITIAL_RELEASE_HISTORY);
    });
    return () => {
      active = false;
    };
  }, [explicitDemo]);

  useEffect(() => {
    if (explicitDemo) return;
    let active = true;
    void Promise.allSettled([
      kbApi.checkHealth(),
      kbApi.listKbs(),
      kbApi.listDocuments('default-kb', { allKbs: true, page: 1, size: 30 }),
      kbApi.getMonitorOverview(),
    ]).then(([healthRes, kbsRes, recentRes, monRes]) => {
      if (!active) return;
      let firstError: unknown = null;
      if (kbsRes.status === 'fulfilled') {
        const mappedKbs = kbsRes.value.map(mapKbSummary);
        setKbs(mappedKbs);
        if (mappedKbs.length > 0) {
          const resolvedKbId = mappedKbs.find((k) => k.docCount > 0)?.kbId ?? mappedKbs[0].kbId;
          setActiveKbId(resolvedKbId);
        }
      } else {
        firstError = kbsRes.reason;
        setKbs([]);
      }
      if (recentRes.status === 'fulfilled') {
        setRecentDocuments(recentRes.value.records.map(mapDocumentRecord));
      } else {
        firstError = firstError ?? recentRes.reason;
        setRecentDocuments([]);
      }
      if (monRes.status === 'fulfilled') {
        setOnlineEngineText(
          `${monRes.value.online_engine_count}/${monRes.value.total_engine_count} 在线`,
        );
      } else {
        setOnlineEngineText('不可用');
      }

      if (healthRes.status === 'fulfilled') {
        setRuntimeStatus({
          mode: 'live',
          backendHealthy: healthRes.value.status !== 'unavailable',
          lastCheckedAt: new Date().toISOString(),
        });
        if (firstError) {
          setLiveError({
            message: formatApiError(firstError, '加载知识库数据失败'),
            traceId: extractErrorTraceId(firstError),
          });
        } else {
          setLiveError(null);
        }
      } else {
        setRuntimeStatus({
          mode: 'live',
          backendHealthy: false,
          lastCheckedAt: new Date().toISOString(),
        });
        setOnlineEngineText('依赖异常');
        setLiveError({
          message: formatApiError(
            healthRes.reason,
            '核心服务或元数据库不可用，请检查后端依赖后重试',
          ),
          traceId: extractErrorTraceId(healthRes.reason),
        });
      }
      setInitialLoading(false);
    });
    return () => {
      active = false;
    };
  }, [explicitDemo, probeTick]);

  useEffect(() => {
    if (!isLiveMode || !activeKbId) return;
    let active = true;
    Promise.allSettled([
      kbApi.listDocuments(activeKbId, { page: 1, size: 100 }),
      kbApi.getKbDirectories(activeKbId),
      kbApi.listKbReleases(activeKbId),
    ]).then(([docsRes, dirsRes, relRes]) => {
      if (!active) return;
      if (docsRes.status === 'fulfilled') {
        setDocuments(docsRes.value.records.map(mapDocumentRecord));
      } else {
        setDocuments([]);
      }
      if (dirsRes.status === 'fulfilled') {
        setDirectories(Array.isArray(dirsRes.value) ? dirsRes.value : []);
      } else {
        setDirectories([]);
      }
      if (relRes.status === 'fulfilled') {
        setReleaseHistory(relRes.value.items.map(mapReleaseHistoryRow));
      } else {
        setReleaseHistory([]);
      }
    });
    return () => {
      active = false;
    };
  }, [isLiveMode, activeKbId]);

  const [trackedActiveRuns, setTrackedActiveRuns] = useState<TrackedActiveRun[]>(() =>
    loadTrackedActiveRuns(),
  );

  const removeTrackedRun = useCallback((runUid: string) => {
    setTrackedActiveRuns((prev) => {
      const next = prev.filter((r) => r.runUid !== runUid);
      if (next.length !== prev.length) saveTrackedActiveRuns(next);
      return next;
    });
  }, []);

  const hasPendingIngest =
    isLiveMode &&
    (trackedActiveRuns.length > 0 ||
      documents.some((d) => d.ingestStatus === 'QUEUED' || d.ingestStatus === 'PROCESSING') ||
      recentDocuments.some((d) => d.ingestStatus === 'QUEUED' || d.ingestStatus === 'PROCESSING') ||
      (viewingDoc !== null &&
        (viewingDoc.ingestStatus === 'QUEUED' || viewingDoc.ingestStatus === 'PROCESSING')));

  const pendingDocsRef = useRef<DocumentRecord[]>([]);
  useEffect(() => {
    const map = new Map<string, DocumentRecord>();
    for (const d of [...documents, ...recentDocuments, ...(viewingDoc ? [viewingDoc] : [])]) {
      if (d.ingestStatus === 'QUEUED' || d.ingestStatus === 'PROCESSING') {
        map.set(d.docUid, d);
      }
    }
    for (const tracked of trackedActiveRuns) {
      if (!map.has(tracked.docUid)) {
        map.set(tracked.docUid, {
          docUid: tracked.docUid,
          kbId: tracked.kbId,
          directoryId: '',
          title: tracked.title,
          stdCode: '',
          fileExt: 'pdf',
          pageCount: 1,
          version: 'v1',
          lifecycleStatus: 'DRAFT',
          ingestStatus: 'QUEUED',
          ingestProgress: 10,
          currentStage: 'queued',
          chunkCount: 0,
          tableCount: 0,
          updatedAt: tracked.updatedAt,
          tags: [],
          runUid: tracked.runUid,
          mimeType: 'application/octet-stream',
        });
      }
    }
    pendingDocsRef.current = Array.from(map.values());
  }, [documents, recentDocuments, viewingDoc, trackedActiveRuns]);

  const notifiedTerminalRunsRef = useRef<Set<string>>(new Set());

  useEffect(() => {
    if (!hasPendingIngest || !activeKbId) return;
    let active = true;
    let polling = false;
    let offset = 0;

    const pollActiveRuns = async () => {
      const targets = pendingDocsRef.current.filter((d) => Boolean(d.runUid));
      offset = offset < targets.length ? offset : 0;
      const runTargets = targets.slice(offset, offset + 8);
      offset += runTargets.length;
      let hasTerminalTransition = false;

      if (runTargets.length > 0) {
        const runResults = await Promise.allSettled(
          runTargets.map(async (doc) => ({
            doc,
            run: await kbApi.getRun(doc.kbId || activeKbId, doc.runUid!),
          })),
        );
        if (!active) return;

        const updatesByDocUid = new Map<
          string,
          {
            ingestStatus?: DocumentRecord['ingestStatus'];
            ingestProgress: number;
            runStatus: string;
            currentStage: string;
            errorCode?: string;
            errorDetail?: string;
            warningsCount: number;
            retryable: boolean;
          }
        >();

        for (let idx = 0; idx < runResults.length; idx += 1) {
          const res = runResults[idx];
          if (res.status !== 'fulfilled') {
            if (
              res.reason instanceof ApiClientError &&
              (res.reason.status === 404 || res.reason.status === 403)
            ) {
              const staleRunUid = runTargets[idx]?.runUid;
              if (staleRunUid) removeTrackedRun(staleRunUid);
            }
            continue;
          }
          const { doc, run } = res.value;
          const isDegradedOutcome =
            run.run_status === 'SUCCEEDED' &&
            (run.outcome === 'PARTIAL' || run.outcome === 'DEGRADED');
          const nextIngestStatus = (run.ingest_status ||
            (isDegradedOutcome
              ? 'COMPLETED_WITH_DEGRADATION'
              : run.run_status === 'SUCCEEDED'
                ? 'COMPLETED'
                : run.run_status === 'FAILED' ||
                    run.run_status === 'CANCELLED' ||
                    run.run_status === 'SUPERSEDED'
                  ? 'FAILED'
                  : run.run_status === 'POISONED'
                    ? 'POISONED'
                    : run.run_status === 'RUNNING'
                      ? 'PROCESSING'
                      : 'QUEUED')) as DocumentRecord['ingestStatus'];

          updatesByDocUid.set(doc.docUid, {
            ingestStatus: nextIngestStatus,
            ingestProgress: run.progress_pct,
            runStatus: run.run_status,
            currentStage: run.current_stage,
            errorCode: run.error_code ?? undefined,
            errorDetail: run.error_detail ?? undefined,
            warningsCount: Array.isArray(run.warnings) ? run.warnings.length : 0,
            retryable: Boolean(run.retryable),
          });

          const isTerminal =
            run.run_status === 'SUCCEEDED' ||
            run.run_status === 'FAILED' ||
            run.run_status === 'CANCELLED' ||
            run.run_status === 'POISONED' ||
            run.run_status === 'SUPERSEDED';

          if (isTerminal) {
            hasTerminalTransition = true;
            removeTrackedRun(run.run_uid);
            if (!notifiedTerminalRunsRef.current.has(run.run_uid)) {
              notifiedTerminalRunsRef.current.add(run.run_uid);
              if (isDegradedOutcome) {
                toast.warning(
                  `「${doc.title}」已完成解析（含 ${Array.isArray(run.warnings) ? run.warnings.length : 0} 项降级告警）`,
                );
              } else if (run.run_status === 'SUCCEEDED') {
                toast.success(`「${doc.title}」后台解析与索引构建已完成`);
              } else if (run.run_status === 'CANCELLED') {
                toast.warning(`「${doc.title}」入库解析任务已中止`);
              } else {
                toast.error(
                  `「${doc.title}」解析失败：${run.error_detail || run.error_code || '流水线执行异常'}`,
                );
              }
            }
          }
        }

        if (updatesByDocUid.size > 0) {
          const applyPatch = (list: DocumentRecord[]) =>
            list.map((d) => {
              const patch = updatesByDocUid.get(d.docUid);
              return patch ? { ...d, ...patch } : d;
            });
          setDocuments(applyPatch);
          setRecentDocuments(applyPatch);
          setViewingDoc((prev) => {
            if (!prev) return prev;
            const patch = updatesByDocUid.get(prev.docUid);
            return patch ? { ...prev, ...patch } : prev;
          });
        }
      }

      if (hasTerminalTransition) {
        await Promise.allSettled([loadLiveKbData(activeKbId), loadLiveGlobalData(activeKbId)]);
      }
    };

    const poll = () => {
      if (polling) return;
      polling = true;
      void pollActiveRuns().finally(() => {
        polling = false;
      });
    };
    poll();
    const timer = window.setInterval(poll, 2500);
    return () => {
      active = false;
      window.clearInterval(timer);
    };
  }, [hasPendingIngest, activeKbId, loadLiveKbData, loadLiveGlobalData, removeTrackedRun]);

  const activeKb = kbs.find((k) => k.kbId === activeKbId) ?? kbs[0];

  const handleSelectNav = (section: NavSection) => {
    setViewingDoc(null);
    setActiveNav(section);
    if (typeof window !== 'undefined' && window.location.pathname.startsWith('/console')) {
      const targetPath = section === 'home' ? '/console' : `/console/${section}`;
      if (window.location.pathname !== targetPath) {
        window.history.pushState(null, '', targetPath);
      }
    }
  };

  const handleCreateKb = async (payload: {
    name: string;
    templateName: string;
    embeddingModel: string;
    ontologyEnabled: boolean;
  }): Promise<boolean> => {
    if (isLiveMode) {
      try {
        const created = await kbApi.createKb({
          name: payload.name,
          template_name: payload.templateName,
          embedding_model: payload.embeddingModel,
          ontology_enabled: payload.ontologyEnabled,
        });
        const mapped = mapKbSummary(created);
        setKbs((prev) => [mapped, ...prev]);
        setActiveKbId(mapped.kbId);
        toast.success(`已创建知识库「${mapped.name}」`);
        void loadLiveGlobalData(mapped.kbId);
        return true;
      } catch (err) {
        toast.error(`创建知识库失败：${err instanceof Error ? err.message : '请求异常'}`);
        return false;
      }
    }
    const newKb: KnowledgeBaseSummary = {
      kbId: `kb-${Date.now()}`,
      name: payload.name,
      templateName: payload.templateName,
      embeddingModel: payload.embeddingModel,
      docCount: 0,
      configVersion: '配置 v1',
      ontologyEnabled: payload.ontologyEnabled,
      status: 'normal',
      updatedAt: new Date().toISOString(),
      storageLabel: '存储 0 MB',
      indexVersion: '第 1 版',
      defaultProfile: '混合检索',
      effectivePolicy: '仅查现行，自动拦截旧版',
    };
    setKbs((prev) => [newKb, ...prev]);
    setActiveKbId(newKb.kbId);
    toast.success(`已创建知识库「${newKb.name}」`);
    return true;
  };

  const resetCreateKbForm = () => {
    setNewKbName('');
    setNewKbTemplate(KB_TEMPLATE_OPTIONS[0]);
    setNewKbModel(KB_MODEL_OPTIONS[0]);
    setNewKbOntology(true);
    setNewKbNameError('');
  };

  const submitCreateKbDialog = async () => {
    const trimmed = newKbName.trim();
    if (!trimmed) {
      setNewKbNameError('请输入知识库名称');
      return;
    }
    setCreatingKb(true);
    const ok = await handleCreateKb({
      name: trimmed,
      templateName: newKbTemplate,
      embeddingModel: newKbModel,
      ontologyEnabled: newKbOntology,
    });
    setCreatingKb(false);
    if (ok) {
      resetCreateKbForm();
      setCreateKbOpen(false);
    }
  };

  const handleSaveDirectory = async (dir: {
    id?: string;
    parentId: string | null;
    name: string;
    defaultTags: string[];
  }): Promise<boolean> => {
    const snapshot = directories;
    let nextList: DirectoryNode[];
    if (dir.id) {
      const [withoutTarget, removed] = removeDirectoryById(snapshot, dir.id);
      if (!removed) return false;
      const updated: DirectoryNode = {
        ...removed,
        parentId: dir.parentId,
        name: dir.name,
        defaultTags: dir.defaultTags,
      };
      if (!dir.parentId) {
        nextList = [...withoutTarget, updated];
      } else {
        const [next, inserted] = insertDirectoryNode(withoutTarget, dir.parentId, updated);
        nextList = inserted ? next : [...withoutTarget, updated];
      }
    } else {
      const created: DirectoryNode = {
        id: `dir-${Date.now()}`,
        kbId: activeKbId,
        parentId: dir.parentId,
        name: dir.name,
        defaultTags: dir.defaultTags,
        children: [],
      };
      if (!dir.parentId) {
        nextList = [...snapshot, created];
      } else {
        const [next, inserted] = insertDirectoryNode(snapshot, dir.parentId, created);
        nextList = inserted ? next : [...snapshot, created];
      }
    }

    setDirectories(nextList);
    if (isLiveMode) {
      const kbScopedDirs = nextList.filter((d) => d.kbId === activeKbId);
      try {
        await kbApi.saveKbDirectories(activeKbId, kbScopedDirs);
      } catch (err) {
        setDirectories(snapshot);
        toast.error(`目录保存失败：${err instanceof Error ? err.message : '请求异常'}`);
        return false;
      }
    }
    toast.success(dir.id ? '目录已更新' : '目录已创建');
    return true;
  };

  const handleDeleteDirectory = async (dirId: string): Promise<boolean> => {
    const snapshot = directories;
    const [nextList, removed] = removeDirectoryById(snapshot, dirId);
    if (!removed) return false;
    setDirectories(nextList);
    if (isLiveMode) {
      const kbScopedDirs = nextList.filter((d) => d.kbId === activeKbId);
      try {
        await kbApi.saveKbDirectories(activeKbId, kbScopedDirs);
      } catch (err) {
        setDirectories(snapshot);
        toast.error(`删除目录失败：${err instanceof Error ? err.message : '请求异常'}`);
        return false;
      }
    }
    toast.success('目录已删除');
    return true;
  };

  const handleCancelRun = async (docUid: string, runUid: string) => {
    try {
      await kbApi.cancelRun(activeKbId, runUid);
    } catch (err) {
      if (isLiveMode) {
        toast.error(`中止失败：${err instanceof Error ? err.message : '请求异常'}`);
        return;
      }
    }
    removeTrackedRun(runUid);
    setDocuments((prev) =>
      prev.map((d) =>
        d.docUid === docUid
          ? { ...d, ingestStatus: 'FAILED', runStatus: 'CANCELLED', currentStage: 'cancelled' }
          : d,
      ),
    );
    toast.warning('已请求中止该文档解析任务');
  };

  const handleReparseDocument = async (docUid: string) => {
    if (isLiveMode) {
      try {
        const res = await kbApi.reparseDocument(activeKbId, docUid, 0);
        const isPending = res.ingest_status === 'QUEUED' || res.ingest_status === 'PROCESSING';
        if (isPending && res.run_uid) {
          const targetDoc = documents.find((d) => d.docUid === docUid);
          setTrackedActiveRuns((prev) => {
            const entry: TrackedActiveRun = {
              kbId: activeKbId,
              docUid: res.doc_uid,
              runUid: res.run_uid,
              title: targetDoc?.title || docUid,
              updatedAt: new Date().toISOString(),
            };
            const next = [entry, ...prev.filter((r) => r.runUid !== entry.runUid)];
            saveTrackedActiveRuns(next);
            return next;
          });
          setDocuments((prev) =>
            prev.map((d) =>
              d.docUid === docUid
                ? {
                    ...d,
                    ingestStatus: 'QUEUED',
                    runStatus: 'QUEUED',
                    currentStage: 'queued',
                    ingestProgress: 10,
                    runUid: res.run_uid,
                  }
                : d,
            ),
          );
          toast.info('已提交重新解析任务，后台队列处理中');
        } else {
          toast.success('文档重新解析完成并已切换生效版本');
        }
        await loadLiveKbData(activeKbId);
        await loadLiveGlobalData(activeKbId);
      } catch (err) {
        toast.error(`重新解析失败：${err instanceof Error ? err.message : '请求异常'}`);
      }
      return;
    }
    setDocuments((prev) =>
      prev.map((d) =>
        d.docUid === docUid
          ? {
              ...d,
              ingestStatus: 'PROCESSING',
              ingestProgress: 35,
              updatedAt: new Date().toISOString(),
            }
          : d,
      ),
    );
    toast.info('离线演示：已模拟加入重新解析队列');
  };

  const handleDeleteDocument = async (docUid: string) => {
    if (isLiveMode) {
      try {
        await kbApi.deleteDocument(activeKbId, docUid);
        setDocuments((prev) => prev.filter((d) => d.docUid !== docUid));
        setRecentDocuments((prev) => prev.filter((d) => d.docUid !== docUid));
        if (viewingDoc?.docUid === docUid) setViewingDoc(null);
        toast.success('文档已删除并清理索引');
        void loadLiveGlobalData(activeKbId);
      } catch (err) {
        toast.error(`删除文档失败：${err instanceof Error ? err.message : '请求异常'}`);
      }
      return;
    }
    setDocuments((prev) => prev.filter((d) => d.docUid !== docUid));
    toast.info('离线演示：已移除文档');
  };

  const handleUpdateDocumentTags = async (docUid: string, tags: string[]): Promise<boolean> => {
    if (isLiveMode) {
      try {
        await kbApi.updateDocumentMetadata(activeKbId, docUid, { tags });
        setDocuments((prev) => prev.map((d) => (d.docUid === docUid ? { ...d, tags } : d)));
        toast.success('文档标签已保存');
        return true;
      } catch (err) {
        toast.error(`标签更新失败：${err instanceof Error ? err.message : '请求异常'}`);
        return false;
      }
    }
    setDocuments((prev) => prev.map((d) => (d.docUid === docUid ? { ...d, tags } : d)));
    toast.success('文档标签已保存');
    return true;
  };

  const handlePublishRelease = (summary: string) => {
    if (isLiveMode) {
      void loadLiveKbData(activeKbId);
      void loadLiveGlobalData(activeKbId);
      return;
    }
    const nextCode = `v${releaseHistory.length + 1}`;
    setReleaseHistory((prev) => [
      {
        releaseCode: nextCode,
        indexVersion: activeKb.indexVersion,
        summary,
        status: 'active',
        publishedAt: new Date().toISOString().slice(0, 16).replace('T', ' '),
      },
      ...prev.map((r) => (r.status === 'active' ? { ...r, status: 'rollbackable' as const } : r)),
    ]);
    setKbs((prev) =>
      prev.map((k) => (k.kbId === activeKbId ? { ...k, configVersion: `配置 ${nextCode}` } : k)),
    );
  };

  const handleRollbackRelease = async (releaseCode: string) => {
    if (isLiveMode) {
      try {
        await kbApi.activateKbRelease(activeKbId, releaseCode);
        toast.success(`已原子切换生效配置至 ${releaseCode}`);
        await loadLiveKbData(activeKbId);
        await loadLiveGlobalData(activeKbId);
      } catch (err) {
        toast.error(`配置切换失败：${err instanceof Error ? err.message : '请求异常'}`);
      }
      return;
    }
    setReleaseHistory((prev) =>
      prev.map((r) => ({
        ...r,
        status: r.releaseCode === releaseCode ? 'active' : 'rollbackable',
      })),
    );
    toast.info(`离线演示：已切换至 ${releaseCode}`);
  };

  const handleExtractOntologyRules = async () => {
    if (isLiveMode) {
      try {
        const res = await kbApi.extractOntologyRules(activeKbId, 20);
        setOntologyRefreshTick((t) => t + 1);
        toast.success(
          `已扫描 ${res.scanned_chunks} 条切片，抽取 ${res.created_assertions} 条待审核规则`,
        );
      } catch (err) {
        toast.error(`抽取规则失败：${err instanceof Error ? err.message : '请求异常'}`);
      }
      return;
    }
    toast.info('请在新建本体关系抽屉中录入或核对提取规则');
  };

  const openDocumentPreviewById = async (docUid: string) => {
    const localMatch = documents.find((d) => d.docUid === docUid);
    if (localMatch) {
      handleSelectNav('kb');
      setActiveKbId(localMatch.kbId);
      setViewingDoc(localMatch);
      return;
    }
    if (isLiveMode) {
      try {
        const detail = await kbApi.getDocument(activeKbId, docUid);
        const mapped: DocumentRecord = {
          docUid: String(detail.doc_uid ?? docUid),
          kbId: String(detail.kb_id ?? activeKbId),
          directoryId: '',
          title: String(detail.title ?? docUid),
          stdCode: String(detail.std_series_key ?? 'DOC'),
          fileExt: String(detail.mime_type ?? '').includes('ofd')
            ? 'ofd'
            : String(detail.mime_type ?? '').includes('sheet')
              ? 'xlsx'
              : 'pdf',
          pageCount: 1,
          version: `v${Number(detail.active_version ?? detail.latest_version ?? 1)}`,
          lifecycleStatus: String(
            detail.lifecycle_status ?? 'ACTIVE',
          ) as DocumentRecord['lifecycleStatus'],
          ingestStatus: String(
            detail.ingest_status ?? 'COMPLETED',
          ) as DocumentRecord['ingestStatus'],
          chunkCount: 0,
          tableCount: 0,
          updatedAt: new Date().toISOString(),
          tags: [],
          mimeType: String(detail.mime_type ?? 'application/pdf'),
        };
        handleSelectNav('kb');
        setViewingDoc(mapped);
      } catch (err) {
        toast.error(`无法打开原文：${err instanceof Error ? err.message : '文档不存在'}`);
      }
      return;
    }
    toast.warning('未在当前离线演示列表中找到目标文档');
  };

  let breadcrumbs: BreadcrumbPart[] = [];
  let headerBadge = undefined;
  let headerActions = undefined;
  let tabsBar = undefined;

  if (activeNav === 'home') {
    breadcrumbs = [{ label: '首页' }];
    headerActions = (
      <>
        <Button variant="outline" size="sm" onClick={() => handleSelectNav('retrieval')}>
          <Search className="size-3.5" />
          检索测试
        </Button>
        <Button size="sm" onClick={() => setCreateKbOpen(true)}>
          <Plus className="size-3.5" />
          新建知识库
        </Button>
      </>
    );
  } else if (activeNav === 'kb' && viewingDoc) {
    breadcrumbs = [
      { label: '知识库', onClick: () => setViewingDoc(null) },
      { label: activeKb?.name ?? activeKbId, onClick: () => setViewingDoc(null) },
      { label: viewingDoc.title },
    ];
    headerBadge =
      viewingDoc.lifecycleStatus === 'ABOLISHED' ? (
        <StatusBadge tone="neutral">已废止</StatusBadge>
      ) : viewingDoc.ingestStatus === 'PROCESSING' ? (
        <StatusBadge tone="warning">解析中 {viewingDoc.ingestProgress ?? 45}%</StatusBadge>
      ) : (
        (() => {
          const disp = getIngestStatusDisplay(viewingDoc.ingestStatus);
          return <StatusBadge tone={disp.tone}>{disp.label}</StatusBadge>;
        })()
      );
    headerActions = (
      <>
        <Button
          variant="outline"
          size="sm"
          onClick={() => {
            setViewingDoc(null);
            handleSelectNav('ontology');
            setOntologyTab('versions');
            toast.info(`已跳转至「标准版本」，可检索 ${viewingDoc.stdCode || viewingDoc.title}`);
          }}
        >
          <GitBranch className="size-3.5" />
          版本关系
        </Button>
        <Button
          variant="outline"
          size="sm"
          onClick={() => {
            downloadJsonFile(`${viewingDoc.stdCode || viewingDoc.docUid}.json`, viewingDoc);
            toast.success('已导出文档信息 JSON');
          }}
        >
          <Download className="size-3.5" />
          导出文档信息
        </Button>
        <Button size="sm" onClick={() => void handleReparseDocument(viewingDoc.docUid)}>
          <RefreshCw className="size-3.5" />
          重新解析
        </Button>
      </>
    );
  } else if (activeNav === 'kb') {
    breadcrumbs = [
      { label: '知识库', onClick: () => setKbTab('docs') },
      { label: activeKb?.name ?? activeKbId },
      { label: kbTab === 'docs' ? '文档列表' : '库配置' },
    ];
    headerActions = (
      <>
        {kbs.length > 0 && (
          <Select
            value={activeKbId}
            items={kbs.map((k) => ({ value: k.kbId, label: k.name }))}
            onValueChange={(next) => {
              if (typeof next === 'string') {
                setActiveKbId(next);
                setViewingDoc(null);
              }
            }}
          >
            <SelectTrigger size="sm" aria-label="切换当前知识库" className="min-w-36">
              <SelectValue placeholder="请选择知识库" />
            </SelectTrigger>
            <SelectContent align="end">
              {kbs.map((k) => (
                <SelectItem key={k.kbId} value={k.kbId}>
                  {k.name}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        )}
        {activeKb && kbTab === 'docs' && (
          <Button size="sm" onClick={() => setUploadOpen(true)}>
            <Upload className="size-3.5" />
            上传文档
          </Button>
        )}
      </>
    );
    tabsBar = (
      <HeaderTabsBar
        value={kbTab}
        onValueChange={(v) => setKbTab(v as 'docs' | 'config')}
        items={[
          { value: 'docs', label: '文档列表' },
          { value: 'config', label: '库配置' },
        ]}
      />
    );
  } else if (activeNav === 'retrieval') {
    breadcrumbs = [{ label: '检索测试' }, { label: '召回诊断' }];
    headerActions = (
      <>
        <Button variant="outline" size="sm" onClick={() => setCompareOpen(true)}>
          <Scale className="size-3.5" />
          方案对比
        </Button>
        <Button
          variant="outline"
          size="sm"
          onClick={() => {
            downloadJsonFile(
              'retrieval-diagnostics.json',
              latestRetrieval ?? { kbId: activeKbId, exportedAt: new Date().toISOString() },
            );
            toast.success('已导出当前检索诊断摘要 JSON');
          }}
        >
          <Download className="size-3.5" />
          导出结果
        </Button>
      </>
    );
  } else if (activeNav === 'ontology') {
    const labelMap = {
      graph: '本体图谱',
      rules: '规则审核',
      lexicon: '词库与标签',
      versions: '标准版本',
    };
    breadcrumbs = [{ label: '本体知识' }, { label: labelMap[ontologyTab] }];
    headerActions = (
      <>
        {kbs.length > 0 && (
          <Select
            value={activeKbId}
            items={kbs.map((k) => ({ value: k.kbId, label: k.name }))}
            onValueChange={(next) => {
              if (typeof next === 'string') {
                setActiveKbId(next);
              }
            }}
          >
            <SelectTrigger size="sm" aria-label="切换本体所属知识库" className="min-w-36">
              <SelectValue placeholder="请选择知识库" />
            </SelectTrigger>
            <SelectContent align="end">
              {kbs.map((k) => (
                <SelectItem key={k.kbId} value={k.kbId}>
                  {k.name}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        )}
        {ontologyTab === 'versions' ? (
          <Button size="sm" onClick={() => setRegisterSupersedeOpen(true)}>
            <Plus className="size-3.5" />
            登记替代关系
          </Button>
        ) : (
          <>
            <Button variant="outline" size="sm" onClick={() => void handleExtractOntologyRules()}>
              从文档提取规则
            </Button>
            <Button size="sm" onClick={() => setCreateRelationOpen(true)}>
              <Plus className="size-3.5" />
              新增本体关系
            </Button>
          </>
        )}
      </>
    );
    tabsBar = (
      <HeaderTabsBar
        value={ontologyTab}
        onValueChange={(v) => setOntologyTab(v as typeof ontologyTab)}
        items={[
          { value: 'graph', label: '本体图谱' },
          { value: 'rules', label: '规则审核' },
          { value: 'lexicon', label: '词库与标签' },
          { value: 'versions', label: '标准版本' },
        ]}
      />
    );
  } else if (activeNav === 'integrations') {
    const labelMap = {
      mcp: 'MCP 工具调测',
      rest: 'REST 与 Dify 接入',
      events: '事件通知与同步',
    };
    breadcrumbs = [{ label: '开放接入' }, { label: labelMap[integrationsTab] }];
    headerActions = (
      <Button size="sm" onClick={() => setKeysOpen(true)}>
        <KeyRound className="size-3.5" />
        管理 API 密钥
      </Button>
    );
    tabsBar = (
      <HeaderTabsBar
        value={integrationsTab}
        onValueChange={(v) => setIntegrationsTab(v as typeof integrationsTab)}
        items={[
          { value: 'mcp', label: 'MCP 工具调测' },
          { value: 'rest', label: 'REST 与 Dify 接入' },
          { value: 'events', label: '事件通知与同步' },
        ]}
      />
    );
  } else if (activeNav === 'monitor') {
    const labelMap = {
      engines: '引擎与流控',
      queues: '任务队列',
      components: '组件与异常文档',
    };
    breadcrumbs = [{ label: '系统监控' }, { label: labelMap[monitorTab] }];
    headerActions = (
      <>
        <Button variant="outline" size="sm" onClick={() => setDegradeOpen(true)}>
          <ShieldAlert className="size-3.5" />
          降级策略
        </Button>
        <Button
          size="sm"
          onClick={() => {
            if (!isLiveMode) {
              toast.info('当前为离线演示模式，未连接后端服务');
              return;
            }
            setProbeTick((t) => t + 1);
            toast.info('正在重新检测各服务状态...');
          }}
        >
          <Activity className="size-3.5" />
          立即检测
        </Button>
      </>
    );
    tabsBar = (
      <HeaderTabsBar
        value={monitorTab}
        onValueChange={(v) => setMonitorTab(v as typeof monitorTab)}
        items={[
          { value: 'engines', label: '引擎与流控' },
          { value: 'queues', label: '任务队列' },
          { value: 'components', label: '组件与异常文档' },
        ]}
      />
    );
  }

  return (
    <ConsoleLayout
      activeNav={activeNav}
      onSelectNav={handleSelectNav}
      sidebarExpanded={sidebarExpanded}
      onToggleSidebar={toggleSidebar}
      breadcrumbs={breadcrumbs}
      headerBadge={headerBadge}
      headerActions={headerActions}
      tabsBar={tabsBar}
      runtimeStatus={runtimeStatus}
    >
      {isLiveMode && liveError && (
        <Alert
          variant="destructive"
          className="mx-4 mt-3 flex w-auto flex-wrap items-center justify-between gap-3 py-2.5"
        >
          <AlertDescription className="flex flex-wrap items-center gap-2 text-xs">
            <StatusBadge tone="danger">服务连接异常</StatusBadge>
            <span>{liveError.message}</span>
            {liveError.traceId && (
              <span className="inline-flex items-center gap-1 font-mono text-[11px] opacity-90">
                <span>trace_id: {liveError.traceId}</span>
                <CopyActionButton text={liveError.traceId} label="复制追踪号" className="size-5" />
              </span>
            )}
          </AlertDescription>
          <Button variant="outline" size="sm" onClick={() => setProbeTick((t) => t + 1)}>
            重试连接
          </Button>
        </Alert>
      )}

      <Suspense
        fallback={
          <div className="flex flex-1 flex-col gap-4 p-6">
            <Skeleton className="h-8 w-56" />
            <Skeleton className="h-32 w-full" />
            <Skeleton className="h-64 w-full" />
          </div>
        }
      >
        {initialLoading && activeNav === 'home' ? (
          <div className="flex flex-1 flex-col gap-4 p-6">
            <div className="grid grid-cols-1 gap-3.5 sm:grid-cols-2 lg:grid-cols-4">
              <Skeleton className="h-24 w-full rounded-xl" />
              <Skeleton className="h-24 w-full rounded-xl" />
              <Skeleton className="h-24 w-full rounded-xl" />
              <Skeleton className="h-24 w-full rounded-xl" />
            </div>
            <Skeleton className="h-44 w-full rounded-xl" />
            <Skeleton className="h-64 w-full rounded-xl" />
          </div>
        ) : (
          activeNav === 'home' && (
            <HomePage
              kbs={kbs}
              documents={isLiveMode ? recentDocuments : documents}
              onlineEngineText={onlineEngineText}
              onOpenCreateKb={() => setCreateKbOpen(true)}
              onSelectDocument={(doc) => {
                setActiveKbId(doc.kbId);
                setViewingDoc(doc);
                handleSelectNav('kb');
              }}
              onEnterKb={(kbId, initialTab = 'docs') => {
                setActiveKbId(kbId);
                setKbTab(initialTab);
                setViewingDoc(null);
                handleSelectNav('kb');
              }}
              onNavigate={(section, subTab) => {
                handleSelectNav(section);
                if (section === 'integrations' && subTab === 'mcp') setIntegrationsTab('mcp');
              }}
            />
          )
        )}

        {activeNav === 'kb' && viewingDoc && (
          <DocumentCompareView
            key={viewingDoc.docUid}
            doc={viewingDoc}
            kbId={activeKbId}
            isLiveMode={isLiveMode}
          />
        )}

        {activeNav === 'kb' && !viewingDoc && !activeKb && (
          <EmptyState
            className="flex-1"
            title={liveError ? '知识库列表加载失败' : '暂无可用知识库'}
            description={liveError ? liveError.message : '请先新建知识库，或稍后点击重试刷新列表。'}
            action={
              <>
                <Button variant="outline" size="sm" onClick={() => setProbeTick((t) => t + 1)}>
                  重新加载
                </Button>
                <Button size="sm" onClick={() => setCreateKbOpen(true)}>
                  新建知识库
                </Button>
              </>
            }
          />
        )}

        {activeNav === 'kb' && !viewingDoc && activeKb && (
          <KnowledgeBasePage
            key={`${activeKb.kbId}-${isLiveMode ? 'live' : 'demo'}`}
            kb={activeKb}
            isLiveMode={isLiveMode}
            activeTab={kbTab}
            directories={directories}
            documents={documents}
            releaseHistory={releaseHistory}
            uploadOpen={uploadOpen}
            onUploadOpenChange={setUploadOpen}
            onViewDocument={(doc) => setViewingDoc(doc)}
            onDocumentsAdded={(docs, finished) => {
              if (docs.length) {
                const accepted = new Map(docs.map((doc) => [doc.docUid, doc]));
                const prepend = (prev: DocumentRecord[]) => [
                  ...accepted.values(),
                  ...prev.filter((doc) => !accepted.has(doc.docUid)),
                ];
                setDocuments(prepend);
                setRecentDocuments((prev) => prepend(prev).slice(0, 100));
                if (!isLiveMode) {
                  setKbs((prev) =>
                    prev.map((k) =>
                      k.kbId === activeKbId ? { ...k, docCount: k.docCount + accepted.size } : k,
                    ),
                  );
                }
                const runs = new Map<string, TrackedActiveRun>();
                for (const doc of docs) {
                  if (
                    doc.runUid &&
                    (doc.ingestStatus === 'QUEUED' || doc.ingestStatus === 'PROCESSING')
                  ) {
                    runs.set(doc.runUid, {
                      kbId: doc.kbId,
                      docUid: doc.docUid,
                      runUid: doc.runUid,
                      title: doc.title,
                      updatedAt: doc.updatedAt,
                    });
                  }
                }
                if (runs.size) {
                  setTrackedActiveRuns((prev) => {
                    const next = [
                      ...runs.values(),
                      ...prev.filter((entry) => !runs.has(entry.runUid)),
                    ];
                    saveTrackedActiveRuns(next);
                    return next;
                  });
                }
              }
              if (isLiveMode && finished) {
                void loadLiveKbData(activeKbId);
                void loadLiveGlobalData(activeKbId);
              }
            }}
            onUpdateDocumentTags={handleUpdateDocumentTags}
            onSaveDirectory={handleSaveDirectory}
            onDeleteDirectory={handleDeleteDirectory}
            onCancelRun={(docUid, runUid) => void handleCancelRun(docUid, runUid)}
            onReparseDocument={(docUid) => void handleReparseDocument(docUid)}
            onDeleteDocument={(docUid) => void handleDeleteDocument(docUid)}
            onPublishRelease={handlePublishRelease}
            onRollbackRelease={(code) => void handleRollbackRelease(code)}
          />
        )}

        {activeNav === 'retrieval' && (
          <RetrievalPage
            key={`${activeKbId}-${isLiveMode ? 'live' : 'demo'}`}
            kbs={kbs}
            activeKbId={activeKbId}
            isLiveMode={isLiveMode}
            documents={documents}
            onChangeKb={setActiveKbId}
            compareOpen={compareOpen}
            onCompareOpenChange={setCompareOpen}
            onOpenDocumentPreview={(uid) => void openDocumentPreviewById(uid)}
            onLatestResultChange={setLatestRetrieval}
          />
        )}

        {activeNav === 'ontology' && (
          <OntologyPage
            key={`${activeKbId}-${isLiveMode ? 'live' : 'demo'}`}
            kbId={activeKbId}
            isLiveMode={isLiveMode}
            documents={documents}
            activeTab={ontologyTab}
            refreshTick={ontologyRefreshTick}
            createRelationOpen={createRelationOpen}
            onCreateRelationOpenChange={setCreateRelationOpen}
            registerSupersedeOpen={registerSupersedeOpen}
            onRegisterSupersedeOpenChange={setRegisterSupersedeOpen}
          />
        )}

        {activeNav === 'integrations' && (
          <IntegrationsPage
            key={`${activeKbId}-${isLiveMode ? 'live' : 'demo'}`}
            kbId={activeKbId}
            kbs={kbs}
            onChangeKb={setActiveKbId}
            isLiveMode={isLiveMode}
            documents={documents}
            activeTab={integrationsTab}
            keysOpen={keysOpen}
            onKeysOpenChange={setKeysOpen}
          />
        )}

        {activeNav === 'monitor' && (
          <MonitorPage
            key={isLiveMode ? 'live' : 'demo'}
            isLiveMode={isLiveMode}
            activeTab={monitorTab}
            degradeOpen={degradeOpen}
            onDegradeOpenChange={setDegradeOpen}
            probeTick={probeTick}
          />
        )}
      </Suspense>

      <Dialog
        open={createKbOpen}
        onOpenChange={(next) => {
          setCreateKbOpen(next);
          if (!next) resetCreateKbForm();
        }}
      >
        <DialogContent>
          <DialogHeader>
            <DialogTitle>新建知识库</DialogTitle>
            <DialogDescription>
              创建独立的文档存储与检索空间；向量模型选择后一般不建议频繁变更。
            </DialogDescription>
          </DialogHeader>
          <form
            className="flex flex-col gap-4"
            onSubmit={(e) => {
              e.preventDefault();
              void submitCreateKbDialog();
            }}
          >
            <FormField id="kb-name-input" label="知识库名称" required error={newKbNameError}>
              <Input
                id="kb-name-input"
                value={newKbName}
                aria-invalid={Boolean(newKbNameError)}
                aria-describedby={newKbNameError ? 'kb-name-input-error' : undefined}
                placeholder="例如：客户服务与产品手册库"
                onChange={(e) => {
                  setNewKbName(e.target.value);
                  if (newKbNameError) setNewKbNameError('');
                }}
              />
            </FormField>

            <div className="grid grid-cols-1 gap-3.5 sm:grid-cols-2">
              <FormField id="kb-template-select" label="解析模板">
                <Select
                  value={newKbTemplate}
                  items={KB_TEMPLATE_OPTIONS.map((v) => ({ value: v, label: v }))}
                  onValueChange={(next) => {
                    if (typeof next === 'string') setNewKbTemplate(next);
                  }}
                >
                  <SelectTrigger id="kb-template-select" aria-label="业务模板" className="w-full">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    {KB_TEMPLATE_OPTIONS.map((opt) => (
                      <SelectItem key={opt} value={opt}>
                        {opt}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </FormField>
              <FormField id="kb-model-select" label="向量模型">
                <Select
                  value={newKbModel}
                  items={KB_MODEL_OPTIONS.map((v) => ({ value: v, label: v }))}
                  onValueChange={(next) => {
                    if (typeof next === 'string') setNewKbModel(next);
                  }}
                >
                  <SelectTrigger id="kb-model-select" aria-label="语义向量模型" className="w-full">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    {KB_MODEL_OPTIONS.map((opt) => (
                      <SelectItem key={opt} value={opt}>
                        {opt}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </FormField>
            </div>

            <div className="flex items-center justify-between gap-4 rounded-lg border border-border bg-[var(--nw-surface-muted)] p-3.5">
              <div className="flex min-w-0 flex-col gap-0.5">
                <span className="text-ui font-semibold text-foreground">启用本体知识规则</span>
                <span className="text-xs text-muted-foreground">
                  关联条款概念、适用条件与标准替代关系
                </span>
              </div>
              <Switch
                checked={newKbOntology}
                onCheckedChange={setNewKbOntology}
                aria-label="启用本体知识规则"
              />
            </div>

            <DialogFooter>
              <Button
                variant="outline"
                size="sm"
                disabled={creatingKb}
                onClick={() => {
                  resetCreateKbForm();
                  setCreateKbOpen(false);
                }}
              >
                取消
              </Button>
              <Button type="submit" size="sm" loading={creatingKb}>
                <Plus className="size-3.5" />
                创建知识库
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </ConsoleLayout>
  );
}
