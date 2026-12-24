import { useEffect, useState } from 'react';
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
import { AppShell, type BreadcrumbPart } from '@/components/layout/AppShell';
import { AppButton } from '@/components/ui/button';
import { AppBadge } from '@/components/ui/badge';
import { AppSelect, UnderlineTabs } from '@/components/ui/controls';
import { HomePage } from '@/features/home/HomePage';
import { KnowledgeBasePage } from '@/features/knowledge/KnowledgeBasePage';
import { DocumentCompareView } from '@/features/knowledge/DocumentCompareView';
import { RetrievalPage } from '@/features/retrieval/RetrievalPage';
import { OntologyPage } from '@/features/ontology/OntologyPage';
import { IntegrationsPage } from '@/features/integrations/IntegrationsPage';
import { MonitorPage } from '@/features/monitor/MonitorPage';
import { INITIAL_DIRECTORIES, INITIAL_DOCUMENTS, INITIAL_KBS, INITIAL_RELEASE_HISTORY } from '@/data/demo-data';
import { downloadJsonFile, kbApi } from '@/lib/api-client';
import { useToast } from '@/components/ui/toast';
import type {
  DirectoryNode,
  DocumentRecord,
  KnowledgeBaseSummary,
  NavSection,
  ReleaseHistoryRow,
  RetrievalResponseView,
  RuntimeStatus,
} from '@/types/console';

const PAGE_TITLES: Record<NavSection, string> = {
  home: '首页 | 企业知识库服务控制台',
  kb: '知识库 | 企业知识库服务控制台',
  retrieval: '检索测试 | 企业知识库服务控制台',
  ontology: '本体知识 | 企业知识库服务控制台',
  integrations: '开放接入 | 企业知识库服务控制台',
  monitor: '系统监控 | 企业知识库服务控制台',
};

const VALID_NAV_SECTIONS: NavSection[] = ['home', 'kb', 'retrieval', 'ontology', 'integrations', 'monitor'];

function readNavFromPath(): NavSection {
  if (typeof window === 'undefined') return 'home';
  const stripped = window.location.pathname.replace(/^\/console\/?/, '').split('/')[0];
  if (VALID_NAV_SECTIONS.includes(stripped as NavSection)) return stripped as NavSection;
  return 'home';
}

function insertDirectoryNode(nodes: DirectoryNode[], parentId: string, created: DirectoryNode): [DirectoryNode[], boolean] {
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

function removeDirectoryById(nodes: DirectoryNode[], id: string): [DirectoryNode[], DirectoryNode | null] {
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

export function App() {
  const { pushToast } = useToast();
  const [activeNav, setActiveNav] = useState<NavSection>(() => readNavFromPath());
  const [sidebarExpanded, setSidebarExpanded] = useState(false);

  const [kbs, setKbs] = useState<KnowledgeBaseSummary[]>(INITIAL_KBS);
  const [activeKbId, setActiveKbId] = useState<string>(INITIAL_KBS[0].kbId);
  const [directories, setDirectories] = useState<DirectoryNode[]>(INITIAL_DIRECTORIES);
  const [documents, setDocuments] = useState<DocumentRecord[]>(INITIAL_DOCUMENTS);
  const [releaseHistory, setReleaseHistory] = useState<ReleaseHistoryRow[]>(INITIAL_RELEASE_HISTORY);

  const [kbTab, setKbTab] = useState<'docs' | 'config'>('docs');
  const [viewingDoc, setViewingDoc] = useState<DocumentRecord | null>(null);
  const [retrievalTab, setRetrievalTab] = useState<'diagnostics' | 'qa'>('diagnostics');
  const [ontologyTab, setOntologyTab] = useState<'graph' | 'rules' | 'lexicon' | 'versions'>('graph');
  const [integrationsTab, setIntegrationsTab] = useState<'mcp' | 'rest' | 'events'>('mcp');
  const [monitorTab, setMonitorTab] = useState<'engines' | 'queues' | 'components'>('engines');

  const [createKbOpen, setCreateKbOpen] = useState(false);
  const [uploadOpen, setUploadOpen] = useState(false);
  const [compareOpen, setCompareOpen] = useState(false);
  const [createRelationOpen, setCreateRelationOpen] = useState(false);
  const [registerSupersedeOpen, setRegisterSupersedeOpen] = useState(false);
  const [keysOpen, setKeysOpen] = useState(false);
  const [degradeOpen, setDegradeOpen] = useState(false);
  const [probeTick, setProbeTick] = useState(0);
  const [latestRetrieval, setLatestRetrieval] = useState<RetrievalResponseView | null>(null);

  const [runtimeStatus, setRuntimeStatus] = useState<RuntimeStatus>({
    mode: 'offline-demo',
    backendHealthy: false,
    lastCheckedAt: new Date().toISOString(),
  });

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
    document.title = viewingDoc ? `${viewingDoc.title} | 企业知识库服务控制台` : PAGE_TITLES[activeNav];
  }, [activeNav, viewingDoc]);

  useEffect(() => {
    let active = true;
    kbApi
      .checkHealth()
      .then((res) => {
        if (!active) return;
        setRuntimeStatus({
          mode: 'live',
          backendHealthy: res.status !== 'unavailable',
          lastCheckedAt: new Date().toISOString(),
        });
      })
      .catch(() => {
        if (!active) return;
        setRuntimeStatus({
          mode: 'offline-demo',
          backendHealthy: false,
          lastCheckedAt: new Date().toISOString(),
        });
      });
    return () => {
      active = false;
    };
  }, [probeTick]);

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

  const handleCreateKb = (payload: { name: string; templateName: string; embeddingModel: string; ontologyEnabled: boolean }) => {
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
    pushToast(`已创建本地工作空间知识库「${newKb.name}」`, 'success');
  };

  const handleSaveDirectory = (dir: { id?: string; parentId: string | null; name: string; defaultTags: string[] }) => {
    if (dir.id) {
      setDirectories((prev) => {
        const [withoutTarget, removed] = removeDirectoryById(prev, dir.id!);
        if (!removed) return prev;
        const updated: DirectoryNode = { ...removed, parentId: dir.parentId, name: dir.name, defaultTags: dir.defaultTags };
        if (!dir.parentId) return [...withoutTarget, updated];
        const [next, inserted] = insertDirectoryNode(withoutTarget, dir.parentId, updated);
        return inserted ? next : [...withoutTarget, updated];
      });
      return;
    }
    const created: DirectoryNode = {
      id: `dir-${Date.now()}`,
      kbId: activeKbId,
      parentId: dir.parentId,
      name: dir.name,
      defaultTags: dir.defaultTags,
      children: [],
    };
    if (!dir.parentId) {
      setDirectories((prev) => [...prev, created]);
      return;
    }
    setDirectories((prev) => {
      const [next, inserted] = insertDirectoryNode(prev, dir.parentId!, created);
      return inserted ? next : [...prev, created];
    });
  };

  const handleCancelRun = async (docUid: string, runUid: string) => {
    try {
      await kbApi.cancelRun(activeKbId, runUid);
    } catch (err) {
      if (isLiveMode) {
        pushToast(`中止失败：${err instanceof Error ? err.message : '请求异常'}`, 'danger');
        return;
      }
    }
    setDocuments((prev) => prev.map((d) => (d.docUid === docUid ? { ...d, ingestStatus: 'FAILED' } : d)));
    pushToast('已请求中止该文档解析任务', 'warning');
  };

  const handleReparseDocument = (docUid: string) => {
    if (isLiveMode) {
      pushToast('重新解析请通过上传抽屉提交同文档新版本', 'info');
      return;
    }
    setDocuments((prev) =>
      prev.map((d) => (d.docUid === docUid ? { ...d, ingestStatus: 'PROCESSING', ingestProgress: 35, updatedAt: new Date().toISOString() } : d)),
    );
    pushToast('离线演示：已模拟加入重新解析队列', 'info');
  };

  const handlePublishRelease = (summary: string) => {
    const nextCode = `v${releaseHistory.length + 1}`;
    setReleaseHistory((prev) => [
      { releaseCode: nextCode, indexVersion: activeKb.indexVersion, summary, status: 'active', publishedAt: new Date().toISOString().slice(0, 16).replace('T', ' ') },
      ...prev.map((r) => (r.status === 'active' ? { ...r, status: 'rollbackable' as const } : r)),
    ]);
    setKbs((prev) => prev.map((k) => (k.kbId === activeKbId ? { ...k, configVersion: `配置 ${nextCode}` } : k)));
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
          fileExt: String(detail.mime_type ?? '').includes('ofd') ? 'ofd' : String(detail.mime_type ?? '').includes('sheet') ? 'xlsx' : 'pdf',
          pageCount: 1,
          version: `v${Number(detail.active_version ?? detail.latest_version ?? 1)}`,
          lifecycleStatus: String(detail.lifecycle_status ?? 'ACTIVE') as DocumentRecord['lifecycleStatus'],
          ingestStatus: String(detail.ingest_status ?? 'COMPLETED') as DocumentRecord['ingestStatus'],
          chunkCount: 0,
          tableCount: 0,
          updatedAt: new Date().toISOString(),
          tags: [],
          mimeType: String(detail.mime_type ?? 'application/pdf'),
        };
        handleSelectNav('kb');
        setViewingDoc(mapped);
      } catch (err) {
        pushToast(`无法打开原文：${err instanceof Error ? err.message : '文档不存在'}`, 'danger');
      }
      return;
    }
    pushToast('未在当前离线演示列表中找到目标文档', 'warning');
  };

  let breadcrumbs: BreadcrumbPart[] = [];
  let headerBadge = undefined;
  let headerActions = undefined;
  let tabsBar = undefined;

  if (activeNav === 'home') {
    breadcrumbs = [{ label: '首页' }];
    headerActions = (
      <>
        <AppButton variant="outline" size="sm" onClick={() => handleSelectNav('retrieval')}>
          <Search className="w-3.5 h-3.5" strokeWidth={1.75} />
          检索测试
        </AppButton>
        <AppButton variant="primary" size="sm" onClick={() => setCreateKbOpen(true)}>
          <Plus className="w-3.5 h-3.5" strokeWidth={1.75} />
          新建知识库
        </AppButton>
      </>
    );
  } else if (activeNav === 'kb' && viewingDoc) {
    breadcrumbs = [
      { label: '知识库', onClick: () => setViewingDoc(null) },
      { label: activeKb.name, onClick: () => setViewingDoc(null) },
      { label: viewingDoc.title },
    ];
    headerBadge = (
      <AppBadge tone={viewingDoc.lifecycleStatus === 'ABOLISHED' ? 'neutral' : 'success'}>
        {viewingDoc.lifecycleStatus === 'ABOLISHED' ? '已废止' : '解析完成'}
      </AppBadge>
    );
    headerActions = (
      <>
        <AppButton
          variant="outline"
          size="sm"
          onClick={() => {
            setViewingDoc(null);
            handleSelectNav('ontology');
            setOntologyTab('versions');
          }}
        >
          <GitBranch className="w-3.5 h-3.5" strokeWidth={1.75} />
          版本关系
        </AppButton>
        <AppButton
          variant="outline"
          size="sm"
          onClick={() => {
            downloadJsonFile(`${viewingDoc.stdCode || viewingDoc.docUid}.json`, viewingDoc);
            pushToast('已导出当前文档解析结果 JSON', 'success');
          }}
        >
          <Download className="w-3.5 h-3.5" strokeWidth={1.75} />
          导出解析结果
        </AppButton>
        <AppButton variant="primary" size="sm" onClick={() => handleReparseDocument(viewingDoc.docUid)}>
          <RefreshCw className="w-3.5 h-3.5" strokeWidth={1.75} />
          重新解析
        </AppButton>
      </>
    );
  } else if (activeNav === 'kb') {
    breadcrumbs = [
      { label: '知识库', onClick: () => setKbTab('docs') },
      { label: activeKb.name },
      { label: kbTab === 'docs' ? '文档列表' : '库配置' },
    ];
    headerActions = (
      <>
        <AppSelect
          compact
          value={activeKbId}
          onValueChange={(next) => {
            setActiveKbId(next);
            setViewingDoc(null);
          }}
          options={kbs.map((k) => ({ value: k.kbId, label: k.name }))}
          ariaLabel="切换当前知识库"
        />
        <AppButton variant="primary" size="sm" onClick={() => setUploadOpen(true)}>
          <Upload className="w-3.5 h-3.5" strokeWidth={1.75} />
          上传文档
        </AppButton>
      </>
    );
    tabsBar = (
      <UnderlineTabs
        value={kbTab}
        onValueChange={(v) => setKbTab(v as 'docs' | 'config')}
        items={[
          { value: 'docs', label: '文档列表' },
          { value: 'config', label: '库配置' },
        ]}
      />
    );
  } else if (activeNav === 'retrieval') {
    breadcrumbs = [{ label: '检索测试' }, { label: retrievalTab === 'diagnostics' ? '召回诊断' : '智能问答' }];
    headerActions = (
      <>
        <AppButton variant="outline" size="sm" onClick={() => setCompareOpen(true)}>
          <Scale className="w-3.5 h-3.5" strokeWidth={1.75} />
          方案对比
        </AppButton>
        <AppButton
          variant="outline"
          size="sm"
          onClick={() => {
            downloadJsonFile(
              'retrieval-diagnostics.json',
              latestRetrieval ?? { kbId: activeKbId, tab: retrievalTab, exportedAt: new Date().toISOString() },
            );
            pushToast('已导出当前检索诊断摘要 JSON', 'success');
          }}
        >
          <Download className="w-3.5 h-3.5" strokeWidth={1.75} />
          导出结果
        </AppButton>
      </>
    );
    tabsBar = (
      <UnderlineTabs
        value={retrievalTab}
        onValueChange={(v) => setRetrievalTab(v as 'diagnostics' | 'qa')}
        items={[
          { value: 'diagnostics', label: '召回诊断' },
          { value: 'qa', label: '智能问答' },
        ]}
      />
    );
  } else if (activeNav === 'ontology') {
    const labelMap = { graph: '本体图谱', rules: '规则审核', lexicon: '词库与标签', versions: '标准版本' };
    breadcrumbs = [{ label: '本体知识' }, { label: labelMap[ontologyTab] }];
    headerActions =
      ontologyTab === 'versions' ? (
        <AppButton variant="primary" size="sm" onClick={() => setRegisterSupersedeOpen(true)}>
          <Plus className="w-3.5 h-3.5" strokeWidth={1.75} />
          登记替代关系
        </AppButton>
      ) : (
        <>
          <AppButton variant="outline" size="sm" onClick={() => pushToast('请在新建本体关系抽屉中录入或核对提取规则', 'info')}>
            从文档提取规则
          </AppButton>
          <AppButton variant="primary" size="sm" onClick={() => setCreateRelationOpen(true)}>
            <Plus className="w-3.5 h-3.5" strokeWidth={1.75} />
            新增本体关系
          </AppButton>
        </>
      );
    tabsBar = (
      <UnderlineTabs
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
    const labelMap = { mcp: 'MCP 工具调测', rest: 'REST 与 Dify 接入', events: '事件通知与同步' };
    breadcrumbs = [{ label: '开放接入' }, { label: labelMap[integrationsTab] }];
    headerActions = (
      <AppButton variant="primary" size="sm" onClick={() => setKeysOpen(true)}>
        <KeyRound className="w-3.5 h-3.5" strokeWidth={1.75} />
        管理 API 密钥
      </AppButton>
    );
    tabsBar = (
      <UnderlineTabs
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
    const labelMap = { engines: '引擎与流控', queues: '任务队列', components: '组件与异常文档' };
    breadcrumbs = [{ label: '系统监控' }, { label: labelMap[monitorTab] }];
    headerActions = (
      <>
        <AppButton variant="outline" size="sm" onClick={() => setDegradeOpen(true)}>
          <ShieldAlert className="w-3.5 h-3.5" strokeWidth={1.75} />
          降级策略
        </AppButton>
        <AppButton
          variant="primary"
          size="sm"
          onClick={() => {
            setProbeTick((t) => t + 1);
            pushToast('已发起全部服务健康检测', 'success');
          }}
        >
          <Activity className="w-3.5 h-3.5" strokeWidth={1.75} />
          立即检测
        </AppButton>
      </>
    );
    tabsBar = (
      <UnderlineTabs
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
    <AppShell
      activeNav={activeNav}
      onSelectNav={handleSelectNav}
      sidebarExpanded={sidebarExpanded}
      onToggleSidebar={() => setSidebarExpanded((v) => !v)}
      breadcrumbs={breadcrumbs}
      headerBadge={headerBadge}
      headerActions={headerActions}
      tabsBar={tabsBar}
      runtimeStatus={runtimeStatus}
    >
      {activeNav === 'home' && (
        <HomePage
          kbs={kbs}
          documents={documents}
          onlineEngineText="4/4 在线"
          createOpen={createKbOpen}
          onCreateOpenChange={setCreateKbOpen}
          onCreateKb={handleCreateKb}
          onEnterKb={(kbId, initialTab = 'docs') => {
            setActiveKbId(kbId);
            setKbTab(initialTab);
            setViewingDoc(null);
            handleSelectNav('kb');
          }}
          onNavigate={(section, subTab) => {
            handleSelectNav(section);
            if (section === 'retrieval' && (subTab === 'diagnostics' || subTab === 'qa')) setRetrievalTab(subTab);
            if (section === 'integrations' && subTab === 'mcp') setIntegrationsTab('mcp');
          }}
        />
      )}

      {activeNav === 'kb' && viewingDoc && (
        <DocumentCompareView doc={viewingDoc} kbId={activeKbId} isLiveMode={isLiveMode} />
      )}

      {activeNav === 'kb' && !viewingDoc && (
        <KnowledgeBasePage
          key={activeKb.kbId}
          kb={activeKb}
          isLiveMode={isLiveMode}
          activeTab={kbTab}
          directories={directories}
          documents={documents}
          releaseHistory={releaseHistory}
          uploadOpen={uploadOpen}
          onUploadOpenChange={setUploadOpen}
          onViewDocument={(doc) => setViewingDoc(doc)}
          onDocumentAdded={(doc) => {
            setDocuments((prev) => [doc, ...prev]);
            setKbs((prev) => prev.map((k) => (k.kbId === doc.kbId ? { ...k, docCount: k.docCount + 1 } : k)));
          }}
          onUpdateDocumentTags={(docUid, tags) =>
            setDocuments((prev) => prev.map((d) => (d.docUid === docUid ? { ...d, tags } : d)))
          }
          onSaveDirectory={handleSaveDirectory}
          onCancelRun={(docUid, runUid) => void handleCancelRun(docUid, runUid)}
          onReparseDocument={handleReparseDocument}
          onPublishRelease={handlePublishRelease}
        />
      )}

      {activeNav === 'retrieval' && (
        <RetrievalPage
          kbs={kbs}
          activeKbId={activeKbId}
          isLiveMode={isLiveMode}
          onChangeKb={setActiveKbId}
          activeTab={retrievalTab}
          compareOpen={compareOpen}
          onCompareOpenChange={setCompareOpen}
          onOpenDocumentPreview={(uid) => void openDocumentPreviewById(uid)}
          onLatestResultChange={setLatestRetrieval}
        />
      )}

      {activeNav === 'ontology' && (
        <OntologyPage
          kbId={activeKbId}
          isLiveMode={isLiveMode}
          documents={documents}
          activeTab={ontologyTab}
          createRelationOpen={createRelationOpen}
          onCreateRelationOpenChange={setCreateRelationOpen}
          registerSupersedeOpen={registerSupersedeOpen}
          onRegisterSupersedeOpenChange={setRegisterSupersedeOpen}
        />
      )}

      {activeNav === 'integrations' && (
        <IntegrationsPage
          kbId={activeKbId}
          activeTab={integrationsTab}
          keysOpen={keysOpen}
          onKeysOpenChange={setKeysOpen}
        />
      )}

      {activeNav === 'monitor' && (
        <MonitorPage
          activeTab={monitorTab}
          degradeOpen={degradeOpen}
          onDegradeOpenChange={setDegradeOpen}
          probeTick={probeTick}
        />
      )}
    </AppShell>
  );
}

export default App;
