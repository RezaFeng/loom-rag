import { useState } from 'react';
import {
  Activity,
  ChevronRight,
  Database,
  FileText,
  MessageSquareText,
  Plug,
  Plus,
  Search,
  Sparkles,
} from 'lucide-react';
import { AppButton } from '@/components/ui/button';
import { AppBadge } from '@/components/ui/badge';
import { AppDialog } from '@/components/ui/overlays';
import { AppInput, AppSelect, AppSwitch } from '@/components/ui/controls';
import { formatRelativeTime } from '@/lib/utils';
import type { DocumentRecord, KnowledgeBaseSummary, NavSection } from '@/types/console';

export interface HomePageProps {
  kbs: KnowledgeBaseSummary[];
  documents: DocumentRecord[];
  onlineEngineText: string;
  createOpen: boolean;
  onCreateOpenChange: (open: boolean) => void;
  onCreateKb: (payload: { name: string; templateName: string; embeddingModel: string; ontologyEnabled: boolean }) => void;
  onEnterKb: (kbId: string, initialTab?: 'docs' | 'config') => void;
  onNavigate: (section: NavSection, subTab?: string) => void;
}

const TEMPLATE_OPTIONS = [
  { value: '制度标准解析模板', label: '制度标准解析模板' },
  { value: '技术规范解析模板', label: '技术规范解析模板' },
  { value: '表格台账解析模板', label: '表格台账解析模板' },
  { value: '通用问答解析模板', label: '通用问答解析模板' },
];

const MODEL_OPTIONS = [
  { value: '中文通用向量模型 v1', label: '中文通用向量模型 v1' },
  { value: '多语言语义向量模型 v1', label: '多语言语义向量模型 v1' },
];

export function HomePage({
  kbs,
  documents,
  onlineEngineText,
  createOpen,
  onCreateOpenChange,
  onCreateKb,
  onEnterKb,
  onNavigate,
}: HomePageProps) {
  const [name, setName] = useState('');
  const [templateName, setTemplateName] = useState('制度标准解析模板');
  const [embeddingModel, setEmbeddingModel] = useState('中文通用向量模型 v1');
  const [ontologyEnabled, setOntologyEnabled] = useState(true);
  const [nameError, setNameError] = useState('');

  const totalDocs = kbs.reduce((sum, kb) => sum + kb.docCount, 0);
  const parsingCount = documents.filter((d) => d.ingestStatus === 'PROCESSING' || d.ingestStatus === 'QUEUED').length;
  const recentDocs = documents.slice(0, 4);

  const handleSubmit = () => {
    const trimmed = name.trim();
    if (!trimmed) {
      setNameError('请输入知识库名称');
      return;
    }
    onCreateKb({ name: trimmed, templateName, embeddingModel, ontologyEnabled });
    setName('');
    setNameError('');
    onCreateOpenChange(false);
  };

  const kpis = [
    { label: '知识库总数', value: String(kbs.length), hint: '全部已启用服务', icon: Database, tone: 'bg-nw-soft text-nw-accent' },
    { label: '有效文档', value: String(totalDocs), hint: '现行有效文档', icon: FileText, tone: 'bg-semantic-success-bg text-semantic-success-ink' },
    { label: '解析中任务', value: String(parsingCount), hint: '队列实时处理', icon: Activity, tone: 'bg-semantic-warning-bg text-semantic-warning-ink' },
    { label: '视觉引擎', value: onlineEngineText, hint: '全链路离线可用', icon: Sparkles, tone: 'bg-semantic-violet-bg text-semantic-violet-ink' },
  ];

  return (
    <div className="flex-1 overflow-y-auto scrollbar-thin px-6 py-5 flex flex-col gap-5">
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3.5">
        {kpis.map((item) => {
          const Icon = item.icon;
          return (
            <div
              key={item.label}
              className="bg-canvas border border-nw-line rounded-[10px] px-[18px] py-4 flex items-start justify-between gap-3"
            >
              <div className="flex flex-col gap-1 min-w-0">
                <span className="text-[12px] font-medium text-nw-muted">{item.label}</span>
                <span className="text-[22px] font-semibold leading-[1.25] tracking-[-0.01em] text-nw-ink tabular-nums">
                  {item.value}
                </span>
                <span className="text-[12px] text-nw-muted">{item.hint}</span>
              </div>
              <span className={`w-9 h-9 rounded-[8px] inline-flex items-center justify-center shrink-0 ${item.tone}`}>
                <Icon className="w-4 h-4" strokeWidth={1.75} />
              </span>
            </div>
          );
        })}
      </div>

      <section className="flex flex-col gap-3">
        <div className="flex items-center justify-between gap-3">
          <h1 className="text-[15px] font-semibold text-nw-ink">我的知识库</h1>
          <span className="text-[12px] text-nw-muted">按最近更新时间排序</span>
        </div>

        <div className="grid grid-cols-1 md:grid-cols-2 gap-3.5">
          {kbs.map((kb) => (
            <article
              key={kb.kbId}
              className="bg-canvas border border-nw-line rounded-[10px] px-5 py-[18px] flex flex-col gap-3.5 [@media(hover:hover)_and_(pointer:fine)]:hover:border-border-control-hover transition-[border-color]"
            >
              <div className="flex items-center justify-between gap-3">
                <div className="flex items-center gap-3 min-w-0">
                  <span className="w-9 h-9 rounded-[8px] bg-nw-soft text-nw-accent inline-flex items-center justify-center shrink-0">
                    <Database className="w-4 h-4" strokeWidth={1.75} />
                  </span>
                  <h2 className="text-[15px] font-semibold text-nw-ink truncate">{kb.name}</h2>
                </div>
                <AppBadge tone={kb.status === 'parsing' ? 'warning' : 'success'}>
                  {kb.status === 'parsing' ? '解析中' : '正常'}
                </AppBadge>
              </div>

              <div className="flex flex-wrap items-center gap-1.5">
                <AppBadge tone="neutral">{kb.docCount} 篇</AppBadge>
                <AppBadge tone="neutral">{kb.configVersion}</AppBadge>
                {kb.ontologyEnabled && <AppBadge tone="violet">已开启本体规则</AppBadge>}
              </div>

              <div className="flex items-center justify-between gap-3 pt-1">
                <div className="flex flex-col min-w-0">
                  <span className="text-[12px] text-nw-body truncate">{kb.templateName}</span>
                  <span className="text-[12px] text-nw-muted tabular-nums">{formatRelativeTime(kb.updatedAt)} 更新</span>
                </div>
                <div className="flex items-center gap-2 shrink-0">
                  <AppButton variant="outline" size="sm" onClick={() => onEnterKb(kb.kbId, 'config')}>
                    库配置
                  </AppButton>
                  <AppButton variant="primary" size="sm" onClick={() => onEnterKb(kb.kbId, 'docs')}>
                    进入库
                  </AppButton>
                </div>
              </div>
            </article>
          ))}
        </div>
      </section>

      <div className="grid grid-cols-1 lg:grid-cols-[minmax(0,1fr)_320px] gap-4">
        <section className="bg-canvas border border-nw-line rounded-[12px] overflow-hidden flex flex-col">
          <div className="px-5 py-3.5 border-b border-nw-line flex items-center justify-between">
            <h2 className="text-[14px] font-semibold text-nw-ink">最近解析动态</h2>
            <span className="text-[12px] text-nw-muted">实时更新解析状态</span>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full border-collapse">
              <thead>
                <tr className="h-10 bg-surface-subtle border-b border-nw-line text-left">
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">文档名称</th>
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted whitespace-nowrap">所属知识库</th>
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted whitespace-nowrap">解析引擎</th>
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted whitespace-nowrap">状态</th>
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted whitespace-nowrap">更新时间</th>
                </tr>
              </thead>
              <tbody>
                {recentDocs.length === 0 ? (
                  <tr>
                    <td colSpan={5} className="py-10 text-center text-[12px] text-nw-muted">
                      暂无文档解析记录，请进入知识库上传文档。
                    </td>
                  </tr>
                ) : (
                  recentDocs.map((doc) => {
                    const kbName = kbs.find((k) => k.kbId === doc.kbId)?.name ?? doc.kbId;
                    const engineLabel =
                      doc.fileExt === 'ofd'
                        ? '电子签章识别'
                        : doc.fileExt === 'xlsx'
                          ? '表格结构化解析'
                          : doc.ingestStatus === 'PROCESSING'
                            ? '版面与表格解析'
                            : '混合文字与版面解析';
                    return (
                      <tr
                        key={doc.docUid}
                        className="h-11 border-b border-border-row last:border-b-0 [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-hover transition-colors"
                      >
                        <td className="px-4 text-[13px] font-medium text-nw-ink truncate max-w-[260px]">{doc.title}</td>
                        <td className="px-4 text-[12px] text-nw-body whitespace-nowrap">{kbName}</td>
                        <td className="px-4 text-[12px] text-nw-muted whitespace-nowrap">{engineLabel}</td>
                        <td className="px-4 whitespace-nowrap">
                          <AppBadge tone={doc.ingestStatus === 'PROCESSING' ? 'warning' : 'success'}>
                            {doc.ingestStatus === 'PROCESSING' ? '解析中' : '已完成'}
                          </AppBadge>
                        </td>
                        <td className="px-4 text-[12px] text-nw-muted whitespace-nowrap tabular-nums">
                          {formatRelativeTime(doc.updatedAt)}
                        </td>
                      </tr>
                    );
                  })
                )}
              </tbody>
            </table>
          </div>
        </section>

        <section className="bg-canvas border border-nw-line rounded-[12px] p-4 flex flex-col gap-2.5">
          <h2 className="text-[14px] font-semibold text-nw-ink px-1 pb-1">快捷调测入口</h2>
          {[
            {
              title: '召回诊断',
              desc: '验证问题召回结果与检索链路',
              icon: Search,
              tone: 'bg-nw-soft text-nw-accent',
              onClick: () => onNavigate('retrieval', 'diagnostics'),
            },
            {
              title: '智能问答',
              desc: '基于现行文档开展问答并核对引用',
              icon: MessageSquareText,
              tone: 'bg-semantic-success-bg text-semantic-success-ink',
              onClick: () => onNavigate('retrieval', 'qa'),
            },
            {
              title: 'MCP 工具调测',
              desc: '调试智能体工具与开放接口',
              icon: Plug,
              tone: 'bg-semantic-violet-bg text-semantic-violet-ink',
              onClick: () => onNavigate('integrations', 'mcp'),
            },
          ].map((entry) => {
            const Icon = entry.icon;
            return (
              <button
                key={entry.title}
                type="button"
                onClick={entry.onClick}
                className="w-full flex items-center gap-3 p-3 rounded-[10px] border border-nw-line bg-canvas text-left [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-hover [@media(hover:hover)_and_(pointer:fine)]:hover:border-border-control-hover transition-[background-color,border-color]"
              >
                <span className={`w-9 h-9 rounded-[8px] inline-flex items-center justify-center shrink-0 ${entry.tone}`}>
                  <Icon className="w-4 h-4" strokeWidth={1.75} />
                </span>
                <span className="flex-1 min-w-0 flex flex-col">
                  <span className="text-[13px] font-semibold text-nw-ink">{entry.title}</span>
                  <span className="text-[12px] text-nw-muted truncate">{entry.desc}</span>
                </span>
                <ChevronRight className="w-4 h-4 text-nw-placeholder shrink-0" strokeWidth={1.75} />
              </button>
            );
          })}
        </section>
      </div>

      <AppDialog
        open={createOpen}
        onOpenChange={onCreateOpenChange}
        title="新建知识库"
        width="sm"
        footer={
          <>
            <AppButton variant="outline" size="sm" onClick={() => onCreateOpenChange(false)}>
              取消
            </AppButton>
            <AppButton variant="primary" size="sm" onClick={handleSubmit}>
              <Plus className="w-3.5 h-3.5" strokeWidth={1.75} />
              创建知识库
            </AppButton>
          </>
        }
      >
        <div className="flex flex-col gap-1.5">
          <label htmlFor="kb-name-input" className="text-[12px] font-medium text-nw-body">
            知识库名称
          </label>
          <AppInput
            id="kb-name-input"
            value={name}
            hasError={Boolean(nameError)}
            placeholder="例如：客户服务与产品手册库"
            onChange={(e) => {
              setName(e.target.value);
              if (nameError) setNameError('');
            }}
          />
          {nameError && <span className="text-[12px] text-semantic-danger-ink">{nameError}</span>}
        </div>

        <div className="grid grid-cols-1 sm:grid-cols-2 gap-3.5">
          <div className="flex flex-col gap-1.5">
            <span className="text-[12px] font-medium text-nw-body">业务模板</span>
            <AppSelect value={templateName} onValueChange={setTemplateName} options={TEMPLATE_OPTIONS} ariaLabel="业务模板" />
          </div>
          <div className="flex flex-col gap-1.5">
            <span className="text-[12px] font-medium text-nw-body">语义向量模型</span>
            <AppSelect value={embeddingModel} onValueChange={setEmbeddingModel} options={MODEL_OPTIONS} ariaLabel="语义向量模型" />
          </div>
        </div>

        <div className="flex items-center justify-between gap-4 p-3.5 rounded-[10px] bg-surface-subtle border border-nw-line">
          <div className="flex flex-col gap-0.5 min-w-0">
            <span className="text-[13px] font-semibold text-nw-ink">启用本体知识规则</span>
            <span className="text-[12px] text-nw-muted">关联条款概念、适用条件与标准替代关系</span>
          </div>
          <AppSwitch checked={ontologyEnabled} onCheckedChange={setOntologyEnabled} ariaLabel="启用本体知识规则" />
        </div>
      </AppDialog>
    </div>
  );
}
