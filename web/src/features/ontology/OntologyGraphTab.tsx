import { Minus, Plus } from 'lucide-react';
import { useMemo, useState, type ReactNode } from 'react';
import { toast } from 'sonner';
import { formatApiError, kbApi } from '@/api/client';
import { EmptyState } from '@/components/EmptyState';
import { FormField, IDENTIFIER_INPUT_PROPS } from '@/components/FieldLabel';
import { InfoPanel } from '@/components/InfoPanel';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl } from '@/components/SegmentedControl';
import { StatusBadge } from '@/components/StatusBadge';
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
import { cn } from '@/lib/utils';
import type { OntologyConceptNode, OntologyRelationEdge } from '@/types/console';

interface Props {
  kbId: string;
  isLiveMode: boolean;
  concepts: OntologyConceptNode[];
  edges: OntologyRelationEdge[];
  errorBanner: ReactNode;
  onOpenCreateRelation: () => void;
  onConceptsChange: (updater: (prev: OntologyConceptNode[]) => OntologyConceptNode[]) => void;
  onRefresh: () => void;
}

export function OntologyGraphTab({
  kbId,
  isLiveMode,
  concepts,
  edges,
  errorBanner,
  onOpenCreateRelation,
  onConceptsChange,
  onRefresh,
}: Props) {
  const [graphSearch, setGraphSearch] = useState('');
  const [graphFilter, setGraphFilter] = useState<'all' | 'apply' | 'amend' | 'cite'>('all');
  const [graphZoom, setGraphZoom] = useState(100);
  const [selectedConceptUid, setSelectedConceptUid] = useState<string>(
    concepts[0]?.conceptUid ?? (isLiveMode ? '' : 'con-core-system'),
  );

  const [createConceptOpen, setCreateConceptOpen] = useState(false);
  const [newConceptCode, setNewConceptCode] = useState('');
  const [newConceptLabel, setNewConceptLabel] = useState('');
  const [newConceptParent, setNewConceptParent] = useState('none');
  const [creatingConcept, setCreatingConcept] = useState(false);

  const conceptByUid = useMemo(() => new Map(concepts.map((c) => [c.conceptUid, c])), [concepts]);
  const selectedConcept = conceptByUid.get(selectedConceptUid) ?? concepts[0];

  const filteredConcepts = concepts.filter(
    (c) => !graphSearch.trim() || c.label.toLowerCase().includes(graphSearch.trim().toLowerCase()),
  );
  const visibleEdges = edges.filter((e) => graphFilter === 'all' || e.kind === graphFilter);

  const canvasBounds = useMemo(() => {
    let maxX = 760;
    let maxY = 440;
    for (const node of filteredConcepts) {
      maxX = Math.max(maxX, node.position.x + 240);
      maxY = Math.max(maxY, node.position.y + 120);
    }
    return { width: maxX, height: maxY };
  }, [filteredConcepts]);

  const handleCreateConcept = async () => {
    const code = newConceptCode.trim();
    const label = newConceptLabel.trim();
    if (!code || !label) {
      toast.warning('请填写概念编码与名称');
      return;
    }
    setCreatingConcept(true);
    try {
      if (isLiveMode) {
        await kbApi.createConcept(kbId, {
          concept_code: code,
          canonical_label: label,
          parent_concept_uid: newConceptParent === 'none' ? undefined : newConceptParent,
          relation_kind: 'is_a',
          review_status: 'APPROVED',
        });
        setCreateConceptOpen(false);
        setNewConceptCode('');
        setNewConceptLabel('');
        setNewConceptParent('none');
        onRefresh();
        toast.success(`已创建概念「${label}」`);
      } else {
        onConceptsChange((prev) => [
          ...prev,
          {
            conceptUid: `con-${Date.now()}`,
            conceptCode: code,
            label,
            category: '受控对象',
            subtitle: code,
            reviewStatus: 'APPROVED',
            parentConceptUid: newConceptParent === 'none' ? null : newConceptParent,
            relationKind: 'is_a',
            aliases: [],
            attributes: {},
            position: {
              x: 60 + (prev.length % 3) * 230,
              y: 60 + Math.floor(prev.length / 3) * 160,
            },
            tone: 'default',
          },
        ]);
        setCreateConceptOpen(false);
        setNewConceptCode('');
        setNewConceptLabel('');
        setNewConceptParent('none');
        toast.success(`已创建概念「${label}」`);
      }
    } catch (err) {
      toast.error(`创建概念失败：${formatApiError(err, '请求异常')}`);
    } finally {
      setCreatingConcept(false);
    }
  };

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-y-auto overscroll-contain lg:flex-row lg:overflow-hidden">
      <div className="flex min-w-0 flex-1 flex-col gap-3 bg-[var(--nw-page-bg)] p-3.5 sm:p-5 lg:overflow-hidden">
        {errorBanner}
        <div className="flex shrink-0 flex-wrap items-center justify-between gap-2.5">
          <div className="flex w-full flex-wrap items-center gap-2 sm:w-auto">
            <SearchInput
              value={graphSearch}
              onChange={setGraphSearch}
              placeholder="定位概念或条款..."
              className="w-full sm:w-[220px]"
            />
            <SegmentedControl
              value={graphFilter}
              onChange={setGraphFilter}
              size="sm"
              aria-label="按关系类型筛选"
              options={[
                { value: 'all', label: '全部' },
                { value: 'apply', label: '适用' },
                { value: 'amend', label: '修订' },
                { value: 'cite', label: '引用' },
              ]}
            />
          </div>
          <div className="flex items-center gap-2">
            <Button variant="outline" size="sm" onClick={() => setCreateConceptOpen(true)}>
              <Plus className="size-3.5" />
              新增概念
            </Button>
            <div className="inline-flex h-8 items-center gap-1 rounded-lg border border-[var(--nw-border-strong)] bg-card px-1">
              <button
                type="button"
                aria-label="缩小图谱"
                onClick={() => setGraphZoom((z) => Math.max(80, z - 10))}
                className="inline-flex size-6 cursor-pointer items-center justify-center rounded-sm hover:bg-muted"
              >
                <Minus className="size-3.5" />
              </button>
              <span className="w-10 text-center text-xs tabular-nums">{graphZoom}%</span>
              <button
                type="button"
                aria-label="放大图谱"
                onClick={() => setGraphZoom((z) => Math.min(130, z + 10))}
                className="inline-flex size-6 cursor-pointer items-center justify-center rounded-sm hover:bg-muted"
              >
                <Plus className="size-3.5" />
              </button>
            </div>
          </div>
        </div>

        <div className="relative min-h-[320px] flex-1 overflow-auto overscroll-contain rounded-xl border border-border bg-card p-4 sm:min-h-[400px] sm:p-6">
          {filteredConcepts.length === 0 ? (
            <EmptyState
              compact
              title="暂无匹配的概念节点"
              description="可清空搜索词，或点击「新增概念」创建第一个概念。"
            />
          ) : (
            <div
              style={{
                width: `${canvasBounds.width}px`,
                height: `${canvasBounds.height}px`,
                transform: `scale(${graphZoom / 100})`,
                transformOrigin: 'top left',
              }}
              className="relative"
            >
              <svg
                className="pointer-events-none absolute inset-0 h-full w-full"
                viewBox={`0 0 ${canvasBounds.width} ${canvasBounds.height}`}
                aria-hidden="true"
              >
                {visibleEdges.map((edge) => {
                  const src = conceptByUid.get(edge.sourceUid);
                  const dst = conceptByUid.get(edge.targetUid);
                  if (!src || !dst) return null;
                  const x1 = src.position.x + 92;
                  const y1 = src.position.y + 38;
                  const x2 = dst.position.x + 92;
                  const y2 = dst.position.y + 38;
                  const color =
                    edge.kind === 'apply'
                      ? 'var(--primary)'
                      : edge.kind === 'amend'
                        ? 'var(--nw-warning-strong)'
                        : edge.kind === 'cite'
                          ? 'var(--nw-private)'
                          : 'var(--nw-text-tertiary)';
                  return (
                    <g key={edge.id}>
                      <line x1={x1} y1={y1} x2={x2} y2={y2} stroke={color} strokeWidth="2" />
                      <rect
                        x={(x1 + x2) / 2 - 32}
                        y={(y1 + y2) / 2 - 11}
                        width="64"
                        height="22"
                        rx="6"
                        fill="var(--card)"
                        stroke={color}
                        strokeWidth="1"
                      />
                      <text
                        x={(x1 + x2) / 2}
                        y={(y1 + y2) / 2 + 4}
                        textAnchor="middle"
                        fill={color}
                        fontSize="11"
                        fontWeight="500"
                      >
                        {edge.label}
                      </text>
                    </g>
                  );
                })}
              </svg>

              {filteredConcepts.map((node) => {
                const selected = node.conceptUid === (selectedConcept?.conceptUid ?? '');
                return (
                  <button
                    key={node.conceptUid}
                    type="button"
                    onClick={() => setSelectedConceptUid(node.conceptUid)}
                    style={{ left: node.position.x, top: node.position.y }}
                    className={cn(
                      'absolute flex w-[184px] cursor-pointer flex-col gap-1 rounded-xl border bg-card p-3.5 text-left transition-colors',
                      selected
                        ? 'border-2 border-primary bg-[var(--nw-surface-muted)]'
                        : node.tone === 'warning'
                          ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)]'
                          : node.tone === 'violet'
                            ? 'border-[var(--nw-private-border)] bg-[var(--nw-private-bg)]'
                            : 'border-border hover:border-[var(--nw-border-strong)]',
                    )}
                  >
                    <div className="flex items-center justify-between gap-2">
                      <span className="truncate text-ui font-semibold text-foreground">
                        {node.label}
                      </span>
                      <StatusBadge
                        dense
                        tone={
                          node.tone === 'primary'
                            ? 'info'
                            : node.tone === 'warning'
                              ? 'warning'
                              : node.tone === 'violet'
                                ? 'violet'
                                : 'neutral'
                        }
                      >
                        {node.category}
                      </StatusBadge>
                    </div>
                    <span className="truncate text-[11px] text-muted-foreground">
                      {node.subtitle}
                    </span>
                  </button>
                );
              })}
            </div>
          )}
        </div>
      </div>

      {selectedConcept && (
        <aside className="flex w-full shrink-0 flex-col gap-4 border-t border-border bg-card p-4 sm:p-5 lg:w-[312px] lg:overflow-y-auto lg:overscroll-contain lg:border-t-0 lg:border-l">
          <div className="flex items-start justify-between gap-2">
            <div className="min-w-0">
              <h2 className="truncate text-base font-semibold text-foreground">
                {selectedConcept.label}
              </h2>
              <span className="text-xs text-muted-foreground">{selectedConcept.category}</span>
            </div>
            <StatusBadge tone={selectedConcept.reviewStatus === 'APPROVED' ? 'success' : 'info'}>
              {selectedConcept.reviewStatus === 'APPROVED' ? '已生效' : '待审核'}
            </StatusBadge>
          </div>

          <div className="flex flex-col gap-2">
            <span className="text-xs font-semibold text-foreground">概念属性</span>
            {Object.entries(selectedConcept.attributes).length === 0 ? (
              <span className="rounded-lg bg-muted px-3 py-2 text-xs text-muted-foreground">
                暂无扩展属性
              </span>
            ) : (
              <InfoPanel
                items={Object.entries(selectedConcept.attributes).map(([k, v]) => ({
                  key: k,
                  label: k,
                  value: String(v),
                }))}
              />
            )}
          </div>

          <div className="flex flex-col gap-2">
            <span className="text-xs font-semibold text-foreground">同义词与简称</span>
            <div className="flex flex-wrap gap-1.5">
              {selectedConcept.aliases.length > 0 ? (
                selectedConcept.aliases.map((a) => (
                  <StatusBadge key={a} tone="neutral">
                    {a}
                  </StatusBadge>
                ))
              ) : (
                <span className="text-xs text-muted-foreground">暂无别名</span>
              )}
            </div>
          </div>

          <div className="mt-auto flex gap-2 border-t border-border pt-3">
            <Button size="sm" className="flex-1" onClick={onOpenCreateRelation}>
              新增关系
            </Button>
          </div>
        </aside>
      )}

      <Dialog open={createConceptOpen} onOpenChange={setCreateConceptOpen}>
        <DialogContent className="sm:max-w-[460px]">
          <DialogHeader>
            <DialogTitle>新增业务概念</DialogTitle>
            <DialogDescription>创建用于关联条款和规则的统一概念名称。</DialogDescription>
          </DialogHeader>
          <div className="flex flex-col gap-4">
            <FormField id="new-concept-code" label="概念编码（英文标识）" required>
              <Input
                id="new-concept-code"
                value={newConceptCode}
                onChange={(e) => setNewConceptCode(e.target.value)}
                placeholder="例如：data_export_control"
                {...IDENTIFIER_INPUT_PROPS}
              />
            </FormField>
            <FormField id="new-concept-label" label="概念名称" required>
              <Input
                id="new-concept-label"
                value={newConceptLabel}
                onChange={(e) => setNewConceptLabel(e.target.value)}
                placeholder="例如：敏感数据导出控制"
              />
            </FormField>
            <div className="flex flex-col gap-1.5">
              <span className="text-xs font-medium text-muted-foreground">上级概念（可选）</span>
              <Select
                value={newConceptParent}
                items={[
                  { value: 'none', label: '无（设为顶级概念）' },
                  ...concepts.map((c) => ({ value: c.conceptUid, label: c.label })),
                ]}
                onValueChange={(next) => {
                  if (typeof next === 'string') setNewConceptParent(next);
                }}
              >
                <SelectTrigger aria-label="上级概念" className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="none">无（设为顶级概念）</SelectItem>
                  {concepts.map((c) => (
                    <SelectItem key={c.conceptUid} value={c.conceptUid}>
                      {c.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
          </div>
          <DialogFooter>
            <Button
              variant="outline"
              size="sm"
              disabled={creatingConcept}
              onClick={() => setCreateConceptOpen(false)}
            >
              取消
            </Button>
            <Button size="sm" loading={creatingConcept} onClick={() => void handleCreateConcept()}>
              创建概念
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
