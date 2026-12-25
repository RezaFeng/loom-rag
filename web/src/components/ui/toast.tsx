import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState, type ReactNode } from 'react';
import { CheckCircle2, Info, TriangleAlert, X } from 'lucide-react';
import { cn } from '@/lib/utils';

type ToastTone = 'success' | 'info' | 'warning' | 'danger';

interface ToastEntry {
  id: number;
  title: string;
  tone: ToastTone;
}

interface ToastContextValue {
  pushToast: (title: string, tone?: ToastTone) => void;
}

const ToastContext = createContext<ToastContextValue>({ pushToast: () => {} });

let nextToastId = 1;

export function useToast() {
  return useContext(ToastContext);
}

export function AppToastProvider({ children }: { children: ReactNode }) {
  const [items, setItems] = useState<ToastEntry[]>([]);
  const timersRef = useRef<Map<number, number>>(new Map());

  useEffect(() => {
    const timers = timersRef.current;
    return () => {
      for (const timerId of timers.values()) {
        window.clearTimeout(timerId);
      }
      timers.clear();
    };
  }, []);

  const dismiss = useCallback((id: number) => {
    const existing = timersRef.current.get(id);
    if (existing !== undefined) {
      window.clearTimeout(existing);
      timersRef.current.delete(id);
    }
    setItems((prev) => prev.filter((item) => item.id !== id));
  }, []);

  const pushToast = useCallback((title: string, tone: ToastTone = 'info') => {
    const id = nextToastId++;
    setItems((prev) => [...prev.slice(-3), { id, title, tone }]);
    const timerId = window.setTimeout(() => {
      timersRef.current.delete(id);
      setItems((prev) => prev.filter((item) => item.id !== id));
    }, 3600);
    timersRef.current.set(id, timerId);
  }, []);

  const contextValue = useMemo(() => ({ pushToast }), [pushToast]);

  return (
    <ToastContext.Provider value={contextValue}>
      {children}
      <div
        role="status"
        aria-live="polite"
        className="fixed bottom-5 right-5 z-60 flex flex-col gap-2 pointer-events-none max-w-[360px]"
      >
        {items.map((item) => {
          const Icon =
            item.tone === 'success'
              ? CheckCircle2
              : item.tone === 'warning' || item.tone === 'danger'
                ? TriangleAlert
                : Info;
          return (
            <div
              key={item.id}
              className={cn(
                'pointer-events-auto flex items-center gap-2.5 px-3.5 py-2.5 rounded-[10px] border bg-canvas shadow-[0_8px_24px_rgba(16,31,69,0.12)] text-[13px] font-medium transition-opacity duration-150',
                item.tone === 'success' && 'border-semantic-success-border text-semantic-success-ink',
                item.tone === 'warning' && 'border-semantic-warning-border text-semantic-warning-ink',
                item.tone === 'danger' && 'border-semantic-danger-border text-semantic-danger-ink',
                item.tone === 'info' && 'border-border-control text-nw-ink',
              )}
            >
              <Icon className="w-4 h-4 shrink-0" strokeWidth={1.75} />
              <span className="flex-1 text-nw-ink">{item.title}</span>
              <button
                type="button"
                aria-label="关闭通知"
                onClick={() => dismiss(item.id)}
                className="text-nw-muted [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-ink"
              >
                <X className="w-3.5 h-3.5" strokeWidth={1.75} />
              </button>
            </div>
          );
        })}
      </div>
    </ToastContext.Provider>
  );
}
