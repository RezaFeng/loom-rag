import { Component, type ErrorInfo, type ReactNode } from 'react';
import { Button } from '@/components/ui/button';

interface ErrorBoundaryState {
  hasError: boolean;
  message: string;
}

export class RootErrorBoundary extends Component<{ children: ReactNode }, ErrorBoundaryState> {
  state: ErrorBoundaryState = { hasError: false, message: '' };

  static getDerivedStateFromError(error: Error): ErrorBoundaryState {
    return { hasError: true, message: error?.message || '页面发生未预期异常' };
  }

  componentDidCatch(_error: Error, _info: ErrorInfo) {
    // 生产环境下避免向控制台输出敏感上下文
  }

  render() {
    if (!this.state.hasError) {
      return this.props.children;
    }

    return (
      <div className="flex h-dvh w-full items-center justify-center bg-[var(--nw-page-bg)] p-6">
        <div className="flex max-w-md flex-col gap-3 rounded-xl border border-border bg-card p-6 text-foreground">
          <h1 className="text-base font-semibold">控制台页面渲染异常</h1>
          <p className="text-ui text-muted-foreground">{this.state.message}</p>
          <div className="flex items-center gap-2 pt-2">
            <Button onClick={() => window.location.reload()}>刷新页面</Button>
            <Button
              variant="outline"
              onClick={() => {
                window.location.href = '/console/';
              }}
            >
              返回首页
            </Button>
          </div>
        </div>
      </div>
    );
  }
}
