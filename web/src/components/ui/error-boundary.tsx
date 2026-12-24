import { Component, type ErrorInfo, type ReactNode } from 'react';
import { AppButton } from '@/components/ui/button';

interface ErrorBoundaryState {
  hasError: boolean;
  message: string;
}

export class RootErrorBoundary extends Component<{ children: ReactNode }, ErrorBoundaryState> {
  state: ErrorBoundaryState = { hasError: false, message: '' };

  static getDerivedStateFromError(error: Error): ErrorBoundaryState {
    return { hasError: true, message: error.message || '页面渲染发生异常' };
  }

  componentDidCatch(_error: Error, _info: ErrorInfo): void {
    // Error captured and displayed via fallback UI without crashing host window
  }

  render() {
    if (this.state.hasError) {
      return (
        <div className="h-screen w-screen bg-page-bg flex items-center justify-center p-6">
          <div className="max-w-[460px] w-full bg-canvas border border-border-control rounded-[12px] p-6 flex flex-col gap-3">
            <h1 className="text-[16px] font-semibold text-nw-ink">界面遇到异常</h1>
            <p className="text-[13px] text-nw-body">{this.state.message}</p>
            <div className="flex justify-end pt-2">
              <AppButton
                variant="primary"
                size="sm"
                onClick={() => {
                  this.setState({ hasError: false, message: '' });
                }}
              >
                重新加载界面
              </AppButton>
            </div>
          </div>
        </div>
      );
    }
    return this.props.children;
  }
}
