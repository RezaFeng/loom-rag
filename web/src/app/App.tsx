import { AnimateUIProvider } from '@animate-ui/react/provider';
import { QueryClientProvider } from '@tanstack/react-query';
import { ConsoleApp } from '@/app/ConsoleApp';
import { queryClient } from '@/app/queryClient';
import { ConfirmDialogHost } from '@/components/ConfirmDialog';
import { RootErrorBoundary } from '@/components/ErrorBoundary';
import { Toaster } from '@/components/ui/sonner';
import { TooltipProvider } from '@/components/ui/tooltip';

export function App() {
  return (
    <AnimateUIProvider tempo={0.75} checkAnimation="pop" reducedMotion="user">
      <TooltipProvider>
        <QueryClientProvider client={queryClient}>
          <RootErrorBoundary>
            <ConsoleApp />
            <ConfirmDialogHost />
            <Toaster position="bottom-right" richColors />
          </RootErrorBoundary>
        </QueryClientProvider>
      </TooltipProvider>
    </AnimateUIProvider>
  );
}

export default App;
