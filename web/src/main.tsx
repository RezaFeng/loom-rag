import '@fontsource-variable/inter';
import '@fontsource-variable/noto-sans-sc';
import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { Tooltip } from '@base-ui/react/tooltip';
import { AppToastProvider } from '@/components/ui/toast';
import { RootErrorBoundary } from '@/components/ui/error-boundary';
import { App } from '@/App';
import '@/index.css';

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      staleTime: 15_000,
      retry: 0,
    },
  },
});

const rootEl = document.getElementById('root');
if (!rootEl) {
  throw new Error('Root element #root not found');
}

createRoot(rootEl).render(
  <StrictMode>
    <QueryClientProvider client={queryClient}>
      <Tooltip.Provider delay={250}>
        <AppToastProvider>
          <RootErrorBoundary>
            <App />
          </RootErrorBoundary>
        </AppToastProvider>
      </Tooltip.Provider>
    </QueryClientProvider>
  </StrictMode>,
);
