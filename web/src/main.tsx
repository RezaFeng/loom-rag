import '@fontsource-variable/inter';
import '@fontsource-variable/noto-sans-sc';
import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import { Tooltip } from '@base-ui/react/tooltip';
import { AppToastProvider } from '@/components/ui/toast';
import { RootErrorBoundary } from '@/components/ui/error-boundary';
import { App } from '@/App';
import '@/index.css';

const rootEl = document.getElementById('root');
if (!rootEl) {
  throw new Error('Root element #root not found');
}

createRoot(rootEl).render(
  <StrictMode>
    <Tooltip.Provider delay={250}>
      <AppToastProvider>
        <RootErrorBoundary>
          <App />
        </RootErrorBoundary>
      </AppToastProvider>
    </Tooltip.Provider>
  </StrictMode>,
);
