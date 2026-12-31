import { create } from 'zustand';
import { persist } from 'zustand/middleware';

interface UiState {
  sidebarOpen: boolean;
  setSidebarOpen: (open: boolean) => void;
  toggleSidebar: () => void;
}

const DEFAULT_UI_STATE = {
  sidebarOpen: false,
};

export const useUiStore = create<UiState>()(
  persist(
    (set) => ({
      ...DEFAULT_UI_STATE,
      setSidebarOpen: (open) => set({ sidebarOpen: open }),
      toggleSidebar: () => set((s) => ({ sidebarOpen: !s.sidebarOpen })),
    }),
    {
      name: 'rag_pro_console_ui_v1',
      merge: (persisted, current) => ({
        ...current,
        ...DEFAULT_UI_STATE,
        ...(typeof persisted === 'object' && persisted !== null ? persisted : {}),
      }),
    },
  ),
);
