import { useSyncExternalStore } from 'react';

/** 响应式断点约定：移动端 <768 / 平板 ≥768 / 笔记本 ≥1024 / 桌面 ≥1280。 */
export const breakpoints = {
  mobile: 640,
  tablet: 768,
  laptop: 1024,
  desktop: 1280,
} as const;

function getFallbackMatch(minPx: number): boolean {
  if (typeof window === 'undefined') return true;
  const width = window.innerWidth || 1280;
  return width >= minPx;
}

/** 响应式最小宽度监听 Hook；在无 matchMedia 的 jsdom 环境下平滑降级到 window.innerWidth。 */
export function useMinWidth(minPx: number): boolean {
  const query = `(min-width: ${minPx}px)`;

  return useSyncExternalStore(
    (onStoreChange) => {
      if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') {
        return () => {};
      }
      const mql = window.matchMedia(query);
      if (!mql) return () => {};
      const listener = () => onStoreChange();
      if (typeof mql.addEventListener === 'function') {
        mql.addEventListener('change', listener);
        return () => mql.removeEventListener('change', listener);
      }
      if (typeof mql.addListener === 'function') {
        mql.addListener(listener);
        return () => mql.removeListener(listener);
      }
      return () => {};
    },
    () => {
      if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') {
        return getFallbackMatch(minPx);
      }
      const mql = window.matchMedia(query);
      if (!mql || typeof mql.matches !== 'boolean') {
        return getFallbackMatch(minPx);
      }
      return mql.matches;
    },
    () => true,
  );
}
