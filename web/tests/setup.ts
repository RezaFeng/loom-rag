import '@testing-library/jest-dom/vitest';
import { cleanup, configure } from '@testing-library/react';
import { afterEach } from 'vitest';

configure({ asyncUtilTimeout: 5000 });

afterEach(() => {
  cleanup();
});

// Node 26 内置 WebStorage 实验属性可能遮蔽 jsdom localStorage，导致 getItem/removeItem 不可用
if (typeof window !== 'undefined' && typeof window.localStorage?.getItem !== 'function') {
  const store = new Map<string, string>();
  const memoryStorage: Storage = {
    get length() {
      return store.size;
    },
    clear() {
      store.clear();
    },
    getItem(key: string) {
      return store.has(key) ? store.get(key)! : null;
    },
    key(index: number) {
      return Array.from(store.keys())[index] ?? null;
    },
    removeItem(key: string) {
      store.delete(key);
    },
    setItem(key: string, value: string) {
      store.set(key, String(value));
    },
  };
  Object.defineProperty(window, 'localStorage', {
    configurable: true,
    writable: true,
    value: memoryStorage,
  });
  Object.defineProperty(globalThis, 'localStorage', {
    configurable: true,
    writable: true,
    value: memoryStorage,
  });
}

if (typeof window !== 'undefined' && !window.matchMedia) {
  Object.defineProperty(window, 'matchMedia', {
    writable: true,
    value: (query: string) => {
      const minMatch = /\(min-width:\s*(\d+)px\)/.exec(query);
      const maxMatch = /\(max-width:\s*(\d+)px\)/.exec(query);
      const defaultDesktopWidth = 1440;
      const matches = minMatch
        ? defaultDesktopWidth >= Number(minMatch[1])
        : maxMatch
          ? defaultDesktopWidth <= Number(maxMatch[1])
          : false;
      return {
        matches,
        media: query,
        onchange: null,
        addListener: () => {},
        removeListener: () => {},
        addEventListener: () => {},
        removeEventListener: () => {},
        dispatchEvent: () => false,
      };
    },
  });
}

if (typeof globalThis.ResizeObserver === 'undefined') {
  class ResizeObserverStub {
    observe() {}
    unobserve() {}
    disconnect() {}
  }
  globalThis.ResizeObserver = ResizeObserverStub;
}

if (typeof globalThis.IntersectionObserver === 'undefined') {
  class IntersectionObserverStub {
    observe() {}
    unobserve() {}
    disconnect() {}
    takeRecords() {
      return [];
    }
  }
  globalThis.IntersectionObserver =
    IntersectionObserverStub as unknown as typeof IntersectionObserver;
}

if (typeof Element !== 'undefined' && !Element.prototype.scrollTo) {
  Element.prototype.scrollTo = () => {};
}

if (typeof globalThis.KeyframeEffect === 'undefined') {
  class KeyframeEffectStub {
    constructor(
      public target: Element | null,
      public keyframes: Keyframe[] | PropertyIndexedKeyframes | null,
      public options?: number | KeyframeEffectOptions,
    ) {}
  }
  globalThis.KeyframeEffect = KeyframeEffectStub as unknown as typeof KeyframeEffect;
}

if (typeof globalThis.Animation === 'undefined') {
  class AnimationStub {
    effect: KeyframeEffect | null;
    currentTime: number | null = 0;
    playbackRate = 1;
    playState = 'finished';
    finished = Promise.resolve(this);
    ready = Promise.resolve(this);
    constructor(effect: KeyframeEffect | null = null) {
      this.effect = effect;
    }
    cancel() {}
    commitStyles() {}
    finish() {}
    play() {}
    pause() {}
    reverse() {}
    updatePlaybackRate(rate: number) {
      this.playbackRate = rate;
    }
    addEventListener() {}
    removeEventListener() {}
  }
  globalThis.Animation = AnimationStub as unknown as typeof Animation;
}

if (typeof Element !== 'undefined' && !Element.prototype.animate) {
  Element.prototype.animate = () => new globalThis.Animation();
}

if (typeof Element !== 'undefined' && !Element.prototype.getAnimations) {
  Element.prototype.getAnimations = () => [];
}

if (typeof globalThis.SVGGeometryElement === 'undefined') {
  globalThis.SVGGeometryElement = (typeof SVGElement !== 'undefined'
    ? SVGElement
    : HTMLElement) as unknown as typeof SVGGeometryElement;
}

if (typeof Element !== 'undefined' && !Element.prototype.hasPointerCapture) {
  Element.prototype.hasPointerCapture = () => false;
  Element.prototype.setPointerCapture = () => {};
  Element.prototype.releasePointerCapture = () => {};
}

if (typeof window !== 'undefined' && typeof window.PointerEvent === 'undefined') {
  (window as unknown as { PointerEvent: typeof MouseEvent }).PointerEvent = window.MouseEvent;
}
