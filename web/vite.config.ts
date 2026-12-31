import fs from 'node:fs';
import path from 'node:path';
import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import type { Plugin } from 'vite';
import { defineConfig } from 'vitest/config';

function resolveTransitiveRenderer(presetPkg: string, rendererDir: string): string | null {
  try {
    const presetRealDir = path.dirname(
      fs.realpathSync(path.resolve(__dirname, `./node_modules/${presetPkg}`)),
    );
    return fs.realpathSync(path.join(presetRealDir, rendererDir, 'dist/index.js'));
  } catch {
    return null;
  }
}

const UNUSED_RENDERER_STUBS: Record<string, string> = {
  '@file-viewer/renderer-hangul': `export const hangulRenderer = { id: 'file-viewer-renderer-hangul', label: 'Disabled Hangul renderer', definitions: [], handlers: [] }; export default hangulRenderer;`,
  '@file-viewer/renderer-wordperfect': `export const wordPerfectRenderer = { id: 'file-viewer-renderer-wordperfect', label: 'Disabled WordPerfect renderer', definitions: [], handlers: [] }; export const wordperfectRenderer = wordPerfectRenderer; export default wordPerfectRenderer;`,
  '@file-viewer/renderer-media': `export const mediaRenderer = { id: 'file-viewer-renderer-media', label: 'Disabled Media renderer', definitions: [], handlers: [] }; export default mediaRenderer;`,
  heic2any: `export default async function heic2any() { throw new Error('HEIC preview is disabled in offline console build'); }`,
};

function stubUnusedFileViewerModules(): Plugin {
  return {
    name: 'stub-unused-file-viewer-modules',
    enforce: 'pre',
    resolveId(id) {
      if (Object.prototype.hasOwnProperty.call(UNUSED_RENDERER_STUBS, id)) {
        return `\0stub:${id}`;
      }
      return null;
    },
    load(id) {
      if (id.startsWith('\0stub:')) {
        const key = id.slice('\0stub:'.length);
        return UNUSED_RENDERER_STUBS[key] ?? null;
      }
      return null;
    },
  };
}

const transitiveRendererAliases = [
  ['@file-viewer/renderer-pdf', '@file-viewer/preset-office', 'renderer-pdf'],
  ['@file-viewer/renderer-word', '@file-viewer/preset-office', 'renderer-word'],
  ['@file-viewer/renderer-spreadsheet', '@file-viewer/preset-office', 'renderer-spreadsheet'],
  ['@file-viewer/renderer-presentation', '@file-viewer/preset-office', 'renderer-presentation'],
  ['@file-viewer/renderer-ofd', '@file-viewer/preset-office', 'renderer-ofd'],
  ['@file-viewer/renderer-image', '@file-viewer/preset-lite', 'renderer-image'],
]
  .map(([pkg, preset, dir]) => {
    const resolved = resolveTransitiveRenderer(preset, dir);
    return resolved
      ? { find: new RegExp(`^${pkg.replace('/', '\\/')}$`), replacement: resolved }
      : null;
  })
  .filter((entry): entry is { find: RegExp; replacement: string } => entry !== null);

export default defineConfig({
  base: '/console/',
  plugins: [stubUnusedFileViewerModules(), react(), tailwindcss()],
  resolve: {
    alias: [
      {
        find: '@file-viewer/renderer-iwork',
        replacement: path.resolve(__dirname, './src/lib/empty-iwork-renderer.ts'),
      },
      ...transitiveRendererAliases,
      {
        find: '@',
        replacement: path.resolve(__dirname, './src'),
      },
    ],
  },
  server: {
    port: 5173,
    watch: {
      ignored: ['**/dist/**', '**/public/file-viewer/**', '**/public/office-fonts/**'],
    },
    proxy: {
      '/v1': {
        target: 'http://127.0.0.1:8080',
        changeOrigin: true,
      },
      '/mcp': {
        target: 'http://127.0.0.1:8080',
        changeOrigin: true,
      },
    },
  },
  build: {
    outDir: 'dist',
    emptyOutDir: true,
    target: 'es2022',
    sourcemap: false,
    rollupOptions: {
      output: {
        manualChunks(id) {
          if (
            id.includes('node_modules/react/') ||
            id.includes('node_modules/react-dom/') ||
            id.includes('node_modules/scheduler/')
          ) {
            return 'vendor-react';
          }
          if (id.includes('node_modules/@base-ui/') || id.includes('node_modules/@floating-ui/')) {
            return 'vendor-base-ui';
          }
          return undefined;
        },
      },
    },
  },
  test: {
    environment: 'jsdom',
    globals: true,
    setupFiles: ['./tests/setup.ts'],
    css: false,
    testTimeout: 20000,
    poolOptions: {
      forks: {
        maxForks: 2,
      },
      threads: {
        maxThreads: 2,
      },
    },
  },
});
