import { afterEach, describe, expect, it, vi } from 'vitest';
import { copyText } from '@/utils/clipboard';

describe('copyText (局域网 HTTP 兼容)', () => {
  const originalClipboard = navigator.clipboard;
  const originalExecCommand = document.execCommand;

  afterEach(() => {
    Object.defineProperty(navigator, 'clipboard', {
      configurable: true,
      value: originalClipboard,
    });
    document.execCommand = originalExecCommand;
    vi.restoreAllMocks();
  });

  it('在 clipboard API 不可用时回退到 execCommand("copy")', async () => {
    Object.defineProperty(navigator, 'clipboard', {
      configurable: true,
      value: undefined,
    });
    const execSpy = vi.fn(() => true);
    document.execCommand = execSpy;

    const ok = await copyText('http://10.0.0.5:8080/mcp?kb_id=*');
    expect(ok).toBe(true);
    expect(execSpy).toHaveBeenCalledWith('copy');
  });

  it('在 clipboard API 抛错时回退到选区复制', async () => {
    Object.defineProperty(navigator, 'clipboard', {
      configurable: true,
      value: {
        writeText: vi.fn().mockRejectedValue(new Error('not allowed')),
      },
    });
    const execSpy = vi.fn(() => true);
    document.execCommand = execSpy;

    const ok = await copyText('secret-token');
    expect(ok).toBe(true);
    expect(execSpy).toHaveBeenCalledWith('copy');
  });

  it('空字符串直接返回 false', async () => {
    expect(await copyText('')).toBe(false);
  });
});
