/** 在非安全上下文（如局域网明文 HTTP）下 navigator.clipboard 不可用时，回退到选区复制。 */
function copyViaSelection(text: string): boolean {
  if (typeof document === 'undefined' || !text) return false;
  // 若当前焦点位于弹窗内，临时节点需挂到弹窗内以避免 inert / 焦点陷阱阻断选中
  const active = document.activeElement instanceof HTMLElement ? document.activeElement : null;
  const host = (active?.closest('[role="dialog"]') as HTMLElement | null) ?? document.body;

  const area = document.createElement('textarea');
  area.value = text;
  area.setAttribute('readonly', '');
  area.style.position = 'fixed';
  area.style.top = '-9999px';
  area.style.left = '-9999px';
  area.style.opacity = '0';
  host.appendChild(area);
  area.focus({ preventScroll: true });
  area.select();
  area.setSelectionRange(0, text.length);

  try {
    return document.execCommand('copy');
  } catch {
    return false;
  } finally {
    host.removeChild(area);
    if (active?.isConnected) {
      active.focus({ preventScroll: true });
    }
  }
}

/** 复制纯文本：优先异步 Clipboard API，不可用或失败时回退到选区复制。 */
export async function copyText(text: string): Promise<boolean> {
  if (!text) return false;
  if (typeof navigator !== 'undefined' && navigator.clipboard?.writeText) {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch {
      // 安全限制或权限被拒时继续走选区复制回退
    }
  }
  return copyViaSelection(text);
}
