/**
 * Zero-dependency top-layer overlays: hover/focus tooltips, floating toasts,
 * and safe modal light-dismiss. All elements degrade gracefully when Popover
 * API is absent.
 */

export type ToastKind = 'info' | 'success' | 'error';

const SVG_NS = 'http://www.w3.org/2000/svg';

function supportsPopover(): boolean {
  return typeof HTMLElement !== 'undefined'
    && Object.prototype.hasOwnProperty.call(HTMLElement.prototype, 'popover');
}

function isPopoverOpen(el: HTMLElement | null): boolean {
  if (!el) return false;
  if (!supportsPopover()) return el.classList.contains('is-open');
  try {
    return el.matches(':popover-open');
  } catch {
    return false;
  }
}

function openPopoverTop(el: HTMLElement, forcePromote: boolean): void {
  if (!supportsPopover()) {
    el.classList.add('is-open');
    return;
  }
  let open = isPopoverOpen(el);
  if (open && forcePromote) {
    try { el.hidePopover(); } catch { /* ignore */ }
    open = false;
  }
  if (!open) {
    try { el.showPopover(); } catch { /* ignore */ }
  }
}

function closePopover(el: HTMLElement | null): void {
  if (!el) return;
  if (!supportsPopover()) {
    el.classList.remove('is-open');
    return;
  }
  if (isPopoverOpen(el)) {
    try { el.hidePopover(); } catch { /* ignore */ }
  }
}

function createSvgIcon(kind: ToastKind | 'close'): SVGSVGElement {
  const svg = document.createElementNS(SVG_NS, 'svg');
  const size = kind === 'close' ? '14' : '16';
  svg.setAttribute('width', size);
  svg.setAttribute('height', size);
  svg.setAttribute('viewBox', '0 0 24 24');
  svg.setAttribute('fill', 'none');
  svg.setAttribute('stroke', 'currentColor');
  svg.setAttribute('stroke-width', '2');
  svg.setAttribute('stroke-linecap', 'round');
  svg.setAttribute('stroke-linejoin', 'round');
  svg.setAttribute('aria-hidden', 'true');

  const add = (tag: string, attrs: Record<string, string>) => {
    const node = document.createElementNS(SVG_NS, tag);
    for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
    svg.appendChild(node);
  };

  if (kind === 'close') {
    add('path', { d: 'M18 6 6 18' });
    add('path', { d: 'm6 6 12 12' });
  } else if (kind === 'success') {
    add('circle', { cx: '12', cy: '12', r: '10' });
    add('path', { d: 'm9 12 2 2 4-4' });
  } else if (kind === 'error') {
    add('circle', { cx: '12', cy: '12', r: '10' });
    add('line', { x1: '12', x2: '12', y1: '8', y2: '12' });
    add('line', { x1: '12', x2: '12.01', y1: '16', y2: '16' });
  } else {
    add('circle', { cx: '12', cy: '12', r: '10' });
    add('path', { d: 'M12 16v-4' });
    add('path', { d: 'M12 8h.01' });
  }
  return svg;
}

function normalizeLabel(value: string | null | undefined): string {
  return (value ?? '').replace(/\s+/g, ' ').trim().toLowerCase();
}

function accessibleNameOf(el: HTMLElement): string {
  const ariaLabel = el.getAttribute('aria-label');
  if (ariaLabel && ariaLabel.trim()) return normalizeLabel(ariaLabel);
  return normalizeLabel(el.textContent);
}

/* ---------- Top-layer Hover / Focus Tooltips ---------- */

const TOOLTIP_ID = 'sidear-hover-tip';

export function installHoverTooltips(): () => void {
  if (typeof document === 'undefined' || typeof window === 'undefined') {
    return () => {};
  }

  let tipEl: HTMLDivElement | null = null;
  let activeTrigger: HTMLElement | null = null;
  let ownedDescribedBy = false;
  let showTimer: ReturnType<typeof setTimeout> | undefined;
  let hideTimer: ReturnType<typeof setTimeout> | undefined;
  let attrObserver: MutationObserver | null = null;
  let lastInputKeyboard = false;

  const ensureTip = (): HTMLDivElement | null => {
    if (tipEl && document.body?.contains(tipEl)) return tipEl;
    if (!document.body) return null;
    const el = document.createElement('div');
    el.id = TOOLTIP_ID;
    el.className = supportsPopover() ? 'ui-tooltip' : 'ui-tooltip ui-popover-fallback';
    el.setAttribute('role', 'tooltip');
    if (supportsPopover()) el.setAttribute('popover', 'manual');
    el.addEventListener('mouseenter', () => clearTimeout(hideTimer));
    el.addEventListener('mouseleave', () => scheduleHide(110));
    document.body.appendChild(el);
    tipEl = el;
    return el;
  };

  const clearTriggerAria = () => {
    if (activeTrigger && ownedDescribedBy) {
      activeTrigger.removeAttribute('aria-describedby');
    }
    ownedDescribedBy = false;
  };

  const stopObservingTrigger = () => {
    attrObserver?.disconnect();
    attrObserver = null;
  };

  const hideNow = () => {
    clearTimeout(showTimer);
    clearTimeout(hideTimer);
    stopObservingTrigger();
    clearTriggerAria();
    activeTrigger = null;
    closePopover(tipEl);
  };

  const scheduleHide = (delay = 110) => {
    clearTimeout(showTimer);
    clearTimeout(hideTimer);
    hideTimer = setTimeout(hideNow, delay);
  };

  const positionFor = (trigger: HTMLElement) => {
    const tip = ensureTip();
    if (!tip || !document.contains(trigger)) {
      hideNow();
      return;
    }
    const text = (trigger.getAttribute('data-tip') ?? '').trim();
    if (!text) {
      hideNow();
      return;
    }

    tip.textContent = text;
    tip.style.left = '-9999px';
    tip.style.top = '-9999px';
    openPopoverTop(tip, Boolean(document.querySelector('dialog[open]')));

    const rect = trigger.getBoundingClientRect();
    const tipRect = tip.getBoundingClientRect();
    if (rect.width === 0 && rect.height === 0) {
      hideNow();
      return;
    }

    const gap = 8;
    const pad = 10;
    const vw = window.innerWidth;
    const vh = window.innerHeight;
    const preferBottom = trigger.getAttribute('data-tip-pos') === 'bottom'
      || Boolean(trigger.closest('.topbar, .drawer-head, .dialog-head'));

    let placement: 'top' | 'bottom' = preferBottom ? 'bottom' : 'top';
    let top = preferBottom ? rect.bottom + gap : rect.top - tipRect.height - gap;

    if (preferBottom && top + tipRect.height > vh - pad && rect.top - tipRect.height - gap >= pad) {
      placement = 'top';
      top = rect.top - tipRect.height - gap;
    } else if (!preferBottom && top < pad) {
      const below = rect.bottom + gap;
      if (below + tipRect.height <= vh - pad || vh - rect.bottom >= rect.top) {
        placement = 'bottom';
        top = below;
      }
    }
    top = Math.max(pad, Math.min(top, Math.max(pad, vh - tipRect.height - pad)));

    const centerX = rect.left + rect.width / 2;
    const left = Math.max(pad, Math.min(centerX - tipRect.width / 2, Math.max(pad, vw - tipRect.width - pad)));
    const arrowX = Math.max(12, Math.min(tipRect.width - 12, centerX - left));

    tip.dataset.placement = placement;
    tip.style.left = `${Math.round(left)}px`;
    tip.style.top = `${Math.round(top)}px`;
    tip.style.setProperty('--tip-arrow-x', `${Math.round(arrowX)}px`);
  };

  const showFor = (trigger: HTMLElement, immediate: boolean) => {
    clearTimeout(hideTimer);
    clearTimeout(showTimer);
    const delay = immediate || (tipEl && isPopoverOpen(tipEl)) ? 0 : 75;

    const activate = () => {
      if (!document.contains(trigger)) return;
      const tipText = (trigger.getAttribute('data-tip') ?? '').trim();
      if (!tipText) return;
      if (activeTrigger !== trigger) {
        stopObservingTrigger();
        clearTriggerAria();
        activeTrigger = trigger;
        const duplicatesName = normalizeLabel(tipText) === accessibleNameOf(trigger);
        if (!duplicatesName && !trigger.hasAttribute('aria-describedby')) {
          trigger.setAttribute('aria-describedby', TOOLTIP_ID);
          ownedDescribedBy = true;
        }
        if (typeof MutationObserver !== 'undefined') {
          attrObserver = new MutationObserver(() => {
            if (activeTrigger === trigger && isPopoverOpen(tipEl)) {
              positionFor(trigger);
            }
          });
          attrObserver.observe(trigger, { attributes: true, attributeFilter: ['data-tip'] });
        }
      }
      positionFor(trigger);
    };

    if (delay === 0) activate();
    else showTimer = setTimeout(activate, delay);
  };

  const onMouseOver = (e: MouseEvent) => {
    const target = e.target as HTMLElement | null;
    if (!target?.closest) return;
    if (tipEl?.contains(target)) {
      clearTimeout(hideTimer);
      return;
    }
    const trigger = target.closest<HTMLElement>('[data-tip]');
    if (!trigger) return;
    if (trigger === activeTrigger && isPopoverOpen(tipEl)) {
      clearTimeout(hideTimer);
      return;
    }
    showFor(trigger, false);
  };

  const onMouseOut = (e: MouseEvent) => {
    const target = e.target as HTMLElement | null;
    const trigger = target?.closest?.<HTMLElement>('[data-tip]');
    if (!trigger) return;
    const related = e.relatedTarget as Node | null;
    if (related && (trigger.contains(related) || tipEl?.contains(related))) return;
    if (trigger === activeTrigger) scheduleHide(115);
    else clearTimeout(showTimer);
  };

  const onFocusIn = (e: FocusEvent) => {
    if (!lastInputKeyboard) return;
    const target = e.target as HTMLElement | null;
    const trigger = target?.closest?.<HTMLElement>('[data-tip]');
    if (!trigger) return;
    if (typeof trigger.matches === 'function') {
      try {
        if (!trigger.matches(':focus-visible')) return;
      } catch { /* ignore */ }
    }
    showFor(trigger, true);
  };

  const onFocusOut = (e: FocusEvent) => {
    const target = e.target as HTMLElement | null;
    const trigger = target?.closest?.<HTMLElement>('[data-tip]');
    if (!trigger || trigger !== activeTrigger) return;
    if (trigger.matches?.(':hover')) return;
    scheduleHide(60);
  };

  const onKeyDown = (e: KeyboardEvent) => {
    if (e.key === 'Tab' || e.key.startsWith('Arrow')) lastInputKeyboard = true;
    if (e.key === 'Escape' && isPopoverOpen(tipEl)) {
      hideNow();
      e.stopPropagation();
    }
  };

  const onScroll = () => {
    if (isPopoverOpen(tipEl)) hideNow();
  };

  const onResize = () => {
    if (activeTrigger && isPopoverOpen(tipEl)) positionFor(activeTrigger);
  };

  const onPointerDown = () => {
    lastInputKeyboard = false;
    hideNow();
  };

  const onClick = () => {
    hideNow();
  };

  document.addEventListener('mouseover', onMouseOver);
  document.addEventListener('mouseout', onMouseOut);
  document.addEventListener('focusin', onFocusIn);
  document.addEventListener('focusout', onFocusOut);
  document.addEventListener('keydown', onKeyDown, true);
  document.addEventListener('pointerdown', onPointerDown, true);
  document.addEventListener('click', onClick, true);
  window.addEventListener('scroll', onScroll, true);
  window.addEventListener('resize', onResize);

  return () => {
    hideNow();
    document.removeEventListener('mouseover', onMouseOver);
    document.removeEventListener('mouseout', onMouseOut);
    document.removeEventListener('focusin', onFocusIn);
    document.removeEventListener('focusout', onFocusOut);
    document.removeEventListener('keydown', onKeyDown, true);
    document.removeEventListener('pointerdown', onPointerDown, true);
    document.removeEventListener('click', onClick, true);
    window.removeEventListener('scroll', onScroll, true);
    window.removeEventListener('resize', onResize);
    tipEl?.remove();
    tipEl = null;
  };
}

/* ---------- Top-layer Non-Intrusive Toast Notifications ---------- */

interface ToastRecord {
  el: HTMLDivElement;
  kind: ToastKind;
  text: string;
  duration: number;
  hovered: boolean;
  focused: boolean;
  closing: boolean;
  timer: ReturnType<typeof setTimeout> | undefined;
  returnFocus: HTMLElement | null;
}

let toastRegion: HTMLDivElement | null = null;
let politeLive: HTMLDivElement | null = null;
let assertiveLive: HTMLDivElement | null = null;
const activeToasts: ToastRecord[] = [];

function ensureToastRegion(): HTMLDivElement | null {
  if (typeof document === 'undefined' || !document.body) return null;
  if (toastRegion && document.body.contains(toastRegion)) return toastRegion;

  const region = document.createElement('div');
  region.className = supportsPopover() ? 'ui-toast-region' : 'ui-toast-region ui-popover-fallback';
  region.setAttribute('role', 'region');
  region.setAttribute('aria-label', 'Notifications');
  if (supportsPopover()) region.setAttribute('popover', 'manual');
  document.body.appendChild(region);
  toastRegion = region;

  if (!politeLive || !document.body.contains(politeLive)) {
    politeLive = document.createElement('div');
    politeLive.className = 'sr-only';
    politeLive.setAttribute('aria-live', 'polite');
    politeLive.setAttribute('aria-atomic', 'true');
    document.body.appendChild(politeLive);
  }
  if (!assertiveLive || !document.body.contains(assertiveLive)) {
    assertiveLive = document.createElement('div');
    assertiveLive.className = 'sr-only';
    assertiveLive.setAttribute('role', 'alert');
    assertiveLive.setAttribute('aria-live', 'assertive');
    assertiveLive.setAttribute('aria-atomic', 'true');
    document.body.appendChild(assertiveLive);
  }
  return region;
}

function announceToast(message: string, kind: ToastKind): void {
  const docWithNotify = document as Document & {
    ariaNotify?: (text: string, opts?: { priority?: 'normal' | 'high' }) => void;
  };
  if (typeof docWithNotify.ariaNotify === 'function') {
    try {
      docWithNotify.ariaNotify(message, { priority: kind === 'error' ? 'high' : 'normal' });
      return;
    } catch { /* fallback below */ }
  }
  const target = kind === 'error' ? assertiveLive : politeLive;
  if (!target) return;
  target.textContent = '';
  requestAnimationFrame(() => {
    target.textContent = message;
  });
}

function removeToastNow(rec: ToastRecord, manual: boolean): void {
  const idx = activeToasts.indexOf(rec);
  if (idx !== -1) activeToasts.splice(idx, 1);

  const hadFocus = rec.el.contains(document.activeElement);
  rec.el.remove();

  if (manual && hadFocus) {
    const nextClose = activeToasts[0]?.el.querySelector<HTMLButtonElement>('.ui-toast-close');
    if (nextClose) nextClose.focus();
    else if (rec.returnFocus && document.contains(rec.returnFocus)) rec.returnFocus.focus();
  }

  if (activeToasts.length === 0) closePopover(toastRegion);
}

function dismissToast(rec: ToastRecord, manual: boolean): void {
  if (rec.closing) return;
  rec.closing = true;
  clearTimeout(rec.timer);
  rec.el.setAttribute('data-closing', '');
  setTimeout(() => removeToastNow(rec, manual), 180);
}

function scheduleToastTimer(rec: ToastRecord): void {
  clearTimeout(rec.timer);
  if (rec.closing || rec.hovered || rec.focused || rec.duration <= 0) return;
  rec.timer = setTimeout(() => dismissToast(rec, false), rec.duration);
}

export function showToast(text: string, kind: ToastKind = 'info', durationMs?: number): void {
  const message = text.trim();
  if (!message || typeof document === 'undefined') return;
  // Never surface background toasts while a modal dialog makes the outer page inert.
  if (document.querySelector('dialog[open]')) return;

  const region = ensureToastRegion();
  if (!region) return;
  const duration = durationMs ?? (kind === 'error' ? 4200 : 2600);

  const existing = activeToasts.find((r) => !r.closing && r.text === message && r.kind === kind);
  if (existing) {
    existing.duration = duration;
    scheduleToastTimer(existing);
    announceToast(message, kind);
    return;
  }

  while (activeToasts.length >= 3) {
    const oldest = activeToasts[0];
    if (oldest) dismissToast(oldest, false);
    else break;
  }

  const el = document.createElement('div');
  el.className = `ui-toast is-${kind}`;
  el.setAttribute('role', kind === 'error' ? 'alert' : 'status');

  const iconWrap = document.createElement('span');
  iconWrap.className = 'ui-toast-icon';
  iconWrap.setAttribute('aria-hidden', 'true');
  iconWrap.appendChild(createSvgIcon(kind));

  const msgEl = document.createElement('span');
  msgEl.className = 'ui-toast-text';
  msgEl.textContent = message;

  const closeBtn = document.createElement('button');
  closeBtn.type = 'button';
  closeBtn.className = 'ui-toast-close';
  closeBtn.setAttribute('aria-label', 'Dismiss notification');
  closeBtn.appendChild(createSvgIcon('close'));

  el.append(iconWrap, msgEl, closeBtn);

  const rec: ToastRecord = {
    el,
    kind,
    text: message,
    duration,
    hovered: false,
    focused: false,
    closing: false,
    timer: undefined,
    returnFocus: document.activeElement instanceof HTMLElement ? document.activeElement : null,
  };

  closeBtn.addEventListener('click', () => dismissToast(rec, true));
  el.addEventListener('mouseenter', () => { rec.hovered = true; clearTimeout(rec.timer); });
  el.addEventListener('mouseleave', () => { rec.hovered = false; scheduleToastTimer(rec); });
  el.addEventListener('focusin', () => { rec.focused = true; clearTimeout(rec.timer); });
  el.addEventListener('focusout', (e) => {
    if (el.contains(e.relatedTarget as Node | null)) return;
    rec.focused = false;
    scheduleToastTimer(rec);
  });

  region.appendChild(el);
  activeToasts.push(rec);
  openPopoverTop(region, false);
  scheduleToastTimer(rec);
  announceToast(message, kind);
}

/* ---------- Modal Dialog Safe Backdrop Light-Dismiss ---------- */

export function bindDialogLightDismiss(
  dialog: HTMLDialogElement | null,
  onDismiss: () => void,
): () => void {
  if (!dialog) return () => {};
  // When native `closedby="any"` is available, the browser handles light dismiss safely.
  if (typeof HTMLDialogElement !== 'undefined' && 'closedBy' in HTMLDialogElement.prototype) {
    return () => {};
  }

  let pressedOutside = false;
  const isOutside = (e: PointerEvent) => {
    const r = dialog.getBoundingClientRect();
    return e.clientX < r.left || e.clientX > r.right || e.clientY < r.top || e.clientY > r.bottom;
  };
  const onDown = (e: PointerEvent) => {
    pressedOutside = isOutside(e);
  };
  const onUp = (e: PointerEvent) => {
    if (pressedOutside && isOutside(e)) onDismiss();
    pressedOutside = false;
  };

  dialog.addEventListener('pointerdown', onDown);
  dialog.addEventListener('pointerup', onUp);
  return () => {
    dialog.removeEventListener('pointerdown', onDown);
    dialog.removeEventListener('pointerup', onUp);
  };
}
