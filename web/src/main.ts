import './styles.css';
import { SidearClient, resolveSinkConfig } from './client.ts';
import { CLOSE_ICON_SVG, CODE_ICON_SVG, EDIT_ICON_SVG, cardKindIconSvg, trackIconSvg, trackLabel } from './icons.ts';
import { SPEAKER_PALETTE, SidearStore } from './store.ts';
import type {
  CardItem,
  SpeakerProfile,
  SpeakerUpdateRequest,
  StoreChange,
  TranscriptTurn,
} from './types.ts';

// Conditionally load Popover API polyfill only on browsers lacking native support
if (typeof HTMLElement !== 'undefined' && !Object.hasOwn(HTMLElement.prototype, 'popover')) {
  void import('@oddbird/popover-polyfill');
}

const FONT_STEPS = [0.85, 1, 1.15, 1.35, 1.6, 1.9] as const;
const DEFAULT_FONT_STEP_INDEX = 1;

const STORAGE_KEYS = {
  colorScheme: 'color-scheme',
  focusMode: 'sidear:focus-mode',
  railOpen: 'sidear:rail-open',
  fontStep: 'sidear:font-step',
} as const;

function safeGetStorage(key: string): string | null {
  try {
    return window.localStorage.getItem(key);
  } catch {
    return null;
  }
}

function safeSetStorage(key: string, value: string): void {
  try {
    window.localStorage.setItem(key, value);
  } catch {
    // Ignore storage quota / blocked storage errors
  }
}

function safeRemoveStorage(key: string): void {
  try {
    window.localStorage.removeItem(key);
  } catch {
    // Ignore storage errors
  }
}

function requireEl<T extends HTMLElement>(id: string): T {
  const el = document.getElementById(id);
  if (!el) throw new Error(`Missing required element #${id}`);
  return el as T;
}

function formatSessionTime(seconds: number): string {
  if (!Number.isFinite(seconds) || seconds < 0) return '00:00';
  const total = Math.floor(seconds);
  const hrs = Math.floor(total / 3600);
  const mins = Math.floor((total % 3600) / 60);
  const secs = total % 60;
  const mm = String(mins).padStart(2, '0');
  const ss = String(secs).padStart(2, '0');
  return hrs > 0 ? `${hrs}:${mm}:${ss}` : `${mm}:${ss}`;
}

function formatRelativeTime(tsMs: number): string {
  const diffSec = Math.max(0, Math.floor((Date.now() - tsMs) / 1000));
  if (diffSec < 10) return 'just now';
  if (diffSec < 60) return `${diffSec}s ago`;
  const diffMin = Math.floor(diffSec / 60);
  if (diffMin < 60) return `${diffMin}m ago`;
  const diffHr = Math.floor(diffMin / 60);
  return `${diffHr}h ago`;
}

function humanizeKey(raw: string): string {
  return raw
    .replace(/[._-]+/g, ' ')
    .replace(/([a-z])([A-Z])/g, '$1 $2')
    .trim()
    .replace(/\b\w/g, (ch) => ch.toUpperCase());
}

function humanizeNamespace(ns: string): string {
  return ns
    .split(/[./]+/)
    .filter(Boolean)
    .map((part) => humanizeKey(part))
    .join(' · ');
}

function sanitizeColor(color: string): string {
  const trimmed = color.trim();
  if (/^#[0-9a-fA-F]{3,8}$/.test(trimmed)) return trimmed;
  if (/^(?:rgb|hsl|oklch|oklab)a?\([^;{}<>]+\)$/i.test(trimmed)) return trimmed;
  return SPEAKER_PALETTE[0];
}

// Lazy feature probe for discrete `display` transitions (Firefox bug 1882408)
let cachedDisplayTransitionSupport: boolean | undefined;
function canTransitionDisplay(): boolean {
  if (cachedDisplayTransitionSupport !== undefined) return cachedDisplayTransitionSupport;
  if (!window.CSS?.supports?.('transition-behavior', 'allow-discrete') || !document.body) {
    return false;
  }
  const probe = document.createElement('div');
  probe.style.cssText = 'transition: display 1s allow-discrete !important; display: block;';
  document.body.appendChild(probe);
  void getComputedStyle(probe).display;
  probe.style.display = 'none';
  cachedDisplayTransitionSupport = getComputedStyle(probe).display === 'block';
  probe.remove();
  return cachedDisplayTransitionSupport;
}

function supportsTopLayerExit(): boolean {
  return Boolean(window.CSS?.supports?.('overlay', 'auto') && canTransitionDisplay());
}

async function closeDialogSmoothly(dialog: HTMLDialogElement, returnValue = ''): Promise<void> {
  if (!dialog.open) return;
  if (!supportsTopLayerExit()) {
    if (dialog.hasAttribute('data-closing')) return;
    dialog.setAttribute('data-closing', '');
    const animations = dialog.getAnimations({ subtree: true });
    if (animations.length > 0) {
      await Promise.race([
        Promise.allSettled(animations.map((a) => a.finished)),
        new Promise((resolve) => setTimeout(resolve, 600)),
      ]);
    }
    if (!dialog.hasAttribute('data-closing')) return;
    dialog.removeAttribute('data-closing');
  }
  if (dialog.open) {
    dialog.close(returnValue);
  }
}

function installLightDismissFallback(dialog: HTMLDialogElement): void {
  if ('closedBy' in HTMLDialogElement.prototype) return;
  const isOutside = (e: PointerEvent): boolean => {
    const rect = dialog.getBoundingClientRect();
    return (
      e.clientX < rect.left ||
      e.clientX > rect.right ||
      e.clientY < rect.top ||
      e.clientY > rect.bottom
    );
  };
  let pressedOutside = false;
  dialog.addEventListener('pointerdown', (e) => {
    pressedOutside = isOutside(e);
  });
  dialog.addEventListener('pointerup', (e) => {
    if (pressedOutside && isOutside(e)) {
      void closeDialogSmoothly(dialog);
    }
    pressedOutside = false;
  });
}

function renderStructuredValue(value: unknown, depth = 0): HTMLElement {
  if (value === null || value === undefined) {
    const span = document.createElement('span');
    span.className = 'val-empty';
    span.textContent = '—';
    return span;
  }

  if (typeof value === 'string') {
    const lines = value
      .split('\n')
      .map((line) => line.trim())
      .filter(Boolean);
    if (lines.length > 1 && lines.every((l) => /^[-*•]\s+/.test(l))) {
      const ul = document.createElement('ul');
      ul.className = 'state-list';
      for (const line of lines) {
        const li = document.createElement('li');
        li.textContent = line.replace(/^[-*•]\s+/, '');
        ul.appendChild(li);
      }
      return ul;
    }
    const p = document.createElement('p');
    p.className = 'state-prose';
    p.textContent = value;
    return p;
  }

  if (typeof value === 'number' || typeof value === 'boolean') {
    const span = document.createElement('span');
    span.className = typeof value === 'number' ? 'state-scalar tabular' : 'state-scalar';
    span.textContent = typeof value === 'boolean' ? (value ? 'Yes' : 'No') : String(value);
    return span;
  }

  if (Array.isArray(value)) {
    if (value.length === 0) {
      const span = document.createElement('span');
      span.className = 'val-empty';
      span.textContent = 'None yet';
      return span;
    }
    const ul = document.createElement('ul');
    ul.className = 'state-list';
    for (const item of value) {
      const li = document.createElement('li');
      if (typeof item === 'object' && item !== null && !Array.isArray(item)) {
        li.className = 'state-list-card';
        li.appendChild(renderStructuredValue(item, depth + 1));
      } else {
        li.textContent = String(item);
      }
      ul.appendChild(li);
    }
    return ul;
  }

  if (typeof value === 'object') {
    const entries = Object.entries(value as Record<string, unknown>);
    if (entries.length === 0) {
      const span = document.createElement('span');
      span.className = 'val-empty';
      span.textContent = 'Empty';
      return span;
    }
    if (depth >= 3) {
      const pre = document.createElement('pre');
      pre.className = 'state-raw-pre';
      pre.textContent = JSON.stringify(value, null, 2);
      return pre;
    }
    const dl = document.createElement('dl');
    dl.className = depth === 0 ? 'state-dl' : 'state-dl state-dl-nested';
    for (const [k, v] of entries) {
      const row = document.createElement('div');
      row.className = 'state-dl-row';
      const dt = document.createElement('dt');
      dt.textContent = humanizeKey(k);
      const dd = document.createElement('dd');
      dd.appendChild(renderStructuredValue(v, depth + 1));
      row.append(dt, dd);
      dl.appendChild(row);
    }
    return dl;
  }

  const fallback = document.createElement('span');
  fallback.textContent = String(value);
  return fallback;
}

class SidearApp {
  private readonly config = resolveSinkConfig();
  private readonly store = new SidearStore(this.config.sessionId);
  private readonly client = new SidearClient(this.config, this.store);

  // Shell & chrome elements
  private readonly appEl = requireEl<HTMLDivElement>('app');
  private readonly sessionDotEl = requireEl<HTMLSpanElement>('session-dot');
  private readonly sessionLabelEl = requireEl<HTMLSpanElement>('session-label');
  private readonly fontDecBtn = requireEl<HTMLButtonElement>('font-dec-btn');
  private readonly fontIncBtn = requireEl<HTMLButtonElement>('font-inc-btn');
  private readonly fontSizeReadout = requireEl<HTMLSpanElement>('font-size-readout');
  private readonly focusModeBtn = requireEl<HTMLButtonElement>('focus-mode-btn');
  private readonly railToggleBtn = requireEl<HTMLButtonElement>('rail-toggle-btn');
  private readonly railUnreadDot = requireEl<HTMLSpanElement>('rail-unread-dot');
  private readonly themeToggleBtn = requireEl<HTMLButtonElement>('theme-toggle-btn');
  private readonly transportBanner = requireEl<HTMLDivElement>('transport-banner');
  private readonly transportBannerText = requireEl<HTMLSpanElement>('transport-banner-text');
  private readonly reconnectBtn = requireEl<HTMLButtonElement>('reconnect-btn');

  // Caption stage elements
  private readonly transcriptScroll = requireEl<HTMLDivElement>('transcript-scroll');
  private readonly transcriptEmpty = requireEl<HTMLDivElement>('transcript-empty');
  private readonly emptySessionCode = requireEl<HTMLElement>('empty-session-code');
  private readonly transcriptList = requireEl<HTMLDivElement>('transcript-list');
  private readonly focusStage = requireEl<HTMLElement>('focus-stage');
  private readonly focusScroll = requireEl<HTMLDivElement>('focus-scroll');
  private readonly focusEmpty = requireEl<HTMLDivElement>('focus-empty');
  private readonly focusList = requireEl<HTMLDivElement>('focus-list');
  private readonly jumpLiveBtn = requireEl<HTMLButtonElement>('jump-live-btn');
  private readonly jumpLiveLabel = requireEl<HTMLSpanElement>('jump-live-label');
  private readonly liveRegionEl = requireEl<HTMLDivElement>('cc-live-region');

  // Companion rail elements
  private readonly companionRail = requireEl<HTMLElement>('companion-rail');
  private readonly railEmpty = requireEl<HTMLDivElement>('rail-empty');
  private readonly statesSection = requireEl<HTMLElement>('states-section');
  private readonly statesList = requireEl<HTMLDivElement>('states-list');
  private readonly cardsSection = requireEl<HTMLElement>('cards-section');
  private readonly cardsList = requireEl<HTMLDivElement>('cards-list');
  private readonly clearCardsBtn = requireEl<HTMLButtonElement>('clear-cards-btn');

  // Session popover elements
  private readonly metaSession = requireEl<HTMLElement>('meta-session');
  private readonly metaTransport = requireEl<HTMLElement>('meta-transport');
  private readonly metaApi = requireEl<HTMLElement>('meta-api');
  private readonly metaSeq = requireEl<HTMLElement>('meta-seq');
  private readonly popoverSpeakersList = requireEl<HTMLDivElement>('popover-speakers-list');
  private readonly popoverReconnectBtn = requireEl<HTMLButtonElement>('popover-reconnect-btn');

  // Speaker edit dialog elements
  private readonly speakerDialog = requireEl<HTMLDialogElement>('speaker-dialog');
  private readonly speakerDialogClose = requireEl<HTMLButtonElement>('speaker-dialog-close');
  private readonly speakerDialogMeta = requireEl<HTMLDivElement>('speaker-dialog-meta');
  private readonly speakerForm = requireEl<HTMLFormElement>('speaker-form');
  private readonly speakerEditFields = requireEl<HTMLDivElement>('speaker-edit-fields');
  private readonly speakerNameInput = requireEl<HTMLInputElement>('speaker-name-input');
  private readonly speakerRoleInput = requireEl<HTMLInputElement>('speaker-role-input');
  private readonly speakerColorSwatches = requireEl<HTMLDivElement>('speaker-color-swatches');
  private readonly speakerMergeField = requireEl<HTMLDivElement>('speaker-merge-field');
  private readonly speakerMergeSelect = requireEl<HTMLSelectElement>('speaker-merge-select');
  private readonly speakerFormError = requireEl<HTMLParagraphElement>('speaker-form-error');
  private readonly speakerCancelBtn = requireEl<HTMLButtonElement>('speaker-cancel-btn');
  private readonly speakerSaveBtn = requireEl<HTMLButtonElement>('speaker-save-btn');

  // UI view state
  private focusMode = false;
  private railOpen = true;
  private fontStepIndex = DEFAULT_FONT_STEP_INDEX;
  private autoScrollPaused = false;
  private unreadSegments = 0;
  private isProgrammaticScroll = false;
  private pendingScrollRaf: number | null = null;

  // Surgical DOM refs for hot-path delta text updates
  private streamTextEls = new Map<string, HTMLElement>();
  private focusTextEls = new Map<string, HTMLElement>();
  private rawStateOpen = new Set<string>();

  // ARIA live region debounce for unfinalized deltas
  private pendingDeltaAnnounceTimer: ReturnType<typeof setTimeout> | null = null;
  private lastAnnouncedKey = '';

  // Active speaker dialog state
  private editingSpeakerId: string | null = null;
  private submittingSpeaker = false;

  // Periodic timer for relative card timestamps
  private relativeTimeTimer: ReturnType<typeof setInterval> | null = null;

  init(): void {
    this.restorePreferences();
    this.bindThemeControls();
    this.bindChromeControls();
    this.bindScrollHandlers();
    this.bindSpeakerDialog();
    this.bindKeyboardShortcuts();

    this.sessionLabelEl.textContent = this.config.sessionId;
    this.emptySessionCode.textContent = this.config.sessionId;
    this.metaSession.textContent = this.config.sessionId;
    this.metaApi.textContent = this.config.apiBase || window.location.origin;

    this.applyFocusMode(this.focusMode, false);
    this.applyRailOpen(this.railOpen, false);
    this.applyFontStep(this.fontStepIndex, false);
    this.renderTransport();
    this.renderMeta();

    this.store.subscribe((change) => this.handleStoreChange(change));
    this.client.start();

    this.relativeTimeTimer = setInterval(() => {
      if (this.store.cards.length > 0) {
        this.refreshCardTimestamps();
      }
    }, 30_000);

    window.addEventListener('beforeunload', () => {
      this.dispose();
    });
  }

  private restorePreferences(): void {
    this.focusMode = safeGetStorage(STORAGE_KEYS.focusMode) === '1';
    const savedRail = safeGetStorage(STORAGE_KEYS.railOpen);
    this.railOpen = savedRail === null ? window.innerWidth >= 900 : savedRail === '1';

    const savedFontStep = Number(safeGetStorage(STORAGE_KEYS.fontStep));
    if (
      Number.isInteger(savedFontStep) &&
      savedFontStep >= 0 &&
      savedFontStep < FONT_STEPS.length
    ) {
      this.fontStepIndex = savedFontStep;
    }
  }

  private bindThemeControls(): void {
    const meta = document.querySelector<HTMLMetaElement>('meta[name="color-scheme"]');
    const mediaQuery = window.matchMedia('(prefers-color-scheme: dark)');

    const setMeta = (value: 'light' | 'dark' | 'light dark'): void => {
      if (meta) meta.content = value;
    };

    const applyStoredScheme = (): void => {
      const saved = safeGetStorage(STORAGE_KEYS.colorScheme);
      setMeta(saved === 'light' || saved === 'dark' ? saved : 'light dark');
    };

    this.themeToggleBtn.addEventListener('click', () => {
      const system: 'light' | 'dark' = mediaQuery.matches ? 'dark' : 'light';
      const stored = safeGetStorage(STORAGE_KEYS.colorScheme);
      const rendered: 'light' | 'dark' =
        stored === 'light' || stored === 'dark' ? stored : system;
      const target: 'light' | 'dark' = rendered === 'dark' ? 'light' : 'dark';

      if (target === system) {
        // Undo adjustment: revert to system preference instead of pinning it
        safeRemoveStorage(STORAGE_KEYS.colorScheme);
        setMeta('light dark');
      } else {
        safeSetStorage(STORAGE_KEYS.colorScheme, target);
        setMeta(target);
      }
    });

    // Stay in sync across tabs
    window.addEventListener('storage', (ev) => {
      if (ev.key === STORAGE_KEYS.colorScheme || ev.key === null) {
        applyStoredScheme();
      }
    });
  }

  private bindChromeControls(): void {
    this.focusModeBtn.addEventListener('click', () => {
      this.applyFocusMode(!this.focusMode, true);
    });

    this.railToggleBtn.addEventListener('click', () => {
      if (this.focusMode) {
        this.applyFocusMode(false, true);
        this.applyRailOpen(true, true);
        return;
      }
      this.applyRailOpen(!this.railOpen, true);
    });

    this.fontDecBtn.addEventListener('click', () => {
      if (this.fontStepIndex > 0) {
        this.applyFontStep(this.fontStepIndex - 1, true);
      }
    });

    this.fontIncBtn.addEventListener('click', () => {
      if (this.fontStepIndex < FONT_STEPS.length - 1) {
        this.applyFontStep(this.fontStepIndex + 1, true);
      }
    });

    this.reconnectBtn.addEventListener('click', () => {
      this.client.reconnect();
    });

    this.popoverReconnectBtn.addEventListener('click', () => {
      this.client.reconnect();
    });

    this.jumpLiveBtn.addEventListener('click', () => {
      this.resumeAutoScroll(true);
    });

    this.clearCardsBtn.addEventListener('click', () => {
      this.store.clearCards();
    });
  }

  private bindScrollHandlers(): void {
    const handleScroll = (container: HTMLElement): void => {
      if (this.isProgrammaticScroll) return;
      const distance = container.scrollHeight - container.scrollTop - container.clientHeight;
      if (distance > 48) {
        if (!this.autoScrollPaused) {
          this.autoScrollPaused = true;
          this.updateJumpLiveButton();
        }
      } else if (distance <= 16 && this.autoScrollPaused) {
        this.autoScrollPaused = false;
        this.unreadSegments = 0;
        this.updateJumpLiveButton();
      }
    };

    this.transcriptScroll.addEventListener(
      'scroll',
      () => {
        if (!this.focusMode) handleScroll(this.transcriptScroll);
      },
      { passive: true },
    );

    this.focusScroll.addEventListener(
      'scroll',
      () => {
        if (this.focusMode) handleScroll(this.focusScroll);
      },
      { passive: true },
    );
  }

  private bindSpeakerDialog(): void {
    installLightDismissFallback(this.speakerDialog);

    this.speakerDialog.addEventListener('cancel', (ev) => {
      if (this.submittingSpeaker) {
        ev.preventDefault();
        return;
      }
      if (!supportsTopLayerExit()) {
        ev.preventDefault();
        void closeDialogSmoothly(this.speakerDialog);
      }
    });

    this.speakerDialog.addEventListener('close', () => {
      this.speakerDialog.returnValue = '';
      this.editingSpeakerId = null;
      this.submittingSpeaker = false;
      this.setSpeakerFormError(null);
    });

    this.speakerDialogClose.addEventListener('click', () => {
      if (!this.submittingSpeaker) void closeDialogSmoothly(this.speakerDialog);
    });

    this.speakerCancelBtn.addEventListener('click', () => {
      if (!this.submittingSpeaker) void closeDialogSmoothly(this.speakerDialog);
    });

    this.speakerMergeSelect.addEventListener('change', () => {
      this.syncMergeFieldGating();
    });

    this.speakerForm.addEventListener('submit', (ev) => {
      ev.preventDefault();
      void this.submitSpeakerForm();
    });
  }

  private bindKeyboardShortcuts(): void {
    window.addEventListener('keydown', (ev) => {
      if (ev.isComposing || ev.keyCode === 229) return;
      if (ev.metaKey || ev.ctrlKey || ev.altKey) return;
      if (this.speakerDialog.open) return;

      const target = ev.target as HTMLElement | null;
      if (
        target &&
        (target.tagName === 'INPUT' ||
          target.tagName === 'TEXTAREA' ||
          target.tagName === 'SELECT' ||
          target.isContentEditable)
      ) {
        return;
      }

      if (ev.key === 'f' || ev.key === 'F') {
        ev.preventDefault();
        this.applyFocusMode(!this.focusMode, true);
      } else if (ev.key === 'r' || ev.key === 'R') {
        ev.preventDefault();
        if (this.focusMode) {
          this.applyFocusMode(false, true);
          this.applyRailOpen(true, true);
        } else {
          this.applyRailOpen(!this.railOpen, true);
        }
      } else if (ev.key === '+' || ev.key === '=') {
        if (this.fontStepIndex < FONT_STEPS.length - 1) {
          ev.preventDefault();
          this.applyFontStep(this.fontStepIndex + 1, true);
        }
      } else if (ev.key === '-' || ev.key === '_') {
        if (this.fontStepIndex > 0) {
          ev.preventDefault();
          this.applyFontStep(this.fontStepIndex - 1, true);
        }
      } else if (ev.key === 'End') {
        this.resumeAutoScroll(true);
      }
    });
  }

  private applyFocusMode(enabled: boolean, persist: boolean): void {
    this.focusMode = enabled;
    this.appEl.dataset['mode'] = enabled ? 'focus' : 'stream';
    this.focusModeBtn.setAttribute('aria-pressed', String(enabled));
    this.transcriptScroll.hidden = enabled;
    this.focusStage.hidden = !enabled;
    this.companionRail.hidden = enabled || !this.railOpen;
    this.railToggleBtn.setAttribute('aria-expanded', String(!enabled && this.railOpen));

    const sessionSuffix =
      this.config.sessionId !== 'default' ? ` (${this.config.sessionId})` : '';
    document.title = enabled
      ? `CC Focus${sessionSuffix} | Sidear`
      : `Live Captions${sessionSuffix} | Sidear`;

    if (persist) {
      safeSetStorage(STORAGE_KEYS.focusMode, enabled ? '1' : '0');
    }

    if (!this.autoScrollPaused) {
      this.scheduleScrollToBottom(false);
    }
  }

  private applyRailOpen(open: boolean, persist: boolean): void {
    this.railOpen = open;
    this.appEl.dataset['rail'] = open ? 'open' : 'closed';
    this.companionRail.hidden = this.focusMode || !open;
    this.railToggleBtn.setAttribute('aria-expanded', String(!this.focusMode && open));

    if (open && !this.focusMode) {
      this.railUnreadDot.hidden = true;
    }

    if (persist) {
      safeSetStorage(STORAGE_KEYS.railOpen, open ? '1' : '0');
    }
  }

  private applyFontStep(index: number, persist: boolean): void {
    const clamped = Math.max(0, Math.min(FONT_STEPS.length - 1, index));
    this.fontStepIndex = clamped;
    const scale = FONT_STEPS[clamped] ?? 1;
    this.appEl.style.setProperty('--cc-scale', String(scale));
    this.fontSizeReadout.textContent = `${Math.round(scale * 100)}%`;

    this.fontDecBtn.setAttribute('aria-disabled', String(clamped === 0));
    this.fontIncBtn.setAttribute('aria-disabled', String(clamped === FONT_STEPS.length - 1));

    if (persist) {
      safeSetStorage(STORAGE_KEYS.fontStep, String(clamped));
    }
  }

  private handleStoreChange(change: StoreChange): void {
    switch (change.kind) {
      case 'transport':
        this.renderTransport();
        this.renderMeta();
        return;

      case 'meta':
        this.renderMeta();
        return;

      case 'snapshot':
        this.renderCaptions();
        this.renderCompanionRail();
        this.renderPopoverSpeakers();
        this.renderMeta();
        if (!this.autoScrollPaused) {
          this.scheduleScrollToBottom(false);
        }
        return;

      case 'delta_text':
        this.patchDeltaText(change.segId, change.segment.text);
        this.renderMeta();
        if (!this.autoScrollPaused) {
          this.scheduleScrollToBottom(false);
        }
        this.scheduleDebouncedDeltaAnnouncement(
          change.segId,
          change.segment.speaker_id,
          change.segment.text,
        );
        return;

      case 'transcript':
        this.renderCaptions();
        this.renderPopoverSpeakers();
        this.renderMeta();
        if (this.autoScrollPaused) {
          this.unreadSegments += 1;
          this.updateJumpLiveButton();
        } else {
          this.scheduleScrollToBottom(false);
        }
        if (change.finalized && change.segment.text.trim()) {
          this.announceCaption(
            `final:${change.segId}`,
            change.segment.speaker_id,
            change.segment.text,
          );
        } else if (!change.segment.is_final && change.segment.text.trim()) {
          this.scheduleDebouncedDeltaAnnouncement(
            change.segId,
            change.segment.speaker_id,
            change.segment.text,
          );
        }
        return;

      case 'speaker':
        this.renderCaptions();
        this.renderPopoverSpeakers();
        this.renderMeta();
        return;

      case 'state':
        this.renderStates();
        this.syncRailVisibility();
        this.renderMeta();
        if (this.focusMode || !this.railOpen) {
          this.railUnreadDot.hidden = false;
        }
        return;

      case 'card':
        this.renderCards();
        this.syncRailVisibility();
        this.renderMeta();
        if ((this.focusMode || !this.railOpen) && this.store.cards.length > 0 && change.cardId) {
          this.railUnreadDot.hidden = false;
        }
        return;
    }
  }

  private patchDeltaText(segId: string, text: string): void {
    const streamEl = this.streamTextEls.get(segId);
    const focusEl = this.focusTextEls.get(segId);
    if (streamEl && focusEl) {
      streamEl.textContent = text;
      focusEl.textContent = text;
    } else {
      this.renderCaptions();
    }
  }

  private renderTransport(): void {
    const { kind, detail } = this.store.transport;
    this.sessionDotEl.dataset['state'] = kind;

    if (kind === 'ws') {
      this.transportBanner.hidden = true;
      this.metaTransport.textContent = 'WebSocket (live)';
      return;
    }

    if (kind === 'sse') {
      // Quietly live over SSE; no blocking banner unless actually disconnected
      this.transportBanner.hidden = true;
      this.metaTransport.textContent = 'SSE fallback (live)';
      return;
    }

    this.metaTransport.textContent = detail;
    if (kind === 'connecting' && this.store.transport.attempt === 0) {
      this.transportBanner.hidden = true;
      return;
    }

    this.transportBanner.hidden = false;
    this.transportBanner.dataset['severity'] = kind === 'error' ? 'error' : 'warn';
    this.transportBanner.setAttribute('role', kind === 'error' ? 'alert' : 'status');
    this.transportBannerText.textContent = detail;
  }

  private renderMeta(): void {
    this.metaSeq.textContent = `seq ${this.store.lastSeq} · ${this.store.eventsCount} events`;
  }

  private renderCaptions(): void {
    const turns = this.store.getGroupedTurns();
    const hasCaptions = turns.length > 0;

    this.transcriptEmpty.hidden = hasCaptions;
    this.focusEmpty.hidden = hasCaptions;

    this.streamTextEls.clear();
    this.focusTextEls.clear();

    const streamFrag = document.createDocumentFragment();
    const focusFrag = document.createDocumentFragment();

    for (let i = 0; i < turns.length; i += 1) {
      const turn = turns[i];
      if (!turn) continue;
      streamFrag.appendChild(this.buildStreamTurnEl(turn));
      const isRecent = i >= turns.length - 2;
      const isLatest = i === turns.length - 1;
      focusFrag.appendChild(this.buildFocusTurnEl(turn, isLatest, isRecent));
    }

    this.transcriptList.replaceChildren(streamFrag);
    this.focusList.replaceChildren(focusFrag);
  }

  private buildSpeakerButton(speaker: SpeakerProfile, compact = false): HTMLButtonElement {
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = compact ? 'speaker-btn speaker-btn-focus' : 'speaker-btn';
    btn.dataset['speakerId'] = speaker.speaker_id;
    btn.setAttribute('aria-label', `Edit speaker ${speaker.name}`);

    const dot = document.createElement('span');
    dot.className = 'speaker-dot';
    dot.setAttribute('aria-hidden', 'true');

    const nameSpan = document.createElement('span');
    nameSpan.className = 'speaker-name';
    nameSpan.textContent = speaker.name;

    btn.append(dot, nameSpan);

    if (speaker.role) {
      const roleSpan = document.createElement('span');
      roleSpan.className = 'speaker-role';
      roleSpan.textContent = speaker.role;
      btn.appendChild(roleSpan);
    }

    const editHint = document.createElement('span');
    editHint.className = 'speaker-edit-glyph';
    editHint.setAttribute('aria-hidden', 'true');
    editHint.innerHTML = EDIT_ICON_SVG;
    btn.appendChild(editHint);

    btn.addEventListener('click', () => {
      this.openSpeakerDialog(speaker.speaker_id);
    });

    return btn;
  }

  private buildTrackBadge(track: string): HTMLSpanElement {
    const badge = document.createElement('span');
    badge.className = 'track-badge';
    badge.dataset['track'] = track.toLowerCase();
    badge.innerHTML = trackIconSvg(track);
    const label = document.createElement('span');
    label.textContent = trackLabel(track);
    badge.appendChild(label);
    return badge;
  }

  private buildStreamTurnEl(turn: TranscriptTurn): HTMLElement {
    const article = document.createElement('article');
    article.className = 'turn-card';
    article.style.setProperty('--speaker-color', sanitizeColor(turn.speaker.color));

    const header = document.createElement('header');
    header.className = 'turn-header';

    const left = document.createElement('div');
    left.className = 'turn-identity';
    left.append(this.buildSpeakerButton(turn.speaker, false), this.buildTrackBadge(turn.track));

    const time = document.createElement('span');
    time.className = 'turn-time tabular';
    time.textContent = formatSessionTime(turn.tStart);

    header.append(left, time);

    const body = document.createElement('div');
    body.className = 'turn-lines';

    for (const seg of turn.segments) {
      const p = document.createElement('p');
      p.className = seg.is_final ? 'caption-line is-final' : 'caption-line is-delta';
      p.dataset['segId'] = seg.seg_id;

      const textSpan = document.createElement('span');
      textSpan.className = 'caption-text';
      textSpan.textContent = seg.text;
      this.streamTextEls.set(seg.seg_id, textSpan);

      p.appendChild(textSpan);

      if (!seg.is_final) {
        const cursor = document.createElement('span');
        cursor.className = 'live-cursor';
        cursor.setAttribute('aria-hidden', 'true');
        p.appendChild(cursor);
      }

      body.appendChild(p);
    }

    article.append(header, body);
    return article;
  }

  private buildFocusTurnEl(
    turn: TranscriptTurn,
    isLatest: boolean,
    isRecent: boolean,
  ): HTMLElement {
    const block = document.createElement('article');
    block.className = 'focus-turn';
    if (isLatest) block.classList.add('is-latest');
    else if (isRecent) block.classList.add('is-recent');
    block.style.setProperty('--speaker-color', sanitizeColor(turn.speaker.color));

    const meta = document.createElement('div');
    meta.className = 'focus-turn-meta';
    meta.append(this.buildSpeakerButton(turn.speaker, true), this.buildTrackBadge(turn.track));

    const textWrap = document.createElement('div');
    textWrap.className = 'focus-turn-lines';

    for (const seg of turn.segments) {
      const p = document.createElement('p');
      p.className = seg.is_final ? 'focus-line is-final' : 'focus-line is-delta';

      const textSpan = document.createElement('span');
      textSpan.textContent = seg.text;
      this.focusTextEls.set(seg.seg_id, textSpan);
      p.appendChild(textSpan);

      if (!seg.is_final) {
        const cursor = document.createElement('span');
        cursor.className = 'live-cursor';
        cursor.setAttribute('aria-hidden', 'true');
        p.appendChild(cursor);
      }
      textWrap.appendChild(p);
    }

    block.append(meta, textWrap);
    return block;
  }

  private renderCompanionRail(): void {
    this.renderStates();
    this.renderCards();
    this.syncRailVisibility();
  }

  private syncRailVisibility(): void {
    const hasStates = Object.keys(this.store.states).length > 0;
    const hasCards = this.store.cards.length > 0;
    this.statesSection.hidden = !hasStates;
    this.cardsSection.hidden = !hasCards;
    this.clearCardsBtn.hidden = this.store.cards.length < 2;
    this.railEmpty.hidden = hasStates || hasCards;
  }

  private renderStates(): void {
    const namespaces = Object.keys(this.store.states);
    const frag = document.createDocumentFragment();

    for (const namespace of namespaces) {
      const data = this.store.states[namespace];
      const isRawOpen = this.rawStateOpen.has(namespace);

      const card = document.createElement('article');
      card.className = 'state-card';
      card.dataset['namespace'] = namespace;

      const header = document.createElement('header');
      header.className = 'state-card-header';

      const titleWrap = document.createElement('div');
      titleWrap.className = 'state-card-heading';

      const title = document.createElement('h3');
      title.className = 'state-card-title';
      title.textContent = humanizeNamespace(namespace);

      const nsCode = document.createElement('span');
      nsCode.className = 'state-card-ns';
      nsCode.textContent = namespace;

      titleWrap.append(title, nsCode);

      const rawBtn = document.createElement('button');
      rawBtn.type = 'button';
      rawBtn.className = 'icon-btn icon-btn-xs';
      rawBtn.setAttribute('aria-pressed', String(isRawOpen));
      rawBtn.setAttribute('aria-label', `Toggle raw JSON for ${humanizeNamespace(namespace)}`);
      rawBtn.innerHTML = CODE_ICON_SVG;
      rawBtn.addEventListener('click', () => {
        if (this.rawStateOpen.has(namespace)) {
          this.rawStateOpen.delete(namespace);
        } else {
          this.rawStateOpen.add(namespace);
        }
        this.renderStates();
      });

      header.append(titleWrap, rawBtn);

      const body = document.createElement('div');
      body.className = 'state-card-body';

      if (isRawOpen) {
        const pre = document.createElement('pre');
        pre.className = 'state-raw-pre';
        pre.textContent = JSON.stringify(data, null, 2);
        body.appendChild(pre);
      } else {
        body.appendChild(renderStructuredValue(data));
      }

      card.append(header, body);
      frag.appendChild(card);
    }

    this.statesList.replaceChildren(frag);
  }

  private renderCards(): void {
    const frag = document.createDocumentFragment();
    for (const item of this.store.cards) {
      frag.appendChild(this.buildCardEl(item));
    }
    this.cardsList.replaceChildren(frag);
  }

  private buildCardEl(card: CardItem): HTMLElement {
    const article = document.createElement('article');
    article.className = 'emit-card';
    article.dataset['kind'] = card.kind.toLowerCase();
    article.dataset['cardId'] = card.card_id;

    const header = document.createElement('header');
    header.className = 'emit-card-header';

    const kindBadge = document.createElement('span');
    kindBadge.className = 'card-kind-badge';
    kindBadge.innerHTML = cardKindIconSvg(card.kind);
    const kindText = document.createElement('span');
    kindText.textContent = humanizeKey(card.kind);
    kindBadge.appendChild(kindText);

    const metaRight = document.createElement('div');
    metaRight.className = 'emit-card-actions';

    const timeEl = document.createElement('span');
    timeEl.className = 'card-time tabular';
    timeEl.dataset['ts'] = String(card.ts);
    timeEl.textContent = formatRelativeTime(card.ts);

    const dismissBtn = document.createElement('button');
    dismissBtn.type = 'button';
    dismissBtn.className = 'icon-btn icon-btn-xs';
    dismissBtn.setAttribute('aria-label', `Dismiss ${card.title}`);
    dismissBtn.innerHTML = CLOSE_ICON_SVG;
    dismissBtn.addEventListener('click', () => {
      this.store.dismissCard(card.card_id);
    });

    metaRight.append(timeEl, dismissBtn);
    header.append(kindBadge, metaRight);

    const title = document.createElement('h3');
    title.className = 'emit-card-title';
    title.textContent = card.title;

    const body = document.createElement('p');
    body.className = 'emit-card-body';
    body.textContent = card.body;

    const footer = document.createElement('footer');
    footer.className = 'emit-card-footer';
    footer.textContent = humanizeKey(card.plugin);

    article.append(header, title, body, footer);
    return article;
  }

  private refreshCardTimestamps(): void {
    const els = this.cardsList.querySelectorAll<HTMLElement>('.card-time[data-ts]');
    for (const el of els) {
      const ts = Number(el.dataset['ts']);
      if (Number.isFinite(ts) && ts > 0) {
        el.textContent = formatRelativeTime(ts);
      }
    }
  }

  private renderPopoverSpeakers(): void {
    const speakers = this.store.getActiveSpeakers();
    if (speakers.length === 0) {
      const p = document.createElement('p');
      p.className = 'popover-muted';
      p.textContent = 'No speakers detected yet.';
      this.popoverSpeakersList.replaceChildren(p);
      return;
    }

    const frag = document.createDocumentFragment();
    for (const spk of speakers) {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'popover-speaker-row';
      btn.style.setProperty('--speaker-color', sanitizeColor(spk.color));
      btn.setAttribute('aria-label', `Edit speaker ${spk.name}`);

      const left = document.createElement('span');
      left.className = 'popover-speaker-left';

      const dot = document.createElement('span');
      dot.className = 'speaker-dot';
      dot.setAttribute('aria-hidden', 'true');

      const name = document.createElement('span');
      name.className = 'popover-speaker-name';
      name.textContent = spk.name;

      left.append(dot, name);
      if (spk.role) {
        const role = document.createElement('span');
        role.className = 'speaker-role';
        role.textContent = spk.role;
        left.appendChild(role);
      }

      const edit = document.createElement('span');
      edit.className = 'popover-speaker-action';
      edit.textContent = 'Edit';

      btn.append(left, edit);
      btn.addEventListener('click', () => {
        const popover = document.getElementById('session-popover');
        if (popover && typeof popover.hidePopover === 'function') {
          try {
            popover.hidePopover();
          } catch {
            // Ignore if already closed
          }
        }
        this.openSpeakerDialog(spk.speaker_id);
      });

      frag.appendChild(btn);
    }

    this.popoverSpeakersList.replaceChildren(frag);
  }

  private openSpeakerDialog(rawSpeakerId: string): void {
    const canonicalId = this.store.resolveSpeakerId(rawSpeakerId);
    const speaker = this.store.getResolvedSpeaker(canonicalId);
    this.editingSpeakerId = canonicalId;
    this.submittingSpeaker = false;
    this.setSpeakerFormError(null);

    // Populate metadata badges (ID, tracks, merged aliases)
    const metaFrag = document.createDocumentFragment();
    const idPill = document.createElement('code');
    idPill.className = 'meta-code';
    idPill.textContent = speaker.speaker_id;
    metaFrag.appendChild(idPill);

    for (const track of this.store.getSpeakerTracks(canonicalId)) {
      metaFrag.appendChild(this.buildTrackBadge(track));
    }

    const aliases = this.store.getAliasesFor(canonicalId);
    if (aliases.length > 0) {
      const aliasTag = document.createElement('span');
      aliasTag.className = 'meta-aliases';
      aliasTag.textContent = `Includes ${aliases.join(', ')}`;
      metaFrag.appendChild(aliasTag);
    }
    this.speakerDialogMeta.replaceChildren(metaFrag);

    this.speakerNameInput.value = speaker.name;
    this.speakerRoleInput.value = speaker.role ?? '';

    // Color radio swatches
    const activeColor = sanitizeColor(speaker.color);
    const palette: string[] = [...SPEAKER_PALETTE];
    if (!palette.some((c) => c.toLowerCase() === activeColor.toLowerCase())) {
      palette.unshift(activeColor);
    }

    const swatchFrag = document.createDocumentFragment();
    palette.forEach((hex, idx) => {
      const label = document.createElement('label');
      label.className = 'color-swatch';
      label.style.setProperty('--swatch-color', hex);

      const input = document.createElement('input');
      input.type = 'radio';
      input.name = 'color';
      input.value = hex;
      input.checked = hex.toLowerCase() === activeColor.toLowerCase();
      input.setAttribute('aria-label', `Speaker color option ${idx + 1}`);

      const circle = document.createElement('span');
      circle.className = 'color-swatch-dot';
      circle.setAttribute('aria-hidden', 'true');

      label.append(input, circle);
      swatchFrag.appendChild(label);
    });
    this.speakerColorSwatches.replaceChildren(swatchFrag);

    // Merge targets (all other canonical active speakers)
    const others = this.store
      .getActiveSpeakers()
      .filter((s) => s.speaker_id !== canonicalId);

    const optFrag = document.createDocumentFragment();
    const noneOpt = document.createElement('option');
    noneOpt.value = '';
    noneOpt.textContent = 'Do not merge';
    optFrag.appendChild(noneOpt);

    for (const other of others) {
      const opt = document.createElement('option');
      opt.value = other.speaker_id;
      opt.textContent = other.role ? `${other.name} · ${other.role}` : other.name;
      optFrag.appendChild(opt);
    }
    this.speakerMergeSelect.replaceChildren(optFrag);
    this.speakerMergeSelect.value = '';
    this.speakerMergeField.hidden = others.length === 0;

    this.syncMergeFieldGating();

    if (!this.speakerDialog.open) {
      this.speakerDialog.showModal();
    }
    this.speakerNameInput.select();
  }

  private syncMergeFieldGating(): void {
    const isMerging = Boolean(this.speakerMergeSelect.value);
    this.speakerEditFields.classList.toggle('is-disabled', isMerging);
    const controls = this.speakerEditFields.querySelectorAll<HTMLInputElement>('input');
    for (const input of controls) {
      input.disabled = isMerging;
    }
    this.speakerSaveBtn.textContent = isMerging ? 'Merge speaker' : 'Save';
  }

  private setSpeakerFormError(message: string | null): void {
    if (!message) {
      this.speakerFormError.hidden = true;
      this.speakerFormError.textContent = '';
      this.speakerNameInput.removeAttribute('aria-invalid');
      return;
    }
    this.speakerFormError.hidden = false;
    this.speakerFormError.textContent = message;
  }

  private async submitSpeakerForm(): Promise<void> {
    if (!this.editingSpeakerId || this.submittingSpeaker) return;

    const targetId = this.editingSpeakerId;
    const mergeInto = this.speakerMergeSelect.value.trim();

    let payload: SpeakerUpdateRequest;
    if (mergeInto) {
      payload = { merge_into: mergeInto };
    } else {
      const name = this.speakerNameInput.value.trim();
      const role = this.speakerRoleInput.value.trim();
      const checkedColor = this.speakerColorSwatches.querySelector<HTMLInputElement>(
        'input[name="color"]:checked',
      )?.value;

      if (!name) {
        this.speakerNameInput.setAttribute('aria-invalid', 'true');
        this.setSpeakerFormError('Please enter a display name for this speaker.');
        this.speakerNameInput.focus();
        return;
      }

      payload = {
        name,
        role,
        ...(checkedColor ? { color: checkedColor } : {}),
      };
    }

    this.submittingSpeaker = true;
    this.setSpeakerFormError(null);
    this.speakerSaveBtn.disabled = true;
    this.speakerCancelBtn.disabled = true;
    this.speakerSaveBtn.textContent = mergeInto ? 'Merging…' : 'Saving…';

    try {
      const response = await this.client.updateSpeaker(targetId, payload);
      // Prefer applying the exact server event (auto-deduplicated by seq when WS delivers it)
      if (response?.event && typeof response.event.type === 'string') {
        this.store.applyEvent(response.event);
      } else {
        this.store.applyLocalSpeakerUpdate(targetId, payload);
      }
      await closeDialogSmoothly(this.speakerDialog, 'saved');
    } catch (err) {
      const msg = err instanceof Error ? err.message : 'Failed to update speaker.';
      this.setSpeakerFormError(msg);
    } finally {
      this.submittingSpeaker = false;
      this.speakerSaveBtn.disabled = false;
      this.speakerCancelBtn.disabled = false;
      this.syncMergeFieldGating();
    }
  }

  private activeScroller(): HTMLElement {
    return this.focusMode ? this.focusScroll : this.transcriptScroll;
  }

  private scheduleScrollToBottom(smooth: boolean): void {
    if (this.pendingScrollRaf !== null) {
      cancelAnimationFrame(this.pendingScrollRaf);
    }
    this.pendingScrollRaf = requestAnimationFrame(() => {
      this.pendingScrollRaf = null;
      const scroller = this.activeScroller();
      this.isProgrammaticScroll = true;
      if (smooth) {
        scroller.scrollTo({ top: scroller.scrollHeight, behavior: 'smooth' });
      } else {
        scroller.scrollTop = scroller.scrollHeight;
      }
      requestAnimationFrame(() => {
        this.isProgrammaticScroll = false;
      });
    });
  }

  private resumeAutoScroll(smooth: boolean): void {
    this.autoScrollPaused = false;
    this.unreadSegments = 0;
    this.updateJumpLiveButton();
    this.scheduleScrollToBottom(smooth);
  }

  private updateJumpLiveButton(): void {
    this.jumpLiveBtn.hidden = !this.autoScrollPaused;
    if (this.autoScrollPaused) {
      this.jumpLiveLabel.textContent =
        this.unreadSegments > 0
          ? `Resume live captions (${this.unreadSegments} new)`
          : 'Resume live captions';
    }
  }

  private scheduleDebouncedDeltaAnnouncement(
    segId: string,
    speakerId: string,
    text: string,
  ): void {
    if (this.pendingDeltaAnnounceTimer !== null) {
      clearTimeout(this.pendingDeltaAnnounceTimer);
    }
    const cleaned = text.trim();
    if (!cleaned) return;
    this.pendingDeltaAnnounceTimer = setTimeout(() => {
      this.pendingDeltaAnnounceTimer = null;
      this.announceCaption(`delta:${segId}:${cleaned}`, speakerId, cleaned);
    }, 1500);
  }

  private announceCaption(dedupeKey: string, speakerId: string, text: string): void {
    if (this.speakerDialog.open) return;
    if (dedupeKey === this.lastAnnouncedKey) return;
    this.lastAnnouncedKey = dedupeKey;

    if (this.pendingDeltaAnnounceTimer !== null && dedupeKey.startsWith('final:')) {
      clearTimeout(this.pendingDeltaAnnounceTimer);
      this.pendingDeltaAnnounceTimer = null;
    }

    const speaker = this.store.getResolvedSpeaker(speakerId);
    const announcement = `${speaker.name}: ${text.trim()}`;

    // Keep live region concise so screen readers announce cleanly without growing DOM
    const node = document.createElement('p');
    node.textContent = announcement;
    this.liveRegionEl.appendChild(node);
    while (this.liveRegionEl.childElementCount > 4) {
      this.liveRegionEl.firstElementChild?.remove();
    }
  }

  private dispose(): void {
    if (this.pendingDeltaAnnounceTimer !== null) {
      clearTimeout(this.pendingDeltaAnnounceTimer);
    }
    if (this.relativeTimeTimer !== null) {
      clearInterval(this.relativeTimeTimer);
    }
    this.client.stop();
    this.store.dispose();
  }
}

const app = new SidearApp();
app.init();
