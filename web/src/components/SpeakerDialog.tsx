import { useEffect, useId, useRef, useState } from 'preact/hooks';
import type { SidearClient } from '../lib/client.ts';
import { IconClose } from './icons.tsx';
import { bindDialogLightDismiss } from '../lib/overlay.ts';
import { isUnassigned, SPEAKER_PALETTE, type SidearStore } from '../state/store.ts';

const SWATCH_NAMES = new Map<string, string>([
  ['#3b82f6', 'Blue'], ['#10b981', 'Green'], ['#f59e0b', 'Amber'], ['#ec4899', 'Pink'],
  ['#8b5cf6', 'Purple'], ['#06b6d4', 'Cyan'], ['#f97316', 'Orange'], ['#84cc16', 'Lime'],
]);

interface Props {
  speakerId: string;
  segId?: string;
  segText?: string;
  initialFocus?: 'segment' | 'speaker';
  store: SidearStore;
  client: SidearClient;
  onClose: () => void;
}

type BusyAction = 'save' | 'merge' | 'reassign' | 'unmerge';

export function SpeakerDialog({ speakerId, segId, segText, initialFocus = 'speaker', store, client, onClose }: Props) {
  const ref = useRef<HTMLDialogElement>(null);
  const nameRef = useRef<HTMLInputElement>(null);
  const segSelectRef = useRef<HTMLSelectElement>(null);
  const newSpkRef = useRef<HTMLInputElement>(null);
  const mountedRef = useRef(true);
  const busyRef = useRef(false);
  const uid = useId();

  // Freeze target speaker on open so concurrent background merges cannot silently retarget Save.
  const [initial] = useState(() => store.getResolvedSpeaker(speakerId));
  const targetId = initial.speaker_id;
  const trimmedSegId = segId?.trim() ?? '';
  const trimmedSegText = segText?.trim() ?? '';
  const hasSegment = Boolean(trimmedSegId);

  const [name, setName] = useState(initial.name);
  const [role, setRole] = useState(initial.role ?? '');
  const [color, setColor] = useState(initial.color);
  const [mergeInto, setMergeInto] = useState('');
  const [reassignTarget, setReassignTarget] = useState('');
  const [newSpeakerId, setNewSpeakerId] = useState('');
  const [busyAction, setBusyAction] = useState<BusyAction | null>(null);
  const [error, setError] = useState<string | null>(null);

  const busy = busyAction !== null;
  const aliases = store.getAliasesFor(targetId);
  const unassigned = isUnassigned(targetId);
  const others = store.getActiveSpeakers().filter((s) => s.speaker_id !== targetId && !isUnassigned(s.speaker_id));
  const inPalette = SPEAKER_PALETTE.some((hex) => hex.toLowerCase() === initial.color.toLowerCase());
  const palette: readonly string[] = inPalette ? SPEAKER_PALETTE : [initial.color, ...SPEAKER_PALETTE];
  const segTrack = trimmedSegId ? store.segments.find((s) => s.seg_id === trimmedSegId)?.track ?? '' : '';

  const trimmedNewId = newSpeakerId.trim();
  const targetReassignId = trimmedNewId || reassignTarget;
  const qualifiedReassignId = targetReassignId && segTrack && !targetReassignId.includes(':')
    ? `${segTrack}:${targetReassignId}`
    : targetReassignId;
  const isSameSpeaker = Boolean(
    targetReassignId
    && (store.resolveSpeakerId(targetReassignId) === targetId || store.resolveSpeakerId(qualifiedReassignId) === targetId),
  );
  const canReassign = !busy && hasSegment && Boolean(targetReassignId) && !isSameSpeaker;

  const trimmedName = name.trim();
  const trimmedRole = role.trim();
  const isDirty = Boolean(mergeInto) || (
    trimmedName !== initial.name
    || trimmedRole !== (initial.role ?? '')
    || color.toLowerCase() !== initial.color.toLowerCase()
  );
  const canSubmit = !busy && isDirty && (Boolean(mergeInto) || Boolean(trimmedName));

  useEffect(() => {
    mountedRef.current = true;
    const dlg = ref.current;
    if (dlg && !dlg.open) {
      dlg.returnValue = '';
      dlg.showModal();
      if (hasSegment && (initialFocus === 'segment' || unassigned)) {
        if (others.length > 0) segSelectRef.current?.focus();
        else newSpkRef.current?.focus();
      } else {
        nameRef.current?.focus();
      }
    }
    const unbind = bindDialogLightDismiss(dlg, requestClose);
    return () => {
      mountedRef.current = false;
      unbind();
      if (dlg) {
        dlg.returnValue = '';
        if (dlg.open) dlg.close();
      }
    };
  }, []);

  const requestClose = () => {
    if (busyRef.current) return;
    if (ref.current) ref.current.returnValue = '';
    onClose();
  };

  async function mutate(action: BusyAction, fn: () => Promise<void>, closeAfter: boolean) {
    if (busyRef.current) return;
    busyRef.current = true;
    setBusyAction(action);
    setError(null);
    try {
      await fn();
      if (mountedRef.current && closeAfter) onClose();
    } catch (err) {
      if (mountedRef.current) setError(err instanceof Error ? err.message : 'Update failed.');
    } finally {
      busyRef.current = false;
      if (mountedRef.current) setBusyAction(null);
    }
  }

  function onReassign(e: Event) {
    e.preventDefault();
    if (!trimmedSegId) return;
    if (!targetReassignId) return setError('Select a speaker or enter a new speaker ID.');
    if (isSameSpeaker) return setError('This segment is already assigned to this speaker.');
    void mutate('reassign', () => client.reassignSegmentSpeaker(trimmedSegId, targetReassignId), true);
  }

  function onSubmit(e: Event) {
    e.preventDefault();
    if (!isDirty) return;
    if (!mergeInto && !trimmedName) return setError('Display name is required.');
    const resolvedNow = store.resolveSpeakerId(targetId);
    if (!mergeInto && resolvedNow !== targetId) {
      return setError(`This speaker was merged into ${resolvedNow}. Close and reopen to edit it.`);
    }
    const payload = mergeInto ? { merge_into: mergeInto } : { name: trimmedName, role: trimmedRole, color };
    void mutate(mergeInto ? 'merge' : 'save', () => client.updateSpeaker(targetId, payload), true);
  }

  return (
    <dialog
      ref={ref}
      class="modal-dialog speaker-dialog"
      aria-labelledby={`${uid}-title`}
      {...({ closedby: busy ? 'none' : 'any' } as Record<string, unknown>)}
      onCancel={(e) => { if (busyRef.current) e.preventDefault(); }}
      onClose={() => {
        if (ref.current) ref.current.returnValue = '';
        if (mountedRef.current && !busyRef.current) onClose();
      }}
    >
      <div class="dialog-shell">
        <header class="dialog-head">
          <h1 id={`${uid}-title`}>{hasSegment ? 'Speaker & Segment' : 'Edit Speaker'}</h1>
          <button
            type="button"
            class="icon-btn icon-ghost"
            disabled={busy}
            onClick={requestClose}
            aria-label="Close"
          >
            <IconClose />
          </button>
        </header>

        <div class="dialog-body">
          {error && <p class="form-error" role="alert">{error}</p>}

          {hasSegment && (
            <form onSubmit={onReassign} class="flat-section">
              <div class="dialog-section-head">
                <h2 class="section-label">Reassign Segment</h2>
                <code class="seg-id-badge">{trimmedSegId}</code>
              </div>
              {trimmedSegText && <p class="seg-preview" data-tip={trimmedSegText}>{trimmedSegText}</p>}
              <label class="field">
                <span>Move to speaker</span>
                <select
                  ref={segSelectRef}
                  value={reassignTarget}
                  disabled={busy || others.length === 0}
                  onChange={(e) => {
                    const v = e.currentTarget.value;
                    setReassignTarget(v);
                    if (v) setNewSpeakerId('');
                    if (error) setError(null);
                  }}
                >
                  <option value="">{others.length > 0 ? 'Choose active speaker…' : 'No other active speakers'}</option>
                  {others.map((o) => (
                    <option key={o.speaker_id} value={o.speaker_id}>{o.role ? `${o.name} · ${o.role}` : o.name}</option>
                  ))}
                </select>
              </label>
              <label class="field">
                <span>Or new speaker ID</span>
                <input
                  ref={newSpkRef}
                  value={newSpeakerId}
                  maxLength={64}
                  disabled={busy}
                  placeholder={segTrack ? `Optional (e.g. ${segTrack}:spk_2)` : 'Optional (e.g. spk_2)'}
                  onInput={(e) => {
                    const v = e.currentTarget.value;
                    setNewSpeakerId(v);
                    if (v.trim()) setReassignTarget('');
                    if (error) setError(null);
                  }}
                />
              </label>
              <div class="dialog-actions">
                <button
                  type="submit"
                  class="btn btn-primary"
                  disabled={!canReassign}
                  data-tip={isSameSpeaker ? 'Already assigned to this speaker' : !targetReassignId ? 'Select a speaker or enter a new ID' : undefined}
                >
                  {busyAction === 'reassign' ? 'Reassigning…' : 'Reassign'}
                </button>
              </div>
            </form>
          )}

          {unassigned ? (
            <p class="muted">Unknown and overlapping voices may be different people. Assign this sentence individually.</p>
          ) : (
          <form onSubmit={onSubmit} class={hasSegment ? 'flat-section flat-section-divided' : 'flat-section'}>
            {hasSegment && <h2 class="section-label">Speaker Profile</h2>}
            <div class="dialog-meta">
              <code>{targetId}</code>
              {aliases.map((id) => (
                <span key={id} class="alias-pill">
                  {id}
                  <button type="button" disabled={busy} onClick={() => void mutate('unmerge', () => client.updateSpeaker(id, { merge_into: '' }), false)}>Unmerge</button>
                </span>
              ))}
            </div>
            <fieldset class="field-group" disabled={Boolean(mergeInto) || busy}>
              <label class="field">
                <span>Name</span>
                <input ref={nameRef} value={name} maxLength={64} onInput={(e) => setName(e.currentTarget.value)} />
              </label>
              <label class="field">
                <span>Role</span>
                <input value={role} maxLength={48} placeholder="Optional (e.g. Host)" onInput={(e) => setRole(e.currentTarget.value)} />
              </label>
              <div class="field">
                <span id={`${uid}-color`}>Color</span>
                <div class="swatches" role="radiogroup" aria-labelledby={`${uid}-color`}>
                  {palette.map((hex) => {
                    const label = SWATCH_NAMES.get(hex.toLowerCase()) ?? hex;
                    return (
                      <label key={hex} class="swatch" data-tip={label} style={{ '--sw': hex }}>
                        <input type="radio" name="color" value={hex} aria-label={label} checked={color.toLowerCase() === hex.toLowerCase()} onChange={() => setColor(hex)} />
                        <span class="swatch-dot" aria-hidden="true" />
                      </label>
                    );
                  })}
                </div>
              </div>
            </fieldset>
            {others.length > 0 && (
              <label class="field">
                <span>Merge into speaker</span>
                <select value={mergeInto} disabled={busy} onChange={(e) => setMergeInto(e.currentTarget.value)}>
                  <option value="">Do not merge</option>
                  {others.map((o) => (
                    <option key={o.speaker_id} value={o.speaker_id}>{o.role ? `${o.name} · ${o.role}` : o.name}</option>
                  ))}
                </select>
              </label>
            )}
            <div class="dialog-actions">
              <button type="button" class="btn btn-ghost" disabled={busy} onClick={requestClose}>Cancel</button>
              <button
                type="submit"
                class="btn btn-primary"
                disabled={!canSubmit}
                data-tip={!isDirty ? 'No changes to save' : undefined}
              >
                {busyAction === 'merge' ? 'Merging…' : busyAction === 'save' ? 'Saving…' : mergeInto ? 'Merge' : 'Save'}
              </button>
            </div>
          </form>
          )}
        </div>
      </div>
    </dialog>
  );
}
