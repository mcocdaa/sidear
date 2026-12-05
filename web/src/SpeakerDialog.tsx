import { useEffect, useId, useRef, useState } from 'preact/hooks';
import type { SidearClient } from './client.ts';
import { IconClose } from './icons.tsx';
import { SPEAKER_PALETTE, type SidearStore } from './store.ts';

const SWATCH_NAMES = new Map<string, string>([
  ['#3b82f6', 'Blue'], ['#10b981', 'Green'], ['#f59e0b', 'Amber'], ['#ec4899', 'Pink'],
  ['#8b5cf6', 'Purple'], ['#06b6d4', 'Cyan'], ['#f97316', 'Orange'], ['#84cc16', 'Lime'],
]);

interface Props {
  speakerId: string;
  store: SidearStore;
  client: SidearClient;
  onClose: () => void;
}

export function SpeakerDialog({ speakerId, store, client, onClose }: Props) {
  const ref = useRef<HTMLDialogElement>(null);
  const nameRef = useRef<HTMLInputElement>(null);
  const mountedRef = useRef(true);
  const busyRef = useRef(false);
  const uid = useId();

  // Freeze target speaker on open so concurrent background merges cannot silently retarget Save.
  const [initial] = useState(() => store.getResolvedSpeaker(speakerId));
  const targetId = initial.speaker_id;

  const [name, setName] = useState(initial.name);
  const [role, setRole] = useState(initial.role ?? '');
  const [color, setColor] = useState(initial.color);
  const [mergeInto, setMergeInto] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const aliases = store.getAliasesFor(targetId);
  const others = store.getActiveSpeakers().filter((s) => s.speaker_id !== targetId);
  const inPalette = SPEAKER_PALETTE.some((hex) => hex.toLowerCase() === initial.color.toLowerCase());
  const palette: readonly string[] = inPalette ? SPEAKER_PALETTE : [initial.color, ...SPEAKER_PALETTE];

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
      nameRef.current?.focus();
    }
    return () => {
      mountedRef.current = false;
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

  async function mutate(fn: () => Promise<void>, closeAfter: boolean) {
    if (busyRef.current) return;
    busyRef.current = true;
    setBusy(true);
    setError(null);
    try {
      await fn();
      if (mountedRef.current && closeAfter) onClose();
    } catch (err) {
      if (mountedRef.current) setError(err instanceof Error ? err.message : 'Update failed.');
    } finally {
      busyRef.current = false;
      if (mountedRef.current) setBusy(false);
    }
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
    void mutate(() => client.updateSpeaker(targetId, payload), true);
  }

  return (
    <dialog
      ref={ref}
      class="speaker-dialog"
      aria-labelledby={`${uid}-title`}
      onCancel={(e) => { if (busyRef.current) e.preventDefault(); }}
      onClose={() => {
        if (ref.current) ref.current.returnValue = '';
        if (mountedRef.current && !busyRef.current) onClose();
      }}
      onClick={(e) => { if (e.target === ref.current) requestClose(); }}
    >
      <form onSubmit={onSubmit} class="dialog-form">
        <div class="dialog-head">
          <h2 id={`${uid}-title`}>Edit speaker</h2>
          <button type="button" class="icon-btn" disabled={busy} onClick={requestClose} aria-label="Close" title="Close">
            <IconClose />
          </button>
        </div>
        <div class="dialog-meta">
          <code>{targetId}</code>
          {aliases.map((id) => (
            <span key={id} class="alias-pill">
              {id}
              <button type="button" disabled={busy} onClick={() => void mutate(() => client.updateSpeaker(id, { merge_into: '' }), false)}>Unmerge</button>
            </span>
          ))}
        </div>
        <fieldset class="field-group" disabled={Boolean(mergeInto) || busy}>
          <label class="field">
            Name
            <input ref={nameRef} value={name} maxLength={64} onInput={(e) => setName(e.currentTarget.value)} />
          </label>
          <label class="field">
            Role
            <input value={role} maxLength={48} placeholder="Optional (e.g. Host)" onInput={(e) => setRole(e.currentTarget.value)} />
          </label>
          <div class="field">
            <span id={`${uid}-color`}>Color</span>
            <div class="swatches" role="radiogroup" aria-labelledby={`${uid}-color`}>
              {palette.map((hex) => {
                const label = SWATCH_NAMES.get(hex.toLowerCase()) ?? hex;
                return (
                  <label key={hex} class="swatch" title={label} style={{ '--sw': hex }}>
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
            Merge into speaker
            <select value={mergeInto} disabled={busy} onChange={(e) => setMergeInto(e.currentTarget.value)}>
              <option value="">Do not merge</option>
              {others.map((o) => (
                <option key={o.speaker_id} value={o.speaker_id}>{o.role ? `${o.name} · ${o.role}` : o.name}</option>
              ))}
            </select>
          </label>
        )}
        {error && <p class="form-error" role="alert">{error}</p>}
        <div class="dialog-actions">
          <button type="button" class="btn" disabled={busy} onClick={requestClose}>Cancel</button>
          <button
            type="submit"
            class="btn btn-primary"
            disabled={!canSubmit}
            title={!isDirty ? 'No changes to save' : undefined}
          >
            {busy ? (mergeInto ? 'Merging…' : 'Saving…') : mergeInto ? 'Merge' : 'Save'}
          </button>
        </div>
      </form>
    </dialog>
  );
}
