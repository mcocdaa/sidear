import { useEffect, useRef, useState } from 'preact/hooks';
import type { SidearClient } from './client.ts';
import { SPEAKER_PALETTE, type SidearStore } from './store.ts';

interface Props {
  speakerId: string;
  store: SidearStore;
  client: SidearClient;
  onClose: () => void;
}

export function SpeakerDialog({ speakerId, store, client, onClose }: Props) {
  const ref = useRef<HTMLDialogElement>(null);
  const canonical = store.getResolvedSpeaker(speakerId);
  const [name, setName] = useState(canonical.name);
  const [role, setRole] = useState(canonical.role ?? '');
  const [color, setColor] = useState(canonical.color);
  const [mergeInto, setMergeInto] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const aliases = store.getAliasesFor(canonical.speaker_id);
  const others = store.getActiveSpeakers().filter((s) => s.speaker_id !== canonical.speaker_id);
  const palette = SPEAKER_PALETTE.includes(canonical.color as never)
    ? SPEAKER_PALETTE
    : [canonical.color, ...SPEAKER_PALETTE];

  useEffect(() => {
    const dlg = ref.current;
    if (dlg && !dlg.open) dlg.showModal();
    return () => dlg?.close();
  }, []);

  async function mutate(fn: () => Promise<void>, closeAfter: boolean) {
    if (busy) return;
    setBusy(true);
    setError(null);
    try {
      await fn();
      if (closeAfter) onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Update failed.');
    } finally {
      setBusy(false);
    }
  }

  function onSubmit(e: Event) {
    e.preventDefault();
    const trimmed = name.trim();
    if (!mergeInto && !trimmed) return setError('Display name is required.');
    const payload = mergeInto ? { merge_into: mergeInto } : { name: trimmed, role: role.trim(), color };
    void mutate(() => client.updateSpeaker(canonical.speaker_id, payload), true);
  }

  return (
    <dialog ref={ref} class="speaker-dialog" onClose={onClose} onClick={(e) => e.target === ref.current && onClose()}>
      <form onSubmit={onSubmit} class="dialog-form">
        <div class="card-head">
          <h2>Edit speaker</h2>
          <button type="button" class="icon-btn" onClick={onClose} aria-label="Close">×</button>
        </div>
        <div class="dialog-meta">
          <code>{canonical.speaker_id}</code>
          {aliases.map((id) => (
            <span key={id} class="alias-pill">
              {id}
              <button type="button" disabled={busy} onClick={() => void mutate(() => client.updateSpeaker(id, { merge_into: '' }), false)}>Unmerge</button>
            </span>
          ))}
        </div>
        <fieldset class="field-group" disabled={Boolean(mergeInto) || busy}>
          <label class="field">Name<input value={name} maxLength={64} onInput={(e) => setName(e.currentTarget.value)} /></label>
          <label class="field">Role<input value={role} maxLength={48} placeholder="Optional (e.g. Host)" onInput={(e) => setRole(e.currentTarget.value)} /></label>
          <div class="field">
            Color
            <div class="swatches">
              {palette.map((hex) => (
                <label key={hex} class="swatch" style={{ '--sw': hex } as Record<string, string>}>
                  <input type="radio" name="color" value={hex} checked={color.toLowerCase() === hex.toLowerCase()} onChange={() => setColor(hex)} />
                  <span class="swatch-dot" />
                </label>
              ))}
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
          <button type="button" class="btn" disabled={busy} onClick={onClose}>Cancel</button>
          <button type="submit" class="btn btn-primary" disabled={busy}>{busy ? (mergeInto ? 'Merging…' : 'Saving…') : mergeInto ? 'Merge' : 'Save'}</button>
        </div>
      </form>
    </dialog>
  );
}
