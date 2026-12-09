import { useEffect, useRef, useState } from 'preact/hooks';
import type { SidearClient } from './client.ts';
import { IconClose } from './icons.tsx';

const MODE_LABELS = new Map([
  ['deepseek-diarized', 'DeepSeek with local speaker labels'],
  ['deepseek', 'DeepSeek'],
  ['xfyun', 'iFlytek'],
  ['mock', 'Mock captions'],
  ['none', 'No built-in transcription'],
]);

interface Props {
  client: SidearClient;
  connected: boolean;
  onClose: () => void;
}

export function HelpDialog({ client, connected, onClose }: Props) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [mode, setMode] = useState<string>();
  useEffect(() => {
    const el = dialog.current;
    el?.showModal();
    return () => { if (el?.open) el.close(); };
  }, []);
  useEffect(() => {
    setMode(undefined);
    if (!connected) return;
    const request = new AbortController();
    void client.readAsrMode(request.signal).then((value) => {
      if (!request.signal.aborted) setMode(value);
    }).catch(() => { /* A failed snapshot leaves the mode unreported. */ });
    return () => request.abort();
  }, [client, connected]);

  const labels = mode?.split(' + ').map((part) => MODE_LABELS.get(part.trim()));
  const activeMode = connected && labels?.length && labels.every(Boolean)
    ? labels.join(' + ')
    : 'Unreported';

  return (
    <dialog ref={dialog} class="speaker-dialog help-dialog" aria-labelledby="help-title" onClose={onClose}>
      <div class="dialog-form">
        <header class="dialog-head">
          <h2 id="help-title">Session help</h2>
          <button class="icon-btn" type="button" aria-label="Close help" onClick={() => dialog.current?.close()}><IconClose /></button>
        </header>
        <p class="help-mode">Current transcription mode <strong role="status">{activeMode}</strong></p>
        <section>
          <h3>Capture system audio and microphone</h3>
          <p>Download the capture tool for the computer playing the call. Run it in that computer’s terminal while the Sidear server is running.</p>
          <a href="https://github.com/mcocdaa/sidear/releases" target="_blank" rel="noopener noreferrer">Download Sidear capture tools</a>
          <h4>Windows PowerShell</h4>
          <pre><code>{'.\\sidear-io-windows-x86_64.exe --sys --mic --no-play --no-ptt'}</code></pre>
          <h4>Linux terminal</h4>
          <pre><code>{'chmod +x sidear-io-linux-x86_64\n./sidear-io-linux-x86_64 --sys --mic --no-play --no-ptt'}</code></pre>
          <p>The commands use the <code>default</code> session on <code>http://127.0.0.1:8765</code>. For another server or session, add <code>--server URL --session ID</code>. Press Ctrl+C to stop capture.</p>
        </section>
        <section>
          <h3>Enable local speaker labels with DeepSeek</h3>
          <p>On the server, set <code>DEEPSEEK_API_KEY</code>. Save the <a href="https://huggingface.co/csukuangfj/sherpa-onnx-pyannote-segmentation-3-0/resolve/main/model.onnx">segmentation model</a> as <code>segmentation.onnx</code> and the <a href="https://github.com/k2-fsa/sherpa-onnx/releases/download/speaker-recongition-models/3dspeaker_speech_eres2net_base_sv_zh-cn_3dspeaker_16k.onnx">speaker model</a> as <code>embedding.onnx</code> in <code>~/.local/share/sidear/models</code>.</p>
          <p>Start the server from the Sidear project directory with this mode selected.</p>
          <pre><code>uv run --frozen --extra speakers sidear serve --asr deepseek-diarized</code></pre>
          <p>Sidear labels speakers locally within each audio track. DeepSeek transcribes the audio for the captions.</p>
        </section>
      </div>
    </dialog>
  );
}
