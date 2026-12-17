import type { ComponentChildren, VNode } from 'preact';

const INLINE_RE = /(`[^`\n]+`|\*\*[^*\n]+?\*\*)/g;
const HEADING_RE = /^(#{1,4})\s+(.+)$/;
const UL_RE = /^[-*]\s+(.+)$/;
const OL_RE = /^\d+\.\s+(.+)$/;

function renderInline(text: string): ComponentChildren[] {
  const out: ComponentChildren[] = [];
  let last = 0;
  for (const m of text.matchAll(INLINE_RE)) {
    const idx = m.index ?? 0;
    if (idx > last) out.push(text.slice(last, idx));
    const tok = m[0];
    out.push(tok.startsWith('`')
      ? <code key={idx}>{tok.slice(1, -1)}</code>
      : <strong key={idx}>{tok.slice(2, -2)}</strong>);
    last = idx + tok.length;
  }
  if (last < text.length) out.push(text.slice(last));
  return out;
}

const isBlockStart = (line: string): boolean => {
  const t = line.trim();
  return !t || t.startsWith('```') || HEADING_RE.test(t) || UL_RE.test(t) || OL_RE.test(t);
};

export function Markdown({ text }: { text: string }) {
  const lines = text.replace(/\r\n?/g, '\n').split('\n');
  const blocks: VNode[] = [];
  let i = 0;

  while (i < lines.length) {
    const line = lines[i] ?? '';
    const trimmed = line.trim();
    if (!trimmed) { i += 1; continue; }

    if (trimmed.startsWith('```')) {
      const codeLines: string[] = [];
      for (i += 1; i < lines.length && !(lines[i] ?? '').trim().startsWith('```'); i += 1) {
        codeLines.push(lines[i] ?? '');
      }
      if (i < lines.length) i += 1;
      blocks.push(<pre key={blocks.length} class="md-code"><code>{codeLines.join('\n')}</code></pre>);
      continue;
    }

    const h = HEADING_RE.exec(trimmed);
    if (h) {
      blocks.push(<h4 key={blocks.length} class={`md-h md-h${h[1]!.length}`}>{renderInline(h[2]!)}</h4>);
      i += 1;
      continue;
    }

    const ordered = OL_RE.test(trimmed);
    const listRe = ordered ? OL_RE : UL_RE;
    if (ordered || UL_RE.test(trimmed)) {
      const items: VNode[] = [];
      for (; i < lines.length; i += 1) {
        const m = listRe.exec((lines[i] ?? '').trim());
        if (!m) break;
        items.push(<li key={items.length}>{renderInline(m[1]!)}</li>);
      }
      blocks.push(ordered
        ? <ol key={blocks.length} class="md-list">{items}</ol>
        : <ul key={blocks.length} class="md-list">{items}</ul>);
      continue;
    }

    const para: string[] = [line];
    for (i += 1; i < lines.length && !isBlockStart(lines[i] ?? ''); i += 1) para.push(lines[i] ?? '');
    blocks.push(
      <p key={blocks.length} class="md-p">
        {para.map((pl, pi) => <span key={pi}>{pi > 0 && <br />}{renderInline(pl)}</span>)}
      </p>,
    );
  }

  return <div class="md-body">{blocks}</div>;
}
