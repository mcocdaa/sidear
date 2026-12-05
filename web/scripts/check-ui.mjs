import { readdirSync, readFileSync, statSync } from 'node:fs';
import { extname, join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';

const WEB_ROOT = fileURLToPath(new URL('..', import.meta.url));
const SCAN_EXTS = new Set(['.ts', '.tsx', '.css', '.html']);
const SVG_EXTS = new Set(['.ts', '.tsx', '.html']);
const EMOJI_RE = /\p{Extended_Pictographic}/gu;
const BANNED_GLYPH_RE = /[×−↓↳→]/g;
const DANGEROUS_HTML_RE = /\bdangerouslySetInnerHTML\b/g;
const SVG_TAG_RE = /<svg\b[\s\S]*?>/g;

const REQUIRED_SVG_ATTRS = [
  ['aria-hidden', /\baria-hidden=(?:"true"|\{true\})/],
  ['viewBox="0 0 24 24"', /\bviewBox="0 0 24 24"/],
  ['fill="none"', /\bfill="none"/],
  ['stroke="currentColor"', /\bstroke="currentColor"/],
  ['stroke-width="2"', /\bstroke-width="2"/],
  ['stroke-linecap="round"', /\bstroke-linecap="round"/],
  ['stroke-linejoin="round"', /\bstroke-linejoin="round"/],
];

function collectFiles(dir, out = []) {
  for (const name of readdirSync(dir)) {
    const full = join(dir, name);
    const st = statSync(full);
    if (st.isDirectory()) collectFiles(full, out);
    else if (SCAN_EXTS.has(extname(name))) out.push(full);
  }
  return out;
}

function lineCol(src, idx) {
  const head = src.slice(0, idx);
  const lines = head.split('\n');
  return `${lines.length}:${lines[lines.length - 1].length + 1}`;
}

const files = collectFiles(join(WEB_ROOT, 'src'));
files.push(join(WEB_ROOT, 'index.html'));

const errors = [];

for (const file of files) {
  const rel = relative(WEB_ROOT, file);
  const src = readFileSync(file, 'utf8');
  const ext = extname(file);

  for (const m of src.matchAll(EMOJI_RE)) {
    errors.push(`${rel}:${lineCol(src, m.index)} Unicode emoji "${m[0]}" is forbidden`);
  }
  for (const m of src.matchAll(BANNED_GLYPH_RE)) {
    errors.push(`${rel}:${lineCol(src, m.index)} Raw UI icon glyph "${m[0]}" is forbidden (use inline SVG icon)`);
  }
  if (ext === '.ts' || ext === '.tsx') {
    for (const m of src.matchAll(DANGEROUS_HTML_RE)) {
      errors.push(`${rel}:${lineCol(src, m.index)} dangerouslySetInnerHTML is forbidden`);
    }
  }
  if (SVG_EXTS.has(ext)) {
    for (const m of src.matchAll(SVG_TAG_RE)) {
      const tag = m[0];
      const missing = REQUIRED_SVG_ATTRS.filter(([, re]) => !re.test(tag)).map(([label]) => label);
      if (missing.length > 0) {
        errors.push(`${rel}:${lineCol(src, m.index)} <svg> missing required attrs: ${missing.join(', ')}`);
      }
    }
  }
}

if (errors.length > 0) {
  console.error(`UI lint failed (${errors.length} issue${errors.length === 1 ? '' : 's'}):`);
  for (const e of errors) console.error(`  - ${e}`);
  process.exit(1);
}

console.log(`UI lint passed (${files.length} files checked).`);
