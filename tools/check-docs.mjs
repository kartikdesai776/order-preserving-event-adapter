#!/usr/bin/env node
// Document checker for the submission. Validates documents only; this is not product code.
// Usage: node tools/check-docs.mjs [--render] [--only <path>] [--brief-coverage] [--consistency]
import { readFileSync, existsSync, mkdirSync, writeFileSync, readdirSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { join } from 'node:path';

const STATUS_ENUM = ['DELIVERED', 'SUPPRESSED_NO_CONSENT', 'REJECTED', 'PARKED', 'SKIPPED'];
const args = process.argv.slice(2);
const flag = (f) => args.includes(f);
const onlyIdx = args.indexOf('--only');
const only = onlyIdx >= 0 ? args[onlyIdx + 1] : null;
const requirements = JSON.parse(readFileSync('tools/doc-requirements.json', 'utf8'));
const failures = [];
const fail = (file, reason) => failures.push(`FAIL ${file}: ${reason}`);

function blocks(text, lang) {
  const re = new RegExp('```' + lang + '\\r?\\n([\\s\\S]*?)```', 'g');
  return [...text.matchAll(re)].map((m) => m[1]);
}

const TERMINAL = { DELIVERED: true, SUPPRESSED_NO_CONSENT: true, SKIPPED: true, REJECTED: false, PARKED: false };
const RESULT_FIELDS = ['eventId', 'transitionSeq', 'terminal'];

// Canonical identity: a CloudEvent's id is its identifier and is never repeated inside data.
function identityProblems(obj, out = []) {
  if (obj && typeof obj === 'object') {
    if (obj.specversion && obj.data && typeof obj.data === 'object') {
      if (!obj.id) out.push('CloudEvent without id');
      if ('status' in obj.data && 'resultId' in obj.data) out.push('result repeats its id as data.resultId');
      if (!('status' in obj.data) && 'eventId' in obj.data) out.push('input repeats its id as data.eventId');
    }
    for (const v of Object.values(obj)) identityProblems(v, out);
  }
  return out;
}

function results(obj, out = []) {
  if (obj && typeof obj === 'object') {
    if (obj.data && typeof obj.data === 'object' && 'status' in obj.data) out.push(obj.data);
    for (const v of Object.values(obj)) results(v, out);
  }
  return out;
}

function checkFile(file, req) {
  if (!existsSync(file)) return fail(file, 'file missing');
  const text = readFileSync(file, 'utf8');
  const mermaid = blocks(text, 'mermaid');
  if (req.mermaid != null && mermaid.length !== req.mermaid) {
    fail(file, `expected ${req.mermaid} mermaid block(s), found ${mermaid.length}`);
  }
  blocks(text, 'json').forEach((b, i) => {
    let parsed;
    try { parsed = JSON.parse(b); } catch (e) { return fail(file, `json block ${i + 1} invalid: ${e.message}`); }
    if (req.jsonStatusEnum) {
      for (const p of identityProblems(parsed)) fail(file, `json block ${i + 1}: ${p}`);
      for (const r of results(parsed)) {
        if (!STATUS_ENUM.includes(r.status)) fail(file, `json block ${i + 1} has status "${r.status}" outside the enum`);
        for (const k of RESULT_FIELDS) if (!(k in r)) fail(file, `json block ${i + 1} result missing "${k}"`);
        // ledger versions: RECEIVED=1, so a reportable status is >= 2; DELIVERED needs IN_FLIGHT first, so >= 3
        const minSeq = r.status === 'DELIVERED' ? 3 : 2;
        if (typeof r.transitionSeq === 'number' && r.transitionSeq < minSeq) fail(file, `json block ${i + 1}: ${r.status} needs transitionSeq >= ${minSeq} (found ${r.transitionSeq})`);
        if (r.status in TERMINAL && 'terminal' in r && r.terminal !== TERMINAL[r.status]) fail(file, `json block ${i + 1}: status ${r.status} must have terminal=${TERMINAL[r.status]}`);
      }
    }
  });
  for (const phrase of req.mustContain ?? []) {
    if (!text.includes(phrase)) fail(file, `missing required phrase "${phrase}"`);
  }
  if (flag('--render')) {
    mkdirSync('tmp', { recursive: true });
    mermaid.forEach((src, i) => {
      const base = join('tmp', `${file.replace(/[\\/]/g, '_')}.${i + 1}.mmd`);
      writeFileSync(base, src);
      const r = spawnSync(`npx mmdc -q -i "${base}" -o "${base}.svg" -p tools/puppeteer.json`,
        { shell: true, encoding: 'utf8' });
      if (r.status !== 0) fail(file, `mermaid block ${i + 1} failed to render: ${(r.stderr || r.stdout).split('\n').find((l) => l.trim()) ?? 'unknown error'}`);
    });
  }
}

function briefCoverage() {
  const map = 'docs/06-requirement-mapping.md';
  if (!existsSync(map)) return fail(map, 'file missing (brief coverage)');
  const mapText = readFileSync(map, 'utf8');
  const firstCells = mapText.split('\n').filter((l) => l.startsWith('|')).map((l) => l.split('|')[1]?.trim() ?? '');
  let section = '';
  for (const line of readFileSync('docs/brief.md', 'utf8').split('\n')) {
    if (line.startsWith('#')) { section = line; continue; }
    if (section.includes('Repository rules') || section.includes('Given Technical Constraints')) continue;
    const m = line.match(/^(?:- |\d+\. )(.*)$/);
    if (!m) continue;
    const item = m[1].trim();
    if (!firstCells.some((c) => c.includes(item))) fail(map, `brief item not mapped: "${item.slice(0, 70)}"`);
  }
}

function consistency() {
  for (const f of readdirSync('docs').filter((n) => /^0\d-.*\.md$/.test(n)).map((n) => join('docs', n))) {
    readFileSync(f, 'utf8').split('\n').forEach((line, i) => {
      if (/\b1[345] (error|codes)/.test(line)) fail(f, `line ${i + 1}: stale code count (there are 16 error and reason codes)`);
      if (line.includes('retry-1m') && !line.includes('Rejected')) fail(f, `line ${i + 1}: retry topics are only allowed in the rejected-approach note`);
      if (/100 (rps|requests\/s)/.test(line) && !line.includes('per tenant')) fail(f, `line ${i + 1}: provider limit must say "per tenant" (working rate is 90 rps)`);
    });
  }
}

const targets = only ? { [only]: requirements[only] ?? { mermaid: null, jsonStatusEnum: true } } : requirements;
for (const [file, req] of Object.entries(targets)) checkFile(file, req);
if (flag('--brief-coverage')) briefCoverage();
if (flag('--consistency')) consistency();

if (failures.length) { console.log(failures.join('\n')); process.exit(1); }
console.log(`OK ${Object.keys(targets).length} file(s) checked`);
