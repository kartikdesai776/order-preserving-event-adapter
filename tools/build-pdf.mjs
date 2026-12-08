#!/usr/bin/env node
// Renders docs/05-system-design-explanation.md to docs/05-system-design-explanation.pdf (A4) and enforces the page limit.
// Usage: node tools/build-pdf.mjs [--max-pages 2]
import { readFileSync, writeFileSync, mkdirSync, existsSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { marked } from 'marked';

const SRC = 'docs/05-system-design-explanation.md';
const OUT = resolve('docs/05-system-design-explanation.pdf');
const EDGE = 'C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe';
const i = process.argv.indexOf('--max-pages');
const maxPages = i >= 0 ? Number(process.argv[i + 1]) : 2;

if (!existsSync(SRC)) { console.log(`FAIL ${SRC}: file missing`); process.exit(1); }
mkdirSync('tmp', { recursive: true });
mkdirSync('submission', { recursive: true });
const css = readFileSync('tools/print.css', 'utf8');
const html = `<!DOCTYPE html><html><head><meta charset="utf-8"><style>${css}</style></head><body>${marked.parse(readFileSync(SRC, 'utf8'))}</body></html>`;
const htmlPath = resolve('tmp/explanation.html');
writeFileSync(htmlPath, html);

const r = spawnSync(EDGE, ['--headless=new', '--disable-gpu', '--no-pdf-header-footer', `--print-to-pdf=${OUT}`, pathToFileURL(htmlPath).href], { encoding: 'utf8' });
if (r.status !== 0 || !existsSync(OUT)) { console.log(`FAIL pdf render: ${r.stderr}`); process.exit(1); }
const pages = (readFileSync(OUT).toString('latin1').match(/\/Type\s*\/Page(?!s)/g) ?? []).length;
console.log(`PAGES ${pages}`);
if (pages > maxPages) { console.log(`FAIL ${SRC}: ${pages} pages exceeds the ${maxPages}-page limit`); process.exit(1); }
