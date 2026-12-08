#!/usr/bin/env node
// Builds submission/Final-Submission.pdf from the deliverable Markdown files.
// Mermaid blocks are rendered to SVG with mermaid-cli; diagram pages are printed on A3 so text stays legible.
// Document tooling only; not product code.
import { readFileSync, writeFileSync, mkdirSync, existsSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { resolve, join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { marked } from 'marked';

const EDGE = 'C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe';
const BUILD = resolve('tmp/build');
const OUT = resolve('submission/Final-Submission.pdf');
mkdirSync(BUILD, { recursive: true });
mkdirSync('submission', { recursive: true });

const SECTIONS = [
  { file: 'docs/01-component-diagram.md', page: 'diagram-landscape' },
  { file: 'docs/02-normal-flow-sequence.md', page: 'diagram' },
  { file: 'docs/03-poison-message-sequence.md', page: 'diagram' },
  { file: 'docs/04-event-contracts-and-json.md', page: 'text' },
  { file: 'docs/05-system-design-explanation.md', page: 'text explanation' },
  { file: 'docs/06-requirement-mapping.md', page: 'text' },
];

let n = 0;
function renderMermaid(src) {
  n += 1;
  const mmd = join(BUILD, `diagram-${n}.mmd`);
  const svg = join(BUILD, `diagram-${n}.svg`);
  writeFileSync(mmd, src);
  const r = spawnSync(`npx mmdc -q -i "${mmd}" -o "${svg}" -p tools/puppeteer.json -b white`, { shell: true, encoding: 'utf8' });
  if (r.status !== 0) { console.log(`FAIL mermaid render: ${r.stderr}`); process.exit(1); }
  return `<div class="fig"><img src="${pathToFileURL(svg).href}" alt="diagram"/></div>`;
}

function section({ file, page }) {
  if (!existsSync(file)) { console.log(`FAIL ${file}: missing`); process.exit(1); }
  let md = readFileSync(file, 'utf8');
  md = md.replace(/```mermaid\r?\n([\s\S]*?)```/g, (_, src) => renderMermaid(src));
  // Markdown images point at docs/assets; make them absolute and full-width figures.
  md = md.replace(/!\[([^\]]*)\]\(assets\/([^)]+)\)/g, (_, alt, p) => `<div class="fig"><img src="${pathToFileURL(resolve('docs/assets', p)).href}" alt="${alt}"/></div>`);
  return `<section class="${page}">${marked.parse(md)}</section>`;
}

const readme = readFileSync('README.md', 'utf8');
const summaryMd = readme.slice(readme.indexOf('## Summary'), readme.indexOf('## Contents')).replace('## Summary', '# Summary');
const summary = `<section class="text summary">${marked.parse(summaryMd)}</section>`;
const keyDecisions = readme.slice(readme.indexOf('## Key decisions'), readme.indexOf('## How to verify'));
const cover = `<section class="text cover">
  <h1>Order-Preserving Event Adapter</h1>
  <p class="sub">System Design Question 2. Candidate submission. The service designed here is called the Contact Event Adapter.</p>
  <p>This is a <b>design</b> submission: diagrams, contracts, pseudocode and data models. Nothing in it has been implemented, deployed or load-tested; the capacity figures are calculations from the brief's constraints and the stated assumptions.</p>
  <p><b>How to read it:</b> the summary (page 2) and the two-page explanation (section 5) are the core answer. Sections 1–4 and 6 are the supporting detail.</p>
  <h2>Contents</h2>
  <ol>
    <li>Summary (next page)</li><li>Component diagram</li><li>Normal-flow sequence</li><li>Poison-message sequence (C123)</li>
    <li>Event contracts and sample JSON</li><li>System design explanation (two pages)</li><li>Requirement mapping and final checklist</li>
  </ol>
  ${marked.parse(keyDecisions)}
</section>`;

const css = `
@page { size: A4; margin: 15mm; }
@page diagram { size: A3; margin: 12mm; }
@page diagramL { size: A3 landscape; margin: 12mm; }
body { font-family: "Segoe UI", Arial, sans-serif; font-size: 10pt; line-height: 1.32; color: #111; margin: 0; }
section { break-before: page; }
section.cover { break-before: auto; }
section.diagram { page: diagram; }
section.diagram-landscape { page: diagramL; }
h1 { font-size: 16pt; margin: 0 0 6px; color: #102a43; }
.cover h1 { font-size: 24pt; margin-top: 60mm; }
.cover .sub { font-size: 13pt; color: #486581; }
h2 { font-size: 12pt; margin: 10px 0 4px; border-bottom: 1px solid #bbb; color: #243b53; }
h3 { font-size: 10.5pt; margin: 8px 0 3px; }
p, ul, ol { margin: 3px 0 5px; }
table { border-collapse: collapse; width: 100%; font-size: 8.8pt; margin: 4px 0 8px; page-break-inside: auto; }
tr { break-inside: avoid; }
th, td { border: 1px solid #bbb; padding: 2px 4px; vertical-align: top; text-align: left; }
th { background: #eef2f6; }
code { font-family: Consolas, monospace; font-size: 8.6pt; }
pre { background: #f6f8fa; border: 1px solid #dde3ea; padding: 6px; font-size: 8pt; white-space: pre-wrap; word-break: break-word; break-inside: auto; }
pre code { font-size: 8pt; }
.fig { text-align: center; margin: 6px 0; break-inside: avoid; }
section.diagram .fig img { width: 100%; max-height: 330mm; object-fit: contain; }
section.diagram-landscape .fig img { width: 100%; max-height: 240mm; object-fit: contain; }
`;

// Section 05 uses tools/print.css (scoped), so it lays out exactly as the standalone 2-page explanation PDF.
const explanationCss = readFileSync('tools/print.css', 'utf8').split('\n')
  .filter((l) => l.trim() && !l.startsWith('@page'))
  .map((l) => {
    const i = l.indexOf('{');
    const sel = l.slice(0, i).split(',').map((x) => (x.trim() === 'body' ? 'section.explanation' : `section.explanation ${x.trim()}`)).join(', ');
    return `${sel} ${l.slice(i)}`;
  })
  .join('\n');

function printPdf(htmlFile, pdfFile) {
  const r = spawnSync(EDGE, ['--headless=new', '--disable-gpu', '--no-pdf-header-footer', '--allow-file-access-from-files', `--print-to-pdf=${pdfFile}`, pathToFileURL(htmlFile).href], { encoding: 'utf8' });
  if (r.status !== 0 || !existsSync(pdfFile)) { console.log(`FAIL pdf render: ${r.stderr}`); process.exit(1); }
  return (readFileSync(pdfFile).toString('latin1').match(/\/Type\s*\/Page(?!s)/g) ?? []).length;
}
const page = (b) => `<!DOCTYPE html><html><head><meta charset="utf-8"><title>Order-Preserving Event Adapter: Final Submission</title><style>${css}${explanationCss}</style></head><body>${b}</body></html>`;

const htmlPath = join(BUILD, 'final-submission.html');
writeFileSync(htmlPath, page(cover + summary + SECTIONS.map(section).join('\n')));
console.log(`FINAL PAGES ${printPdf(htmlPath, OUT)}`);

// Verify the explanation's page count as laid out in the final PDF: same CSS, same A4 page, the section starts on a new page.
const expHtml = join(BUILD, 'explanation-in-final.html');
writeFileSync(expHtml, page(section(SECTIONS[4]).replace('<section class="text explanation">', '<section class="text explanation" style="break-before:auto">')));
const expPages = printPdf(expHtml, join(BUILD, 'explanation-in-final.pdf'));
console.log(`EXPLANATION PAGES IN FINAL PDF ${expPages}`);
if (expPages > 2) { console.log('FAIL explanation exceeds 2 pages in Final-Submission.pdf'); process.exit(1); }

// The summary must fit on one A4 page.
const sumHtml = join(BUILD, 'summary-in-final.html');
writeFileSync(sumHtml, page(summary.replace('<section class="text summary">', '<section class="text summary" style="break-before:auto">')));
const sumPages = printPdf(sumHtml, join(BUILD, 'summary-in-final.pdf'));
console.log(`SUMMARY PAGES IN FINAL PDF ${sumPages}`);
if (sumPages > 1) { console.log('FAIL summary exceeds 1 page'); process.exit(1); }
