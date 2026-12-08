// Helper: merge one requirement entry into tools/doc-requirements.json.
// Usage: node tools/add-req.mjs <path> '<json>'
import { readFileSync, writeFileSync } from 'node:fs';
const [file, json] = process.argv.slice(2);
const reqs = JSON.parse(readFileSync('tools/doc-requirements.json', 'utf8'));
reqs[file] = JSON.parse(json);
writeFileSync('tools/doc-requirements.json', JSON.stringify(reqs, null, 2) + '\n');
