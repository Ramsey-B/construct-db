// Dependency-free local Markdown destination check. No network access or writes.
// Deliberately does not validate remote URLs or generated heading anchors.
import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {execFileSync} from 'node:child_process';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const files = execFileSync('rg', ['--files', '-g', '*.md', '-g', '!**/node_modules/**', '-g', '!ui/playwright-report/**'], {cwd: root, encoding: 'utf8'})
  .trim().split('\n').filter(Boolean);
let checked = 0;
const failures = [];
for (const file of files) {
  const content = fs.readFileSync(path.join(root, file), 'utf8');
  const targets = [
    ...content.matchAll(/\[[^\]\n]*\]\(([^\s)]+)\)/g),
    ...content.matchAll(/^\[[^\]\n]+\]:\s*(\S+)/gm),
  ];
  for (const match of targets) {
    const target = match[1];
    if (/^(?:[a-z][a-z0-9+.-]*:|\/|#)/i.test(target)) continue;
    const pathname = target.split(/[?#]/, 1)[0];
    if (!pathname) continue;
    checked++;
    try {
      if (fs.existsSync(path.resolve(root, path.dirname(file), decodeURI(pathname)))) continue;
    } catch { /* Report invalid escapes as broken destinations. */ }
    failures.push(`${file}: ${target}`);
  }
}
for (const failure of failures) console.error(failure);
console.log(`${files.length} Markdown files; ${checked} local destinations; ${failures.length} broken paths. Anchors and remote URLs not checked.`);
process.exitCode = failures.length ? 1 : 0;
