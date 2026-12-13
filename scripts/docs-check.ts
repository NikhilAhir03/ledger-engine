/**
 * Keeps the documentation honest:  npm run docs-check
 *  - every environment variable the code reads is described in the README
 *  - every `npm run <script>` the README mentions exists
 *  - every route the API serves is listed in the README
 */
import { readFileSync, readdirSync, statSync } from 'fs';
import { join } from 'path';

const root = join(__dirname, '..');
const readme = readFileSync(join(root, 'README.md'), 'utf8');
const scripts = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8')).scripts as Record<string, string>;

function files(dir: string): string[] {
  return readdirSync(dir).flatMap((name) => {
    const path = join(dir, name);
    return statSync(path).isDirectory() ? files(path) : path.endsWith('.ts') ? [path] : [];
  });
}
const sources = files(join(root, 'src')).map((f) => readFileSync(f, 'utf8'));

const problems: string[] = [];

const envVars = new Set(sources.flatMap((s) => [...s.matchAll(/process\.env\.([A-Z][A-Z0-9_]*)/g)].map((m) => m[1])));
for (const name of envVars) if (!readme.includes(`\`${name}\``)) problems.push(`environment variable ${name} is not documented in the README`);

for (const [, name] of readme.matchAll(/npm run ([a-z0-9:-]+)/g)) if (!scripts[name]) problems.push(`README mentions "npm run ${name}", which does not exist`);

for (const source of sources) {
  const prefix = /@Controller\('([^']*)'\)/.exec(source)?.[1] ?? '';
  for (const [, path] of source.matchAll(/@(?:Get|Post|Put|Delete)\('([^']*)'\)/g)) {
    const route = `/${[prefix, path].filter(Boolean).join('/')}`;
    // the README may group routes ("/health/live", "/fx-rates/:base/:quote"), so look for the path itself
    if (!readme.includes(route)) problems.push(`route ${route} is not listed in the README`);
  }
}

if (problems.length) {
  console.log(problems.map((p) => `FAIL  ${p}`).join('\n'));
  process.exit(1);
}
console.log(`PASS  README covers all ${envVars.size} environment variables, every npm script it mentions and every route`);
