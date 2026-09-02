import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';

const INDEX_HTML = new URL('../../src/ui/index.html', import.meta.url);

test('index.html uses each element id exactly once', async () => {
  const html = await readFile(INDEX_HTML, 'utf8');
  const ids = [...html.matchAll(/\bid\s*=\s*["']([^"']+)["']/gi)].map((match) => match[1]);
  const seen = new Set();
  const duplicateIds = [...new Set(ids.filter((id) => {
    if (seen.has(id)) return true;
    seen.add(id);
    return false;
  }))];

  assert.deepEqual(duplicateIds, []);
});
