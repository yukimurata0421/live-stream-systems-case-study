import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import test from 'node:test';
import vm from 'node:vm';

// Use the same bundle and age filter as the public page, without its network loop.
const source = await readFile(new URL('../public/assets/ops-20261027-notices.js', import.meta.url), 'utf8');
const definitions = source.split('    $("refresh").addEventListener("click", refresh);')[0];
const t = 1800000000;
const base = {observed_at: t - 75, storage: 'normal', headroom_gb: 42.9, images: 'protected',
  images_protected: 9, images_required: 9, backup: 'idle', shared_host: true};

function page() {
  let clock = t;
  const nodes = Object.fromEntries(['observability', 'observedTime',
    ...['disk', 'image', 'backup'].flatMap(name => ['Status', 'Value', 'Note'].map(part => name + part))
  ].map(id => [id, {dataset: {}}]));
  const context = vm.createContext({
    document: {getElementById: id => nodes[id]}, Date: class extends Date { static now() {return 1000 * clock;} }
  });
  vm.runInContext(definitions + `
    globalThis.draw = prom => {
      latestData = {prom};
      renderObservability(snapshotView(latestData, now()));
    };
  })();})();`, context);
  return {nodes, draw(o, generated = t, at = t) {
    clock = at;
    context.draw({schema: 'stream-v3-prometheus-public.v1', generated_at: generated, items: [], observability: o});
  }};
}

test('the standby sender with no request never reads as ready', () => {
  const {nodes, draw} = page();
  draw(base);
  assert.equal(nodes.diskValue.textContent, '42.9 GB');
  assert.equal(nodes.imageValue.textContent, '9 of 9');
  assert.equal(nodes.backupStatus.dataset.state, 'idle');
  assert.equal(nodes.backupValue.textContent, 'No start request');
  assert.match(nodes.backupNote.textContent, /share one host/);
  assert.match(nodes.observedTime.textContent, /JST · 75 s ago/);
});

test('display the projected states without classifying the size of the margin', () => {
  const {nodes, draw} = page();
  draw({...base, storage: 'watch', images: 'unprotected', images_protected: 4, images_required: 6, backup: 'starting'});
  assert.equal(nodes.diskStatus.dataset.state, 'warning');
  assert.equal(nodes.imageValue.textContent, '4 of 6');
  assert.equal(nodes.imageStatus.dataset.state, 'warning');
  assert.equal(nodes.backupStatus.dataset.state, 'warning');
  draw({...base, storage: 'critical', headroom_gb: -0.4, images: 'mismatch', backup: 'missing'});
  assert.equal(nodes.diskValue.textContent, '-0.4 GB');
  assert.match(nodes.diskNote.textContent, /below/);
  assert.equal(nodes.imageStatus.dataset.state, 'critical');
  assert.match(nodes.imageNote.textContent, /missing/);
  assert.equal(nodes.backupStatus.textContent, 'Missing');
  draw({...base, backup: 'ready', shared_host: false});
  assert.equal(nodes.backupStatus.textContent, 'Ready');
  assert.doesNotMatch(nodes.backupNote.textContent, /share one host/);
});

test('an old, partial or invalid payload clears every previous value', () => {
  const {nodes, draw} = page();
  for (const value of [null, undefined, {}, {...base, backup: 'constructor'}, {...base, storage: 'invalid'},
    {...base, images_protected: 12}, {...base, images: 'unprotected'}, {...base, headroom_gb: NaN},
    {...base, observed_at: t + 3}, {...base, observed_at: t - 121}, {...base, shared_host: 'true'}]) {
    draw(base);
    draw(value);
    for (const prefix of ['disk', 'image', 'backup']) {
      assert.equal(nodes[prefix + 'Status'].dataset.state, 'unknown');
      assert.equal(nodes[prefix + 'Value'].textContent, '—');
    }
    assert.doesNotMatch(nodes.backupNote.textContent, /share one host/);
  }
});

test('an unchanged source expires, even if the feed is generated again', () => {
  const {nodes, draw} = page();
  draw(base, t, t + 180);
  assert.equal(nodes.diskStatus.dataset.state, 'good');
  draw(base, t, t + 181);
  assert.match(nodes.observedTime.textContent, /Out of date .*JST/);
  assert.equal(nodes.diskValue.textContent, '—');
  draw(base, t + 240, t + 240);
  assert.equal(nodes.imageValue.textContent, '—');
  draw({...base, observed_at: t + 235}, t + 240, t + 241);
  assert.equal(nodes.imageStatus.dataset.state, 'good');
});
