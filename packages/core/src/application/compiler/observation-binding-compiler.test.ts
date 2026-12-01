import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import {
  renderObservableExtractor,
  resolveObservableBindingTargets,
  validateObservableBindings,
} from './observation-binding-compiler.js';
import type { ObservableDef } from '../../domain/schemas/observable.schema.js';
import type { PageSnapshotInventory } from '../../domain/schemas/page-snapshot.schema.js';
import { ObserveSpecOutputSchema } from '../../domain/schemas/observe-spec-output.schema.js';

const snapshotId = '00000000-0000-4000-8000-000000000001';

const inventory: PageSnapshotInventory = {
  url: 'https://example.com/s?k=test',
  capturedAt: new Date().toISOString(),
  pageMetrics: { width: 1280, height: 720 },
  viewport: { width: 1280, height: 720 },
  labeledCount: 1,
  items: [],
  observationItems: [
    {
      index: 0,
      shortId: 'E1',
      locator: 'getByRole("searchbox")',
      selector: 'input',
      score: 0,
      labelShown: false,
      tagName: 'input',
      id: null,
      role: 'searchbox',
      name: 'Search',
      ariaLabel: null,
      locatorMatchCount: 1,
    },
  ],
};

describe('observation-binding-compiler', () => {
  const observables: ObservableDef[] = [
    {
      key: 'search_query',
      valueType: 'string',
      compare: 'equal',
      binding: {
        kind: 'input_value',
        inventory_snapshot_id: snapshotId,
        element_id: 'E1',
      },
      rationale: 'stable query',
    },
    {
      key: 'pathname',
      valueType: 'string',
      compare: 'equal',
      binding: {
        kind: 'url_pathname',
        inventory_snapshot_id: snapshotId,
      },
      rationale: 'stable path',
    },
  ];

  it('validates bindings against anchor inventory', () => {
    const anchorInventories = new Map([[snapshotId, inventory]]);
    assert.doesNotThrow(() => validateObservableBindings(observables, anchorInventories));
  });

  it('rejects unknown element ids', () => {
    const anchorInventories = new Map([[snapshotId, inventory]]);
    assert.throws(() =>
      validateObservableBindings(
        [
          {
            ...observables[0]!,
            binding: {
              kind: 'input_value',
              inventory_snapshot_id: snapshotId,
              element_id: 'E99',
            },
          },
        ],
        anchorInventories,
      ),
    );
  });

  it('renders url_pathname extractor fragment', () => {
    const fragment = renderObservableExtractor(observables[1]!, new Map([[snapshotId, inventory]]));
    assert.match(fragment, /pathname:/);
    assert.match(fragment, /new URL\(page\.url\(\)\)\.pathname/);
  });

  it('discards executable targets supplied by the model', () => {
    const supplied = {
      ...observables[0]!,
      binding: {
        kind: 'input_value' as const,
        inventory_snapshot_id: snapshotId,
        element_id: 'E1',
        resolved_locator: 'locator((globalThis.injected = true, "input"))',
      },
    };
    const parsed = ObserveSpecOutputSchema.parse({ observables: [supplied] });
    assert.equal('resolved_locator' in parsed.observables[0]!.binding, false);
    const selectorInventory = {
      ...inventory,
      observationItems: inventory.observationItems!.map((item) => ({
        ...item, locator: null, selectorMatchCount: 1,
      })),
    };
    const resolved = resolveObservableBindingTargets(
      [supplied], new Map([[snapshotId, selectorInventory]]),
    )[0]!;
    const fragment = renderObservableExtractor(resolved, new Map());
    assert.doesNotMatch(fragment, /globalThis/);
    assert.match(fragment, /page.locator\("input"\)/);
  });

  it('rejects absent and ambiguous reads while preserving legitimate empty input', async () => {
    const AsyncFunction = Object.getPrototypeOf(async () => {}).constructor as
      new (...args: string[]) => (page: unknown) => Promise<unknown>;
    const extract = new AsyncFunction('page', `return {${renderObservableExtractor(
      observables[0]!, new Map([[snapshotId, inventory]]),
    )}};`);
    const page = (count: number) => ({ getByRole: () => ({
      count: async () => count, inputValue: async () => '',
    }) });
    await assert.rejects(extract(page(0)), /extraction failed/);
    await assert.rejects(extract(page(2)), /extraction failed/);
    assert.deepEqual(await extract(page(1)), { search_query: '' });
  });

  it('does not silently drop missing members of a text sample', async () => {
    const observable: ObservableDef = {
      ...observables[0]!, valueType: 'string[]', compare: 'set_equal',
      binding: { kind: 'list_texts', inventory_snapshot_id: snapshotId, element_ids: ['E1'] },
    };
    const AsyncFunction = Object.getPrototypeOf(async () => {}).constructor as
      new (...args: string[]) => (page: unknown) => Promise<unknown>;
    const extract = new AsyncFunction('page', `return {${renderObservableExtractor(
      observable, new Map([[snapshotId, inventory]]),
    )}};`);
    await assert.rejects(extract({ getByRole: () => ({ count: async () => 0 }) }), /extraction failed/);
  });
});
