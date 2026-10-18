import assert from 'node:assert/strict';
import { it } from 'node:test';
import { randomUUID } from 'node:crypto';
import { access, writeFile, readFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { createRequire } from 'node:module';
import { runInNewContext } from 'node:vm';
import { PlaybookRunnerAdapter, PlaybookExecutionError } from './playbook-runner.adapter.js';

for (const failed of [false, true]) {
  it(`isolates both traces and cleans ${failed ? 'failed' : 'successful'} run files`, async () => {
    let dir = '';
    const runner = new PlaybookRunnerAdapter(async (configPath) => {
      dir = dirname(configPath);
      const module = { exports: {} as { outputDir?: string } };
      runInNewContext(await readFile(configPath, 'utf8'), { __dirname: dir, module, require: createRequire(import.meta.url) });
      assert.equal(module.exports.outputDir, join(dir, 'results'));
      await Promise.all(['source', 'follow_up'].map(async role => {
        await writeFile(join(dir, `${role}.zip`), role);
        await writeFile(join(dir, `${role}.observation.json`), JSON.stringify({ role }));
      }));
      await writeFile(join(dir, 'traces.json'), JSON.stringify(['source', 'follow_up'].map(role => ({ role, path: join(dir, `${role}.zip`) }))));
      if (failed) throw new Error('Browser failure');
    });
    if (failed) {
      await assert.rejects(runner.run('// audit', randomUUID()), (error: unknown) => {
        assert(error instanceof PlaybookExecutionError);
        assert.deepEqual(error.traces.map(trace => trace.role), ['source', 'follow_up']);
        return true;
      });
    } else {
      const result = await runner.run('// audit', randomUUID());
      assert.deepEqual(result.traces.map(trace => trace.body.toString()), ['source', 'follow_up']);
    }
    await assert.rejects(access(dir));
  });
}

it('retains a completed trace when the other trace file is missing', async () => {
  const runner = new PlaybookRunnerAdapter(async configPath => {
    const dir = dirname(configPath);
    await writeFile(join(dir, 'source.zip'), 'source');
    await writeFile(join(dir, 'traces.json'), JSON.stringify(['source', 'follow_up'].map(role => ({ role, path: join(dir, `${role}.zip`) }))));
    throw new Error('Browser failure');
  });
  await assert.rejects(runner.run('// audit', randomUUID()), (error: unknown) => {
    assert(error instanceof PlaybookExecutionError);
    assert.deepEqual(error.traces.map(trace => trace.role), ['source']);
    return true;
  });
});
