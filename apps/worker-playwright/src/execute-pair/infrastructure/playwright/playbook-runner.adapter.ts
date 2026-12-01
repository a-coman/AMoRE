import { spawn, type ChildProcess } from 'node:child_process';
import { buildBrowserContextOptions } from '@metamorph/inventory';
import { mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

export type PlaybookTrace = { role: 'source' | 'follow_up'; body: Buffer };
export type PlaybookRunResult = {
  sourceObservation: Record<string, unknown>;
  followUpObservation: Record<string, unknown>;
  traces: PlaybookTrace[];
};
export class PlaybookExecutionError extends Error {
  constructor(message: string, readonly traces: PlaybookTrace[], cause: unknown) {
    super(message, { cause });
  }
}

export function renderRunnerConfig(runDir: string, reporterPath: string): string {
  return `const path = require('path');
module.exports = {
  testDir: __dirname,
  outputDir: path.join(__dirname, 'results'),
  timeout: 120000, workers: 1, fullyParallel: false, retries: 0,
  reporter: [[${JSON.stringify(reporterPath)}, { outputDir: ${JSON.stringify(runDir)} }]],
  use: { ...${JSON.stringify(buildBrowserContextOptions())},
    launchOptions: { args: ['--disable-dev-shm-usage'] },
    trace: 'on', headless: ${process.env.PLAYWRIGHT_HEADLESS !== 'false'},
    actionTimeout: 60000, navigationTimeout: 60000,
  },
};`;
}

export class PlaybookRunnerAdapter {
  private readonly workerRoot = join(dirname(fileURLToPath(import.meta.url)), '../../../..');
  private readonly reporterPath = join(dirname(fileURLToPath(import.meta.url)), 'observation-reporter.cjs');
  constructor(private readonly execute?: (configPath: string, sessionId?: string) => Promise<void>,
    private readonly pauseRequested = async (sessionId: string) => {
      const { sessionControlChecker } = await import('../../../shared/infrastructure/session-control/session-control.js');
      return sessionControlChecker.isPauseRequested(sessionId);
    }) {}

  async run(playbookContent: string, runId: string, sessionId?: string): Promise<PlaybookRunResult> {
    const runDir = join(this.workerRoot, '.runs', runId);
    await mkdir(runDir, { recursive: true });
    try {
      await writeFile(join(runDir, 'playbook.spec.ts'), playbookContent);
      const configPath = join(runDir, 'playwright.config.cjs');
      await writeFile(configPath, renderRunnerConfig(runDir, this.reporterPath));
      await (this.execute ? this.execute(configPath, sessionId) : this.execPlaywright(configPath, sessionId));
      return {
        sourceObservation: JSON.parse(await readFile(join(runDir, 'source.observation.json'), 'utf8')),
        followUpObservation: JSON.parse(await readFile(join(runDir, 'follow_up.observation.json'), 'utf8')),
        traces: await this.readTraces(runDir),
      };
    } catch (error) {
      throw new PlaybookExecutionError(error instanceof Error ? error.message : String(error),
        await this.readTraces(runDir), error);
    } finally { await rm(runDir, { recursive: true, force: true }); }
  }

  private async readTraces(runDir: string): Promise<PlaybookTrace[]> {
    try {
      const manifest = JSON.parse(await readFile(join(runDir, 'traces.json'), 'utf8')) as { role: PlaybookTrace['role']; path: string }[];
      const traces = await Promise.allSettled(manifest.map(async (trace) => ({ role: trace.role, body: await readFile(trace.path) })));
      return traces.flatMap(trace => trace.status === 'fulfilled' ? [trace.value] : []);
    } catch { return []; }
  }

  private execPlaywright(configPath: string, sessionId?: string): Promise<void> {
    return new Promise((resolve, reject) => {
      const allowed = new Set(['PATH', 'HOME', 'LANG', 'LC_ALL', 'TMPDIR', 'TMP', 'TEMP', 'CI', 'PNPM_HOME', 'PLAYWRIGHT_BROWSERS_PATH', 'NODE_EXTRA_CA_CERTS']);
      const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => allowed.has(key)));
      const child = spawn('pnpm', ['exec', 'playwright', 'test', '--config', configPath], {
        cwd: this.workerRoot, stdio: 'inherit', detached: process.platform !== 'win32', env,
      });
      let watcher: ReturnType<typeof setTimeout> | undefined;
      let escalation: ReturnType<typeof setTimeout> | undefined;
      let stopped = false;
      let failure: Error | undefined;
      const abort = (error: Error) => {
        if (stopped || failure) return;
        failure = error; this.terminate(child, 'SIGTERM');
        escalation = setTimeout(() => this.terminate(child, 'SIGKILL'), 3000);
      };
      const deadline = setTimeout(() => abort(new Error('Playbook execution timed out')), 300_000);
      const poll = async () => {
        if (stopped) return;
        try {
          if (sessionId && await this.pauseRequested(sessionId)) abort(new Error('Playbook paused by user'));
        } catch (error) { abort(new Error('Session control unavailable', { cause: error })); }
        if (!stopped && !failure) watcher = setTimeout(() => { void poll(); }, 1000);
      };
      if (sessionId) watcher = setTimeout(() => { void poll(); }, 1000);
      const finish = (error?: Error) => {
        stopped = true; clearTimeout(watcher); clearTimeout(deadline); clearTimeout(escalation);
        if (failure) this.terminate(child, 'SIGKILL');
        if (error || failure) reject(failure ?? error); else resolve();
      };
      child.once('close', code => finish(code === 0 ? undefined : new Error(`Playwright tests failed with exit code ${code}`)));
      child.once('error', error => finish(error));
    });
  }

  private terminate(child: ChildProcess, signal: NodeJS.Signals): void {
    if (!child.pid) return;
    try {
      if (process.platform === 'win32') child.kill(signal); else process.kill(-child.pid, signal);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ESRCH') console.error('Playbook termination failed:', error);
    }
  }
}
