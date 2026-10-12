import fs from 'fs';
import os from 'os';
import path from 'path';
import { WorkerTrigger, QueueStore, LockStore } from '../src';

const flowsWith = (names: string[], execute: jest.Mock<any, any> = jest.fn(async () => ({}))) => ({ flows: new Map(names.map((n) => [n, []])), execute });

const silent = { info: jest.fn(), warn: jest.fn(), error: jest.fn() };

function memoryStore<J extends { id: string; attempts?: number }>(jobs: J[]): QueueStore<J> & { log: string[] } {
    const log: string[] = [];
    return {
        log,
        async reap() { log.push('reap'); },
        async claim() { const j = jobs.shift() ?? null; if (j) log.push(`claim:${j.id}`); return j; },
        async heartbeat(j) { log.push(`beat:${j.id}`); },
        async complete(j) { log.push(`complete:${j.id}`); },
        async release(j) { log.push(`release:${j.id}`); },
        async fail(j, e) { log.push(`fail:${j.id}:${e.message}`); },
    };
}

describe('WorkerTrigger — interval', () => {
    beforeEach(() => jest.useFakeTimers());
    afterEach(() => jest.useRealTimers());

    it('runs the flow every tick with a fresh context copy and a requestId', async () => {
        const f = flowsWith(['billing/reconcile']);
        const unsafe: any = { models: { A: 1 } };
        f.execute.mockImplementation(async (_n: string, _i: any, ctx: any) => { ctx.account = 'leak'; return {}; });
        const wt = new WorkerTrigger(f, unsafe, { logger: silent });
        wt.register('billing/reconcile', { type: 'interval', every: 1000, input: () => ({ extra: 1 }) });
        wt.start();
        await jest.advanceTimersByTimeAsync(2000);
        expect(f.execute).toHaveBeenCalledTimes(2);
        const [name, input, ctx] = f.execute.mock.calls[0] as any;
        expect(name).toBe('billing/reconcile');
        expect(input.extra).toBe(1);
        expect(typeof input.requestId).toBe('string');
        expect(ctx.models).toBe(unsafe.models);
        expect(unsafe.account).toBeUndefined();
        wt.stop();
    });

    it('is single-flight: a slow run is not overlapped by the next tick', async () => {
        const f = flowsWith(['slow']);
        let release!: () => void;
        f.execute.mockImplementationOnce(() => new Promise<any>((r) => { release = () => r({}); }));
        const wt = new WorkerTrigger(f, {}, { logger: silent });
        wt.register('slow', { type: 'interval', every: 100 });
        wt.start();
        await jest.advanceTimersByTimeAsync(350);
        expect(f.execute).toHaveBeenCalledTimes(1);
        expect(wt.stats()[0].running).toBe(true);
        release();
        await jest.advanceTimersByTimeAsync(100);
        expect(f.execute).toHaveBeenCalledTimes(2);
        wt.stop();
    });

    it('respects an env-var gate and logs once at start when disabled', async () => {
        const f = flowsWith(['x']);
        const wt = new WorkerTrigger(f, {}, { logger: silent, env: { PROCESS_X: 'false' } });
        wt.register('x', { type: 'interval', every: 10, enabled: 'PROCESS_X' });
        const stats = wt.start();
        expect(stats[0].enabled).toBe(false);
        expect(silent.warn).toHaveBeenCalledWith(expect.objectContaining({ type: 'worker_disabled', flow: 'x' }));
        await jest.advanceTimersByTimeAsync(50);
        expect(f.execute).not.toHaveBeenCalled();
        wt.stop();
    });

    it('skips the run when the lock is held elsewhere and runs when acquired', async () => {
        const f = flowsWith(['daily']);
        const locks: LockStore = { acquire: jest.fn().mockResolvedValueOnce(false).mockResolvedValueOnce(true) };
        const wt = new WorkerTrigger(f, {}, { logger: silent, locks });
        wt.register('daily', { type: 'interval', every: 100, lock: { key: 'daily', windowMs: 86_400_000 } });
        wt.start();
        await jest.advanceTimersByTimeAsync(250);
        expect(locks.acquire).toHaveBeenCalledWith('daily', 86_400_000, expect.any(Date));
        expect(f.execute).toHaveBeenCalledTimes(1);
        wt.stop();
    });

    it('runOnStart fires immediately and jitter delays the first tick', async () => {
        const f = flowsWith(['sweep']);
        const wt = new WorkerTrigger(f, {}, { logger: silent });
        wt.register('sweep', { type: 'interval', every: 60_000, runOnStart: true });
        wt.start();
        await jest.advanceTimersByTimeAsync(0);
        expect(f.execute).toHaveBeenCalledTimes(1);
        wt.stop();

        const g = flowsWith(['later']);
        jest.spyOn(Math, 'random').mockReturnValue(0.5);
        const wt2 = new WorkerTrigger(g, {}, { logger: silent });
        wt2.register('later', { type: 'interval', every: 100, jitter: 1000 });
        wt2.start();
        await jest.advanceTimersByTimeAsync(499);
        expect(g.execute).not.toHaveBeenCalled();
        await jest.advanceTimersByTimeAsync(200);
        expect(g.execute).toHaveBeenCalledTimes(1);
        wt2.stop();
        (Math.random as jest.Mock).mockRestore();
    });

    it('start() refuses when a declared flow is not registered', () => {
        const f = flowsWith(['present']);
        const wt = new WorkerTrigger(f, {}, { logger: silent });
        wt.register('present', { type: 'interval', every: 10 });
        wt.register('absent', { type: 'queue', every: 10, store: memoryStore([]), then: 'also-absent' });
        expect(wt.missingFlows()).toEqual(['absent', 'also-absent']);
        expect(() => wt.start()).toThrow(/absent, also-absent/);
    });
});

describe('WorkerTrigger — queue', () => {
    beforeEach(() => jest.useFakeTimers());
    afterEach(() => jest.useRealTimers());

    it('reaps, claims one job per tick, runs the flow with the job, then completes it and runs `then`', async () => {
        const f = flowsWith(['account/delete', 'account/after_delete']);
        f.execute.mockResolvedValue({ ok: true });
        const store = memoryStore([{ id: 'a' }, { id: 'b' }]);
        const wt = new WorkerTrigger(f, { models: {} }, { logger: silent });
        wt.register('account/delete', { type: 'queue', every: 100, store, input: (job) => ({ accountId: job.id }), then: 'account/after_delete' });
        wt.start();
        await jest.advanceTimersByTimeAsync(100);
        expect(store.log).toEqual(['reap', 'claim:a', 'complete:a']);
        expect(f.execute.mock.calls[0][0]).toBe('account/delete');
        expect((f.execute.mock.calls[0][1] as any).accountId).toBe('a');
        expect(f.execute.mock.calls[1][0]).toBe('account/after_delete');
        expect((f.execute.mock.calls[1][1] as any)).toMatchObject({ job: { id: 'a' }, result: { ok: true } });
        await jest.advanceTimersByTimeAsync(100);
        expect(store.log.filter((l) => l.startsWith('claim'))).toEqual(['claim:a', 'claim:b']);
        wt.stop();
    });

    it('until: done loops the flow until it reports done, releases when the budget runs out', async () => {
        const f = flowsWith(['push/send']);
        f.execute.mockResolvedValueOnce({ done: false }).mockResolvedValueOnce({ done: false }).mockResolvedValueOnce({ done: true });
        const store = memoryStore([{ id: 'p' }]);
        const wt = new WorkerTrigger(f, {}, { logger: silent });
        wt.register('push/send', { type: 'queue', every: 100, store, until: 'done', budgetMs: 10_000 });
        wt.start();
        await jest.advanceTimersByTimeAsync(100);
        expect(f.execute).toHaveBeenCalledTimes(3);
        expect(store.log).toContain('complete:p');
        wt.stop();

        // budget exhausted → release
        const g = flowsWith(['slow/send']);
        g.execute.mockImplementation(async () => { jest.advanceTimersByTime(600); return { done: false }; });
        const store2 = memoryStore([{ id: 'q' }]);
        const wt2 = new WorkerTrigger(g, {}, { logger: silent });
        wt2.register('slow/send', { type: 'queue', every: 100, store: store2, until: 'done', budgetMs: 1000 });
        wt2.start();
        await jest.advanceTimersByTimeAsync(100);
        expect(store2.log).toContain('release:q');
        expect(store2.log).not.toContain('complete:q');
        wt2.stop();
    });

    it('a throwing flow calls store.fail and the `catch` flow, and the worker keeps ticking', async () => {
        const f = flowsWith(['story/run', 'story/finalize_failure']);
        f.execute.mockRejectedValueOnce(new Error('boom')).mockResolvedValue({ done: true });
        const store = memoryStore([{ id: 's1' }, { id: 's2' }]);
        const wt = new WorkerTrigger(f, {}, { logger: silent });
        wt.register('story/run', { type: 'queue', every: 100, store, catch: 'story/finalize_failure' });
        wt.start();
        await jest.advanceTimersByTimeAsync(100);
        expect(store.log).toContain('fail:s1:boom');
        expect(f.execute.mock.calls[1][0]).toBe('story/finalize_failure');
        expect((f.execute.mock.calls[1][1] as any).error).toBe('boom');
        await jest.advanceTimersByTimeAsync(100);
        expect(store.log).toContain('complete:s2');
        expect(wt.stats()[0]).toMatchObject({ runs: 2, failures: 1, running: false });
        wt.stop();
    });

    it('heartbeats while the job runs and stops afterwards', async () => {
        const f = flowsWith(['import/run']);
        f.execute.mockImplementation(() => new Promise((r) => setTimeout(() => r({}), 350)));
        const store = memoryStore([{ id: 'i' }]);
        const wt = new WorkerTrigger(f, {}, { logger: silent });
        wt.register('import/run', { type: 'queue', every: 1000, store, heartbeatMs: 100 });
        wt.start();
        await jest.advanceTimersByTimeAsync(1000 + 400);
        expect(store.log.filter((l) => l === 'beat:i')).toHaveLength(3);
        await jest.advanceTimersByTimeAsync(500);
        expect(store.log.filter((l) => l === 'beat:i')).toHaveLength(3);
        wt.stop();
    });

    it('picks the flow per job and builds the store from the boot context', async () => {
        const f = flowsWith(['a', 'b', 'router']);
        const unsafe = { models: { Job: 'model' } };
        const factory = jest.fn((ctx: any) => memoryStore([{ id: 'x', kind: 'b' } as any]));
        const wt = new WorkerTrigger(f, unsafe, { logger: silent });
        wt.register('router', { type: 'queue', every: 100, store: factory, flow: (job: any) => job.kind, context: (job: any) => ({ job }) });
        wt.start();
        await jest.advanceTimersByTimeAsync(100);
        expect(factory).toHaveBeenCalledWith(unsafe);
        expect(f.execute.mock.calls[0][0]).toBe('b');
        expect((f.execute.mock.calls[0][2] as any).job).toEqual({ id: 'x', kind: 'b' });
        wt.stop();
    });

    it('tick(flowName) runs one tick on demand', async () => {
        const f = flowsWith(['x']);
        const store = memoryStore([{ id: '1' }]);
        const wt = new WorkerTrigger(f, {}, { logger: silent });
        wt.register('x', { type: 'queue', every: 100_000, store });
        await wt.tick('x');
        expect(store.log).toEqual(['reap', 'claim:1', 'complete:1']);
    });
});

describe('registerFolder', () => {
    it('reads interval and queue triggers and ignores http ones', async () => {
        const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'worker-trigger-'));
        fs.mkdirSync(path.join(dir, 'billing'));
        fs.writeFileSync(path.join(dir, 'billing', 'reconcile.js'), "exports.triggers = [{ type: 'interval', every: 1000 }]; exports.default = [];");
        fs.writeFileSync(path.join(dir, 'billing', 'api.js'), "exports.triggers = [{ type: 'http', method: 'GET' }]; exports.default = [];");
        const wt = new WorkerTrigger(flowsWith(['billing/reconcile']), {}, { logger: silent });
        await wt.registerFolder(dir);
        expect(wt.stats().map((s) => [s.flow, s.type])).toEqual([['billing/reconcile', 'interval']]);
        fs.rmSync(dir, { recursive: true, force: true });
    });
});

describe('WorkerTrigger — dispatch, until predicate, mapped then/catch, skip', () => {
    beforeEach(() => jest.useFakeTimers());
    afterEach(() => jest.useRealTimers());

    it('dispatch: the declaring flow chooses the flow and input; skip ends the tick untouched', async () => {
        const f = flowsWith(['story/dispatch', 'story/generate', 'story/after'], jest.fn(async (name: string, input: any) => {
            if (name === 'story/dispatch') return input.job.id === 'skip' ? { skip: true } : { flow: 'story/generate', input: { storyId: input.job.id } };
            return { ok: 1 };
        }));
        const store = memoryStore([{ id: 'skip' }, { id: 's2' }]);
        const wt = new WorkerTrigger(f, { models: {} }, { logger: silent });
        wt.register('story/dispatch', { type: 'queue', every: 100, store, dispatch: true, context: (job) => ({ story: job }), then: { flow: 'story/after', input: (job, result) => ({ storyId: job.id, ok: result.ok }) } });
        wt.start();
        await jest.advanceTimersByTimeAsync(100);
        expect(store.log).toEqual(['reap', 'claim:skip']);
        await jest.advanceTimersByTimeAsync(100);
        expect(f.execute.mock.calls.map((c: any) => c[0])).toEqual(['story/dispatch', 'story/dispatch', 'story/generate', 'story/after']);
        expect((f.execute.mock.calls[2][1] as any).storyId).toBe('s2');
        expect((f.execute.mock.calls[2][2] as any).story).toEqual({ id: 's2' });
        expect(f.execute.mock.calls[3][1]).toMatchObject({ storyId: 's2', ok: 1 });
        expect(store.log).toContain('complete:s2');
        wt.stop();
    });

    it('until as a predicate and catch with a mapped input', async () => {
        const f = flowsWith(['chain/release', 'chain/fail'], jest.fn()
            .mockResolvedValueOnce({ released: true, done: false })
            .mockResolvedValueOnce({ released: false, done: false })
            .mockRejectedValueOnce(new Error('bad'))
            .mockResolvedValue({}));
        const store = memoryStore([{ id: 'c1' }, { id: 'c2' }]);
        const wt = new WorkerTrigger(f, {}, { logger: silent });
        wt.register('chain/release', { type: 'queue', every: 100, store, until: (r) => !!r.done || !r.released, catch: { flow: 'chain/fail', input: (job, e) => ({ importId: job.id, reason: e.message }) } });
        wt.start();
        await jest.advanceTimersByTimeAsync(100);
        expect(f.execute).toHaveBeenCalledTimes(2);
        expect(store.log).toContain('complete:c1');
        await jest.advanceTimersByTimeAsync(100);
        expect(store.log).toContain('fail:c2:bad');
        expect(f.execute.mock.calls[3][0]).toBe('chain/fail');
        expect(f.execute.mock.calls[3][1]).toMatchObject({ importId: 'c2', reason: 'bad' });
        wt.stop();
    });

    it('start({ onMissing: skip }) leaves only the workers with missing flows stopped', async () => {
        const f = flowsWith(['ok']);
        const wt = new WorkerTrigger(f, {}, { logger: silent });
        wt.register('ok', { type: 'interval', every: 10 });
        wt.register('gone', { type: 'interval', every: 10 });
        const stats = wt.start({ onMissing: 'skip' });
        expect(stats.map((s) => [s.flow, s.enabled])).toEqual([['ok', true], ['gone', false]]);
        await jest.advanceTimersByTimeAsync(10);
        expect(f.execute).toHaveBeenCalledTimes(1);
        expect(silent.error).toHaveBeenCalledWith(expect.objectContaining({ type: 'worker_flow_missing', missing: ['gone'] }));
        wt.stop();
    });
});

describe('WorkerTrigger — run-time flow names', () => {
    beforeEach(() => jest.useFakeTimers());
    afterEach(() => jest.useRealTimers());
    it('fails the job when a dispatched flow is not registered, instead of completing it', async () => {
        const f = flowsWith(['d', 'f'], jest.fn(async (name: string) => (name === 'd' ? { flow: 'missing/flow' } : {})));
        const store = memoryStore([{ id: 'j' }]);
        const wt = new WorkerTrigger(f, {}, { logger: silent });
        wt.register('d', { type: 'queue', every: 100, store, dispatch: true, catch: 'f' });
        wt.start();
        await jest.advanceTimersByTimeAsync(100);
        expect(store.log).toContain('fail:j:Flow "missing/flow" is not registered on this instance');
        expect(store.log).not.toContain('complete:j');
        expect(f.execute.mock.calls.map((c: any) => c[0])).toEqual(['d', 'f']);
        wt.stop();
    });
});
