/**
 * @codeinkit/worker-trigger — background triggers for @codeinkit/flows.
 *
 * A flow file opts in by exporting a trigger, exactly like @codeinkit/http-trigger:
 *
 *   export const triggers = [{ type: 'interval', every: 60_000, lock: { key: 'billing', windowMs: DAY } }];
 *   export const triggers = [{ type: 'queue', every: 1_000, enabled: 'PROCESS_STORY_QUEUE', store: ... }];
 *
 * `registerFolder` scans a folder for those; `start()` checks every flow is registered and
 * starts the timers. An `interval` runs its flow every tick (single-flight, optional lock); a
 * `queue` asks its store for one job per tick and runs the flow for it with a lease, a budget
 * and retries decided by the store.
 */
import fs from 'fs';
import path from 'path';
import { randomUUID } from 'crypto';
import type { Enabled, FlowsLike, IntervalTrigger, Logger, QueueStore, QueueTrigger, StartOptions, TriggerDeclaration, WorkerStats, WorkerTriggerOptions } from './types';

export * from './types';
export { mongooseQueueStore, mongooseLockStore } from './mongoose';
export type { MongooseQueueSpec, ModelLike } from './mongoose';

const DEFAULT_BUDGET_MS = 20_000;
const DEFAULT_MAX_LOOPS = 2000;

interface Worker {
    flow: string;
    trigger: TriggerDeclaration;
    stats: WorkerStats;
    timer?: NodeJS.Timeout;
    delay?: NodeJS.Timeout;
}

const silentLogger: Logger = { info() {}, warn() {}, error() {} };

export class WorkerTrigger<Ctx extends Record<string, unknown> = Record<string, unknown>> {
    private readonly workers = new Map<string, Worker>();
    private readonly env: NodeJS.ProcessEnv;
    private readonly logger: Logger;
    private readonly now: () => Date;
    public readonly instanceId: string;
    private started = false;

    constructor(private readonly flows: FlowsLike, private readonly unsafe: Ctx, private readonly options: WorkerTriggerOptions = {}) {
        this.env = options.env ?? process.env;
        this.logger = options.logger ?? silentLogger;
        this.now = options.now ?? (() => new Date());
        this.instanceId = options.instanceId ?? randomUUID();
    }

    /** Declare a trigger for `flowName` by hand. */
    register(flowName: string, trigger: TriggerDeclaration): void {
        if (trigger.type !== 'interval' && trigger.type !== 'queue') return;
        const key = `${flowName}#${this.workers.size}`;
        this.workers.set(key, {
            flow: flowName,
            trigger,
            stats: { flow: flowName, type: trigger.type, enabled: this.isEnabled(trigger.enabled), running: false, lastTickAt: 0, lastRunAt: 0, lastClaimAt: 0, runs: 0, failures: 0 },
        });
    }

    /** Scan `folder` for flow files exporting `interval`/`queue` triggers. Flow name = path relative to `folder`, no extension. */
    async registerFolder(folder: string): Promise<void> {
        const walk = async (dir: string): Promise<void> => {
            const entries = await fs.promises.readdir(dir, { withFileTypes: true });
            await Promise.all(entries.map(async (entry) => {
                const filePath = path.join(dir, entry.name);
                if (entry.isDirectory()) return walk(filePath);
                if (!/\.(js|ts|mjs|cjs)$/.test(entry.name) || /\.d\.ts$/.test(entry.name)) return;
                const mod = await import(filePath);
                const triggers: TriggerDeclaration[] = Array.isArray(mod?.triggers) ? mod.triggers : [];
                const flowName = path.relative(folder, filePath).replace(/\.[^.]+$/, '').split(path.sep).join('/');
                for (const t of triggers) this.register(flowName, t);
            }));
        };
        await walk(folder);
    }

    /** Flow names declared here that `flows` does not know. Checked at `start()`; empty is healthy. */
    missingFlows(): string[] {
        const registered: Map<string, unknown> | undefined = (this.flows as any).flows;
        if (!registered) return [];
        const names = new Set<string>();
        for (const w of this.workers.values()) {
            names.add(w.flow);
            const t = w.trigger;
            if (t.type === 'queue') {
                if (typeof t.flow === 'string') names.add(t.flow);
                if (t.then) names.add(typeof t.then === 'string' ? t.then : t.then.flow);
                if (t.catch) names.add(typeof t.catch === 'string' ? t.catch : t.catch.flow);
            }
        }
        return [...names].filter((n) => !registered.has(n));
    }

    /**
     * Start every worker. Throws when a declared flow is not registered: `flows.execute` on an
     * unknown name silently returns its input, which a loop would read as "done" and spin on.
     */
    start(options: StartOptions = {}): WorkerStats[] {
        if (this.started) return this.stats();
        const missing = this.missingFlows();
        const missingSet = new Set(missing);
        if (missing.length) {
            if (options.onMissing !== 'skip') throw new Error(`worker-trigger: flows not registered: ${missing.join(', ')}`);
            this.logger.error({ type: 'worker_flow_missing', missing, message: `worker-trigger: flows not registered — their workers stay stopped: ${missing.join(', ')}` });
        }
        this.started = true;
        for (const w of this.workers.values()) {
            if (this.needs(w).some((n) => missingSet.has(n))) { w.stats.enabled = false; continue; }
            if (!w.stats.enabled) {
                this.logger.warn({ type: 'worker_disabled', flow: w.flow, message: `${w.flow}: ${describeEnabled(w.trigger.enabled)} — this instance will not run it` });
                continue;
            }
            const tick = () => { void this.tick(w); };
            const arm = () => {
                if (w.trigger.type === 'interval' && w.trigger.runOnStart) tick();
                w.timer = setInterval(tick, w.trigger.every);
                w.timer.unref?.();
            };
            const jitter = w.trigger.type === 'interval' && w.trigger.jitter ? Math.floor(Math.random() * w.trigger.jitter) : 0;
            if (jitter > 0) { w.delay = setTimeout(arm, jitter); w.delay.unref?.(); } else arm();
        }
        return this.stats();
    }

    stop(): void {
        for (const w of this.workers.values()) {
            if (w.timer) clearInterval(w.timer);
            if (w.delay) clearTimeout(w.delay);
            w.timer = undefined; w.delay = undefined;
        }
        this.started = false;
    }

    stats(): WorkerStats[] {
        return [...this.workers.values()].map((w) => ({ ...w.stats }));
    }

    /** Run one tick of a worker now (tests, admin "kick" endpoints). Resolves when the tick finishes. */
    async tick(w: Worker | string): Promise<void> {
        const worker = typeof w === 'string' ? this.find(w) : w;
        if (!worker) throw new Error(`worker-trigger: no worker for flow ${w}`);
        worker.stats.lastTickAt = Date.now();
        if (!this.isEnabled(worker.trigger.enabled)) return;
        if (worker.stats.running) return;
        worker.stats.running = true;
        try {
            if (worker.trigger.type === 'interval') await this.runInterval(worker, worker.trigger);
            else await this.runQueue(worker, worker.trigger);
        } catch (err) {
            worker.stats.failures++;
            this.logger.error({ type: 'worker_tick_failed', flow: worker.flow, message: messageOf(err) });
        } finally {
            worker.stats.running = false;
        }
    }

    private needs(w: Worker): string[] {
        const t = w.trigger;
        const names = [w.flow];
        if (t.type === 'queue') {
            if (typeof t.flow === 'string') names.push(t.flow);
            if (t.then) names.push(typeof t.then === 'string' ? t.then : t.then.flow);
            if (t.catch) names.push(typeof t.catch === 'string' ? t.catch : t.catch.flow);
        }
        return names;
    }

    private find(flowName: string): Worker | undefined {
        for (const w of this.workers.values()) if (w.flow === flowName) return w;
        return undefined;
    }

    private isEnabled(enabled: Enabled | undefined): boolean {
        if (enabled === undefined || enabled === true) return true;
        if (enabled === false) return false;
        return this.env[enabled] === 'true';
    }

    private async runInterval(w: Worker, t: IntervalTrigger): Promise<void> {
        if (t.lock) {
            const locks = this.options.locks;
            if (!locks) throw new Error(`worker-trigger: ${w.flow} declares a lock but no LockStore was given`);
            if (!(await locks.acquire(t.lock.key, t.lock.windowMs, this.now()))) return;
        }
        w.stats.lastRunAt = Date.now();
        w.stats.runs++;
        await this.flows.execute(w.flow, { requestId: randomUUID(), ...(t.input?.() ?? {}) }, { ...this.unsafe });
    }

    private async runQueue(w: Worker, t: QueueTrigger): Promise<void> {
        const store: QueueStore = typeof t.store === 'function' ? t.store(this.unsafe) : t.store;
        const now = this.now();
        if (store.reap) {
            await store.reap(now).catch((err) => this.logger.error({ type: 'worker_reap_failed', flow: w.flow, message: messageOf(err) }));
        }
        const job = await store.claim(now);
        if (job === null || job === undefined) return;
        w.stats.lastClaimAt = Date.now();
        w.stats.lastRunAt = w.stats.lastClaimAt;
        w.stats.runs++;

        const context = { ...this.unsafe, ...(t.context?.(job, this.unsafe) ?? {}) };
        let flowName = typeof t.flow === 'function' ? await t.flow(job, this.unsafe) : (t.flow ?? w.flow);
        let baseInput: Record<string, unknown> = t.input ? await t.input(job, this.unsafe) : { job };
        if (t.dispatch) {
            // The declaring flow decides what to run; it may also settle the job itself and say so.
            let decision: any;
            try {
                decision = await this.flows.execute(w.flow, { requestId: randomUUID(), job }, context);
            } catch (err) {
                await this.settleFailure(w, t, store, job, err);
                return;
            }
            if (decision?.skip) return;
            if (!decision?.flow) throw new Error(`${w.flow}: dispatcher returned no flow`);
            flowName = decision.flow;
            baseInput = decision.input ?? baseInput;
        }
        // A flow name chosen at run time is not covered by start()'s check. `flows.execute` on an
        // unknown name returns its input untouched, which would read as a clean completion — fail instead.
        const registered: Map<string, unknown> | undefined = (this.flows as any).flows;
        if (registered && !registered.has(flowName)) {
            await this.settleFailure(w, t, store, job, new Error(`Flow "${flowName}" is not registered on this instance`));
            return;
        }
        const isDone = (result: any): boolean => (typeof t.until === 'function' ? t.until(result) : !!result?.done);

        let beat: NodeJS.Timeout | undefined;
        if (t.heartbeatMs && store.heartbeat) {
            beat = setInterval(() => {
                store.heartbeat!(job, this.now()).catch((err) => this.logger.warn({ type: 'worker_heartbeat_failed', flow: w.flow, message: messageOf(err) }));
            }, t.heartbeatMs);
            beat.unref?.();
        }

        let result: any;
        let done = false;
        try {
            if (t.until && t.until !== 'once') {
                const budget = t.budgetMs ?? DEFAULT_BUDGET_MS;
                const maxLoops = t.maxLoops ?? DEFAULT_MAX_LOOPS;
                const startedAt = Date.now();
                let loops = 0;
                while (!done && Date.now() - startedAt < budget) {
                    if (++loops > maxLoops) throw new Error(`${flowName} spun ${loops} times without reporting done`);
                    result = await this.flows.execute(flowName, { requestId: randomUUID(), ...baseInput }, context);
                    done = isDone(result);
                    const pause = !done && t.pauseMs ? t.pauseMs(result) : 0;
                    if (pause > 0) await sleep(Math.min(pause, budget));
                }
            } else {
                result = await this.flows.execute(flowName, { requestId: randomUUID(), ...baseInput }, context);
                done = true;
            }
        } catch (err) {
            if (beat) clearInterval(beat);
            await this.settleFailure(w, t, store, job, err);
            return;
        }
        if (beat) clearInterval(beat);

        if (done) {
            await store.complete(job, result, this.now());
            if (t.then) {
                const flow = typeof t.then === 'string' ? t.then : t.then.flow;
                const input = typeof t.then === 'object' && t.then.input ? t.then.input(job, result) : { job, result };
                await this.flows.execute(flow, { requestId: randomUUID(), ...input }, { ...this.unsafe })
                    .catch((e) => this.logger.error({ type: 'worker_then_flow_failed', flow: w.flow, message: messageOf(e) }));
            }
        } else {
            await store.release(job, this.now());
        }
    }

    private async settleFailure(w: Worker, t: QueueTrigger, store: QueueStore, job: any, err: unknown): Promise<void> {
        w.stats.failures++;
        const error = err instanceof Error ? err : new Error(String(err));
        this.logger.error({ type: 'worker_job_failed', flow: w.flow, message: error.message });
        await store.fail(job, error, this.now()).catch((e) => this.logger.error({ type: 'worker_fail_hook_failed', flow: w.flow, message: messageOf(e) }));
        if (t.catch) {
            const flow = typeof t.catch === 'string' ? t.catch : t.catch.flow;
            const input = typeof t.catch === 'object' && t.catch.input ? t.catch.input(job, error) : { job, error: error.message };
            await this.flows.execute(flow, { requestId: randomUUID(), ...input }, { ...this.unsafe })
                .catch((e) => this.logger.error({ type: 'worker_catch_flow_failed', flow: w.flow, message: messageOf(e) }));
        }
    }
}

function describeEnabled(enabled: Enabled | undefined): string {
    return typeof enabled === 'string' ? `${enabled} != 'true'` : 'disabled';
}

function messageOf(err: unknown): string {
    return err instanceof Error ? err.message : String(err);
}

function sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
}

export default WorkerTrigger;
