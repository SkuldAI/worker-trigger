"use strict";
var __createBinding = (this && this.__createBinding) || (Object.create ? (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    var desc = Object.getOwnPropertyDescriptor(m, k);
    if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
      desc = { enumerable: true, get: function() { return m[k]; } };
    }
    Object.defineProperty(o, k2, desc);
}) : (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    o[k2] = m[k];
}));
var __setModuleDefault = (this && this.__setModuleDefault) || (Object.create ? (function(o, v) {
    Object.defineProperty(o, "default", { enumerable: true, value: v });
}) : function(o, v) {
    o["default"] = v;
});
var __exportStar = (this && this.__exportStar) || function(m, exports) {
    for (var p in m) if (p !== "default" && !Object.prototype.hasOwnProperty.call(exports, p)) __createBinding(exports, m, p);
};
var __importStar = (this && this.__importStar) || (function () {
    var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function (o) {
            var ar = [];
            for (var k in o) if (Object.prototype.hasOwnProperty.call(o, k)) ar[ar.length] = k;
            return ar;
        };
        return ownKeys(o);
    };
    return function (mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        __setModuleDefault(result, mod);
        return result;
    };
})();
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.WorkerTrigger = exports.mongooseLockStore = exports.mongooseQueueStore = void 0;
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
const fs_1 = __importDefault(require("fs"));
const path_1 = __importDefault(require("path"));
const crypto_1 = require("crypto");
__exportStar(require("./types"), exports);
var mongoose_1 = require("./mongoose");
Object.defineProperty(exports, "mongooseQueueStore", { enumerable: true, get: function () { return mongoose_1.mongooseQueueStore; } });
Object.defineProperty(exports, "mongooseLockStore", { enumerable: true, get: function () { return mongoose_1.mongooseLockStore; } });
const DEFAULT_BUDGET_MS = 20_000;
const DEFAULT_MAX_LOOPS = 2000;
const silentLogger = { info() { }, warn() { }, error() { } };
class WorkerTrigger {
    flows;
    unsafe;
    options;
    workers = new Map();
    env;
    logger;
    now;
    instanceId;
    started = false;
    constructor(flows, unsafe, options = {}) {
        this.flows = flows;
        this.unsafe = unsafe;
        this.options = options;
        this.env = options.env ?? process.env;
        this.logger = options.logger ?? silentLogger;
        this.now = options.now ?? (() => new Date());
        this.instanceId = options.instanceId ?? (0, crypto_1.randomUUID)();
    }
    /** Declare a trigger for `flowName` by hand. */
    register(flowName, trigger) {
        if (trigger.type !== 'interval' && trigger.type !== 'queue')
            return;
        const key = `${flowName}#${this.workers.size}`;
        this.workers.set(key, {
            flow: flowName,
            trigger,
            stats: { flow: flowName, type: trigger.type, enabled: this.isEnabled(trigger.enabled), running: false, lastTickAt: 0, lastRunAt: 0, lastClaimAt: 0, runs: 0, failures: 0 },
        });
    }
    /** Scan `folder` for flow files exporting `interval`/`queue` triggers. Flow name = path relative to `folder`, no extension. */
    async registerFolder(folder) {
        const walk = async (dir) => {
            const entries = await fs_1.default.promises.readdir(dir, { withFileTypes: true });
            await Promise.all(entries.map(async (entry) => {
                const filePath = path_1.default.join(dir, entry.name);
                if (entry.isDirectory())
                    return walk(filePath);
                if (!/\.(js|ts|mjs|cjs)$/.test(entry.name) || /\.d\.ts$/.test(entry.name))
                    return;
                const mod = await Promise.resolve(`${filePath}`).then(s => __importStar(require(s)));
                const triggers = Array.isArray(mod?.triggers) ? mod.triggers : [];
                const flowName = path_1.default.relative(folder, filePath).replace(/\.[^.]+$/, '').split(path_1.default.sep).join('/');
                for (const t of triggers)
                    this.register(flowName, t);
            }));
        };
        await walk(folder);
    }
    /** Flow names declared here that `flows` does not know. Checked at `start()`; empty is healthy. */
    missingFlows() {
        const registered = this.flows.flows;
        if (!registered)
            return [];
        const names = new Set();
        for (const w of this.workers.values()) {
            names.add(w.flow);
            const t = w.trigger;
            if (t.type === 'queue') {
                if (typeof t.flow === 'string')
                    names.add(t.flow);
                if (t.then)
                    names.add(typeof t.then === 'string' ? t.then : t.then.flow);
                if (t.catch)
                    names.add(typeof t.catch === 'string' ? t.catch : t.catch.flow);
            }
        }
        return [...names].filter((n) => !registered.has(n));
    }
    /**
     * Start every worker. Throws when a declared flow is not registered: `flows.execute` on an
     * unknown name silently returns its input, which a loop would read as "done" and spin on.
     */
    start(options = {}) {
        if (this.started)
            return this.stats();
        const missing = this.missingFlows();
        const missingSet = new Set(missing);
        if (missing.length) {
            if (options.onMissing !== 'skip')
                throw new Error(`worker-trigger: flows not registered: ${missing.join(', ')}`);
            this.logger.error({ type: 'worker_flow_missing', missing, message: `worker-trigger: flows not registered — their workers stay stopped: ${missing.join(', ')}` });
        }
        this.started = true;
        for (const w of this.workers.values()) {
            if (this.needs(w).some((n) => missingSet.has(n))) {
                w.stats.enabled = false;
                continue;
            }
            if (!w.stats.enabled) {
                this.logger.warn({ type: 'worker_disabled', flow: w.flow, message: `${w.flow}: ${describeEnabled(w.trigger.enabled)} — this instance will not run it` });
                continue;
            }
            const tick = () => { void this.tick(w); };
            const arm = () => {
                if (w.trigger.type === 'interval' && w.trigger.runOnStart)
                    tick();
                w.timer = setInterval(tick, w.trigger.every);
                w.timer.unref?.();
            };
            const jitter = w.trigger.type === 'interval' && w.trigger.jitter ? Math.floor(Math.random() * w.trigger.jitter) : 0;
            if (jitter > 0) {
                w.delay = setTimeout(arm, jitter);
                w.delay.unref?.();
            }
            else
                arm();
        }
        return this.stats();
    }
    stop() {
        for (const w of this.workers.values()) {
            if (w.timer)
                clearInterval(w.timer);
            if (w.delay)
                clearTimeout(w.delay);
            w.timer = undefined;
            w.delay = undefined;
        }
        this.started = false;
    }
    stats() {
        return [...this.workers.values()].map((w) => ({ ...w.stats }));
    }
    /** Run one tick of a worker now (tests, admin "kick" endpoints). Resolves when the tick finishes. */
    async tick(w) {
        const worker = typeof w === 'string' ? this.find(w) : w;
        if (!worker)
            throw new Error(`worker-trigger: no worker for flow ${w}`);
        worker.stats.lastTickAt = Date.now();
        if (!this.isEnabled(worker.trigger.enabled))
            return;
        if (worker.stats.running)
            return;
        worker.stats.running = true;
        try {
            if (worker.trigger.type === 'interval')
                await this.runInterval(worker, worker.trigger);
            else
                await this.runQueue(worker, worker.trigger);
        }
        catch (err) {
            worker.stats.failures++;
            this.logger.error({ type: 'worker_tick_failed', flow: worker.flow, message: messageOf(err) });
        }
        finally {
            worker.stats.running = false;
        }
    }
    needs(w) {
        const t = w.trigger;
        const names = [w.flow];
        if (t.type === 'queue') {
            if (typeof t.flow === 'string')
                names.push(t.flow);
            if (t.then)
                names.push(typeof t.then === 'string' ? t.then : t.then.flow);
            if (t.catch)
                names.push(typeof t.catch === 'string' ? t.catch : t.catch.flow);
        }
        return names;
    }
    find(flowName) {
        for (const w of this.workers.values())
            if (w.flow === flowName)
                return w;
        return undefined;
    }
    isEnabled(enabled) {
        if (enabled === undefined || enabled === true)
            return true;
        if (enabled === false)
            return false;
        return this.env[enabled] === 'true';
    }
    async runInterval(w, t) {
        if (t.lock) {
            const locks = this.options.locks;
            if (!locks)
                throw new Error(`worker-trigger: ${w.flow} declares a lock but no LockStore was given`);
            if (!(await locks.acquire(t.lock.key, t.lock.windowMs, this.now())))
                return;
        }
        w.stats.lastRunAt = Date.now();
        w.stats.runs++;
        await this.flows.execute(w.flow, { requestId: (0, crypto_1.randomUUID)(), ...(t.input?.() ?? {}) }, { ...this.unsafe });
    }
    async runQueue(w, t) {
        const store = typeof t.store === 'function' ? t.store(this.unsafe) : t.store;
        const now = this.now();
        if (store.reap) {
            await store.reap(now).catch((err) => this.logger.error({ type: 'worker_reap_failed', flow: w.flow, message: messageOf(err) }));
        }
        const job = await store.claim(now);
        if (job === null || job === undefined)
            return;
        w.stats.lastClaimAt = Date.now();
        w.stats.lastRunAt = w.stats.lastClaimAt;
        w.stats.runs++;
        const context = { ...this.unsafe, ...(t.context?.(job, this.unsafe) ?? {}) };
        let flowName = typeof t.flow === 'function' ? await t.flow(job, this.unsafe) : (t.flow ?? w.flow);
        let baseInput = t.input ? await t.input(job, this.unsafe) : { job };
        if (t.dispatch) {
            // The declaring flow decides what to run; it may also settle the job itself and say so.
            let decision;
            try {
                decision = await this.flows.execute(w.flow, { requestId: (0, crypto_1.randomUUID)(), job }, context);
            }
            catch (err) {
                await this.settleFailure(w, t, store, job, err);
                return;
            }
            if (decision?.skip)
                return;
            if (!decision?.flow)
                throw new Error(`${w.flow}: dispatcher returned no flow`);
            flowName = decision.flow;
            baseInput = decision.input ?? baseInput;
        }
        // A flow name chosen at run time is not covered by start()'s check. `flows.execute` on an
        // unknown name returns its input untouched, which would read as a clean completion — fail instead.
        const registered = this.flows.flows;
        if (registered && !registered.has(flowName)) {
            await this.settleFailure(w, t, store, job, new Error(`Flow "${flowName}" is not registered on this instance`));
            return;
        }
        const isDone = (result) => (typeof t.until === 'function' ? t.until(result) : !!result?.done);
        let beat;
        if (t.heartbeatMs && store.heartbeat) {
            beat = setInterval(() => {
                store.heartbeat(job, this.now()).catch((err) => this.logger.warn({ type: 'worker_heartbeat_failed', flow: w.flow, message: messageOf(err) }));
            }, t.heartbeatMs);
            beat.unref?.();
        }
        let result;
        let done = false;
        try {
            if (t.until && t.until !== 'once') {
                const budget = t.budgetMs ?? DEFAULT_BUDGET_MS;
                const maxLoops = t.maxLoops ?? DEFAULT_MAX_LOOPS;
                const startedAt = Date.now();
                let loops = 0;
                while (!done && Date.now() - startedAt < budget) {
                    if (++loops > maxLoops)
                        throw new Error(`${flowName} spun ${loops} times without reporting done`);
                    result = await this.flows.execute(flowName, { requestId: (0, crypto_1.randomUUID)(), ...baseInput }, context);
                    done = isDone(result);
                    const pause = !done && t.pauseMs ? t.pauseMs(result) : 0;
                    if (pause > 0)
                        await sleep(Math.min(pause, budget));
                }
            }
            else {
                result = await this.flows.execute(flowName, { requestId: (0, crypto_1.randomUUID)(), ...baseInput }, context);
                done = true;
            }
        }
        catch (err) {
            if (beat)
                clearInterval(beat);
            await this.settleFailure(w, t, store, job, err);
            return;
        }
        if (beat)
            clearInterval(beat);
        if (done) {
            await store.complete(job, result, this.now());
            if (t.then) {
                const flow = typeof t.then === 'string' ? t.then : t.then.flow;
                const input = typeof t.then === 'object' && t.then.input ? t.then.input(job, result) : { job, result };
                await this.flows.execute(flow, { requestId: (0, crypto_1.randomUUID)(), ...input }, { ...this.unsafe })
                    .catch((e) => this.logger.error({ type: 'worker_then_flow_failed', flow: w.flow, message: messageOf(e) }));
            }
        }
        else {
            await store.release(job, this.now());
        }
    }
    async settleFailure(w, t, store, job, err) {
        w.stats.failures++;
        const error = err instanceof Error ? err : new Error(String(err));
        this.logger.error({ type: 'worker_job_failed', flow: w.flow, message: error.message });
        await store.fail(job, error, this.now()).catch((e) => this.logger.error({ type: 'worker_fail_hook_failed', flow: w.flow, message: messageOf(e) }));
        if (t.catch) {
            const flow = typeof t.catch === 'string' ? t.catch : t.catch.flow;
            const input = typeof t.catch === 'object' && t.catch.input ? t.catch.input(job, error) : { job, error: error.message };
            await this.flows.execute(flow, { requestId: (0, crypto_1.randomUUID)(), ...input }, { ...this.unsafe })
                .catch((e) => this.logger.error({ type: 'worker_catch_flow_failed', flow: w.flow, message: messageOf(e) }));
        }
    }
}
exports.WorkerTrigger = WorkerTrigger;
function describeEnabled(enabled) {
    return typeof enabled === 'string' ? `${enabled} != 'true'` : 'disabled';
}
function messageOf(err) {
    return err instanceof Error ? err.message : String(err);
}
function sleep(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
}
exports.default = WorkerTrigger;
//# sourceMappingURL=index.js.map