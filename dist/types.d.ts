export interface FlowsLike {
    execute(flowName: string, input: unknown, unsafe?: unknown): Promise<unknown>;
}
export interface Logger {
    info(message: unknown): void;
    warn(message: unknown): void;
    error(message: unknown): void;
}
/** One run of a flow per key per window, across every instance (e.g. a row in a settings collection). */
export interface LockStore {
    acquire(key: string, windowMs: number, now: Date): Promise<boolean>;
}
/**
 * The state machine behind a `queue` trigger. The trigger decides WHEN (tick, single-flight,
 * budget, retries); the store decides HOW a job changes state in your database.
 */
export interface QueueStore<Job = unknown> {
    /** Requeue jobs whose owner died. Called at the start of every tick, before `claim`. */
    reap?(now: Date): Promise<void>;
    /** Atomically take one job, or null when nothing is due. */
    claim(now: Date): Promise<Job | null>;
    /** Prove this process still owns the job; called every `heartbeatMs` while the flow runs. */
    heartbeat?(job: Job, now: Date): Promise<void>;
    /** The flow reported `done`. */
    complete(job: Job, result: unknown, now: Date): Promise<void>;
    /** The budget ran out before the flow reported `done`: hand the job back for the next tick. */
    release(job: Job, now: Date): Promise<void>;
    /** The flow threw. The store decides between retry and permanent failure. */
    fail(job: Job, error: Error, now: Date): Promise<void>;
}
/** `enabled`: `true`/`false`, or the NAME of an env var that must equal `'true'`. */
export type Enabled = boolean | string;
export interface IntervalTrigger {
    type: 'interval';
    /** Milliseconds between ticks. */
    every: number;
    enabled?: Enabled;
    /** Random delay before the first tick, up to this many ms — spreads instances apart. */
    jitter?: number;
    /** Run once immediately at start (after the jitter). */
    runOnStart?: boolean;
    /** Acquire this lock before each run; the run is skipped when another instance holds it. */
    lock?: {
        key: string;
        windowMs: number;
    };
    /** Extra input merged into the flow's data (`requestId` is always set). */
    input?: () => Record<string, unknown>;
}
export interface QueueTrigger<Job = any, Ctx = any> {
    type: 'queue';
    /** Milliseconds between claim attempts. */
    every: number;
    enabled?: Enabled;
    /** The job store, or a factory that builds it from the boot context (e.g. from `unsafe.models`). */
    store: QueueStore<Job> | ((unsafe: Ctx) => QueueStore<Job>);
    /** Flow to run for a job. Default: the flow the trigger is declared in. */
    flow?: string | ((job: Job, unsafe: Ctx) => string | Promise<string>);
    /** Flow input for a job. Default: `{ job }`. `requestId` is always set. */
    input?: (job: Job, unsafe: Ctx) => Record<string, unknown> | Promise<Record<string, unknown>>;
    /** Extra keys for the run's context copy (never the boot object itself). */
    context?: (job: Job, unsafe: Ctx) => Record<string, unknown>;
    /**
     * `once`: one execution per claim (default). `done`: re-run until the result has `done: true`
     * or the budget is spent. A function: re-run until it returns true for a result.
     */
    until?: 'once' | 'done' | ((result: any) => boolean);
    /**
     * Dispatcher mode: the declaring flow is run first with `{ job }` and must return
     * `{ flow, input?, skip? }`; the trigger then runs THAT flow with that input. `skip: true`
     * ends the tick with no store transition (the dispatcher already settled the job).
     */
    dispatch?: boolean;
    /** Wall-clock budget per claim when `until: 'done'`. Default 20 000 ms. */
    budgetMs?: number;
    /** Spin guard for `until: 'done'`: more loops than this is treated as a failure. Default 2000. */
    maxLoops?: number;
    /** Pause between loops, from the last result (rate limiting). */
    pauseMs?: (result: any) => number;
    /** Call `store.heartbeat` this often while a job runs. */
    heartbeatMs?: number;
    /** Flow run after `complete`, with `{ job, result }` (or the mapped input). Its failure is logged, not retried. */
    then?: string | {
        flow: string;
        input?: (job: Job, result: any) => Record<string, unknown>;
    };
    /** Flow run after `fail`, with `{ job, error }` (or the mapped input). Its failure is logged. */
    catch?: string | {
        flow: string;
        input?: (job: Job, error: Error) => Record<string, unknown>;
    };
}
export type TriggerDeclaration = IntervalTrigger | QueueTrigger;
export interface WorkerStats {
    flow: string;
    type: 'interval' | 'queue';
    enabled: boolean;
    running: boolean;
    lastTickAt: number;
    lastRunAt: number;
    lastClaimAt: number;
    runs: number;
    failures: number;
}
export interface StartOptions {
    /** `throw` (default): refuse to start when a declared flow is missing. `skip`: log and leave those workers stopped. */
    onMissing?: 'throw' | 'skip';
}
export interface WorkerTriggerOptions {
    env?: NodeJS.ProcessEnv;
    logger?: Logger;
    locks?: LockStore;
    /** Identifies this process in logs and in store specs that record an owner. */
    instanceId?: string;
    now?: () => Date;
}
//# sourceMappingURL=types.d.ts.map