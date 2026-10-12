/**
 * QueueStore and LockStore over a Mongoose-like model: anything with `findOneAndUpdate`,
 * `updateOne` and `create`. No import of mongoose — pass the model in.
 */
import type { LockStore, QueueStore } from './types';
export interface ModelLike {
    findOneAndUpdate(filter: object, update: object, options?: object): Promise<any> | {
        exec(): Promise<any>;
    };
    updateOne(filter: object, update: object, options?: object): Promise<any> | {
        exec(): Promise<any>;
    };
    create?(doc: object): Promise<any>;
}
type Dyn<T, A extends unknown[]> = T | ((...args: A) => T);
export interface MongooseQueueSpec<Job = any> {
    /** Which document to take, and how to mark it taken. `set`/`inc` go into one atomic findOneAndUpdate. */
    claim: {
        filter: Dyn<object, [Date]>;
        set?: Dyn<object, [Date]>;
        inc?: object;
        /** Any further update operators (e.g. `{ $min: { startedAt: now } }` to stamp a first start). */
        update?: Dyn<object, [Date]>;
        sort?: object;
        projection?: object;
    };
    /** Owned-but-abandoned documents to hand back each tick. Optional `maxAttempts` parks the job as exhausted instead. */
    stale?: {
        filter: Dyn<object, [Date]>;
        set: Dyn<object, [Date]>;
        inc?: object;
        attemptsField?: string;
        maxAttempts?: number;
        exhausted?: {
            set: Dyn<object, [Job, Date]>;
            unset?: object;
        };
        /** Called with every reaped job (after its update), e.g. to log or to restore related documents. */
        onReaped?: (job: Job, exhausted: boolean) => Promise<void> | void;
    };
    /** Prove ownership while the flow runs. `filter` must include the owner mark set at claim time. */
    heartbeat?: {
        filter: (job: Job, now: Date) => object;
        set: Dyn<object, [Date]>;
        /** Fired when the heartbeat matched nothing: the job was reaped or re-claimed elsewhere. */
        onLost?: (job: Job) => void;
    };
    /** The flow reported done. Omit to leave completion to the flow itself. */
    complete?: {
        filter?: (job: Job) => object;
        set: Dyn<object, [Job, unknown, Date]>;
        unset?: object;
    };
    /** Budget spent before done: hand the job back. Omit when the flow manages that state itself. */
    release?: {
        filter?: (job: Job) => object;
        set: Dyn<object, [Job, Date]>;
    };
    /** The flow threw. Retries until `maxAttempts`, then `exhausted` (or stays retrying when no cap). Omit when the flow's own failure handler owns the state. */
    fail?: {
        attemptsField?: string;
        maxAttempts?: number;
        /** Add 1 to the attempts field on failure (default true). False when the claim already counted the attempt. */
        incrementAttempts?: boolean;
        set: Dyn<object, [Job, Error, Date]>;
        exhausted?: {
            set: Dyn<object, [Job, Error, Date]>;
            unset?: object;
            onExhausted?: (job: Job, error: Error) => Promise<void> | void;
        };
    };
    idField?: string;
}
export declare function mongooseQueueStore<Job = any>(model: ModelLike, spec: MongooseQueueSpec<Job>): QueueStore<Job>;
/**
 * One run per `windowMs` per key across instances, stored as `{ key, value: Date }` documents.
 * The first run of a key creates the document; a duplicate-key error means another instance won.
 */
export declare function mongooseLockStore(model: ModelLike, fields?: {
    key?: string;
    value?: string;
}): LockStore;
export {};
//# sourceMappingURL=mongoose.d.ts.map