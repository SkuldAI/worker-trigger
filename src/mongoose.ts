/**
 * QueueStore and LockStore over a Mongoose-like model: anything with `findOneAndUpdate`,
 * `updateOne` and `create`. No import of mongoose — pass the model in.
 */
import type { LockStore, QueueStore } from './types';

export interface ModelLike {
    findOneAndUpdate(filter: object, update: object, options?: object): Promise<any> | { exec(): Promise<any> };
    updateOne(filter: object, update: object, options?: object): Promise<any> | { exec(): Promise<any> };
    create?(doc: object): Promise<any>;
}

type Dyn<T, A extends unknown[]> = T | ((...args: A) => T);
const resolve = <T, A extends unknown[]>(v: Dyn<T, A>, ...args: A): T => (typeof v === 'function' ? (v as (...a: A) => T)(...args) : v);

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
        exhausted?: { set: Dyn<object, [Job, Date]>; unset?: object };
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
        exhausted?: { set: Dyn<object, [Job, Error, Date]>; unset?: object; onExhausted?: (job: Job, error: Error) => Promise<void> | void };
    };
    idField?: string;
}

const exec = async (q: any) => (q && typeof q.exec === 'function' ? q.exec() : q);

export function mongooseQueueStore<Job = any>(model: ModelLike, spec: MongooseQueueSpec<Job>): QueueStore<Job> {
    const id = (job: any) => ({ [spec.idField ?? '_id']: job[spec.idField ?? '_id'] });
    const attemptsOf = (job: any, field: string) => Number(job?.[field] ?? 0);

    return {
        async reap(now) {
            if (!spec.stale) return;
            const s = spec.stale;
            const update: Record<string, object> = { $set: resolve(s.set, now) };
            if (s.inc) update.$inc = s.inc;
            const job = await exec(model.findOneAndUpdate(resolve(s.filter, now), update, { new: true }));
            if (!job) return;
            const field = s.attemptsField ?? 'attempts';
            const exhausted = s.maxAttempts !== undefined && attemptsOf(job, field) >= s.maxAttempts;
            if (exhausted && s.exhausted) {
                const u: Record<string, object> = { $set: resolve(s.exhausted.set, job, now) };
                if (s.exhausted.unset) u.$unset = s.exhausted.unset;
                await exec(model.updateOne(id(job), u));
            }
            await s.onReaped?.(job, exhausted);
        },
        async claim(now) {
            const c = spec.claim;
            const update: Record<string, object> = {};
            if (c.set) update.$set = resolve(c.set, now);
            if (c.inc) update.$inc = c.inc;
            if (c.update) Object.assign(update, resolve(c.update, now));
            const options: Record<string, unknown> = { new: true };
            if (c.sort) options.sort = c.sort;
            if (c.projection) options.projection = c.projection;
            const job = await exec(model.findOneAndUpdate(resolve(c.filter, now), update, options));
            return job ?? null;
        },
        async heartbeat(job, now) {
            if (!spec.heartbeat) return;
            const res = await exec(model.updateOne(spec.heartbeat.filter(job, now), { $set: resolve(spec.heartbeat.set, now) }, { timestamps: false }));
            if (res && res.matchedCount === 0) spec.heartbeat.onLost?.(job);
        },
        async complete(job, result, now) {
            if (!spec.complete) return;
            const u: Record<string, object> = { $set: resolve(spec.complete.set, job, result, now) };
            if (spec.complete.unset) u.$unset = spec.complete.unset;
            await exec(model.updateOne(spec.complete.filter ? spec.complete.filter(job) : id(job), u));
        },
        async release(job, now) {
            if (!spec.release) return;
            await exec(model.updateOne(spec.release.filter ? spec.release.filter(job) : id(job), { $set: resolve(spec.release.set, job, now) }));
        },
        async fail(job, error, now) {
            const f = spec.fail;
            if (!f) return;
            const field = f.attemptsField ?? 'attempts';
            const increment = f.incrementAttempts !== false;
            const attempts = attemptsOf(job, field) + (increment ? 1 : 0);
            const exhausted = f.maxAttempts !== undefined && attempts >= f.maxAttempts && !!f.exhausted;
            const u: Record<string, object> = {
                $set: exhausted ? resolve(f.exhausted!.set, job, error, now) : resolve(f.set, job, error, now),
                ...(increment ? { $inc: { [field]: 1 } } : {}),
            };
            if (exhausted && f.exhausted!.unset) u.$unset = f.exhausted!.unset;
            await exec(model.updateOne(id(job), u));
            if (exhausted) await f.exhausted!.onExhausted?.(job, error);
        },
    };
}

/**
 * One run per `windowMs` per key across instances, stored as `{ key, value: Date }` documents.
 * The first run of a key creates the document; a duplicate-key error means another instance won.
 */
export function mongooseLockStore(model: ModelLike, fields: { key?: string; value?: string } = {}): LockStore {
    const keyField = fields.key ?? 'key';
    const valueField = fields.value ?? 'value';
    return {
        async acquire(key, windowMs, now) {
            const cutoff = new Date(now.getTime() - windowMs);
            const won = await exec(model.findOneAndUpdate(
                { [keyField]: key, [valueField]: { $lte: cutoff } },
                { $set: { [valueField]: now } },
                { returnDocument: 'before' },
            ));
            if (won) return true;
            if (!model.create) return false;
            try {
                await model.create({ [keyField]: key, [valueField]: now });
                return true;
            } catch (e: any) {
                if (e?.code === 11000) return false;
                throw e;
            }
        },
    };
}
