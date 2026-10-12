"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.mongooseQueueStore = mongooseQueueStore;
exports.mongooseLockStore = mongooseLockStore;
const resolve = (v, ...args) => (typeof v === 'function' ? v(...args) : v);
const exec = async (q) => (q && typeof q.exec === 'function' ? q.exec() : q);
function mongooseQueueStore(model, spec) {
    const id = (job) => ({ [spec.idField ?? '_id']: job[spec.idField ?? '_id'] });
    const attemptsOf = (job, field) => Number(job?.[field] ?? 0);
    return {
        async reap(now) {
            if (!spec.stale)
                return;
            const s = spec.stale;
            const update = { $set: resolve(s.set, now) };
            if (s.inc)
                update.$inc = s.inc;
            const job = await exec(model.findOneAndUpdate(resolve(s.filter, now), update, { new: true }));
            if (!job)
                return;
            const field = s.attemptsField ?? 'attempts';
            const exhausted = s.maxAttempts !== undefined && attemptsOf(job, field) >= s.maxAttempts;
            if (exhausted && s.exhausted) {
                const u = { $set: resolve(s.exhausted.set, job, now) };
                if (s.exhausted.unset)
                    u.$unset = s.exhausted.unset;
                await exec(model.updateOne(id(job), u));
            }
            await s.onReaped?.(job, exhausted);
        },
        async claim(now) {
            const c = spec.claim;
            const update = {};
            if (c.set)
                update.$set = resolve(c.set, now);
            if (c.inc)
                update.$inc = c.inc;
            if (c.update)
                Object.assign(update, resolve(c.update, now));
            const options = { new: true };
            if (c.sort)
                options.sort = c.sort;
            if (c.projection)
                options.projection = c.projection;
            const job = await exec(model.findOneAndUpdate(resolve(c.filter, now), update, options));
            return job ?? null;
        },
        async heartbeat(job, now) {
            if (!spec.heartbeat)
                return;
            const res = await exec(model.updateOne(spec.heartbeat.filter(job, now), { $set: resolve(spec.heartbeat.set, now) }, { timestamps: false }));
            if (res && res.matchedCount === 0)
                spec.heartbeat.onLost?.(job);
        },
        async complete(job, result, now) {
            if (!spec.complete)
                return;
            const u = { $set: resolve(spec.complete.set, job, result, now) };
            if (spec.complete.unset)
                u.$unset = spec.complete.unset;
            await exec(model.updateOne(spec.complete.filter ? spec.complete.filter(job) : id(job), u));
        },
        async release(job, now) {
            if (!spec.release)
                return;
            await exec(model.updateOne(spec.release.filter ? spec.release.filter(job) : id(job), { $set: resolve(spec.release.set, job, now) }));
        },
        async fail(job, error, now) {
            const f = spec.fail;
            if (!f)
                return;
            const field = f.attemptsField ?? 'attempts';
            const increment = f.incrementAttempts !== false;
            const attempts = attemptsOf(job, field) + (increment ? 1 : 0);
            const exhausted = f.maxAttempts !== undefined && attempts >= f.maxAttempts && !!f.exhausted;
            const u = {
                $set: exhausted ? resolve(f.exhausted.set, job, error, now) : resolve(f.set, job, error, now),
                ...(increment ? { $inc: { [field]: 1 } } : {}),
            };
            if (exhausted && f.exhausted.unset)
                u.$unset = f.exhausted.unset;
            await exec(model.updateOne(id(job), u));
            if (exhausted)
                await f.exhausted.onExhausted?.(job, error);
        },
    };
}
/**
 * One run per `windowMs` per key across instances, stored as `{ key, value: Date }` documents.
 * The first run of a key creates the document; a duplicate-key error means another instance won.
 */
function mongooseLockStore(model, fields = {}) {
    const keyField = fields.key ?? 'key';
    const valueField = fields.value ?? 'value';
    return {
        async acquire(key, windowMs, now) {
            const cutoff = new Date(now.getTime() - windowMs);
            const won = await exec(model.findOneAndUpdate({ [keyField]: key, [valueField]: { $lte: cutoff } }, { $set: { [valueField]: now } }, { returnDocument: 'before' }));
            if (won)
                return true;
            if (!model.create)
                return false;
            try {
                await model.create({ [keyField]: key, [valueField]: now });
                return true;
            }
            catch (e) {
                if (e?.code === 11000)
                    return false;
                throw e;
            }
        },
    };
}
//# sourceMappingURL=mongoose.js.map