import { mongooseQueueStore, mongooseLockStore } from '../src';

function fakeModel() {
    return {
        findOneAndUpdate: jest.fn(),
        updateOne: jest.fn().mockResolvedValue({ matchedCount: 1 }),
        create: jest.fn(),
    };
}
const NOW = new Date('2026-10-12T10:00:00Z');

describe('mongooseQueueStore', () => {
    const spec = {
        claim: { filter: { status: 'queued' }, set: (now: Date) => ({ status: 'running', claimedAt: now }), sort: { createdAt: 1 } },
        stale: {
            filter: (now: Date) => ({ status: 'running', beatAt: { $lte: new Date(now.getTime() - 60_000) } }),
            set: { status: 'queued' }, inc: { attempts: 1 }, maxAttempts: 3,
            exhausted: { set: { status: 'failed' }, unset: { liveKey: '' } },
            onReaped: jest.fn(),
        },
        heartbeat: { filter: (job: any, _now: Date) => ({ _id: job._id, status: 'running' }), set: (now: Date) => ({ beatAt: now }), onLost: jest.fn() },
        complete: { set: (_job: any, result: any, now: Date) => ({ status: 'done', completedAt: now, sent: result.sent }) },
        release: { set: { status: 'queued' } },
        fail: { maxAttempts: 3, set: (_j: any, e: Error) => ({ status: 'queued', error: e.message }), exhausted: { set: (_j: any, e: Error) => ({ status: 'failed', error: e.message }), onExhausted: jest.fn() } },
    };

    it('claim is one atomic findOneAndUpdate with the resolved set, sort and new:true', async () => {
        const m = fakeModel();
        m.findOneAndUpdate.mockResolvedValue({ _id: 1 });
        const store = mongooseQueueStore(m, spec);
        expect(await store.claim(NOW)).toEqual({ _id: 1 });
        expect(m.findOneAndUpdate).toHaveBeenCalledWith({ status: 'queued' }, { $set: { status: 'running', claimedAt: NOW } }, { new: true, sort: { createdAt: 1 } });
        m.findOneAndUpdate.mockResolvedValue(null);
        expect(await store.claim(NOW)).toBeNull();
    });

    it('reap requeues a stale job, and parks it once attempts hit the cap', async () => {
        const m = fakeModel();
        const store = mongooseQueueStore(m, spec);
        m.findOneAndUpdate.mockResolvedValueOnce({ _id: 7, attempts: 1 });
        await store.reap!(NOW);
        expect(m.findOneAndUpdate.mock.calls[0][1]).toEqual({ $set: { status: 'queued' }, $inc: { attempts: 1 } });
        expect(m.updateOne).not.toHaveBeenCalled();
        expect(spec.stale.onReaped).toHaveBeenCalledWith({ _id: 7, attempts: 1 }, false);
        m.findOneAndUpdate.mockResolvedValueOnce({ _id: 8, attempts: 3 });
        await store.reap!(NOW);
        expect(m.updateOne).toHaveBeenCalledWith({ _id: 8 }, { $set: { status: 'failed' }, $unset: { liveKey: '' } });
        expect(spec.stale.onReaped).toHaveBeenCalledWith({ _id: 8, attempts: 3 }, true);
    });

    it('heartbeat writes without timestamps and reports a lost lease', async () => {
        const m = fakeModel();
        const store = mongooseQueueStore(m, spec);
        await store.heartbeat!({ _id: 1 }, NOW);
        expect(m.updateOne).toHaveBeenCalledWith({ _id: 1, status: 'running' }, { $set: { beatAt: NOW } }, { timestamps: false });
        expect(spec.heartbeat.onLost).not.toHaveBeenCalled();
        m.updateOne.mockResolvedValueOnce({ matchedCount: 0 });
        await store.heartbeat!({ _id: 1 }, NOW);
        expect(spec.heartbeat.onLost).toHaveBeenCalledWith({ _id: 1 });
    });

    it('complete, release and fail write the resolved updates; fail retries then exhausts', async () => {
        const m = fakeModel();
        const store = mongooseQueueStore(m, spec);
        await store.complete({ _id: 1 }, { sent: 5 }, NOW);
        expect(m.updateOne).toHaveBeenLastCalledWith({ _id: 1 }, { $set: { status: 'done', completedAt: NOW, sent: 5 } });
        await store.release({ _id: 1 }, NOW);
        expect(m.updateOne).toHaveBeenLastCalledWith({ _id: 1 }, { $set: { status: 'queued' } });
        await store.fail({ _id: 1, attempts: 1 }, new Error('x'), NOW);
        expect(m.updateOne).toHaveBeenLastCalledWith({ _id: 1 }, { $set: { status: 'queued', error: 'x' }, $inc: { attempts: 1 } });
        await store.fail({ _id: 1, attempts: 2 }, new Error('y'), NOW);
        expect(m.updateOne).toHaveBeenLastCalledWith({ _id: 1 }, { $set: { status: 'failed', error: 'y' }, $inc: { attempts: 1 } });
        expect(spec.fail.exhausted.onExhausted).toHaveBeenCalledWith({ _id: 1, attempts: 2 }, expect.any(Error));
    });
});

describe('mongooseLockStore', () => {
    it('wins when the stored value is older than the window, creates on first run, loses on duplicate key', async () => {
        const m = fakeModel();
        const locks = mongooseLockStore(m);
        m.findOneAndUpdate.mockResolvedValueOnce({ key: 'k' });
        expect(await locks.acquire('k', 1000, NOW)).toBe(true);
        expect(m.findOneAndUpdate).toHaveBeenCalledWith({ key: 'k', value: { $lte: new Date(NOW.getTime() - 1000) } }, { $set: { value: NOW } }, { returnDocument: 'before' });
        m.findOneAndUpdate.mockResolvedValueOnce(null);
        m.create.mockResolvedValueOnce({});
        expect(await locks.acquire('k', 1000, NOW)).toBe(true);
        m.findOneAndUpdate.mockResolvedValueOnce(null);
        m.create.mockRejectedValueOnce({ code: 11000 });
        expect(await locks.acquire('k', 1000, NOW)).toBe(false);
    });
});

describe('mongooseQueueStore — optional release/fail and attempt counting', () => {
    it('is a no-op without release/fail specs, and skips the increment when told the claim counted it', async () => {
        const m = fakeModel();
        const store = mongooseQueueStore(m, { claim: { filter: {} } });
        await store.release({ _id: 1 }, NOW);
        await store.fail({ _id: 1 }, new Error('x'), NOW);
        expect(m.updateOne).not.toHaveBeenCalled();
        const counted = mongooseQueueStore(m, { claim: { filter: {} }, fail: { attemptsField: 'deletionAttempts', maxAttempts: 6, incrementAttempts: false, set: { deletionStatus: 'pending' }, exhausted: { set: { deletionStatus: 'failed' } } } });
        await counted.fail({ _id: 1, deletionAttempts: 5 }, new Error('x'), NOW);
        expect(m.updateOne).toHaveBeenLastCalledWith({ _id: 1 }, { $set: { deletionStatus: 'pending' } });
        await counted.fail({ _id: 1, deletionAttempts: 6 }, new Error('x'), NOW);
        expect(m.updateOne).toHaveBeenLastCalledWith({ _id: 1 }, { $set: { deletionStatus: 'failed' } });
    });
});
