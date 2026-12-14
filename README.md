# @codeinkit/worker-trigger

Background triggers for [`@codeinkit/flows`](https://www.npmjs.com/package/@codeinkit/flows).
Where `@codeinkit/http-trigger` runs a flow for an HTTP request, this runs a flow on a timer
(`interval`) or for each job it claims from a queue (`queue`). The trigger is declared in the
flow file, next to the array it drives, so reading the flow tells you when it runs.

```ts
// src/flows/billing/reconciliation.ts  → flow name "billing/reconciliation"
export const triggers = [{
  type: 'interval',
  every: 15 * 60_000,                     // tick
  jitter: 60 * 60_000,                    // spread instances apart at boot
  lock: { key: 'reconciliation', windowMs: 24 * 60 * 60_000 },   // one real run a day, cluster-wide
}];
export default [loadDueSubscriptions, reconcileEach, report];
```

```ts
// src/flows/account/process_account_deletion.ts
import { mongooseQueueStore } from '@codeinkit/worker-trigger';
export const triggers = [{
  type: 'queue',
  every: 30_000,
  enabled: 'PROCESS_ACCOUNT_DELETION',    // env var that must be 'true' on this instance
  store: (unsafe) => mongooseQueueStore(unsafe.models.Account, {
    claim: { filter: { deletionStatus: 'pending' }, set: { deletionStatus: 'processing' }, inc: { deletionAttempts: 1 } },
    stale: { filter: (now) => ({ deletionStatus: 'processing', updatedAt: { $lte: new Date(now.getTime() - 15 * 60_000) } }), set: { deletionStatus: 'pending' } },
    release: { set: { deletionStatus: 'pending' } },
    fail: { attemptsField: 'deletionAttempts', maxAttempts: 5, set: { deletionStatus: 'pending' }, exhausted: { set: { deletionStatus: 'failed' } } },
  }),
  input: (account) => ({ accountId: String(account._id) }),
}];
export default [loadAccount, cancelSubscription, deleteOwnedData, deleteAccountDocument];
```

```ts
import { WorkerTrigger, mongooseLockStore } from '@codeinkit/worker-trigger';

const workers = new WorkerTrigger(flows, unsafe, {
  logger,
  locks: mongooseLockStore(unsafe.models.GlobalSettings),
});
await workers.registerFolder(path.join(__dirname, 'src/flows'));
workers.start();          // throws if a declared flow is not registered — never spins on a no-op
```

## interval

| field | meaning |
|---|---|
| `every` | ms between ticks |
| `enabled` | `true`/`false` or an env var name that must equal `'true'`; a disabled worker logs once at start |
| `jitter` | random delay before the first tick, up to this many ms |
| `runOnStart` | run once immediately (after the jitter) |
| `lock` | `{ key, windowMs }` acquired from `options.locks` before each run; skipped when another instance holds it |
| `input` | `() => data` merged into the flow input (`requestId` is always set) |

A tick never overlaps a run that is still going (single-flight per worker).

## queue

Each tick: `store.reap(now)` → `store.claim(now)` → run the flow for the job → `store.complete`
(or `store.release` when the budget runs out, or `store.fail` when the flow throws).

| field | meaning |
|---|---|
| `store` | a `QueueStore`, or `(unsafe) => QueueStore` built from the boot context |
| `flow` | flow name, or `(job, unsafe) => name` to route per job; default: the declaring flow |
| `input` | `(job, unsafe) => data`; default `{ job }` |
| `context` | `(job, unsafe) => extra` keys merged into the run's context (always a copy of the boot context) |
| `until` | `'once'` (default), `'done'` (re-run until the result has `done: true`), or `(result) => boolean`; stops when `budgetMs` is spent |
| `budgetMs`, `maxLoops`, `pauseMs(result)` | budget, spin guard, pause between loops |
| `heartbeatMs` | call `store.heartbeat(job)` this often while the flow runs |
| `then`, `catch` | flows run after `complete` (`{ job, result }`) and after `fail` (`{ job, error }`); or `{ flow, input: (job, result \| error) => data }` |
| `dispatch` | `true`: the declaring flow runs first with `{ job }` and returns `{ flow, input?, skip? }`; the trigger then runs that flow. A name it returns that the engine does not know fails the job instead of silently completing it |

### QueueStore

```ts
interface QueueStore<Job> {
  reap?(now): Promise<void>;                     // requeue abandoned jobs
  claim(now): Promise<Job | null>;               // atomically take one
  heartbeat?(job, now): Promise<void>;           // prove ownership
  complete(job, result, now): Promise<void>;
  release(job, now): Promise<void>;              // budget spent, not done
  fail(job, error, now): Promise<void>;          // retry or park, your call
}
```

`mongooseQueueStore(model, spec)` builds one from a declarative spec over any model with
`findOneAndUpdate`/`updateOne` (claim, stale reap with attempt cap, heartbeat with lost-lease
callback, complete, release, fail with retry/exhaustion). `mongooseLockStore(model)` is a
`LockStore` over `{ key, value: Date }` documents.

## Runtime

- `start()` returns the stats and throws when a declared flow is not registered (`start({ onMissing: 'skip' })` logs and leaves those workers stopped instead); `stop()` clears every timer; `stats()` reports per worker
  `enabled`, `running`, `lastTickAt`, `lastClaimAt`, `lastRunAt`, `runs`, `failures` for
  health endpoints.
- `tick(flowName)` runs one tick on demand (admin "kick" endpoints, tests).
- `missingFlows()` lists declared flows the engine does not know.
- Every flow run gets `{ ...unsafe }`, never the boot object: whatever a flow writes into its
  context stays with that run.

## License

MIT
