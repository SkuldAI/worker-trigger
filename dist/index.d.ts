import type { FlowsLike, StartOptions, TriggerDeclaration, WorkerStats, WorkerTriggerOptions } from './types';
export * from './types';
export { mongooseQueueStore, mongooseLockStore } from './mongoose';
export type { MongooseQueueSpec, ModelLike } from './mongoose';
interface Worker {
    flow: string;
    trigger: TriggerDeclaration;
    stats: WorkerStats;
    timer?: NodeJS.Timeout;
    delay?: NodeJS.Timeout;
}
export declare class WorkerTrigger<Ctx extends Record<string, unknown> = Record<string, unknown>> {
    private readonly flows;
    private readonly unsafe;
    private readonly options;
    private readonly workers;
    private readonly env;
    private readonly logger;
    private readonly now;
    readonly instanceId: string;
    private started;
    constructor(flows: FlowsLike, unsafe: Ctx, options?: WorkerTriggerOptions);
    /** Declare a trigger for `flowName` by hand. */
    register(flowName: string, trigger: TriggerDeclaration): void;
    /** Scan `folder` for flow files exporting `interval`/`queue` triggers. Flow name = path relative to `folder`, no extension. */
    registerFolder(folder: string): Promise<void>;
    /** Flow names declared here that `flows` does not know. Checked at `start()`; empty is healthy. */
    missingFlows(): string[];
    /**
     * Start every worker. Throws when a declared flow is not registered: `flows.execute` on an
     * unknown name silently returns its input, which a loop would read as "done" and spin on.
     */
    start(options?: StartOptions): WorkerStats[];
    stop(): void;
    stats(): WorkerStats[];
    /** Run one tick of a worker now (tests, admin "kick" endpoints). Resolves when the tick finishes. */
    tick(w: Worker | string): Promise<void>;
    private needs;
    private find;
    private isEnabled;
    private runInterval;
    private runQueue;
    private settleFailure;
}
export default WorkerTrigger;
//# sourceMappingURL=index.d.ts.map