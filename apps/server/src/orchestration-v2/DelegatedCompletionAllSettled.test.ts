import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  NodeId,
  type OrchestrationV2DomainEvent,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";

const instanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId, model: "gpt-5.1-codex" };
const adapter = {
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("No provider process needed for delegated completion tests"),
} as ProviderAdapter.ProviderAdapter["Service"];

const layerDatabase = SqlitePersistence.layerMemory;
const layerTest = Layer.mergeAll(
  layerDatabase,
  ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest), Layer.provide(layerDatabase)),
  EffectOutbox.layer.pipe(Layer.provide(layerDatabase)),
  ProviderReplayHarness.layerWithRegistry(
    { name: "delegated-all-settled" },
    ProviderAdapterRegistry.layerFromAdapters([adapter]),
    {
      databaseLayer: layerDatabase,
      runEffectWorker: false,
    },
  ),
);

const setupParentWithDelegates = (
  prefix: string,
  specs: ReadonlyArray<{
    readonly key: string;
    readonly task: string;
    readonly completionWake: "always" | "settled_only" | "all_settled";
  }>,
) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const parentThreadId = ThreadId.make(`thread:${prefix}:parent`);
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make(`${prefix}:create-parent`),
      threadId: parentThreadId,
      projectId: ProjectId.make("project:default"),
      title: `Parent ${prefix}`,
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`${prefix}:start-parent`),
      threadId: parentThreadId,
      messageId: MessageId.make(`message:${prefix}:parent`),
      text: "Delegate parallel work",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
    });
    const parentRun = (yield* projections.getThreadProjection(parentThreadId)).runs[0]!;
    for (const spec of specs) {
      yield* orchestrator.dispatch({
        type: "delegated_task.request",
        commandId: CommandId.make(`${prefix}:delegate:${spec.key}`),
        parentThreadId,
        parentRunId: parentRun.id,
        parentNodeId: parentRun.rootNodeId!,
        task: spec.task,
        completionWake: spec.completionWake,
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        createdBy: "agent",
        creationSource: "mcp",
      });
    }
    const subagents = (yield* projections.getThreadProjection(parentThreadId)).subagents;

    const awaitEvent = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
      orchestrator.streamDomainEvents.pipe(
        Stream.filter(predicate),
        Stream.take(1),
        Stream.runDrain,
        Effect.forkScoped,
      );

    const finishRun = (
      threadId: ThreadId,
      status: "completed" | "failed" = "completed",
      eventKey = `${prefix}:finish:${threadId}`,
    ) =>
      Effect.gen(function* () {
        const now = yield* DateTime.now;
        const proj = yield* projections.getThreadProjection(threadId);
        const run = proj.runs[0]!;
        const event: OrchestrationV2DomainEvent = {
          id: EventId.make(`event:${eventKey}`),
          type: "run.updated",
          threadId,
          runId: run.id,
          occurredAt: now,
          payload: { ...run, status, completedAt: now },
        };
        yield* eventSink.write({ events: [event] });
      });

    const getProj = () => projections.getThreadProjection(parentThreadId);
    return {
      orchestrator,
      projections,
      eventSink,
      parentThreadId,
      parentRun,
      subagents,
      awaitEvent,
      finishRun,
      getProj,
    };
  });

it.effect(
  "all_settled holds wake until all sibling delegates finish, then wakes once with all taskIds",
  () =>
    Effect.gen(function* () {
      const { parentThreadId, parentRun, subagents, awaitEvent, finishRun, getProj } =
        yield* setupParentWithDelegates("basic-batch", [
          { key: "a", task: "Task A", completionWake: "all_settled" },
          { key: "b", task: "Task B", completionWake: "all_settled" },
        ]);
      const [taskA, taskB] = subagents as [(typeof subagents)[0], (typeof subagents)[0]];

      yield* finishRun(parentThreadId, "completed", "basic:parent-done");

      const taskASettled = yield* awaitEvent(
        (event) =>
          event.type === "subagent.updated" &&
          event.payload.id === taskA.id &&
          event.payload.status === "completed",
      );
      yield* finishRun(taskA.childThreadId!, "completed", "basic:childA-done");
      yield* Fiber.join(taskASettled);

      const afterA = yield* getProj();
      const afterATaskA = afterA.subagents.find((t) => t.id === taskA.id)!;
      assert.equal(afterATaskA.completionDelivery?.state, "pending");
      const afterAParentRun = afterA.runs.find((r) => r.id === parentRun.id)!;
      assert.isNull(afterAParentRun.delegatedCompletion?.delivery ?? null);
      assert.equal(afterA.messages.filter((m) => m.delegatedCompletion !== undefined).length, 0);

      const wakeCreated = yield* awaitEvent(
        (event) =>
          event.type === "message.updated" &&
          event.threadId === parentThreadId &&
          event.payload.delegatedCompletion !== undefined,
      );
      yield* finishRun(taskB.childThreadId!, "completed", "basic:childB-done");
      yield* Fiber.join(wakeCreated);

      const afterB = yield* getProj();
      const wakeMessages = afterB.messages.filter((m) => m.delegatedCompletion !== undefined);
      assert.equal(wakeMessages.length, 1);
      const deliveredTaskIds = wakeMessages[0]!.delegatedCompletion!.taskIds;
      assert.include(deliveredTaskIds, taskA.id);
      assert.include(deliveredTaskIds, taskB.id);
      assert.equal(deliveredTaskIds.length, 2);
      assert.equal(
        afterB.subagents.find((t) => t.id === taskA.id)?.completionDelivery?.state,
        "claimed",
      );
      assert.equal(
        afterB.subagents.find((t) => t.id === taskB.id)?.completionDelivery?.state,
        "claimed",
      );
    }).pipe(Effect.provide(layerTest)),
);

it.effect(
  "all_settled wakes once when all children finish while parent run is still live, then parent ends",
  () =>
    Effect.gen(function* () {
      const { parentThreadId, subagents, awaitEvent, finishRun, getProj } =
        yield* setupParentWithDelegates("fast-children", [
          { key: "a", task: "Fast A", completionWake: "all_settled" },
          { key: "b", task: "Fast B", completionWake: "all_settled" },
        ]);
      const [taskA, taskB] = subagents as [(typeof subagents)[0], (typeof subagents)[0]];

      const taskASettled = yield* awaitEvent(
        (event) =>
          event.type === "subagent.updated" &&
          event.payload.id === taskA.id &&
          event.payload.status === "completed",
      );
      const taskBSettled = yield* awaitEvent(
        (event) =>
          event.type === "subagent.updated" &&
          event.payload.id === taskB.id &&
          event.payload.status === "completed",
      );
      yield* finishRun(taskA.childThreadId!, "completed", "fast:childA-done");
      yield* finishRun(taskB.childThreadId!, "completed", "fast:childB-done");
      yield* Fiber.join(taskASettled);
      yield* Fiber.join(taskBSettled);

      const whileParentLive = yield* getProj();
      assert.equal(
        whileParentLive.messages.filter((m) => m.delegatedCompletion !== undefined).length,
        0,
      );
      assert.equal(
        whileParentLive.subagents.find((t) => t.id === taskA.id)?.completionDelivery?.state,
        "pending",
      );
      assert.equal(
        whileParentLive.subagents.find((t) => t.id === taskB.id)?.completionDelivery?.state,
        "pending",
      );

      const wakeCreated = yield* awaitEvent(
        (event) =>
          event.type === "message.updated" &&
          event.threadId === parentThreadId &&
          event.payload.delegatedCompletion !== undefined,
      );
      yield* finishRun(parentThreadId, "completed", "fast:parent-done");
      yield* Fiber.join(wakeCreated);

      const afterParentDone = yield* getProj();
      const wakeMessages = afterParentDone.messages.filter(
        (m) => m.delegatedCompletion !== undefined,
      );
      assert.equal(wakeMessages.length, 1);
      assert.include(wakeMessages[0]!.delegatedCompletion!.taskIds, taskA.id);
      assert.include(wakeMessages[0]!.delegatedCompletion!.taskIds, taskB.id);
    }).pipe(Effect.provide(layerTest)),
);

it.effect(
  "all_settled wakes with remaining completed sibling when the last active sibling is disposed",
  () =>
    Effect.gen(function* () {
      const { orchestrator, parentThreadId, subagents, awaitEvent, finishRun, getProj } =
        yield* setupParentWithDelegates("dispose-sibling", [
          { key: "a", task: "Done A", completionWake: "all_settled" },
          { key: "b", task: "Cancelled B", completionWake: "all_settled" },
        ]);
      const [taskA, taskB] = subagents as [(typeof subagents)[0], (typeof subagents)[0]];

      yield* finishRun(parentThreadId, "completed", "dispose:parent-done");

      const taskASettled = yield* awaitEvent(
        (event) =>
          event.type === "subagent.updated" &&
          event.payload.id === taskA.id &&
          event.payload.status === "completed",
      );
      yield* finishRun(taskA.childThreadId!, "completed", "dispose:childA-done");
      yield* Fiber.join(taskASettled);

      const afterA = yield* getProj();
      assert.equal(afterA.messages.filter((m) => m.delegatedCompletion !== undefined).length, 0);

      const wakeCreated = yield* awaitEvent(
        (event) =>
          event.type === "message.updated" &&
          event.threadId === parentThreadId &&
          event.payload.delegatedCompletion !== undefined,
      );
      yield* orchestrator.dispatch({
        type: "delegated_task.completion-delivery.dispose",
        commandId: CommandId.make("dispose:cancel-b"),
        parentThreadId,
        taskId: taskB.id as NodeId,
      });
      yield* Fiber.join(wakeCreated);

      const afterDispose = yield* getProj();
      const wakeMessages = afterDispose.messages.filter((m) => m.delegatedCompletion !== undefined);
      assert.equal(wakeMessages.length, 1);
      assert.deepEqual(wakeMessages[0]!.delegatedCompletion!.taskIds, [taskA.id]);
    }).pipe(Effect.provide(layerTest)),
);

it.effect("all_settled batches failed and completed siblings together once all settle", () =>
  Effect.gen(function* () {
    const { parentThreadId, subagents, awaitEvent, finishRun, getProj } =
      yield* setupParentWithDelegates("mixed-terminal", [
        { key: "a", task: "Failing A", completionWake: "all_settled" },
        { key: "b", task: "Passing B", completionWake: "all_settled" },
      ]);
    const [taskA, taskB] = subagents as [(typeof subagents)[0], (typeof subagents)[0]];

    yield* finishRun(parentThreadId, "completed", "mixed:parent-done");

    const taskAFailed = yield* awaitEvent(
      (event) =>
        event.type === "subagent.updated" &&
        event.payload.id === taskA.id &&
        event.payload.status === "failed",
    );
    yield* finishRun(taskA.childThreadId!, "failed", "mixed:childA-failed");
    yield* Fiber.join(taskAFailed);

    const afterA = yield* getProj();
    assert.equal(afterA.messages.filter((m) => m.delegatedCompletion !== undefined).length, 0);

    const wakeCreated = yield* awaitEvent(
      (event) =>
        event.type === "message.updated" &&
        event.threadId === parentThreadId &&
        event.payload.delegatedCompletion !== undefined,
    );
    yield* finishRun(taskB.childThreadId!, "completed", "mixed:childB-done");
    yield* Fiber.join(wakeCreated);

    const afterB = yield* getProj();
    const wakeMessages = afterB.messages.filter((m) => m.delegatedCompletion !== undefined);
    assert.equal(wakeMessages.length, 1);
    assert.include(wakeMessages[0]!.delegatedCompletion!.taskIds, taskA.id);
    assert.include(wakeMessages[0]!.delegatedCompletion!.taskIds, taskB.id);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("all_settled waits for grandchild delegated work before waking the parent", () =>
  Effect.gen(function* () {
    const {
      orchestrator,
      projections,
      eventSink,
      parentThreadId,
      subagents,
      awaitEvent,
      finishRun,
      getProj,
    } = yield* setupParentWithDelegates("grandchild-batch", [
      { key: "a", task: "Child A with grandchild", completionWake: "all_settled" },
      { key: "b", task: "Child B", completionWake: "all_settled" },
    ]);
    const [taskA, taskB] = subagents as [(typeof subagents)[0], (typeof subagents)[0]];

    const childAProj = yield* projections.getThreadProjection(taskA.childThreadId!);
    const childARun = childAProj.runs[0]!;
    yield* orchestrator.dispatch({
      type: "delegated_task.request",
      commandId: CommandId.make("grandchild-batch:delegate-grandchild"),
      parentThreadId: taskA.childThreadId!,
      parentRunId: childARun.id,
      parentNodeId: childARun.rootNodeId!,
      task: "Grandchild work",
      completionWake: "always",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      createdBy: "agent",
      creationSource: "mcp",
    });
    const grandchildTask = (yield* projections.getThreadProjection(taskA.childThreadId!))
      .subagents[0]!;

    yield* finishRun(parentThreadId, "completed", "grandchild:parent-done");

    const taskBSettled = yield* awaitEvent(
      (event) =>
        event.type === "subagent.updated" &&
        event.payload.id === taskB.id &&
        event.payload.status === "completed",
    );
    yield* finishRun(taskB.childThreadId!, "completed", "grandchild:childB-done");
    yield* finishRun(taskA.childThreadId!, "completed", "grandchild:childA-turn1-done");
    yield* Fiber.join(taskBSettled);

    const afterChildB = yield* getProj();
    assert.notEqual(afterChildB.subagents.find((t) => t.id === taskA.id)?.status, "completed");
    assert.equal(afterChildB.messages.filter((m) => m.delegatedCompletion !== undefined).length, 0);

    const followUpRunCreated = yield* awaitEvent(
      (event) =>
        event.type === "run.created" &&
        event.threadId === taskA.childThreadId! &&
        event.payload.id !== childARun.id,
    );
    yield* finishRun(grandchildTask.childThreadId!, "completed", "grandchild:gc-done");
    yield* Fiber.join(followUpRunCreated);

    const followUpRun = (yield* projections.getThreadProjection(taskA.childThreadId!)).runs.find(
      (r) => r.id !== childARun.id,
    )!;
    assert.isDefined(followUpRun);

    const wakeCreated = yield* awaitEvent(
      (event) =>
        event.type === "message.updated" &&
        event.threadId === parentThreadId &&
        event.payload.delegatedCompletion !== undefined,
    );
    const now = yield* DateTime.now;
    yield* eventSink.write({
      events: [
        {
          id: EventId.make("event:grandchild:childA-followup-done"),
          type: "run.updated",
          threadId: taskA.childThreadId!,
          runId: followUpRun.id,
          occurredAt: now,
          payload: { ...followUpRun, status: "completed", completedAt: now },
        },
      ],
    });
    yield* Fiber.join(wakeCreated);

    const afterAll = yield* getProj();
    const persistedA = afterAll.subagents.find((s) => s.id === taskA.id);
    assert.equal(persistedA?.completionWake, "always");
    assert.equal(persistedA?.completionWakeBatch, "all_settled");
    const wakeMessages = afterAll.messages.filter((m) => m.delegatedCompletion !== undefined);
    assert.equal(wakeMessages.length, 1);
    assert.include(wakeMessages[0]!.delegatedCompletion!.taskIds, taskA.id);
    assert.include(wakeMessages[0]!.delegatedCompletion!.taskIds, taskB.id);
  }).pipe(Effect.provide(layerTest)),
);
