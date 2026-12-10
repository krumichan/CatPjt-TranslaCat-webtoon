import type { FastifyInstance } from "fastify";
import { JobFailure } from "../jobs/model.js";
import { capabilityFrame, deletionFrame, errorFrames, lifecycleBody, lifecycleParams, lifecycleQuery } from "../http/schema.js";
import { secretMatches, validOwner } from "../http/auth.js";
import { envelope, id } from "../http/response.js";
import type { Jobs } from "../jobs/service.js";
import type { Worker } from "../jobs/worker.js";

/** 専用認証下で退会受付と保管済みデータの消去状態を照会できるようにする。 */
export async function registerAccountRoutes(lifecycle: FastifyInstance, deps: { jobs: Pick<Jobs, "closeAccount" | "accountCleanupComplete">; worker: Pick<Worker, "interrupt">;
  lifecycleKey: Buffer; readiness: () => Promise<void> }) {
  lifecycle.addHook("onRequest", async (request) => {
    if (!secretMatches(request.headers["x-webtoon-lifecycle-key"], deps.lifecycleKey)) {
      throw new JobFailure("missing", "NOT_FOUND");
    }
  });
  const path = "/internal/v1/webtoon/accounts/:ownerId/delete";
  lifecycle.get("/internal/v1/webtoon/account-deletion/capability", {
    schema: { response: { 200: capabilityFrame, ...errorFrames } },
  }, async () => {
    await deps.readiness();
    return { ready: true, version: "webtoon-account-deletion-v1" };
  });
  lifecycle.post<{ Params: { ownerId: string }; Body: { operationId: string; requestedAtUtc: string } }>(path, {
    schema: { params: lifecycleParams, body: lifecycleBody, response: { 202: deletionFrame, ...errorFrames } },
  }, async (request, reply) => {
    const ownerId = lifecycleOwner(request.params.ownerId);
    const { requestedAtUtc } = request.body;
    if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?Z$/.test(requestedAtUtc) ||
        !Number.isFinite(Date.parse(requestedAtUtc))) throw new JobFailure("invalid", "INVALID_REQUEST");

    const operationId = id(request.body.operationId);
    // 永続フェンスが成立してから実行中の処理を中断する。後処理が残る場合は受付済みの進捗を返す。
    await deps.jobs.closeAccount(ownerId, { operationId, requestedAtUtc });
    deps.worker.interrupt({ owner: ownerId });
    const complete = await deps.jobs.accountCleanupComplete(ownerId, operationId);
    return reply.code(202).send(envelope(202, deletionView(ownerId, operationId, complete)));
  });
  lifecycle.get<{ Params: { ownerId: string }; Querystring: { operationId: string } }>(path, {
    schema: { params: lifecycleParams, querystring: lifecycleQuery, response: { 200: deletionFrame, ...errorFrames } },
  }, async (request) => {
    const ownerId = lifecycleOwner(request.params.ownerId);
    const operationId = id(request.query.operationId);
    const complete = await deps.jobs.accountCleanupComplete(ownerId, operationId);
    return envelope(200, deletionView(ownerId, operationId, complete));
  });
}

// 管理ゲートウェイから依頼された所有者 ID を検証する。
function lifecycleOwner(account: string): string {
  if (!validOwner(account)) throw new JobFailure("invalid", "INVALID_REQUEST");
  return account;
}

// 同じアカウント・操作 UUID の清掃状況だけを返す。
const deletionView = (ownerId: string, operationId: string, complete: boolean) =>
  ({ ownerId, operationId, complete, status: complete ? "COMPLETED" : "PENDING" });
