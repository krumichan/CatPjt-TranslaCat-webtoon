import type { FastifyInstance } from "fastify";
import { JOBS } from "./model.js";
import { createBody, errorFrames, jobFrame, jobParams, pageFrame, pageParams, selectionBody } from "../http/schema.js";
import { requireOwner, type ResolvePrincipal } from "../http/auth.js";
import { envelope, id, key } from "../http/response.js";
import type { Jobs } from "./service.js";
import type { Worker } from "./worker.js";

type JobRoute = { jobId: string; pageId: string };

/** ログイン所有者のジョブ操作を登録する。子スコープ内でセッションを確認する。 */
export async function registerJobRoutes(jobs: FastifyInstance, deps: { jobs: Jobs; worker: Pick<Worker, "interrupt">; resolvePrincipal: ResolvePrincipal }) {
  requireOwner(jobs, deps.resolvePrincipal);
  jobs.post(JOBS, { schema: { body: createBody, response: { 201: jobFrame, ...errorFrames } } }, async (request, reply) => {
    const body = await deps.jobs.create(request.webtoonOwner, key(request), request.body);
    return reply.code(201).send(envelope(201, body));
  });
  jobs.get<{ Params: JobRoute }>(`${JOBS}/:jobId`, {
    schema: { params: jobParams, response: { 200: jobFrame, ...errorFrames } },
  }, async (request) => {
    const body = await deps.jobs.get(request.webtoonOwner, id(request.params.jobId));
    return envelope(200, body);
  });
  jobs.get<{ Params: JobRoute }>(`${JOBS}/:jobId/pages/:pageId`, {
    schema: { params: pageParams, response: { 200: pageFrame, ...errorFrames } },
  }, async (request) => {
    const { jobId, pageId } = request.params;
    const body = await deps.jobs.page(request.webtoonOwner, id(jobId), id(pageId));
    return envelope(200, body);
  });
  for (const action of ["prepare", "start", "cancel", "retry"] as const) {
    jobs.post<{ Params: JobRoute }>(`${JOBS}/:jobId/${action}`, {
      schema: {
        params: jobParams, body: action === "start" || action === "retry" ? selectionBody : undefined,
        response: { 202: jobFrame, ...errorFrames },
      },
    }, async (request, reply) => {
      const jobId = id(request.params.jobId);
      // 状態変更を受け付けてから中断を通知し、失敗した取消でワーカーを止めない。
      const body = await deps.jobs.change(
        request.webtoonOwner,
        jobId,
        action,
        key(request),
        request.body
      );
      if (action === "cancel") deps.worker.interrupt({ jobId });
      return reply.code(202).send(envelope(202, body));
    });
  }
}
