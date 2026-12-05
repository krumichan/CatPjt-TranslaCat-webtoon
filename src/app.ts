import { timingSafeEqual } from "node:crypto";
import { STATUS_CODES } from "node:http";
import Fastify, { type FastifyRequest } from "fastify";
import { HttpFailure, IDENTIFIER, JOBS, record, UUID } from "./contracts.js";
import { Jobs } from "./jobs.js";
import {
  capabilityFrame, createBody, deletionFrame, errorFrames, fileParams, jobFrame, jobParams, lifecycleBody,
  lifecycleParams, lifecycleQuery, pageFrame, pageParams, readyFrame, selectionBody, ticketQuery,
} from "./routes-schema.js";
import { Worker } from "./worker.js";

const PRIVATE = "private, no-store";
const OWNER = /^[1-9][0-9]{0,18}$/;
const MAX_OWNER = 9_223_372_036_854_775_807n;
const MAX_TRANSFERS = 4;
type Address = { jobId: string; objectId: string };
type JobRoute = { jobId: string; pageId: string };

/** 認証境界を差し替え可能にし、ジョブプラグインへ確認済み ID だけを渡す。 */
export type ResolvePrincipal = (request: FastifyRequest) => string | null | Promise<string | null>;

declare module "fastify" {
  interface FastifyRequest {
    webtoonOwner: string;
  }
}

type Dependencies = {
  jobs: Jobs; worker: Worker; resolvePrincipal: ResolvePrincipal; lifecycleKey: Buffer;
  allowedOrigins: ReadonlySet<string>;
  readiness: () => Promise<void>;
};

/** REST 契約を維持し、ジョブ API は認証済みゲートウェイ、原本は署名チケットで保護する。 */
export function createApp(deps: Dependencies) {
  const app = Fastify({
    disableRequestLogging: true, exposeHeadRoutes: false, requestTimeout: 180_000,
    ajv: { customOptions: { coerceTypes: false, useDefaults: false, removeAdditional: false } },
  });
  let transfers = 0;
  app.addHook("onRequest", async (_request, reply) => {
    reply.header("Cache-Control", PRIVATE);
    reply.header("Referrer-Policy", "no-referrer");
    reply.header("X-Content-Type-Options", "nosniff");
  });
  app.setErrorHandler((error, request, reply) => {
    const details = record(error);
    const frameworkStatus = details.statusCode;
    const badRequest = typeof frameworkStatus === "number" && frameworkStatus >= 400 && frameworkStatus < 500;
    const status = error instanceof HttpFailure ? error.status : badRequest ? frameworkStatus : 503;
    const invalidSelection = details.validationContext === "body" &&
      /\/(start|retry)$/.test(request.routeOptions.url ?? "");
    const code = error instanceof HttpFailure ? error.code
      : status === 413 ? "INPUT_LIMIT_EXCEEDED"
      : status === 415 ? "UNSUPPORTED_MEDIA_TYPE"
      : invalidSelection ? "INVALID_SELECTION" : badRequest ? "INVALID_REQUEST" : "TEMPORARILY_UNAVAILABLE";
    if (!(error instanceof HttpFailure) && !badRequest) console.error("Unexpected webtoon REST operation failure");
    return reply.code(status).send(envelope(status, errorBody(request, code)));
  });
  app.setNotFoundHandler((request, reply) => {
    return reply.code(404).send(envelope(404, errorBody(request, "NOT_FOUND")));
  });

  // セッションの検証は既存 BE に任せ、署名付き原本ルートではそのセッションを要求しない。
  app.register(async (jobs) => {
    jobs.decorateRequest("webtoonOwner", "");
    jobs.addHook("onRequest", async (request) => {
      const owner = await deps.resolvePrincipal(request);
      if (!validOwner(owner)) throw new HttpFailure(401, "AUTH_REQUIRED");
      request.webtoonOwner = owner;
    });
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
        const body = await deps.jobs.change(request.webtoonOwner, jobId, action, key(request), request.body);
        if (action === "cancel") deps.worker.interrupt({ jobId });
        return reply.code(202).send(envelope(202, body));
      });
    }
  });

  // バイナリアップロードにだけストリームパーサーを適用し、認証前の全体読み込みを避ける。
  app.register(async (assets) => {
    assets.removeAllContentTypeParsers();
    assets.addContentTypeParser(
      ["application/zip", "image/png", "image/jpeg", "image/webp"],
      (_request, payload, done) => done(null, payload),
    );
    const path = `${JOBS}/:jobId/files/:objectId`;
    assets.addHook("onRequest", async (request, reply) => {
      const { origin } = request.headers;
      reply.header("Vary", "Origin");
      if (origin && deps.allowedOrigins.has(origin)) reply.header("Access-Control-Allow-Origin", origin);
    });
    assets.options(`${path}/upload`, { schema: { params: fileParams, response: errorFrames } }, async (request, reply) => {
      if (!request.headers.origin || !deps.allowedOrigins.has(request.headers.origin)) {
        throw new HttpFailure(404, "NOT_FOUND");
      }
      return reply.header("Access-Control-Allow-Methods", "PUT")
        .header("Access-Control-Allow-Headers", "Content-Type").code(204).send();
    });
    assets.put<{ Params: Address; Body: AsyncIterable<Buffer> }>(`${path}/upload`, {
      schema: { params: fileParams, querystring: ticketQuery, response: errorFrames },
    }, async (request, reply) => {
      if (!request.body) throw new HttpFailure(415, "UNSUPPORTED_MEDIA_TYPE");
      if (transfers >= MAX_TRANSFERS) throw new HttpFailure(429, "QUOTA_EXCEEDED");
      transfers += 1;
      try {
        const { jobId, objectId } = request.params;
        await deps.jobs.upload(id(jobId), id(objectId), record(request.query), request.headers["content-type"],
          request.body);
        return reply.code(204).send();
      } finally {
        transfers -= 1;
      }
    });
    assets.get<{ Params: Address }>(`${path}/original`, {
      schema: { params: fileParams, querystring: ticketQuery, response: errorFrames },
    }, async (request, reply) => {
      const { jobId, objectId } = request.params;
      const result = await deps.jobs.original(id(jobId), id(objectId), record(request.query));
      return reply.type(result.type).send(result.bytes);
    });
  });

  // 退会通知は公開ゲートウェイにルーティングせず、専用の内部認証を要求する。
  app.register(async (lifecycle) => {
    lifecycle.addHook("onRequest", async (request) => {
      if (!secretMatches(request.headers["x-webtoon-lifecycle-key"], deps.lifecycleKey)) {
        throw new HttpFailure(404, "NOT_FOUND");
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
          !Number.isFinite(Date.parse(requestedAtUtc))) throw new HttpFailure(400, "INVALID_REQUEST");
      const operationId = id(request.body.operationId);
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
  });
  app.get("/health/ready", { schema: { response: { 200: readyFrame, ...errorFrames } } }, async () => {
    await deps.readiness();
    return { status: "ready" };
  });
  return app;
}

// 管理ゲートウェイから依頼された所有者 ID を検証する。
function lifecycleOwner(account: string): string {
  if (!validOwner(account)) throw new HttpFailure(400, "INVALID_REQUEST");
  return account;
}

// 同じアカウント・操作 UUID の清掃状況だけを返す。
const deletionView = (ownerId: string, operationId: string, complete: boolean) =>
  ({ ownerId, operationId, complete, status: complete ? "COMPLETED" : "PENDING" });

/** BE のゲートウェイを既存セッション認証につなぎ、外部から偽造された ID を拒否する。 */
export function gatewayPrincipal(expected: Buffer): ResolvePrincipal {
  return (request) => {
    const account = request.headers["x-webtoon-principal"];
    return secretMatches(request.headers["x-webtoon-gateway-key"], expected) && validOwner(account) ? account : null;
  };
}

// JSON の浮動小数精度を経由せず、既存 Java long の正の範囲で比較する。
function validOwner(value: unknown): value is string {
  return typeof value === "string" && OWNER.test(value) && BigInt(value) <= MAX_OWNER;
}

// 比較するバイト長が異なる場合を処理し、シークレットの値をログへ出さない。
function secretMatches(value: unknown, expected: Buffer): boolean {
  if (typeof value !== "string") return false;
  const bytes = Buffer.from(value);
  return bytes.length === expected.length && timingSafeEqual(bytes, expected);
}

// Java UUID と同じパス表現に統一する。
function id(value: string): string {
  if (!UUID.test(value)) throw new HttpFailure(400, "INVALID_REQUEST");
  return value.toLowerCase();
}

// 変更系 API の既存 Idempotency-Key 形式を検証する。
function key(request: FastifyRequest): string {
  const value = request.headers["idempotency-key"];
  if (typeof value !== "string" || !IDENTIFIER.test(value)) throw new HttpFailure(400, "INVALID_REQUEST");
  return value;
}

// 現在のクライアントが参照する共通 REST envelope の形式を維持する。
function envelope(status: number, body: unknown) {
  const createDate = new Date(Date.now() + 9 * 60 * 60 * 1_000).toISOString().slice(0, 19).replace("T", " ");
  return { resultCode: status, message: STATUS_CODES[status] ?? "Unknown", body, guid: null, createDate };
}

// 既存のエラー本文と同じ path・trace を返し、クエリの署名を取り除く。
function errorBody(request: FastifyRequest, errorCode: string) {
  return { errorCode, path: request.url.split("?", 1)[0], trace: "" };
}
