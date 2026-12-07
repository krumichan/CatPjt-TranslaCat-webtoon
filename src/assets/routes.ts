import type { FastifyInstance } from "fastify";
import { JobFailure, JOBS, record } from "../jobs/model.js";
import { errorFrames, fileParams, ticketQuery } from "../http/schema.js";
import { id } from "../http/response.js";
import type { Jobs } from "../jobs/service.js";

const MAX_TRANSFERS = 4;
type Address = { jobId: string; objectId: string };

/** 署名チケット付きの原本・アップロードを登録し、転送上限をこのアプリ内で共有する。 */
export async function registerAssetRoutes(assets: FastifyInstance, deps: { jobs: Pick<Jobs, "original" | "upload">; allowedOrigins: ReadonlySet<string> }) {
  let transfers = 0;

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
      throw new JobFailure("missing", "NOT_FOUND");
    }
    return reply.header("Access-Control-Allow-Methods", "PUT")
      .header("Access-Control-Allow-Headers", "Content-Type").code(204).send();
  });
  assets.put<{ Params: Address; Body: AsyncIterable<Buffer> }>(`${path}/upload`, {
    schema: { params: fileParams, querystring: ticketQuery, response: errorFrames },
  }, async (request, reply) => {
    if (!request.body) throw new JobFailure("unsupportedMedia", "UNSUPPORTED_MEDIA_TYPE");
    if (transfers >= MAX_TRANSFERS) throw new JobFailure("quota", "QUOTA_EXCEEDED");

    // ストリームを読む間だけ枠を保持する。署名エラーや転送中断でも finally で枠を返す。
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
}
