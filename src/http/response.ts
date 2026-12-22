import { STATUS_CODES } from "node:http";
import type { FastifyInstance, FastifyRequest } from "fastify";
import { JobFailure, IDENTIFIER, record, UUID, type FailureKind } from "../jobs/model.js";

const statusByKind: Record<FailureKind, number> = {
  invalid: 400,
  unauthorized: 401,
  missing: 404,
  conflict: 409,
  expired: 410,
  limit: 413,
  unsupportedMedia: 415,
  unsupported: 422,
  quota: 429,
  unavailable: 503,
};

/** Fastify と業務のエラーを既存 REST 形式へ写し、内部情報を返さない。 */
export function registerErrorResponses(app: FastifyInstance): void {
  // 業務エラーと入力検証を公開コードに対応付け、その他の障害の詳細を公開しない。
  app.setErrorHandler((error, request, reply) => {
    const details = record(error);
    const frameworkStatus = details.statusCode;
    const badRequest = typeof frameworkStatus === "number" && frameworkStatus >= 400 && frameworkStatus < 500;
    const status = error instanceof JobFailure ? statusByKind[error.kind] : badRequest ? frameworkStatus : 503;

    // 同じ本文エラーでも、開始と再試行の選択不正はクライアント側で区別する。
    const invalidSelection = details.validationContext === "body" &&
      /\/(start|retry)$/.test(request.routeOptions.url ?? "");
    const code = error instanceof JobFailure ? error.code
      : status === 413 ? "INPUT_LIMIT_EXCEEDED"
      : status === 415 ? "UNSUPPORTED_MEDIA_TYPE"
      : invalidSelection ? "INVALID_SELECTION" : badRequest ? "INVALID_REQUEST" : "TEMPORARILY_UNAVAILABLE";

    if (!(error instanceof JobFailure) && !badRequest) console.error("Unexpected webtoon REST operation failure");
    // 上限時だけ、認証済み所有者が開いているジョブを案内する。原本名や署名 URL は含めない。
    const openJobIds = error instanceof JobFailure && error.kind === "quota" ? error.openJobIds : undefined;
    return reply.code(status).send(envelope(status, { ...errorBody(request, code), openJobIds }));
  });
  app.setNotFoundHandler((request, reply) => {
    return reply.code(404).send(envelope(404, errorBody(request, "NOT_FOUND")));
  });
}

// Java UUID と同じパス表現に統一する。
export function id(value: string): string {
  if (!UUID.test(value)) throw new JobFailure("invalid", "INVALID_REQUEST");
  return value.toLowerCase();
}

// key は変更系 API の単一 Idempotency-Key を検証して返す。未設定や形式違反は 400 になる。
export function key(request: FastifyRequest): string {
  const value = request.headers["idempotency-key"];
  if (typeof value !== "string" || !IDENTIFIER.test(value)) throw new JobFailure("invalid", "INVALID_REQUEST");
  return value;
}

// 現在のクライアントが参照する共通 REST envelope の形式を維持する。
export function envelope(status: number, body: unknown) {
  const createDate = new Date(Date.now() + 9 * 60 * 60 * 1_000).toISOString().slice(0, 19).replace("T", " ");
  return { resultCode: status, message: STATUS_CODES[status] ?? "Unknown", body, guid: null, createDate };
}

// 既存のエラー本文と同じ path・trace を返し、クエリの署名を取り除く。
function errorBody(request: FastifyRequest, errorCode: string) {
  return { errorCode, path: request.url.split("?", 1)[0], trace: "" };
}
