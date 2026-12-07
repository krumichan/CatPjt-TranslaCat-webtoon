import { timingSafeEqual } from "node:crypto";
import type { FastifyInstance, FastifyRequest } from "fastify";
import { JobFailure } from "../jobs/model.js";

const OWNER = /^[1-9][0-9]{0,18}$/;
const MAX_OWNER = 9_223_372_036_854_775_807n;

/** 認証境界を差し替え可能にし、ジョブプラグインへ確認済み ID だけを渡す。 */
export type ResolvePrincipal = (request: FastifyRequest) => string | null | Promise<string | null>;

declare module "fastify" {
  interface FastifyRequest {
    webtoonOwner: string;
  }
}

/** ジョブスコープにログイン必須のフックを追加し、検証済み所有者を保持する。 */
export function requireOwner(scope: FastifyInstance, resolvePrincipal: ResolvePrincipal): void {
  scope.decorateRequest("webtoonOwner", "");
  scope.addHook("onRequest", async (request) => {
    const owner = await resolvePrincipal(request);
    if (!validOwner(owner)) throw new JobFailure("unauthorized", "AUTH_REQUIRED");

    request.webtoonOwner = owner;
  });
}

/** BE のゲートウェイを既存セッション認証につなぎ、外部から偽造された ID を拒否する。 */
export function gatewayPrincipal(expected: Buffer): ResolvePrincipal {
  return (request) => {
    const account = request.headers["x-webtoon-principal"];
    return secretMatches(request.headers["x-webtoon-gateway-key"], expected) && validOwner(account) ? account : null;
  };
}

// JSON の浮動小数精度を経由せず、既存 Java long の正の範囲で比較する。
export function validOwner(value: unknown): value is string {
  return typeof value === "string" && OWNER.test(value) && BigInt(value) <= MAX_OWNER;
}

// 比較するバイト長が異なる場合を処理し、シークレットの値をログへ出さない。
export function secretMatches(value: unknown, expected: Buffer): boolean {
  if (typeof value !== "string") return false;

  // UTF-8 のバイト長が一致する場合だけ比較する。長さが異なる場合は認証不一致として処理する。
  const bytes = Buffer.from(value);
  return bytes.length === expected.length && timingSafeEqual(bytes, expected);
}
