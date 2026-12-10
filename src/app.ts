import Fastify from "fastify";
import { registerAccountRoutes } from "./accounts/routes.js";
import { registerAssetRoutes } from "./assets/routes.js";
import type { ResolvePrincipal } from "./http/auth.js";
import { registerErrorResponses } from "./http/response.js";
import { errorFrames, readyFrame } from "./http/schema.js";
import { registerJobRoutes } from "./jobs/routes.js";
import type { Jobs } from "./jobs/service.js";
import type { Worker } from "./jobs/worker.js";

const PRIVATE = "private, no-store";

type Dependencies = {
  jobs: Jobs; worker: Worker; resolvePrincipal: ResolvePrincipal; lifecycleKey: Buffer;
  allowedOrigins: ReadonlySet<string>;
  readiness: () => Promise<void>;
};

/**
 * ジョブ・ワーカー・認証を注入して Webtoon の HTTP アプリを組み立てる。
 * ジョブ API は確認済みの所有者、原本取得は署名チケットを境界とする。
 * 呼び出し側が listen と close を管理する。
 */
export function createApp(deps: Dependencies) {
  // 入力の型と項目を暗黙に変更せず、制約に違反したリクエストは検証エラーにする。
  const app = Fastify({
    disableRequestLogging: true,
    exposeHeadRoutes: false,
    requestTimeout: 180_000,
    ajv: { customOptions: { coerceTypes: false, useDefaults: false, removeAdditional: false } },
  });

  // 個人データを扱うレスポンスを共有キャッシュ・参照元情報に残さない。
  app.addHook("onRequest", async (_request, reply) => {
    reply.header("Cache-Control", PRIVATE);
    reply.header("Referrer-Policy", "no-referrer");
    reply.header("X-Content-Type-Options", "nosniff");
  });

  // ルート境界ごとに認証・コンテンツ型・公開範囲を独立させる。
  registerErrorResponses(app);
  app.register(registerJobRoutes, deps);
  app.register(registerAssetRoutes, deps);
  app.register(registerAccountRoutes, deps);
  app.get("/health/ready", { schema: { response: { 200: readyFrame, ...errorFrames } } }, async () => {
    await deps.readiness();
    return { status: "ready" };
  });
  return app;
}
