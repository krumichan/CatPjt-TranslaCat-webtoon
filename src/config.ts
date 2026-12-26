import { S3Client } from "@aws-sdk/client-s3";
import { PrivateAssets } from "./adapters/storage/private-assets.js";
import { R2Assets } from "./adapters/storage/r2-assets.js";
import type { AssetStorage } from "./jobs/ports.js";

// required は指定の環境変数を変換せず返す。未設定や空白だけなら変数名を含むエラーを起こす。
function required(name: string): string {
  const value = process.env[name];
  if (!value?.trim()) throw new Error(`${name} is required`);
  return value;
}

// 外部向け origin には HTTPS、隔離した開発環境にだけ loopback HTTP を許可する。
function origin(value: string, name: string, allowInternalHttp = false): URL {
  const url = new URL(value);
  // URL として解釈した後、認証情報や可変のパスが含まれないことを確認してホスト境界として使う。
  const loopback = ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname);
  if (
    !url.hostname ||
    url.username ||
    url.password ||
    url.search ||
    url.hash ||
    url.pathname !== "/" ||
    (url.protocol !== "https:" && !(url.protocol === "http:" && (loopback || allowInternalHttp)))
  ) {
    throw new Error(`${name} must be an HTTP(S) origin`);
  }
  return url;
}

// credential は指定した用途の環境変数を UTF-8 の資格情報にする。
// 32 バイトより短ければ起動時のエラーとし、値は診断に含めない。
function credential(name: string): Buffer {
  const bytes = Buffer.from(required(name));
  if (bytes.length < 32) throw new Error(`${name} must have at least 32 UTF-8 bytes`);
  return bytes;
}

// 開発用のファイルストレージと非公開 R2 を環境設定で選び、他サービスのストレージ設定を参照しない。
export function storage(): { assets: AssetStorage; close?: () => void } {
  const driver = process.env.WEBTOON_ASSET_DRIVER ?? "filesystem";
  if (driver === "filesystem") return { assets: new PrivateAssets(required("WEBTOON_ASSET_DIR")) };
  if (driver !== "r2") throw new Error("Invalid WEBTOON_ASSET_DRIVER");

  const account = required("WEBTOON_R2_ACCOUNT_ID");
  const bucket = required("WEBTOON_R2_BUCKET");
  if (!/^[0-9a-f]{32}$/.test(account) || !/^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$/.test(bucket)) {
    throw new Error("Invalid R2 account or bucket");
  }

  // アカウントとバケットを検証してから専用クライアントを作り、終了時に接続を破棄する処理を返す。
  const options = {
    endpoint: `https://${account}.r2.cloudflarestorage.com`, region: "auto", forcePathStyle: true,
    requestChecksumCalculation: "WHEN_REQUIRED", responseChecksumValidation: "WHEN_REQUIRED",
    credentials: {
      accessKeyId: required("WEBTOON_R2_ACCESS_KEY_ID"),
      secretAccessKey: required("WEBTOON_R2_SECRET_ACCESS_KEY"),
    },
  } as const;

  // 作成応答の喪失で空の転送を増やさないよう書き込みは一度だけ送る。読み取りと削除は再試行できる。
  const client = new S3Client({ ...options, maxAttempts: 2 });
  const writer = new S3Client({ ...options, maxAttempts: 1 });
  return {
    assets: new R2Assets(client, bucket, writer, account),
    close: () => {
      writer.destroy();
      client.destroy();
    },
  };
}

/** 起動前に接続先、バインド、アプリの各資格を検証する。 */
export function readConfiguration() {
  // 明示的に切り離す場合だけ OCR の接続情報を不要とする。未設定や誤記は起動時に検出する。
  const execution = required("WEBTOON_OCR_EXECUTION");
  if (execution !== "dedicated" && execution !== "disabled") {
    throw new Error("WEBTOON_OCR_EXECUTION must be dedicated or disabled");
  }

  const databaseUrl = required("WEBTOON_DATABASE_URL");
  const db = new URL(databaseUrl);
  if (db.protocol !== "mysql:" || db.pathname.length < 2 || db.search || db.hash) {
    throw new Error("WEBTOON_DATABASE_URL must identify a MySQL database");
  }

  const publicOrigin = origin(required("WEBTOON_PUBLIC_ORIGIN"), "WEBTOON_PUBLIC_ORIGIN");
  const ai = execution === "dedicated" ? {
    origin: origin(required("WEBTOON_AI_ORIGIN"), "WEBTOON_AI_ORIGIN", true),
    key: required("WEBTOON_AI_API_KEY"),
  } : undefined;

  // 保管済みの原本と退会処理の認証は OCR の有無にかかわらず検証する。
  const gatewayKey = credential("WEBTOON_GATEWAY_KEY");
  const lifecycleKey = credential("WEBTOON_LIFECYCLE_KEY");
  const assetKey = credential("WEBTOON_ASSET_SIGNING_KEY");
  if (new Set([gatewayKey, lifecycleKey, assetKey].map((key) => key.toString("hex"))).size !== 3) {
    throw new Error("WEBTOON_GATEWAY_KEY, WEBTOON_LIFECYCLE_KEY and WEBTOON_ASSET_SIGNING_KEY must differ");
  }

  const ca = process.env.WEBTOON_DATABASE_CA_PEM;
  const allowedOrigins = new Set((process.env.WEBTOON_ALLOWED_ORIGINS ?? "").split(",").filter(Boolean)
    .map((value) => origin(value.trim(), "WEBTOON_ALLOWED_ORIGINS").origin));
  const approvedLinks = new Set((process.env.WEBTOON_APPROVED_EPISODES ?? "").split(",").map((url) => url.trim()));
  const port = Number(process.env.WEBTOON_PORT ?? "3082");
  if (!Number.isInteger(port) || port < 1 || port > 65_535) throw new Error("Invalid WEBTOON_PORT");

  return { databaseUrl, publicOrigin, ai, gatewayKey, lifecycleKey, assetKey, ca, allowedOrigins, approvedLinks,
    port, host: process.env.WEBTOON_BIND ?? "127.0.0.1" };
}
