import { UUID } from "../jobs/model.js";

const text = { type: "string" };
const integer = { type: "integer" };
const uuid = { type: "string", pattern: UUID.source };

export const jobParams = {
  type: "object", required: ["jobId"], properties: { jobId: uuid }, additionalProperties: false,
};
export const pageParams = {
  type: "object", required: ["jobId", "pageId"], properties: { jobId: uuid, pageId: uuid }, additionalProperties: false,
};
export const fileParams = {
  type: "object", required: ["jobId", "objectId"], properties: { jobId: uuid, objectId: uuid },
  additionalProperties: false,
};
export const ticketQuery = {
  type: "object", properties: { expires: text, ticket: text },
};

// 形式別の互換エラーはドメインで判定する。ここでは JSON の基本型だけを扱う。
export const createBody = {
  type: "object", required: ["sourceLanguage", "targetLanguage", "source"],
  properties: { sourceLanguage: text, targetLanguage: text, source: { type: "object" } },
};
export const selectionBody = {
  type: "object", required: ["pageIds", "revision"],
  properties: { pageIds: { type: "array", minItems: 1, maxItems: 100, items: uuid }, revision: integer },
};
export const lifecycleParams = {
  type: "object", required: ["ownerId"], properties: { ownerId: text }, additionalProperties: false,
};
export const lifecycleBody = {
  type: "object", required: ["operationId", "requestedAtUtc"],
  properties: { operationId: uuid, requestedAtUtc: { type: "string", maxLength: 40 } },
};
export const lifecycleQuery = { type: "object", required: ["operationId"], properties: { operationId: uuid } };

const failure = {
  type: "object", required: ["code", "stage", "retryable"],
  properties: { code: text, stage: text, retryable: { type: "boolean" } },
};
const summary = {
  type: "object", required: ["pageId", "order", "state", "fileName"],
  properties: { pageId: uuid, order: integer, state: text, fileName: text, failure },
};
const segment = {
  type: "object",
  required: ["segmentId", "readingOrder", "sourceText", "translatedText", "polygon", "confidence", "writingMode",
    "needsReview"],
  properties: {
    segmentId: text, readingOrder: integer, sourceText: text, translatedText: { type: ["string", "null"] },
    polygon: { type: "array", items: { type: "array", items: { type: "number" } } },
    confidence: { type: ["number", "null"] }, writingMode: text, needsReview: { type: "boolean" },
  },
};

// DTO の既存フィールドだけをシリアライズし、ストレージ名、所有者、実行権の誤公開を防ぐ。
const jobView = {
  type: "object",
  required: ["jobId", "sourceKind", "sourceLanguage", "targetLanguage", "status", "revision", "expiresAt",
    "pages", "counts", "inputIssues"],
  properties: {
    jobId: uuid, sourceKind: text, sourceLanguage: text, targetLanguage: text, status: text, revision: integer,
    expiresAt: text, uploadComplete: { type: "boolean" }, pages: { type: "array", items: summary }, failure,
    counts: { type: "object", properties: {
      pending: integer, running: integer, ready: integer, noText: integer, failed: integer, cancelled: integer,
    } },
    uploads: { type: "array", items: {
      type: "object", properties: {
        clientFileId: text, method: text, url: text, headers: { type: "object", additionalProperties: text },
        expiresAt: text,
      },
    } },
    inputIssues: { type: "array", items: {
      type: "object", properties: { fileName: text, code: text, clientFileId: text },
    } },
    attribution: {
      type: "object", properties: {
        title: text, creator: text, sourceURL: text, licenseName: text, licenseURL: text, changes: text,
      },
    },
  },
};
const pageView = {
  type: "object", required: [...summary.required, "segments"],
  properties: {
    ...summary.properties, originalURL: text, assetExpiresAt: text, widthPx: integer, heightPx: integer,
    ocrContractVersion: integer, segments: { type: "array", items: segment },
  },
};

// 共通レスポンスの本文スキーマだけを操作ごとに差し替える。
function envelope(body: object) {
  return {
    type: "object", required: ["resultCode", "message", "body"],
    properties: { resultCode: integer, message: text, body, guid: { type: ["string", "null"] }, createDate: text },
  };
}

export const jobFrame = envelope(jobView);
export const pageFrame = envelope(pageView);
export const deletionFrame = envelope({
  type: "object", required: ["operationId", "ownerId", "status", "complete"],
  properties: { operationId: uuid, ownerId: text, status: text, complete: { type: "boolean" } },
});
export const errorFrames = {
  "4xx": envelope({ type: "object", properties: {
    errorCode: text, path: text, trace: text, openJobIds: { type: "array", items: uuid },
  } }),
  "5xx": envelope({ type: "object", properties: { errorCode: text, path: text, trace: text } }),
};
export const readyFrame = {
  type: "object", required: ["status"], properties: { status: text },
};
export const capabilityFrame = {
  type: "object", required: ["ready", "version"], properties: { ready: { type: "boolean" }, version: text },
};
