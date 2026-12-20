import { createHmac, timingSafeEqual } from "node:crypto";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { SiteIngestionCoordinator } from "./queue/bullmq-coordinator.js";
import {
  AuthorizationError,
  LedgerStore,
  PayloadTooLargeError,
  PoisonMessageError,
  TenantOrSiteIdSchema
} from "./types.js";
import { normalizeCloudWebhook, type CloudWebhookBody } from "./wa/baileys-session-manager.js";

export type HttpServerDeps = {
  store: LedgerStore;
  coordinator: SiteIngestionCoordinator;
  webhookSecret?: string;
  /** Map of Bearer token -> authorized tenantId (or "*" for platform admin). */
  apiTokens?: Record<string, string>;
  maxBodyBytes?: number;
};

function sendJson(res: ServerResponse, statusCode: number, body: unknown): void {
  const payload = JSON.stringify(body);
  res.writeHead(statusCode, {
    "content-type": "application/json; charset=utf-8",
    "content-length": Buffer.byteLength(payload)
  });
  res.end(payload);
}

async function readRawBody(req: IncomingMessage, maxBytes: number): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const chunk of req) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    total += buf.length;
    if (total > maxBytes) {
      throw new PayloadTooLargeError(`Payload exceeds ${maxBytes} bytes`);
    }
    chunks.push(buf);
  }
  return Buffer.concat(chunks);
}

export function verifyWebhookSignature(
  rawBody: Buffer,
  headerValue: string | undefined,
  secret: string
): boolean {
  if (!headerValue) {
    return false;
  }
  const match = /^sha256=([0-9a-f]{64})$/i.exec(headerValue.trim());
  if (!match) {
    return false;
  }
  const provided = Buffer.from(match[1]!, "hex");
  const expected = createHmac("sha256", secret).update(rawBody).digest();
  if (provided.length !== expected.length) {
    return false;
  }
  return timingSafeEqual(provided, expected);
}

function safeTokenEquals(a: string, b: string): boolean {
  const bufA = Buffer.from(a, "utf8");
  const bufB = Buffer.from(b, "utf8");
  if (bufA.length !== bufB.length) {
    return false;
  }
  return timingSafeEqual(bufA, bufB);
}

function authorizeCaller(
  req: IncomingMessage,
  apiTokens: Record<string, string> | undefined
): string | undefined {
  if (!apiTokens) {
    return undefined;
  }
  const authHeader = req.headers.authorization;
  const raw = Array.isArray(authHeader) ? authHeader[0] : authHeader;
  if (!raw || !raw.startsWith("Bearer ")) {
    throw new AuthorizationError("Missing Bearer authorization token", 401);
  }
  const presented = raw.slice("Bearer ".length).trim();
  for (const [token, tenantScope] of Object.entries(apiTokens)) {
    if (safeTokenEquals(presented, token)) {
      return tenantScope;
    }
  }
  throw new AuthorizationError("Invalid authorization token", 401);
}

function assertTenantScope(callerScope: string | undefined, targetTenantId: string): void {
  if (callerScope === undefined || callerScope === "*") {
    return;
  }
  if (callerScope !== targetTenantId) {
    throw new AuthorizationError(
      `Cross-tenant access denied: token scoped to ${callerScope}`,
      403
    );
  }
}

export function createAppServer(deps: HttpServerDeps): Server {
  const maxBodyBytes = deps.maxBodyBytes ?? 1_048_576;

  return createServer(async (req, res) => {
    try {
      const url = new URL(req.url ?? "/", "http://localhost");
      const method = req.method ?? "GET";

      if (method === "GET" && url.pathname === "/healthz") {
        sendJson(res, 200, { ok: true, service: "whatsapp-site-ingest-guard" });
        return;
      }

      if (method === "POST" && url.pathname === "/webhooks/whatsapp") {
        const contentType = req.headers["content-type"] ?? "";
        if (typeof contentType === "string" && !contentType.toLowerCase().includes("application/json")) {
          sendJson(res, 415, { error: "Content-Type must be application/json" });
          return;
        }

        const raw = await readRawBody(req, maxBodyBytes);
        if (deps.webhookSecret) {
          const sigHeader = req.headers["x-hub-signature-256"];
          const sig = Array.isArray(sigHeader) ? sigHeader[0] : sigHeader;
          if (!verifyWebhookSignature(raw, sig, deps.webhookSecret)) {
            sendJson(res, 401, { error: "Invalid webhook signature" });
            return;
          }
        }

        const parsedJson = JSON.parse(raw.toString("utf8")) as Record<string, unknown>;
        if (parsedJson && typeof parsedJson === "object" && Array.isArray(parsedJson.entry)) {
          const rawTenant = url.searchParams.get("tenantId") ?? "default-tenant";
          const rawSite = url.searchParams.get("siteId") ?? "default-site";
          const tCheck = TenantOrSiteIdSchema.safeParse(rawTenant);
          const sCheck = TenantOrSiteIdSchema.safeParse(rawSite);
          if (!tCheck.success || !sCheck.success) {
            throw new PoisonMessageError("Invalid tenantId or siteId query parameter");
          }

          const events = normalizeCloudWebhook(parsedJson as CloudWebhookBody, {
            tenantId: tCheck.data,
            defaultSiteId: sCheck.data
          });
          const queued = await Promise.all(events.map((e) => deps.coordinator.enqueueInbound(e)));
          sendJson(res, 202, { accepted: queued.length, jobs: queued.map((q) => q.jobId) });
          return;
        }

        const result = await deps.coordinator.enqueueInbound(parsedJson);
        sendJson(res, 202, { accepted: 1, shard: result.shard, jobId: result.jobId });
        return;
      }

      const siteMatch = /^\/sites\/([a-zA-Z0-9_-]+)\/([a-zA-Z0-9_-]+)\/summary$/.exec(url.pathname);
      if (method === "GET" && siteMatch) {
        const callerScope = authorizeCaller(req, deps.apiTokens);
        assertTenantScope(callerScope, siteMatch[1]!);
        const summary = await deps.store.getSiteSummary(siteMatch[1]!, siteMatch[2]!);
        sendJson(res, 200, summary);
        return;
      }

      if (method === "GET" && url.pathname === "/dlq") {
        const callerScope = authorizeCaller(req, deps.apiTokens);
        const requestedTenant = url.searchParams.get("tenantId") ?? undefined;
        let effectiveTenant = requestedTenant;
        if (callerScope !== undefined && callerScope !== "*") {
          if (requestedTenant && requestedTenant !== callerScope) {
            throw new AuthorizationError("Cross-tenant DLQ read denied", 403);
          }
          effectiveTenant = callerScope;
        }
        const records = await deps.store.listDeadLetters(effectiveTenant);
        sendJson(res, 200, { records });
        return;
      }

      const dlqReplayMatch = /^\/dlq\/([a-zA-Z0-9-]+)\/replay$/.exec(url.pathname);
      if (method === "POST" && dlqReplayMatch) {
        const callerScope = authorizeCaller(req, deps.apiTokens);
        const replayed = await deps.coordinator.replayDeadLetter(dlqReplayMatch[1]!, callerScope);
        sendJson(res, 202, { replayed: true, ...replayed });
        return;
      }

      sendJson(res, 404, { error: "Not found" });
    } catch (err) {
      if (err instanceof AuthorizationError) {
        sendJson(res, err.statusCode, { error: err.message });
        return;
      }
      if (err instanceof PayloadTooLargeError) {
        sendJson(res, 413, { error: err.message });
        return;
      }
      if (err instanceof PoisonMessageError || err instanceof SyntaxError) {
        sendJson(res, 400, { error: err.message });
        return;
      }
      const message = err instanceof Error ? err.message : "Internal error";
      sendJson(res, 500, { error: message });
    }
  });
}
