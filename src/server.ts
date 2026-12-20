import { createHmac, timingSafeEqual } from "node:crypto";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { SiteIngestionCoordinator } from "./queue/bullmq-coordinator.js";
import { LedgerStore, PoisonMessageError } from "./types.js";
import { normalizeCloudWebhook, type CloudWebhookBody } from "./wa/baileys-session-manager.js";

export type HttpServerDeps = {
  store: LedgerStore;
  coordinator: SiteIngestionCoordinator;
  webhookSecret?: string;
};

function sendJson(res: ServerResponse, statusCode: number, body: unknown): void {
  const payload = JSON.stringify(body);
  res.writeHead(statusCode, {
    "content-type": "application/json; charset=utf-8",
    "content-length": Buffer.byteLength(payload)
  });
  res.end(payload);
}

async function readRawBody(req: IncomingMessage, maxBytes: number = 1_048_576): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const chunk of req) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    total += buf.length;
    if (total > maxBytes) {
      throw new PoisonMessageError(`Payload exceeds ${maxBytes} bytes`);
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
  if (!headerValue || !headerValue.startsWith("sha256=")) {
    return false;
  }
  const provided = Buffer.from(headerValue.slice("sha256=".length), "hex");
  const expected = createHmac("sha256", secret).update(rawBody).digest();
  if (provided.length !== expected.length) {
    return false;
  }
  return timingSafeEqual(provided, expected);
}

export function createAppServer(deps: HttpServerDeps): Server {
  return createServer(async (req, res) => {
    try {
      const url = new URL(req.url ?? "/", "http://localhost");
      const method = req.method ?? "GET";

      if (method === "GET" && url.pathname === "/healthz") {
        sendJson(res, 200, { ok: true, service: "whatsapp-site-ingest-guard" });
        return;
      }

      if (method === "POST" && url.pathname === "/webhooks/whatsapp") {
        const raw = await readRawBody(req);
        if (deps.webhookSecret) {
          const sigHeader = req.headers["x-hub-signature-256"];
          const sig = Array.isArray(sigHeader) ? sigHeader[0] : sigHeader;
          if (!verifyWebhookSignature(raw, sig, deps.webhookSecret)) {
            sendJson(res, 401, { error: "Invalid webhook signature" });
            return;
          }
        }

        const parsedJson = JSON.parse(raw.toString("utf8")) as Record<string, unknown>;
        if (Array.isArray(parsedJson.entry)) {
          const tenantId = url.searchParams.get("tenantId") ?? "default-tenant";
          const defaultSiteId = url.searchParams.get("siteId") ?? "default-site";
          const events = normalizeCloudWebhook(parsedJson as CloudWebhookBody, {
            tenantId,
            defaultSiteId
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
        const summary = await deps.store.getSiteSummary(siteMatch[1]!, siteMatch[2]!);
        sendJson(res, 200, summary);
        return;
      }

      if (method === "GET" && url.pathname === "/dlq") {
        const tenantId = url.searchParams.get("tenantId") ?? undefined;
        const records = await deps.store.listDeadLetters(tenantId);
        sendJson(res, 200, { records });
        return;
      }

      const dlqReplayMatch = /^\/dlq\/([a-zA-Z0-9-]+)\/replay$/.exec(url.pathname);
      if (method === "POST" && dlqReplayMatch) {
        const replayed = await deps.coordinator.replayDeadLetter(dlqReplayMatch[1]!);
        sendJson(res, 202, { replayed: true, ...replayed });
        return;
      }

      sendJson(res, 404, { error: "Not found" });
    } catch (err) {
      if (err instanceof PoisonMessageError || err instanceof SyntaxError) {
        sendJson(res, 400, { error: err.message });
        return;
      }
      const message = err instanceof Error ? err.message : "Internal error";
      sendJson(res, 500, { error: message });
    }
  });
}
