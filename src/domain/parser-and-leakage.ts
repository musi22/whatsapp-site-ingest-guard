import {
  MaterialBalance,
  ParsedSiteAction,
  PoisonMessageError,
  WhatsAppInboundEvent
} from "../types.js";

const DEFAULT_REFERENCE_UNIT_PRICES_MINOR: Record<string, number> = {
  cement: 40_000, // 400.00 INR/bag in paise
  steel_rod: 650_000, // 6,500.00 INR/unit
  sand: 180_000,
  bricks: 900
};

/**
 * Deterministic fallback parser for WhatsApp construction site messages
 * (e.g. "DELIVERY_IN 50 bags cement @400" or "VENDOR_INVOICE 60 bags cement total 24000").
 */
export function parseSiteAction(event: WhatsAppInboundEvent): ParsedSiteAction {
  if (event.structuredAction) {
    const unitPriceMinor =
      event.structuredAction.unitPriceMinor ??
      DEFAULT_REFERENCE_UNIT_PRICES_MINOR[event.structuredAction.materialCode.toLowerCase()] ??
      0;
    const invoicedAmountMinor =
      event.structuredAction.invoicedAmountMinor ??
      Math.round(event.structuredAction.quantity * unitPriceMinor);
    return {
      ...event.structuredAction,
      materialCode: event.structuredAction.materialCode.toLowerCase(),
      unitPriceMinor,
      invoicedAmountMinor
    };
  }

  const pattern =
    /^(DELIVERY_IN|ISSUE_OUT|VENDOR_INVOICE|STOCK_AUDIT)\s+(\d+(?:\.\d+)?)\s+(bags|tons|pcs|liters)\s+([a-zA-Z0-9_-]+)(?:\s+@(\d+))?(?:\s+total\s+(\d+))?$/i;
  const match = pattern.exec(event.rawText.trim());
  if (!match) {
    throw new PoisonMessageError(
      `Unparseable site message from ${event.senderPhone}: "${event.rawText.slice(0, 80)}"`
    );
  }

  const eventType = match[1]!.toUpperCase() as ParsedSiteAction["eventType"];
  const quantity = Number(match[2]);
  const unit = match[3]!.toLowerCase() as ParsedSiteAction["unit"];
  const materialCode = match[4]!.toLowerCase();

  if (!Number.isFinite(quantity) || quantity < 0) {
    throw new PoisonMessageError(`Invalid quantity in message ${event.providerMessageId}`);
  }

  const parsedUnitPriceMinor = match[5]
    ? Number(match[5]) * 100
    : DEFAULT_REFERENCE_UNIT_PRICES_MINOR[materialCode] ?? 0;
  const invoicedAmountMinor = match[6]
    ? Number(match[6]) * 100
    : Math.round(quantity * parsedUnitPriceMinor);

  return {
    eventType,
    materialCode,
    unit,
    quantity,
    unitPriceMinor: parsedUnitPriceMinor,
    invoicedAmountMinor
  };
}

export type InventoryTransitionResult = {
  nextBalance: MaterialBalance;
  deltaQty: number;
  expectedAmountMinor: number;
  leakageMinor: number;
  leakageReason: string | null;
};

/**
 * Pure domain invariant evaluator for construction-site stock & revenue leakage.
 * Detects:
 * 1) Unverified vendor over-billing (claimed_billed_qty > verified_received_qty)
 * 2) Unaccounted negative stock / pilferage (ISSUE_OUT > current on_hand_qty)
 * 3) Audit shrinkage (physical STOCK_AUDIT < recorded on_hand_qty)
 */
export function evaluateSiteTransition(
  current: MaterialBalance | undefined,
  tenantId: string,
  siteId: string,
  action: ParsedSiteAction
): InventoryTransitionResult {
  const base: MaterialBalance = current
    ? { ...current }
    : {
        tenantId,
        siteId,
        materialCode: action.materialCode,
        unit: action.unit,
        onHandQty: 0,
        verifiedReceivedQty: 0,
        claimedBilledQty: 0
      };

  if (base.unit !== action.unit) {
    throw new PoisonMessageError(
      `Unit mismatch for ${action.materialCode} on site ${siteId}: expected ${base.unit}, got ${action.unit}`
    );
  }

  let deltaQty = 0;
  let expectedAmountMinor = 0;
  let leakageMinor = 0;
  let leakageReason: string | null = null;

  switch (action.eventType) {
    case "DELIVERY_IN": {
      deltaQty = action.quantity;
      base.onHandQty += action.quantity;
      base.verifiedReceivedQty += action.quantity;
      expectedAmountMinor = Math.round(action.quantity * action.unitPriceMinor);
      break;
    }
    case "ISSUE_OUT": {
      deltaQty = -action.quantity;
      if (action.quantity > base.onHandQty) {
        const shortfall = action.quantity - base.onHandQty;
        leakageMinor = Math.round(shortfall * action.unitPriceMinor);
        leakageReason = `NEGATIVE_STOCK_ISSUE: issued ${action.quantity} ${action.unit} of ${action.materialCode} with only ${base.onHandQty} on hand (unverified shortfall=${shortfall})`;
        base.onHandQty = 0;
      } else {
        base.onHandQty -= action.quantity;
      }
      break;
    }
    case "VENDOR_INVOICE": {
      const priorOverbilled = Math.max(0, base.claimedBilledQty - base.verifiedReceivedQty);
      base.claimedBilledQty += action.quantity;
      const newOverbilled = Math.max(0, base.claimedBilledQty - base.verifiedReceivedQty);
      const newlyOverbilledQty = newOverbilled - priorOverbilled;

      const verifiedBillableQty = Math.max(0, action.quantity - newlyOverbilledQty);
      expectedAmountMinor = Math.round(verifiedBillableQty * action.unitPriceMinor);
      if (action.invoicedAmountMinor > expectedAmountMinor) {
        leakageMinor = action.invoicedAmountMinor - expectedAmountMinor;
        leakageReason = `INVOICE_EXCEEDS_GRN: billed ${base.claimedBilledQty} vs verified deliveries ${base.verifiedReceivedQty} ${action.unit} for ${action.materialCode}`;
      }
      break;
    }
    case "STOCK_AUDIT": {
      deltaQty = action.quantity - base.onHandQty;
      if (action.quantity < base.onHandQty) {
        const shrinkage = base.onHandQty - action.quantity;
        leakageMinor = Math.round(shrinkage * action.unitPriceMinor);
        leakageReason = `AUDIT_SHRINKAGE: counted ${action.quantity}, ledger expected ${base.onHandQty} ${action.unit} of ${action.materialCode}`;
      }
      base.onHandQty = action.quantity;
      break;
    }
  }

  return {
    nextBalance: base,
    deltaQty,
    expectedAmountMinor,
    leakageMinor,
    leakageReason
  };
}
