export interface HandoverStatus {
  ref: string | null;
  missingWarning: boolean;
}

let handoverState: HandoverStatus = {
  ref: null,
  missingWarning: false,
};

const listeners = new Set<(state: HandoverStatus) => void>();

function notify(): void {
  const snapshot = { ...handoverState };
  for (const listener of listeners) {
    listener(snapshot);
  }
}

export function getHandoverStatus(): HandoverStatus {
  return { ...handoverState };
}

export function subscribeHandoverStatus(
  listener: (state: HandoverStatus) => void
): () => void {
  listeners.add(listener);
  listener({ ...handoverState });
  return () => {
    listeners.delete(listener);
  };
}

function recordHandoverRef(payload: unknown): void {
  if (
    payload !== null &&
    typeof payload === "object" &&
    !Array.isArray(payload) &&
    typeof (payload as { handover_ref?: unknown }).handover_ref === "string" &&
    (payload as { handover_ref: string }).handover_ref.trim().length > 0
  ) {
    const refValue = (payload as { handover_ref: string }).handover_ref;
    if (handoverState.ref === null) {
      handoverState = { ...handoverState, ref: refValue };
      notify();
    } else if (handoverState.ref !== refValue) {
      handoverState = { ...handoverState, missingWarning: true };
      notify();
    }
  } else {
    handoverState = { ...handoverState, missingWarning: true };
    notify();
  }
}

export async function apiFetch<T>(path: string): Promise<T> {
  const res = await fetch(path, { cache: "no-store" });
  const text = await res.text();
  let parsed: unknown = null;
  if (text) {
    try {
      parsed = JSON.parse(text);
    } catch {
      parsed = null;
    }
  }

  if (parsed !== null) {
    recordHandoverRef(parsed);
  } else {
    handoverState = { ...handoverState, missingWarning: true };
    notify();
  }

  if (!res.ok) {
    const detail =
      parsed &&
      typeof parsed === "object" &&
      "detail" in parsed &&
      typeof (parsed as { detail: unknown }).detail === "string"
        ? (parsed as { detail: string }).detail
        : `HTTP ${res.status} from ${path}`;
    throw new Error(detail);
  }

  return parsed as T;
}
