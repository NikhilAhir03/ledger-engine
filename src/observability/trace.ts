import { ROOT_CONTEXT, Span, SpanKind, SpanStatusCode, context, propagation, trace } from '@opentelemetry/api';

/**
 * Helpers that carry a trace across asynchronous hops. A "carrier" is the W3C trace context
 * as a plain object ({ traceparent: "00-<trace id>-<span id>-01" }); it is stored in the
 * database and sent in Kafka headers. All of this is a no-op while tracing is off.
 */
export type TraceCarrier = Record<string, string>;

const tracer = trace.getTracer('ledger-engine');

/** The trace context of the code that is running now, or null outside a trace. */
export function currentTraceCarrier(): TraceCarrier | null {
  const carrier: TraceCarrier = {};
  propagation.inject(context.active(), carrier);
  return carrier.traceparent ? carrier : null;
}

/** Starts a span that continues the trace stored in `carrier`. Returns undefined if there is none. */
export function startSpanFrom(
  carrier: TraceCarrier | null | undefined,
  name: string,
  kind: SpanKind,
  attributes: Record<string, string | number> = {},
): Span | undefined {
  if (!carrier?.traceparent) return undefined;
  return tracer.startSpan(name, { kind, attributes }, propagation.extract(ROOT_CONTEXT, carrier));
}

/** The carrier that makes `span` the parent of whatever continues the trace. */
export function carrierOf(span: Span): TraceCarrier {
  const carrier: TraceCarrier = {};
  propagation.inject(trace.setSpan(ROOT_CONTEXT, span), carrier);
  return carrier;
}

export function endSpans(spans: Array<Span | undefined>, error?: unknown) {
  for (const span of spans) {
    if (!span) continue;
    if (error) span.setStatus({ code: SpanStatusCode.ERROR, message: (error as Error).message });
    span.end();
  }
}

/** Runs `fn` inside a span that continues the stored trace, so everything it does joins that trace. */
export async function withSpanFrom<T>(carrier: TraceCarrier | null | undefined, name: string, attributes: Record<string, string | number>, fn: () => Promise<T>): Promise<T> {
  const span = startSpanFrom(carrier, name, SpanKind.INTERNAL, attributes);
  if (!span) return fn();
  try {
    const result = await context.with(trace.setSpan(context.active(), span), fn);
    span.end();
    return result;
  } catch (err) {
    endSpans([span], err);
    throw err;
  }
}

export { SpanKind };
