/**
 * OpenTelemetry bootstrap. Must be the first import of main.ts: it patches http and pg, which
 * only works before those modules are loaded.
 *
 * Tracing is off unless OTEL_EXPORTER_OTLP_ENDPOINT is set (e.g. http://localhost:4318).
 * Sampling follows the standard OTEL_TRACES_SAMPLER / OTEL_TRACES_SAMPLER_ARG variables.
 */
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-http';
import { HttpInstrumentation } from '@opentelemetry/instrumentation-http';
import { IncomingMessage } from 'http';
import { PgInstrumentation } from '@opentelemetry/instrumentation-pg';
import { NodeSDK } from '@opentelemetry/sdk-node';

let sdk: NodeSDK | undefined;

if (process.env.OTEL_EXPORTER_OTLP_ENDPOINT) {
  sdk = new NodeSDK({
    serviceName: process.env.OTEL_SERVICE_NAME ?? 'ledger-engine',
    traceExporter: new OTLPTraceExporter(),
    metricReaders: [],        // metrics are served by /metrics for Prometheus
    logRecordProcessors: [],
    instrumentations: [
      new HttpInstrumentation({
        // Scrapes and probes would drown the real traces.
        ignoreIncomingRequestHook: (req) => req.url === '/metrics' || (req.url ?? '').startsWith('/health/'),
        // Name the server span after the matched route ("POST /transfers" instead of "POST").
        // The route pattern is used, never the raw URL, so ids do not end up in span names.
        // Done here and not in a NestJS interceptor: this costs nothing while tracing is off.
        applyCustomAttributesOnSpan: (span, request) => {
          const req = request as IncomingMessage & { route?: { path?: string } };
          if (typeof req.route?.path === 'string') {
            span.updateName(`${req.method} ${req.route.path}`);
            span.setAttribute('http.route', req.route.path);
          }
        },
      }),
      // Only queries that belong to a trace; the background polls of the workers stay out.
      new PgInstrumentation({ requireParentSpan: true }),
    ],
  });
  sdk.start();
}

export const tracingEnabled = sdk !== undefined;

/** Flushes buffered spans on shutdown, but never holds the process for more than 3 seconds. */
export async function shutdownTracing() {
  if (!sdk) return;
  let timer: NodeJS.Timeout | undefined;
  const giveUp = new Promise<void>((resolve) => {
    timer = setTimeout(resolve, 3000);
  });
  await Promise.race([sdk.shutdown().catch(() => undefined), giveUp]);
  clearTimeout(timer);
}
