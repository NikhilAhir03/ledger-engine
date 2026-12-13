import { CallHandler, ExecutionContext, Injectable, NestInterceptor } from '@nestjs/common';
import { trace } from '@opentelemetry/api';

/**
 * Names the HTTP span after the matched route ("POST /transfers" instead of just "POST").
 * The route pattern is used, never the raw URL, so ids do not end up in span names.
 * Does nothing while tracing is off.
 */
@Injectable()
export class TraceRouteInterceptor implements NestInterceptor {
  intercept(context: ExecutionContext, next: CallHandler) {
    const span = trace.getActiveSpan();
    if (span) {
      const req = context.switchToHttp().getRequest<{ method: string; route?: { path?: string } }>();
      const route = req.route?.path;
      if (route) {
        span.updateName(`${req.method} ${route}`);
        span.setAttribute('http.route', route);
      }
    }
    return next.handle();
  }
}
