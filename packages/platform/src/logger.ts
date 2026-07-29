/**
 * Structured logging. One JSON object per line, so log aggregators can index
 * fields instead of regex-ing prose. `correlationId` is the field you actually
 * search by when tracing one order across three services.
 */
export interface LogFields {
  correlationId?: string;
  eventId?: string;
  eventType?: string;
  [key: string]: unknown;
}

export interface Logger {
  info(message: string, fields?: LogFields): void;
  warn(message: string, fields?: LogFields): void;
  error(message: string, fields?: LogFields): void;
  child(bound: LogFields): Logger;
}

function emit(service: string, level: string, bound: LogFields, message: string, fields?: LogFields): void {
  const line = JSON.stringify({
    ts: new Date().toISOString(),
    level,
    service,
    message,
    ...bound,
    ...fields,
  });
  if (level === "error") console.error(line);
  else console.log(line);
}

export function createLogger(service: string, bound: LogFields = {}): Logger {
  return {
    info: (message, fields) => emit(service, "info", bound, message, fields),
    warn: (message, fields) => emit(service, "warn", bound, message, fields),
    error: (message, fields) => emit(service, "error", bound, message, fields),
    child: (extra) => createLogger(service, { ...bound, ...extra }),
  };
}
