/** Unwrap anything thrown into a loggable string. */
export function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
