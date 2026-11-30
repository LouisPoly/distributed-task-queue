export function computeBackoffDelayMs(
  retryCount: number,
  baseDelayMs = 250,
  maxDelayMs = 10_000,
  randomFn: () => number = Math.random
): number {
  const safeRetry = Math.max(0, retryCount);
  const ceiling = Math.min(maxDelayMs, baseDelayMs * Math.pow(2, safeRetry));
  return Math.max(10, Math.floor(randomFn() * ceiling));
}
