/**
 * Manages execution timeouts with integrated abort signal handling.
 *
 * Creates a time-limited promise that automatically aborts if the timeout
 * expires, while respecting any parent abort signals for graceful cancellation.
 */
export class Watchdog<T = never> {
  /** Promise that rejects when the timeout expires. */
  readonly promise: Promise<T>

  /** Combined abort signal that triggers on either timeout or parent abort. */
  readonly signal: AbortSignal

  /**
   * Creates a new timeout watchdog.
   *
   * @param name - Optional name identifier for error messages.
   * @param parent - Parent abort signal to respect for cancellation.
   * @param timeout - Maximum execution time in milliseconds.
   */
  constructor(name: string, parent: AbortSignal, timeout: number) {
    const main = new AbortController()

    // Combine parent and timeout signals.
    this.signal = this.combine([parent, main.signal])

    // Create a promise that rejects on timeout.
    this.promise = new Promise<T>((_, reject) => {
      const id = setTimeout(() => {
        main.abort()

        reject(new Error(`The "${name}" timed out after ${timeout}ms`))
      }, timeout)

      // Cleanup: clear timeout if aborted early to prevent memory leaks.
      main.signal.addEventListener('abort', () => clearTimeout(id))
    })
  }

  /**
   * Combines multiple abort signals into a single unified signal.
   *
   * The returned signal will abort immediately if any input signal
   * is already aborted, or will abort when the first input signal aborts.
   *
   * @param signals - Array of abort signals to combine.
   *
   * @returns A new signal that tracks all input signals.
   */
  private combine(signals: Array<AbortSignal>): AbortSignal {
    const controller = new AbortController()

    for (const signal of signals) {
      // Fast path: if any signal is already aborted, abort immediately.
      if (signal.aborted) {
        controller.abort()

        return controller.signal
      }

      // Listen for future abort events from any signal.
      signal.addEventListener('abort', () => controller.abort(), { once: true })
    }

    return controller.signal
  }
}
