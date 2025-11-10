import { Watchdog } from './watchdog'

/**
 * Shared execution context passed to each pipeline stage.
 *
 * Provides stages with:
 * - A persistent key-value store for sharing data between stages.
 * - An abort signal for graceful cancellation of the entire pipeline.
 *
 * The context is maintained throughout the pipeline execution, allowing
 * stages to communicate via the shared store and respond to abort requests.
 */
export interface SequentialPipelineContext {
  /** Shared key-value store accessible by all stages in the pipeline. */
  store: Map<string, unknown>

  /** Signal that indicates when the pipeline should abort execution. */
  signal: AbortSignal
}

/**
 * Abstract base class for pipeline processing stages.
 *
 * Each stage represents a single transformation step in the pipeline,
 * taking input of type `Input` and producing output of type `Output`.
 * Stages are executed sequentially, with each stage's output becoming
 * the next stage's input.
 *
 * Features:
 * - Automatic retry logic with configurable attempts and backoff.
 * - Per-stage timeout enforcement.
 * - Access to shared pipeline context.
 * - Abort signal propagation.
 *
 * @template Input - The type of data this stage accepts.
 * @template Output - The type of data this stage produces.
 *
 * @example
 * class TransformStage extends SequentialPipelineStage<string, number> {
 *   name = 'Transform'
 *   timeout = 1000
 *   attempts = 3
 *
 *   async execute(input: string, context: SequentialPipelineContext): Promise<number> {
 *     return parseInt(input)
 *   }
 * }
 */
export abstract class SequentialPipelineStage<Input = any, Output = any> {
  /** Name for debugging and error messages. */
  abstract name: string

  /** Maximum execution time in milliseconds before timing out (default: 5000ms). */
  timeout: number = 5 * 1000

  /** Number of execution attempts before failing (default: 1, no retries). */
  attempts: number = 1

  /** Base delay in milliseconds between retry attempts (default: 0ms). */
  delay: number = 0

  /**
   * Retry delay strategy (default: 'fixed').
   *
   * - 'fixed': constant delay between retries.
   * - 'exponential': delay doubles with each attempt (delay * 2^(attempt-1)).
   */
  backoff: 'fixed' | 'exponential' = 'fixed'

  /**
   * Predicate to determine if an error should trigger a retry (default: always retry).
   *
   * @param error - The error that occurred during execution.
   *
   * @returns true to retry, false to fail immediately.
   */
  retry: (error: unknown) => boolean = () => true

  /**
   * Optional callback invoked before each retry attempt.
   *
   * @param attempt - The retry attempt number (1-indexed).
   * @param error - The error that triggered the retry.
   */
  onRetry?(attempt: number, error: unknown): void

  /**
   * Optional rollback handler that executes when a stage fails and needs to revert its changes.
   *
   * This method is called during pipeline failure recovery to undo any side effects
   * or state changes made during the stage's execution. If defined, it should safely
   * clean up resources and restore the previous state.
   *
   * @param context - The pipeline context containing shared state and utilities
   *
   * @returns A void value or a Promise that resolves when rollback is complete
   *
   * @remarks
   * - This method is optional and only called when a subsequent stage fails
   * - Should be idempotent and safe to call multiple times
   * - Should handle errors gracefully to avoid masking the original failure
   */
  rollback?(context: SequentialPipelineContext): Promise<void>

  /**
   * Core execution logic for this stage.
   *
   * Implement this method to define the transformation this stage performs.
   * The method can be synchronous or asynchronous.
   *
   * @param input - The input data to process.
   * @param context - Shared pipeline context with store and abort signal.
   *
   * @returns The transformed output data.
   *
   * @throws Any error will trigger retry logic based on stage configuration.
   */
  abstract execute(
    input: Input,
    context: SequentialPipelineContext,
  ): Promise<Output>
}

/**
 * Composable sequential processing pipeline with retry and timeout support.
 *
 * The SequentialPipeline orchestrates the execution of multiple stages in sequence,
 * where each stage processes data and passes its output to the next stage.
 * Provides built-in support for:
 * - Sequential stage execution with type safety.
 * - Shared context store for inter-stage communication.
 * - Abort signal propagation for graceful cancellation.
 * - Per-stage retry and timeout handling.
 *
 * @template Input - The type of data the pipeline accepts.
 * @template Output - The type of data the pipeline produces after all stages.
 *
 * @example
 * const pipeline = new SequentialPipeline<string, number>()
 *   .pipe(new ParseStage())      // string -> object
 *   .pipe(new ValidateStage())   // object -> object
 *   .pipe(new TransformStage())  // object -> number
 *
 * const result = await pipeline.process("input", abortSignal)
 */
export class SequentialPipeline<Input, Output> {
  /** Ordered collection of stages to execute sequentially. */
  private stages: Array<SequentialPipelineStage<any, any>> = []

  /** Array of stages that have completed successfully. */
  private completed: Array<SequentialPipelineStage<any, any>> = []

  /** Shared key-value store accessible by all stages. */
  private store: Map<string, unknown> = new Map()

  /**
   * Creates a new SequentialPipeline instance.
   *
   * @param stages - Optional array of pipeline stages to initialize the pipeline with.
   */
  constructor(stages?: Array<SequentialPipelineStage<any, any>>) {
    if (Array.isArray(stages)) {
      this.stages = stages
    }
  }

  /**
   * Adds a new stage to the end of the pipeline.
   *
   * The stage's input type must match the current pipeline's output type.
   * Returns a new pipeline type with the stage's output type.
   *
   * @template NOutput - The output type of the new stage.
   *
   * @param stage - The stage instance to add.
   *
   * @returns A new pipeline with updated output type.
   */
  pipe<NOutput>(
    stage: SequentialPipelineStage<Output, NOutput>,
  ): SequentialPipeline<Input, NOutput> {
    this.stages.push(stage)

    return this as unknown as SequentialPipeline<Input, NOutput>
  }

  /**
   * Executes all stages in the pipeline sequentially.
   *
   * Each stage receives the output of the previous stage as input.
   * All stages share the same context store and abort signal.
   * Execution stops immediately if the abort signal is triggered.
   *
   * @param input - The initial input data for the first stage.
   * @param signal - Abort signal for cancelling pipeline execution.
   *
   * @returns The final output after all stages have executed.
   *
   * @throws Error if any stage fails after exhausting retries, or if aborted.
   */
  async process(input: Input, signal: AbortSignal): Promise<Output> {
    // Reset state for each execution.
    this.completed = []
    this.store = new Map()

    // Create the shared pipeline context.
    const context: SequentialPipelineContext = {
      store: this.store,
      signal: signal,
    }

    let result: any = input

    // Execute each stage in sequence, passing output to the next stage.
    for (const stage of this.stages) {
      if (context.signal.aborted) {
        throw new Error('SequentialPipeline aborted')
      }

      result = await this.execute(result, stage, context)
    }

    return result
  }

  /**
   * Executes a single stage with retry and timeout handling.
   *
   * Manages:
   * - Timeout enforcement via Watchdog.
   * - Retry logic with configurable attempts and backoff.
   * - Error handling and retry condition evaluation.
   * - Delay calculation between retry attempts.
   *
   * @template SInput - Stage input type.
   * @template SOutput - Stage output type.
   * @param input - Input data for the stage.
   * @param stage - The stage to execute.
   * @param context - Shared pipeline context.
   *
   * @returns The stage's output data.
   *
   * @throws The last error if all retry attempts are exhausted.
   */
  private async execute<SInput, SOutput>(
    input: SInput,
    stage: SequentialPipelineStage<SInput, SOutput>,
    context: SequentialPipelineContext,
  ): Promise<SOutput> {
    let last: unknown

    for (let attempt = 1; attempt <= stage.attempts; attempt++) {
      try {
        // Check for abortion before executing the stage.
        if (context.signal?.aborted) {
          const name = stage.name ? ` [${stage.name}]` : ''

          throw new Error(`SequentialPipeline aborted: ${name}`)
        }

        // Create a timeout manager for the stage.
        const timeout = new Watchdog<SOutput>(
          stage.name,
          context.signal,
          stage.timeout,
        )

        // Execute the stage with timeout handling.
        const result = await Promise.race([
          stage.execute(input, { ...context, signal: timeout.signal }),
          timeout.promise,
        ])

        // Track successfully completed stages for potential rollback.
        this.completed.push(stage)

        return result
      } catch (error) {
        // Log the error for debugging purposes.
        console.debug(`Stage "${stage.name}" attempt ${attempt} failed:`, error)

        // Store the last encountered error.
        last = error

        // Determine if we should proceed with a retry.
        const proceed = attempt < stage.attempts && stage.retry(error)

        // If no more retries, perform rollback and rethrow the error.
        if (!proceed) {
          try {
            await this.rollback(context)
          } catch (failed) {
            console.error('Rollback failed:', failed)
          }

          throw error
        }

        // Invoke the onRetry callback if provided.
        stage.onRetry?.(attempt, error)

        // Calculate the delay before the next attempt.
        const delay =
          stage.backoff === 'fixed'
            ? stage.delay
            : stage.delay * Math.pow(2, attempt - 1)

        // Wait for the calculated delay before retrying.
        if (delay > 0) {
          await new Promise((resolve) => setTimeout(resolve, delay))
        }
      }
    }

    throw last
  }

  /**
   * Rolls back all completed pipeline stages in reverse order.
   *
   * This method executes rollback handlers for each completed stage, starting from the most
   * recently completed stage and working backwards. The entire rollback process is guarded
   * by a watchdog timer that enforces a cumulative timeout based on the sum of all stage timeouts.
   *
   * @param context - The pipeline context containing the abort signal and other execution data
   *
   * @remarks
   * - Rollback stages are executed sequentially, not in parallel
   * - Only stages that define a rollback handler will be processed
   * - If the watchdog timeout is reached, remaining rollbacks are skipped
   * - Each rollback handler receives a context with a shared abort signal from the watchdog
   * - If any rollback fails, the error is logged and re-thrown
   *
   * @throws Re-throws any error encountered during rollback execution
   */
  private async rollback(context: SequentialPipelineContext) {
    // Reverse the order of completed stages for rollback.
    const completed = [...this.completed].reverse()

    // Calculate total timeout for all rollback stages.
    const timeout = completed.reduce((total, stage) => total + stage.timeout, 0)

    // Create a watchdog for the entire rollback process.
    const watchdog = new Watchdog('Rollback Stages', context.signal, timeout)

    // Execute rollbacks sequentially with shared timeout,
    // aborting if the overall timeout is reached.
    const promise = (async () => {
      for (const stage of completed) {
        if (!stage.rollback) continue

        // Check if rollback has been aborted due to timeout.
        if (watchdog.signal.aborted) {
          console.debug('Rollback aborted due to timeout')

          break
        }

        // Execute the stage's rollback handler.
        await stage.rollback.call(stage, {
          ...context,
          signal: watchdog.signal,
        })
      }
    })()

    // Wait for rollbacks to complete or timeout,
    // whichever occurs first.
    try {
      await Promise.race([promise, watchdog.promise])

      console.debug('SequentialPipeline rollback completed successfully')
    } catch (error) {
      console.debug('Error during pipeline rollback:', error)

      throw error
    }
  }
}
