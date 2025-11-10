import { Watchdog } from './watchdog'

/**
 * Shared execution context passed to each streaming pipeline stage.
 *
 * Provides stages with:
 * - A persistent key-value store for sharing data between stages.
 * - An abort signal for graceful cancellation of the entire pipeline.
 *
 * The context is maintained throughout the pipeline execution, allowing
 * stages to communicate via the shared store and respond to abort requests.
 */
export interface StreamingPipelineContext {
  /** Shared key-value store accessible by all stages in the pipeline. */
  store: Map<string, unknown>

  /** Signal that indicates when the pipeline should abort execution. */
  signal: AbortSignal
}

/**
 * Abstract base class for streaming pipeline processing stages.
 *
 * Each stage represents a single transformation step in the pipeline,
 * processing chunks of input data of type `Input` and producing chunks
 * of type `Output`. Stages execute concurrently in a streaming fashion,
 * where each stage can begin processing as soon as data is available.
 *
 * Features:
 * - Automatic retry logic per chunk with configurable attempts and backoff.
 * - Per-chunk timeout enforcement.
 * - Access to shared pipeline context.
 * - Abort signal propagation.
 * - Backpressure handling through async iteration.
 *
 * @template Input - The type of data chunks this stage accepts.
 * @template Output - The type of data chunks this stage produces.
 *
 * @example
 * class UppercaseStage extends StreamingPipelineStage<string, string> {
 *   name = 'Uppercase'
 *   timeout = 1000
 *
 *   async transform(chunk: string, context: StreamingPipelineContext): Promise<string> {
 *     return chunk.toUpperCase()
 *   }
 * }
 */
export abstract class StreamingPipelineStage<Input = any, Output = any> {
  /** Name for debugging and error messages. */
  abstract name: string

  /** Maximum execution time per chunk in milliseconds before timing out (default: 5000ms). */
  timeout: number = 5 * 1000

  /** Number of execution attempts per chunk before failing (default: 1, no retries). */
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
   * @param error - The error that occurred during chunk processing.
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
   * Optional callback invoked before processing each chunk.
   *
   * @param chunk - The chunk about to be processed.
   * @param context - The pipeline context.
   */
  onChunk?(chunk: Input, context: StreamingPipelineContext): void

  /**
   * Core transformation logic for processing a single chunk.
   *
   * Implement this method to define the transformation this stage performs
   * on each chunk of data. The method can be synchronous or asynchronous.
   *
   * @param chunk - The input chunk to process.
   * @param context - Shared pipeline context with store and abort signal.
   *
   * @returns The transformed output chunk.
   *
   * @throws Any error will trigger retry logic based on stage configuration.
   */
  abstract transform(
    chunk: Input,
    context: StreamingPipelineContext,
  ): Promise<Output>
}

/**
 * Composable streaming processing pipeline with chunk-by-chunk execution.
 *
 * The StreamingPipeline orchestrates the execution of multiple stages that
 * process data in chunks, allowing stages to work concurrently. Each stage
 * begins processing as soon as the previous stage produces a chunk, creating
 * an efficient pipeline where all stages can be actively processing different
 * chunks simultaneously.
 *
 * Features:
 * - Concurrent chunk processing across stages.
 * - Automatic backpressure handling.
 * - Shared context store for inter-stage communication.
 * - Abort signal propagation for graceful cancellation.
 * - Per-chunk retry and timeout handling.
 *
 * @template Input - The type of data chunks the pipeline accepts.
 * @template Output - The type of data chunks the pipeline produces.
 *
 * @example
 * const pipeline = new StreamingPipeline<string, number>()
 *   .pipe(new SplitStage())      // string -> string[]
 *   .pipe(new ParseStage())      // string -> number
 *   .pipe(new MultiplyStage())   // number -> number
 *
 * const input = async function* () {
 *   yield "1,2,3"
 *   yield "4,5,6"
 * }
 *
 * for await (const result of pipeline.process(input(), abortSignal)) {
 *   console.log(result)
 * }
 */
export class StreamingPipeline<Input, Output> {
  /** Ordered collection of stages to execute in pipeline fashion. */
  private stages: Array<StreamingPipelineStage<any, any>> = []

  /** Shared key-value store accessible by all stages. */
  private store: Map<string, unknown> = new Map()

  /**
   * Creates a new StreamingPipeline instance.
   *
   * @param stages - Optional array of pipeline stages to initialize the pipeline with.
   */
  constructor(stages?: Array<StreamingPipelineStage<any, any>>) {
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
    stage: StreamingPipelineStage<Output, NOutput>,
  ): StreamingPipeline<Input, NOutput> {
    this.stages.push(stage)

    return this as unknown as StreamingPipeline<Input, NOutput>
  }

  /**
   * Executes all stages in the pipeline in a streaming fashion.
   *
   * Each stage processes chunks as they become available from the previous
   * stage, allowing concurrent processing across the pipeline. All stages
   * share the same context store and abort signal.
   *
   * @param input - AsyncIterable source of input chunks.
   * @param signal - Abort signal for cancelling pipeline execution.
   *
   * @returns AsyncGenerator that yields processed output chunks.
   *
   * @throws Error if any chunk fails after exhausting retries, or if aborted.
   *
   * @example
   * for await (const chunk of pipeline.process(dataStream, signal)) {
   *   // Process each output chunk as it becomes available
   *   console.log(chunk)
   * }
   */
  async *process(
    input: AsyncIterable<Input>,
    signal: AbortSignal,
  ): AsyncGenerator<Output> {
    // Reset state for each execution.
    this.store = new Map()

    // Create the shared pipeline context.
    const context: StreamingPipelineContext = {
      store: this.store,
      signal: signal,
    }

    // Chain all stages together into a single async iterable stream.
    let stream: AsyncIterable<any> = input

    // Execute each stage in sequence.
    for (const stage of this.stages) {
      stream = this.execute(stream, stage, context)
    }

    // Yield each chunk from the final stage.
    for await (const chunk of stream) {
      if (context.signal.aborted) {
        throw new Error('Pipeline aborted')
      }

      yield chunk
    }
  }

  /**
   * Wraps a stage's transform method with retry, timeout, and error handling.
   *
   * Creates an async generator that:
   * - Consumes chunks from the input stream.
   * - Processes each chunk through the stage with retry logic.
   * - Enforces per-chunk timeouts.
   * - Yields transformed chunks to the next stage.
   *
   * @template SInput - Stage input chunk type.
   * @template SOutput - Stage output chunk type.
   *
   * @param input - AsyncIterable source of input chunks.
   * @param stage - The stage to execute.
   * @param context - Shared pipeline context.
   *
   * @returns AsyncGenerator yielding transformed chunks.
   *
   * @throws Error if any chunk fails after exhausting retries.
   */
  private async *execute<SInput, SOutput>(
    input: AsyncIterable<SInput>,
    stage: StreamingPipelineStage<SInput, SOutput>,
    context: StreamingPipelineContext,
  ): AsyncGenerator<SOutput> {
    // Process each chunk from the input stream.
    for await (const chunk of input) {
      // Check for abortion before processing chunk.
      if (context.signal?.aborted) {
        const name = stage.name ? ` [${stage.name}]` : ''

        throw new Error(`Pipeline aborted: ${name}`)
      }

      // Invoke optional pre-processing callback.
      stage.onChunk?.(chunk, context)

      // Process the chunk with retry logic.
      const result = await this.doProcessChunk(chunk, stage, context)

      yield result
    }
  }

  /**
   * Processes a single chunk through a stage with retry and timeout handling.
   *
   * Manages:
   * - Timeout enforcement via Watchdog.
   * - Retry logic with configurable attempts and backoff.
   * - Error handling and retry condition evaluation.
   * - Delay calculation between retry attempts.
   *
   * @template SInput - Stage input chunk type.
   * @template SOutput - Stage output chunk type.
   *
   * @param chunk - Input chunk for the stage.
   * @param stage - The stage to execute.
   * @param context - Shared pipeline context.
   *
   * @returns The stage's output chunk.
   *
   * @throws The last error if all retry attempts are exhausted.
   */
  private async doProcessChunk<SInput, SOutput>(
    chunk: SInput,
    stage: StreamingPipelineStage<SInput, SOutput>,
    context: StreamingPipelineContext,
  ): Promise<SOutput> {
    let last: unknown

    for (let attempt = 1; attempt <= stage.attempts; attempt++) {
      try {
        // Check for abortion before processing.
        if (context.signal?.aborted) {
          const name = stage.name ? ` [${stage.name}]` : ''

          throw new Error(`Pipeline aborted: ${name}`)
        }

        // Create a timeout manager for this chunk.
        const timeout = new Watchdog<SOutput>(
          stage.name,
          context.signal,
          stage.timeout,
        )

        // Execute the stage's transform method with timeout handling.
        const result = await Promise.race([
          stage.transform(chunk, { ...context, signal: timeout.signal }),
          timeout.promise,
        ])

        return result
      } catch (error) {
        // Log the error for debugging purposes.
        console.debug(`Stage "${stage.name}" attempt ${attempt} failed:`, error)

        // Store the last encountered error.
        last = error

        // Determine if we should proceed with a retry.
        const proceed = attempt < stage.attempts && stage.retry(error)

        // If no more retries, rethrow the error.
        if (!proceed) {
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
}
