import { scrypt as callbackScrypt } from 'node:crypto';
import { promisify } from 'node:util';

const scrypt = promisify(callbackScrypt);

export class ScryptAdmissionError extends Error {}

type Job = { start: () => void; cancel: () => void };

/** A permit covers the underlying operation, not the caller's lifetime. */
export class ScryptPool {
  private active = 0;
  private readonly queue: Job[] = [];

  constructor(
    private readonly maxActive: number,
    private readonly maxQueued: number,
  ) {
    if (
      !Number.isSafeInteger(maxActive) ||
      maxActive < 1 ||
      !Number.isSafeInteger(maxQueued) ||
      maxQueued < 0
    ) {
      throw new RangeError('Invalid scrypt admission limits');
    }
  }

  run<T>(
    work: () => Promise<T>,
    signal?: AbortSignal,
    allowQueue = true,
  ): Promise<T> {
    if (signal?.aborted) {
      return Promise.reject(
        new ScryptAdmissionError('Authentication cancelled'),
      );
    }

    if (
      this.active >= this.maxActive &&
      (!allowQueue || this.queue.length >= this.maxQueued)
    ) {
      return Promise.reject(
        new ScryptAdmissionError('Authentication overloaded'),
      );
    }

    return new Promise<T>((resolve, reject) => {
      const job: Job = {
        start: () => {
          signal?.removeEventListener('abort', job.cancel);

          if (signal?.aborted) {
            reject(new ScryptAdmissionError('Authentication cancelled'));

            return;
          }

          this.active++;
          void Promise.resolve()
            .then(work)
            .then(
              (value) => {
                this.active--;
                this.drain();
                resolve(value);
              },
              (error: unknown) => {
                this.active--;
                this.drain();
                reject(
                  error instanceof Error
                    ? error
                    : new Error('Scrypt work failed', { cause: error }),
                );
              },
            );
        },
        cancel: () => {
          const index = this.queue.indexOf(job);

          if (index < 0) {
            return;
          }

          this.queue.splice(index, 1);
          signal?.removeEventListener('abort', job.cancel);
          reject(new ScryptAdmissionError('Authentication cancelled'));
        },
      };

      if (this.active < this.maxActive) {
        job.start();
      } else {
        this.queue.push(job);
        signal?.addEventListener('abort', job.cancel, { once: true });

        if (signal?.aborted) {
          job.cancel();
        }
      }
    });
  }

  private drain(): void {
    while (this.active < this.maxActive && this.queue.length) {
      this.queue.shift()!.start();
    }
  }
}

// Process-wide across all PostgreSQL principal instances.
export const principalScryptPool = new ScryptPool(2, 16);

export function derivePrincipalHash(
  password: string,
  salt: Buffer,
  signal?: AbortSignal,
): Promise<Buffer> {
  return principalScryptPool.run(
    async () => (await scrypt(password, salt, 64)) as Buffer,
    signal,
    signal !== undefined,
  );
}
