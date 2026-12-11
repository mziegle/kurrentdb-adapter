import { accessSync } from 'node:fs';
import path from 'node:path';
import * as loader from '@grpc/proto-loader';
import zlib from 'node:zlib';

export type GrpcMethodDescriptor = {
  label: string;
  path: string;
  requestDeserialize: (buffer: Buffer) => unknown;
  requestSerialize: (value: unknown) => Uint8Array;
  responseDeserialize: (buffer: Buffer) => unknown;
  responseSerialize: (value: unknown) => Uint8Array;
};

export type HttpDirection = 'client->upstream' | 'upstream->client';

export type TraceContext = {
  http1RequestQueue: Array<{ method?: string; path?: string }>;
  http2StreamMethods: Map<number, GrpcMethodDescriptor>;
};

type ParsedGrpcMessage = {
  compressedFlag: number;
  message: Buffer;
};

const MAX_DECOMPRESSED_GRPC_BYTES = 4 * 1024 * 1024;

export function loadGrpcMethodDescriptors(repoRoot: string): GrpcMethodDescriptor[] {
  const protoDir = resolveProtoDir(repoRoot);
  const definition = loader.loadSync(
    [
      path.join(protoDir, 'streams.proto'),
      path.join(protoDir, 'gossip.proto'),
      path.join(protoDir, 'persistent.proto'),
      path.join(protoDir, 'serverfeatures.proto'),
      path.join(protoDir, 'monitoring.proto'),
      path.join(protoDir, 'operations.proto'),
      path.join(protoDir, 'users.proto'),
    ],
    {
      includeDirs: [protoDir],
      keepCase: true,
      longs: Number,
      defaults: true,
      oneofs: true,
    },
  ) as unknown as Record<string, Record<string, Record<string, unknown>>>;

  const descriptors: GrpcMethodDescriptor[] = [];

  for (const serviceDefinition of Object.values(definition)) {
    if (!serviceDefinition || typeof serviceDefinition !== 'object') {
      continue;
    }

    for (const methodDefinition of Object.values(serviceDefinition)) {
      if (
        !methodDefinition ||
        typeof methodDefinition !== 'object' ||
        typeof methodDefinition.requestDeserialize !== 'function' ||
        typeof methodDefinition.requestSerialize !== 'function' ||
        typeof methodDefinition.responseDeserialize !== 'function' ||
        typeof methodDefinition.responseSerialize !== 'function' ||
        typeof methodDefinition.path !== 'string'
      ) {
        continue;
      }

      descriptors.push({
        label: methodDefinition.path.replace(/^\//, '').replace(/\//g, '.'),
        path: methodDefinition.path,
        requestDeserialize: methodDefinition.requestDeserialize as (
          buffer: Buffer,
        ) => unknown,
        requestSerialize: methodDefinition.requestSerialize as (
          value: unknown,
        ) => Uint8Array,
        responseDeserialize: methodDefinition.responseDeserialize as (
          buffer: Buffer,
        ) => unknown,
        responseSerialize: methodDefinition.responseSerialize as (
          value: unknown,
        ) => Uint8Array,
      });
    }
  }

  return descriptors;
}

export function resolveRepoRoot(): string {
  const candidates = [
    process.cwd(),
    path.resolve(process.cwd(), '..'),
    path.resolve(process.cwd(), '../..'),
  ];

  for (const candidate of candidates) {
    if (exists(path.join(candidate, 'proto', 'Grpc', 'streams.proto'))) {
      return candidate;
    }
  }

  throw new Error('Could not locate the repo root containing proto/Grpc/streams.proto.');
}

function resolveProtoDir(repoRoot: string): string {
  const candidates = [
    path.join(repoRoot, 'proto', 'Grpc'),
    path.join(process.cwd(), 'proto', 'Grpc'),
  ];

  for (const candidate of candidates) {
    if (exists(path.join(candidate, 'streams.proto'))) {
      return candidate;
    }
  }

  throw new Error('Could not locate proto/Grpc/streams.proto');
}

function exists(targetPath: string): boolean {
  try {
    accessSync(targetPath);

    return true;
  } catch {
    return false;
  }
}

export function parseGrpcMessages(payload: Buffer): ParsedGrpcMessage[] {
  const messages: ParsedGrpcMessage[] = [];
  let offset = 0;

  while (offset + 5 <= payload.length) {
    const compressedFlag = payload[offset];
    const messageLength = payload.readUInt32BE(offset + 1);
    const messageStart = offset + 5;
    const messageEnd = messageStart + messageLength;

    if (
      (compressedFlag !== 0 && compressedFlag !== 1) ||
      messageEnd > payload.length
    ) {
      return [];
    }

    messages.push({
      compressedFlag,
      message: payload.subarray(messageStart, messageEnd),
    });
    offset = messageEnd;
  }

  return offset === payload.length ? messages : [];
}

export function decompressGrpcMessage(
  message: Buffer,
  compressedFlag: number,
):
  | { ok: true; message: Buffer }
  | { ok: false; reason: string } {
  if (compressedFlag === 0) {
    return {
      ok: true,
      message,
    };
  }

  for (const decompress of [zlib.gunzipSync, zlib.inflateSync, zlib.brotliDecompressSync]) {
    try {
      return { ok: true, message: decompress(message, { maxOutputLength: MAX_DECOMPRESSED_GRPC_BYTES }) };
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ERR_BUFFER_TOO_LARGE') {
        return { ok: false, reason: 'decompressed message exceeds 4 MiB limit' };
      }
    }
  }

  return {
    ok: false,
    reason: 'compressed message uses unsupported encoding',
  };
}

export function decodeGrpcMessage(
  direction: HttpDirection,
  streamId: number,
  message: Buffer,
  context: TraceContext,
  grpcMethodDescriptors: GrpcMethodDescriptor[],
):
  | { label: string; value: unknown }
  | undefined {
  const knownMethod = context.http2StreamMethods.get(streamId);

  if (knownMethod) {
    try {
      const value =
        direction === 'client->upstream'
          ? knownMethod.requestDeserialize(message)
          : knownMethod.responseDeserialize(message);

      return {
        label: knownMethod.label,
        value,
      };
    } catch {
      // Fall back to best-effort inference across all known methods.
    }
  }

  if (direction !== 'client->upstream') {
    return undefined;
  }

  const candidates: Array<{
    descriptor: GrpcMethodDescriptor;
    score: number;
    value: unknown;
  }> = [];

  for (const descriptor of grpcMethodDescriptors) {
    try {
      const value = descriptor.requestDeserialize(message);
      const roundTrip = descriptor.requestSerialize(value);

      if (!Buffer.from(roundTrip).equals(message)) {
        continue;
      }

      candidates.push({
        descriptor,
        value,
        score: scoreDecodedValue(value),
      });
    } catch {
      // Ignore non-matching message shapes during inference.
    }
  }

  candidates.sort((left, right) => right.score - left.score);
  const [best] = candidates;

  if (!best || best.score === 0) {
    return undefined;
  }

  context.http2StreamMethods.set(streamId, best.descriptor);

  return {
    label: best.descriptor.label,
    value: best.value,
  };
}

function scoreDecodedValue(value: unknown): number {
  if (value === null || value === undefined) {
    return 0;
  }

  if (Buffer.isBuffer(value) || value instanceof Uint8Array) {
    return value.length > 0 ? 1 : 0;
  }

  if (Array.isArray(value)) {
    return (value as unknown[]).reduce<number>(
      (sum, item) => sum + scoreDecodedValue(item),
      0,
    );
  }

  if (typeof value === 'object') {
    return Object.values(value as Record<string, unknown>).reduce<number>(
      (sum, item) => sum + scoreDecodedValue(item),
      0,
    );
  }

  if (typeof value === 'string') {
    return value.length > 0 ? 1 : 0;
  }

  if (typeof value === 'number') {
    return value !== 0 ? 1 : 0;
  }

  if (typeof value === 'boolean') {
    return value ? 1 : 0;
  }

  return 0;
}
