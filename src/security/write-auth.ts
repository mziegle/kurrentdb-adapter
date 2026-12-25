import { Metadata, status } from '@grpc/grpc-js';
import { RpcException } from '@nestjs/microservices';
import { PoolClient } from 'pg';
import { evaluateAcl } from './acl';
import { PostgresPrincipalService } from './principal.service';
import { GrpcStatusError } from '../event-store/event-store.errors';

/** Called only after locking the settings and canonical parent stream. */
export async function authorizeWrite(
  client: PoolClient,
  raw: string,
  metadata?: Metadata,
  operation: 'write' | 'delete' = 'write',
): Promise<void> {
  const service = new PostgresPrincipalService();

  try {
    let principal = await service.authenticate(metadata, client);

    // Keep user credentials and group membership stable through commit.
    await client.query(
      'SELECT 1 FROM adapter_auth_users WHERE login_name = $1 FOR SHARE',
      [principal.login],
    );
    principal = await service.authenticate(metadata, client);
    const stream = raw.startsWith('$$') ? raw.slice(2) : raw;

    if (!stream) {
      throw new GrpcStatusError(
        'Write not authorized',
        status.PERMISSION_DENIED,
      );
    }

    const result = await client.query<{
      stream_name: string;
      data: Buffer | null;
      oversized: boolean | null;
      deleted_at: Date | null;
      current_generation: string | null;
      tombstoned: boolean;
      has_history: boolean;
    }>(
      `SELECT requested.stream_name, e.data, e.oversized, p.deleted_at, p.current_generation,
        EXISTS (SELECT 1 FROM tombstoned_streams t WHERE t.stream_name = requested.stream_name) AS tombstoned,
        EXISTS (SELECT 1 FROM stream_events h WHERE h.stream_name = requested.stream_name) AS has_history
      FROM unnest($1::text[]) AS requested(stream_name)
      LEFT JOIN stream_retention_policies p ON p.stream_name = requested.stream_name
      LEFT JOIN LATERAL (
        SELECT CASE WHEN octet_length(data) <= 65536 THEN data END AS data,
          octet_length(data) > 65536 AS oversized FROM stream_events
        WHERE stream_name = requested.stream_name AND stream_generation = COALESCE(p.current_generation, 0)
        ORDER BY stream_revision DESC LIMIT 1
      ) e ON TRUE`,
      [[`$$${stream}`, '$settings']],
    );

    if (result.rows.length !== 2) {
      throw new Error('Incomplete authorization state');
    }

    let streamMetadata: unknown = {};
    let settings: Record<string, unknown> = {};

    for (const [index, row] of result.rows.entries()) {
      if (row.oversized || row.deleted_at !== null || row.tombstoned) {
        throw new Error('Unavailable authorization state');
      }

      if (row.data === null) {
        if (row.current_generation !== null || row.has_history) {
          throw new Error('Unavailable authorization state');
        }

        continue;
      }

      const value: unknown = JSON.parse(Buffer.from(row.data).toString('utf8'));

      if (index === 1) {
        if (!value || typeof value !== 'object' || Array.isArray(value)) {
          throw new Error('Invalid settings');
        }

        settings = value as Record<string, unknown>;
      } else {
        streamMetadata = value;
      }
    }

    if (
      !evaluateAcl({
        stream,
        action:
          operation === 'delete'
            ? 'delete'
            : raw.startsWith('$$')
              ? 'metawrite'
              : 'write',
        principal: { username: principal.login, groups: [...principal.groups] },
        metadata: streamMetadata,
        defaultsKnown: true,
        userDefault: settings.$userStreamAcl,
        systemDefault: settings.$systemStreamAcl,
      })
    ) {
      throw new GrpcStatusError(
        'Write not authorized',
        status.PERMISSION_DENIED,
      );
    }
  } catch (error) {
    if (error instanceof GrpcStatusError) {
      if (error.code === status.PERMISSION_DENIED) {
        const trailers = new Metadata();

        trailers.set('exception', 'access-denied');
        throw new GrpcStatusError(
          'Write not authorized',
          status.PERMISSION_DENIED,
          'Write not authorized',
          trailers,
        );
      }

      throw error;
    }

    if (error instanceof RpcException) {
      const detail = error.getError();

      if (
        typeof detail === 'object' &&
        'code' in detail &&
        typeof detail.code === 'number'
      ) {
        throw new GrpcStatusError('Authentication failed', detail.code);
      }
    }

    throw new GrpcStatusError(
      'Write authorization unavailable',
      status.UNAVAILABLE,
    );
  }
}
