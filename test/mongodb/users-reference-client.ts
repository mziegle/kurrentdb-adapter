import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as grpc from '@grpc/grpc-js';
import * as loader from '@grpc/proto-loader';

type UserOptions = {
  loginName: string;
  fullName?: string;
  password?: string;
  groups?: string[];
  currentPassword?: string;
  newPassword?: string;
};
type Method =
  | 'create'
  | 'disable'
  | 'enable'
  | 'update'
  | 'resetPassword'
  | 'changePassword'
  | 'delete';
type UserDetails = { fullName: string; groups: string[] };
type Unary = (
  request: { options: UserOptions },
  metadata: grpc.Metadata,
  options: grpc.CallOptions,
  callback: (error: grpc.ServiceError | null) => void,
) => grpc.ClientUnaryCall;
type UsersClient = grpc.Client &
  Record<Method, Unary> & {
    details(
      request: { options: { loginName: string } },
      metadata: grpc.Metadata,
      options: grpc.CallOptions,
    ): grpc.ClientReadableStream<{ userDetails: UserDetails }>;
  };
type UsersConstructor = new (
  address: string,
  credentials: grpc.ChannelCredentials,
  options: grpc.ChannelOptions,
) => UsersClient;

export function referenceClient(): UsersClient {
  assert.equal(process.env.SECURITY_DISPOSABLE, 'yes');
  assert.ok(process.env.SECURITY_REFERENCE_URL);
  const url = new URL(process.env.SECURITY_REFERENCE_URL);

  assert.equal(url.hostname, 'localhost');
  const ca = url.searchParams.get('tlsCaFile');

  assert.ok(ca);
  const definition = grpc.loadPackageDefinition(
    loader.loadSync('users.proto', { includeDirs: ['proto/Grpc'] }),
  );
  const { Users } = (
    definition.event_store as unknown as {
      client: { users: { Users: UsersConstructor } };
    }
  ).client.users;

  return new Users(url.host, grpc.credentials.createSsl(fs.readFileSync(ca)), {
    'grpc.ssl_target_name_override': 'localhost',
  });
}

export function metadata(user?: string, password?: string): grpc.Metadata {
  const result = new grpc.Metadata();

  if (user) {
    result.set(
      'authorization',
      `Basic ${Buffer.from(`${user}:${password}`).toString('base64')}`,
    );
  }

  return result;
}

export function call(
  client: UsersClient,
  method: Method,
  options: UserOptions,
  meta: grpc.Metadata,
): Promise<number> {
  return new Promise((resolve) =>
    client[method](
      { options },
      meta,
      { deadline: Date.now() + 5000 },
      (error) => resolve(error?.code ?? 0),
    ),
  );
}

export function details(
  client: UsersClient,
  name: string,
  admin: grpc.Metadata,
): Promise<UserDetails[]> {
  return new Promise((resolve, reject) => {
    const rows: UserDetails[] = [];
    const stream = client.details({ options: { loginName: name } }, admin, {
      deadline: Date.now() + 5000,
    });

    stream.on('data', (row: { userDetails: UserDetails }) =>
      rows.push(row.userDetails),
    );
    stream.on('error', reject);
    stream.on('end', () => resolve(rows));
  });
}
