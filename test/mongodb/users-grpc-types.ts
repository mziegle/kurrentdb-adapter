import * as grpc from '@grpc/grpc-js';
import { Binary } from 'mongodb';

export type UserMethod =
  | 'create'
  | 'update'
  | 'delete'
  | 'disable'
  | 'enable'
  | 'resetPassword'
  | 'changePassword';

// proto-loader returns int64 values as Long objects with its default options.
export interface UserDetails {
  fullName: string;
  groups: string[];
  lastUpdated: { ticksSinceEpoch: { toString(): string } };
}

export type UsersRpc = grpc.Client &
  Record<
    UserMethod,
    (
      request: { options: object },
      metadata: grpc.Metadata,
      callback: (error: grpc.ServiceError | null) => void,
    ) => grpc.ClientUnaryCall
  > & {
    details(
      request: { options: { loginName: string } },
      metadata: grpc.Metadata,
    ): grpc.ClientReadableStream<{ userDetails: UserDetails }>;
  };

export interface UsersPackage {
  event_store: {
    client: {
      users: {
        Users: new (
          address: string,
          credentials: grpc.ChannelCredentials,
        ) => UsersRpc;
      };
    };
  };
}

export interface UserDocument {
  _id: string;
  password_salt: Buffer | Binary;
  password_hash: Buffer | Binary;
  disabled: boolean;
  groups: string[];
  full_name?: string;
  updated_at?: Date;
}
