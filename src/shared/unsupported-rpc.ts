import { status } from '@grpc/grpc-js';
import { RpcException } from '@nestjs/microservices';

export function unsupportedRpc(method: string): never {
  throw new RpcException({
    code: status.UNIMPLEMENTED,
    message: `${method} is unsupported`,
  });
}
