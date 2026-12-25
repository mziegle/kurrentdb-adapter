import { status } from '@grpc/grpc-js';
import { RpcException } from '@nestjs/microservices';
import { derivePrincipalHash, ScryptAdmissionError } from './scrypt-pool';

/** User-management calls have no cancellation signal and must not queue. */
export async function deriveUserHash(
  password: string,
  salt: Buffer,
): Promise<Buffer> {
  try {
    return await derivePrincipalHash(password, salt);
  } catch (error) {
    if (error instanceof ScryptAdmissionError) {
      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'Password hashing unavailable',
      });
    }

    throw error;
  }
}
