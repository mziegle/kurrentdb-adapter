import { Controller } from '@nestjs/common';
import { RpcException } from '@nestjs/microservices';
import { status } from '@grpc/grpc-js';
import {
  UsersController as UsersControllerContract,
  UsersControllerMethods,
} from '../interfaces/users';

@Controller()
@UsersControllerMethods()
export class UsersController implements UsersControllerContract {
  private unsupported(): never {
    throw new RpcException({
      code: status.UNIMPLEMENTED,
      message: 'User management is not implemented',
    });
  }

  create(): never {
    return this.unsupported();
  }

  update(): never {
    return this.unsupported();
  }

  delete(): never {
    return this.unsupported();
  }

  disable(): never {
    return this.unsupported();
  }

  enable(): never {
    return this.unsupported();
  }

  details(): never {
    return this.unsupported();
  }

  changePassword(): never {
    return this.unsupported();
  }

  resetPassword(): never {
    return this.unsupported();
  }
}
