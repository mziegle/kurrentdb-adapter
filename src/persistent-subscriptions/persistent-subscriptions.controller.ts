import { Controller } from '@nestjs/common';
import {
  PersistentSubscriptionsController as Contract,
  PersistentSubscriptionsControllerMethods,
} from '../interfaces/persistent';
import { unsupportedRpc } from '../shared/unsupported-rpc';

@Controller()
@PersistentSubscriptionsControllerMethods()
export class PersistentSubscriptionsController implements Contract {
  create(): never {
    return unsupportedRpc('PersistentSubscriptions.Create');
  }

  update(): never {
    return unsupportedRpc('PersistentSubscriptions.Update');
  }

  delete(): never {
    return unsupportedRpc('PersistentSubscriptions.Delete');
  }

  read(): never {
    return unsupportedRpc('PersistentSubscriptions.Read');
  }

  getInfo(): never {
    return unsupportedRpc('PersistentSubscriptions.GetInfo');
  }

  replayParked(): never {
    return unsupportedRpc('PersistentSubscriptions.ReplayParked');
  }

  list(): never {
    return unsupportedRpc('PersistentSubscriptions.List');
  }

  restartSubsystem(): never {
    return unsupportedRpc('PersistentSubscriptions.RestartSubsystem');
  }
}
