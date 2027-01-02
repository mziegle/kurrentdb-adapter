import { Controller, Inject } from '@nestjs/common';
import {
  OperationsController as OperationsControllerContract,
  OperationsControllerMethods,
  ScavengeResp,
  StartScavengeReq,
  StopScavengeReq,
} from '../interfaces/operations';
import { unsupportedRpc } from '../shared/unsupported-rpc';
import { AdapterStatsService } from './adapter-stats.service';
import {
  EVENT_STORE_BACKEND,
  EventStoreBackend,
} from '../event-store/event-store-backend';
import { Metadata, status } from '@grpc/grpc-js';
import { GrpcStatusError } from '../event-store/event-store.errors';
import { RpcException } from '@nestjs/microservices';
import {
  extractGrpcMetadata,
  logHotPath,
  summarizeGrpcMetadata,
} from '../shared/debug-log';
@Controller()
@OperationsControllerMethods()
export class OperationsController implements OperationsControllerContract {
  constructor(
    @Inject(EVENT_STORE_BACKEND)
    private readonly eventStore: EventStoreBackend,
    private readonly stats: AdapterStatsService,
  ) {}

  startScavenge(request: StartScavengeReq, metadata?: Metadata): ScavengeResp {
    logHotPath('gRPC Operations.StartScavenge', {
      summary: summarizeGrpcMetadata(metadata),
      trace: {
        metadata: extractGrpcMetadata(metadata),
        request,
      },
    });
    const operation = this.stats.startOperation('startScavenge');

    try {
      const response = this.eventStore.startScavenge(request);

      operation.succeeded();

      return response;
    } catch (error: unknown) {
      operation.failed();

      if (
        error instanceof Error &&
        'code' in error &&
        error.code === status.UNIMPLEMENTED
      ) {
        throw new RpcException({
          code: status.UNIMPLEMENTED,
          message: error.message,
        });
      }

      throw error;
    }
  }

  stopScavenge(request: StopScavengeReq, metadata?: Metadata): ScavengeResp {
    logHotPath('gRPC Operations.StopScavenge', {
      summary: summarizeGrpcMetadata(metadata),
      trace: {
        metadata: extractGrpcMetadata(metadata),
        request,
      },
    });
    const operation = this.stats.startOperation('stopScavenge');

    try {
      const response = this.eventStore.stopScavenge(request);

      operation.succeeded();

      return response;
    } catch (error: unknown) {
      operation.failed();

      if (
        error instanceof GrpcStatusError &&
        (error.code === status.UNIMPLEMENTED || error.code === status.NOT_FOUND)
      ) {
        throw new RpcException({ code: error.code, message: error.message });
      }

      throw error;
    }
  }

  shutdown(): never {
    return unsupportedRpc('Operations.Shutdown');
  }

  mergeIndexes(): never {
    return unsupportedRpc('Operations.MergeIndexes');
  }

  resignNode(): never {
    return unsupportedRpc('Operations.ResignNode');
  }

  setNodePriority(): never {
    return unsupportedRpc('Operations.SetNodePriority');
  }

  restartPersistentSubscriptions(): never {
    return unsupportedRpc('Operations.RestartPersistentSubscriptions');
  }
}
