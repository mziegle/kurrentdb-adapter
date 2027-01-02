import { Controller } from '@nestjs/common';
import { GrpcMethod } from '@nestjs/microservices';
import {
  SupportedMethods,
  SupportedMethod,
} from '../interfaces/serverfeatures';
import { Metadata } from '@grpc/grpc-js';
import { extractGrpcMetadata, logHotPath } from '../shared/debug-log';

const GOSSIP_SERVICE_NAME = 'event_store.client.gossip.gossip';
const MONITORING_SERVICE_NAME = 'event_store.client.monitoring.monitoring';
const OPERATIONS_SERVICE_NAME = 'event_store.client.operations.operations';
const SERVER_FEATURES_SERVICE_NAME =
  'event_store.client.server_features.serverfeatures';
const STREAMS_SERVICE_NAME = 'event_store.client.streams.streams';

@Controller()
export class ServerFeaturesController {
  private readonly mongoBackend = process.env.EVENT_STORE_BACKEND === 'mongodb';
  private readonly mongoScavengeEnabled =
    process.env.MONGODB_UNSAFE_ENABLE_SCAVENGE === 'true';

  @GrpcMethod('ServerFeatures', 'getSupportedMethods')
  getSupportedMethods(_: unknown, metadata?: Metadata): SupportedMethods {
    const response = {
      eventStoreServerVersion: '24.0.0',
      methods: [
        this.createSupportedMethod('append', STREAMS_SERVICE_NAME),
        this.createSupportedMethod('batchappend', STREAMS_SERVICE_NAME, [
          'deadline_duration',
        ]),
        this.createSupportedMethod('delete', STREAMS_SERVICE_NAME),
        this.createSupportedMethod('read', STREAMS_SERVICE_NAME, [
          'position',
          'events',
        ]),
        this.createSupportedMethod('tombstone', STREAMS_SERVICE_NAME),
        ...(!this.mongoBackend || this.mongoScavengeEnabled
          ? [
              this.createSupportedMethod(
                'startscavenge',
                OPERATIONS_SERVICE_NAME,
              ),
              this.createSupportedMethod(
                'stopscavenge',
                OPERATIONS_SERVICE_NAME,
              ),
            ]
          : []),
        this.createSupportedMethod('read', GOSSIP_SERVICE_NAME),
        this.createSupportedMethod('stats', MONITORING_SERVICE_NAME),

        this.createSupportedMethod(
          'getsupportedmethods',
          SERVER_FEATURES_SERVICE_NAME,
        ),
      ],
    };

    logHotPath('gRPC ServerFeatures.GetSupportedMethods', {
      summary: `version=${response.eventStoreServerVersion} methods=${response.methods.length}`,
      trace: {
        metadata: extractGrpcMetadata(metadata),
        responsePreview: {
          eventStoreServerVersion: response.eventStoreServerVersion,
          methodCount: response.methods.length,
        },
      },
    });

    return response;
  }

  private createSupportedMethod(
    methodName: string,
    serviceName: string,
    features: string[] = [],
  ): SupportedMethod {
    return {
      methodName,
      serviceName,
      features,
    };
  }
}
