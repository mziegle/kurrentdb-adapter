import { Module } from '@nestjs/common';
import { OperationsModule } from '../operations/operations.module';
import { PostgresModule } from '../postgres/postgres.module';
import { StreamsController } from './streams.controller';
import { ReadAuthGuard } from '../security/read-auth.guard';
import { SecurityModule } from '../security/security.module';

@Module({
  imports: [PostgresModule, OperationsModule, SecurityModule],
  controllers: [StreamsController],
  providers: [ReadAuthGuard],
  exports: [PostgresModule],
})
export class StreamsModule {}
