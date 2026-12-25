import { Module } from '@nestjs/common';
import { UsersController } from './users.controller';
import { UserStoreSchema } from './user-store-schema';
import { SecurityModule } from '../security/security.module';

@Module({
  imports: [SecurityModule],
  controllers: [UsersController],
  providers: [UserStoreSchema],
})
export class UsersModule {}
