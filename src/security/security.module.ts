import { Module } from '@nestjs/common';
import {
  PostgresPrincipalService,
  PRINCIPAL_SERVICE,
} from './principal.service';

@Module({
  providers: [
    PostgresPrincipalService,
    { provide: PRINCIPAL_SERVICE, useExisting: PostgresPrincipalService },
  ],
  exports: [PRINCIPAL_SERVICE, PostgresPrincipalService],
})
export class SecurityModule {}
