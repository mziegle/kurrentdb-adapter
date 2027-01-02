import { registerWriteRecovery } from './contracts/suites/write-recovery.contract';
import { setupWriteProcesses } from './contracts/write-processes';

jest.setTimeout(90000);

for (const backend of ['postgres', 'mongodb'] as const) {
  registerWriteRecovery(backend, () => setupWriteProcesses(backend));
}
