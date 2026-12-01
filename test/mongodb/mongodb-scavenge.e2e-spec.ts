import { setupMongoDBBackend } from './mongodb-backend';
import { registerScavengeContractSuite } from '../contracts/scavenge-contract-suite';

registerScavengeContractSuite('MongoDB Adapter', () =>
  setupMongoDBBackend({ unsafeScavenge: true }),
);
