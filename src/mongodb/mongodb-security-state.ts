import { randomUUID } from 'node:crypto';
import { ClientSession, MongoClient } from 'mongodb';

/** Test-only primitive, not an authorization or public user-management API. */
export class MongoSecurityState {
  constructor(
    private readonly client: MongoClient,
    private readonly database: string,
  ) {}

  private requireOptIn(): void {
    if (
      process.env.NODE_ENV !== 'test' ||
      process.env.MONGODB_TEST_WRITE_FENCE !== 'true'
    ) {
      throw new Error('Experimental MongoDB security state is disabled');
    }
  }

  async touchAuthorizationFence(session: ClientSession): Promise<void> {
    this.requireOptIn();

    if (!session.inTransaction()) {
      throw new Error('Active transaction required');
    }

    await this.client
      .db(this.database)
      .collection('authorization_global_fence')
      .updateOne(
        { _id: 'security' } as never,
        { $set: { token: randomUUID() } },
        { upsert: true, session },
      );
  }

  async setGroups(login: string, groups: string[]): Promise<void> {
    this.requireOptIn();

    if (
      !login ||
      !Array.isArray(groups) ||
      !groups.every((g) => typeof g === 'string' && g.length > 0)
    ) {
      throw new Error('Invalid membership');
    }

    const newGroups = [...groups];
    const session = this.client.startSession();

    try {
      await session.withTransaction(
        async () => {
          await this.touchAuthorizationFence(session);
          const result = await this.client
            .db(this.database)
            .collection('adapter_auth_users')
            .updateOne(
              { _id: login } as never,
              { $set: { groups: newGroups } },
              { session },
            );

          if (result.matchedCount !== 1) {
            throw new Error('Principal not found');
          }
        },
        { readConcern: { level: 'snapshot' } },
      );
    } finally {
      await session.endSession();
    }
  }
}
