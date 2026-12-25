import { parseMetadataPolicyUpdate } from './postgres-retention';

describe('PostgreSQL metadata precision', () => {
  it('rejects a JSON integer outside the safe range', () => {
    expect(() =>
      parseMetadataPolicyUpdate('$$s', [
        {
          id: undefined,
          customMetadata: Buffer.alloc(0),
          metadata: { type: '$metadata', 'content-type': 'application/json' },
          data: Buffer.from('{"$tb":9007199254740993}'),
        },
      ]),
    ).toThrow();
  });
});
