import { toNumber } from './postgres-value';

describe('PostgreSQL integer conversion', () => {
  it('rejects unsafe values rather than rounding distinct 64-bit integers', () => {
    expect(toNumber('9007199254740991')).toBe(Number.MAX_SAFE_INTEGER);
    expect(() => toNumber('9007199254740993')).toThrow();
  });
});
