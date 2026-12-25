/** Only for an isolated test server. Public bootstrap must never enable it. */
export function mongoTestWriteAuthEnabled(): boolean {
  return (
    process.env.NODE_ENV === 'test' &&
    process.env.MONGODB_TEST_WRITE_AUTH === 'true' &&
    process.env.MONGODB_TEST_WRITE_FENCE === 'true' &&
    process.env.EXPERIMENTAL_WRITE_AUTH === 'true' &&
    process.env.MONGODB_EXPERIMENTAL_GROUP_COMMIT !== 'true' &&
    process.env.MONGODB_UNSAFE_ENABLE_SCAVENGE !== 'true'
  );
}
