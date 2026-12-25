import { loadProbeTls } from './probe-tls';

// This validates prerequisites, not security readiness. There is deliberately
// no environment variable that can claim the gateway/guards are installed.
export function validatePublicSecurityConfiguration(
  env: NodeJS.ProcessEnv,
): void {
  const mode = env.SECURITY_MODE;

  if (mode === undefined) {
    return;
  }

  if (mode !== 'postgres-secure') {
    throw new Error('Invalid SECURITY_MODE');
  }

  if (!env.GRPC_TLS_CERT_FILE?.trim() || !env.GRPC_TLS_KEY_FILE?.trim()) {
    throw new Error(
      'postgres-secure requires GRPC_TLS_CERT_FILE and GRPC_TLS_KEY_FILE',
    );
  }

  loadProbeTls(env);

  if (env.EVENT_STORE_BACKEND !== 'postgres') {
    throw new Error('postgres-secure requires EVENT_STORE_BACKEND=postgres');
  }

  const connectionString = env.POSTGRES_URL;

  if (!connectionString?.trim()) {
    throw new Error('postgres-secure requires an explicit POSTGRES_URL');
  }

  let parsed: URL;

  try {
    parsed = new URL(connectionString);
  } catch {
    throw new Error('Invalid POSTGRES_URL');
  }

  if (
    !['postgres:', 'postgresql:'].includes(parsed.protocol) ||
    !parsed.hostname ||
    parsed.pathname === '' ||
    parsed.pathname === '/'
  ) {
    throw new Error('Invalid POSTGRES_URL');
  }

  // Public bootstrap does not yet install a complete, verified security bundle.
  // Never replace this with a deployer-supplied claim of readiness.
  throw new Error(
    'Public secure mode is not available: gateway and guards are not installed and all entry points and resources are not verified',
  );
}
