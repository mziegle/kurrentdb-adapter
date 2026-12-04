import { readFileSync } from 'node:fs';
import { createSecureContext, TlsOptions } from 'node:tls';

export function loadProbeTls(env: NodeJS.ProcessEnv): TlsOptions | undefined {
  const certificateFile = env.GRPC_TLS_CERT_FILE;
  const keyFile = env.GRPC_TLS_KEY_FILE;

  if (certificateFile === undefined && keyFile === undefined) {
    return undefined;
  }

  if (!certificateFile?.trim() || !keyFile?.trim()) {
    throw new Error('Set both GRPC_TLS_CERT_FILE and GRPC_TLS_KEY_FILE');
  }

  try {
    const options: TlsOptions = {
      cert: readFileSync(certificateFile),
      key: readFileSync(keyFile),
      minVersion: 'TLSv1.2',
      ALPNProtocols: ['h2', 'http/1.1'],
      handshakeTimeout: 10000,
    };

    createSecureContext(options);

    return options;
  } catch {
    throw new Error('Cannot load the gRPC TLS certificate and private key');
  }
}
