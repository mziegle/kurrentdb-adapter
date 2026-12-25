// Standalone policy only: callers must supply authenticated, trusted principals,
// current stream metadata and current $settings defaults. Not an RPC guard.
export type AclAction = 'read' | 'write' | 'delete' | 'metaread' | 'metawrite';
export interface AclPrincipal {
  username: string;
  groups: string[];
}
export interface AclRequest {
  stream: string;
  action: AclAction;
  principal: AclPrincipal | null;
  metadata: unknown;
  // Set only after successfully reading and validating the current settings state.
  defaultsKnown?: boolean;
  // Raw $settings ACL objects; undefined means confirmed built-in defaults only
  // when defaultsKnown is true.
  userDefault?: unknown;
  systemDefault?: unknown;
}
const keys: Record<AclAction, string> = {
  read: '$r',
  write: '$w',
  delete: '$d',
  metaread: '$mr',
  metawrite: '$mw',
};
const record = (v: unknown): v is Record<string, unknown> =>
  typeof v === 'object' && v !== null && !Array.isArray(v);
const roles = (v: unknown): v is string | string[] =>
  typeof v === 'string' ||
  (Array.isArray(v) && v.every((x) => typeof x === 'string'));
const validAcl = (v: unknown): v is Record<string, unknown> =>
  record(v) &&
  Object.values(keys).every((k) => !Object.hasOwn(v, k) || roles(v[k]));

export function evaluateAcl(request: AclRequest): boolean {
  if (
    !request ||
    typeof request.stream !== 'string' ||
    !request.stream ||
    !Object.hasOwn(keys, request.action) ||
    request.defaultsKnown !== true ||
    !record(request.metadata)
  ) {
    return false;
  }

  const principal = request.principal;

  if (
    principal !== null &&
    (!record(principal) ||
      typeof principal.username !== 'string' ||
      !principal.username ||
      !Array.isArray(principal.groups) ||
      !principal.groups.every((x) => typeof x === 'string'))
  ) {
    return false;
  }

  const acl = Object.hasOwn(request.metadata, '$acl')
    ? request.metadata.$acl
    : {};
  const fallback = (
    request.stream.startsWith('$') ? request.systemDefault : request.userDefault
  ) as Record<string, unknown> | undefined;

  if (
    !validAcl(acl) ||
    (request.userDefault !== undefined && !validAcl(request.userDefault)) ||
    (request.systemDefault !== undefined && !validAcl(request.systemDefault))
  ) {
    return false;
  }

  // The secured v26 reference rejects anonymous stream operations before ACLs.
  if (principal === null) {
    return false;
  }

  if (principal.groups.includes('$admins')) {
    return true;
  }

  const key = keys[request.action];
  const selected =
    acl[key] ??
    fallback?.[key] ??
    (request.stream.startsWith('$') ? '$admins' : '$all');
  const entries =
    typeof selected === 'string' ? [selected] : (selected as string[]);

  return entries.some(
    (role) =>
      role === '$all' ||
      (principal !== null &&
        (role === principal.username || principal.groups.includes(role))),
  );
}
