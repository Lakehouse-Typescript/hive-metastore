export class MetastoreError extends Error {
  constructor(
    readonly type: string,
    message: string,
  ) {
    super(message);
  }
}

export class NeedMoreData extends Error {}

export class ProtocolError extends Error {}

export class RemoteApplicationError extends Error {
  constructor(
    message: string,
    readonly type: number,
  ) {
    super(message);
  }
}

/** Match MetastoreError and optionally narrow its type. */
export function isMetastoreError<
  Value extends MetastoreError['type'],
>(
  error: unknown, type: Value, ...others: Value[]
): error is MetastoreError & { readonly type: Value };
export function isMetastoreError(
  error: unknown, ...types: MetastoreError['type'][]
): error is MetastoreError;
export function isMetastoreError(
  error: unknown, ...types: MetastoreError['type'][]
): error is MetastoreError {
  return error instanceof MetastoreError &&
    (types.length === 0 || types.includes(error.type));
}
