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
