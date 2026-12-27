export { RemoteMetastoreError } from './protocol/rpc.js';

export { CommittedFailure } from './service/common.js';
export {
  MetastoreError,
  NeedMoreData,
  ProtocolError,
  RemoteApplicationError,
} from './error-definitions.js';
export { ProtocolLimitError } from './protocol/thrift.js';
export { isMetastoreError } from './error-definitions.js';
