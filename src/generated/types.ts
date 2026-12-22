// Generated from the Apache Hive and Thrift IDL. Run npm run generate.
export enum HiveObjectType {
  GLOBAL = 1,
  DATABASE = 2,
  TABLE = 3,
  PARTITION = 4,
  COLUMN = 5,
  DATACONNECTOR = 6,
}

export enum PrincipalType {
  USER = 1,
  ROLE = 2,
  GROUP = 3,
}

export enum PartitionEventType {
  LOAD_DONE = 1,
}

export enum TxnState {
  COMMITTED = 1,
  ABORTED = 2,
  OPEN = 3,
}

export enum LockLevel {
  DB = 1,
  TABLE = 2,
  PARTITION = 3,
}

export enum LockState {
  ACQUIRED = 1,
  WAITING = 2,
  ABORT = 3,
  NOT_ACQUIRED = 4,
}

export enum LockType {
  SHARED_READ = 1,
  SHARED_WRITE = 2,
  EXCLUSIVE = 3,
  EXCL_WRITE = 4,
}

export enum CompactionType {
  MINOR = 1,
  MAJOR = 2,
  REBALANCE = 3,
  ABORT_TXN_CLEANUP = 4,
  SMART_OPTIMIZE = 5,
}

export enum GrantRevokeType {
  GRANT = 1,
  REVOKE = 2,
}

export enum DataOperationType {
  SELECT = 1,
  INSERT = 2,
  UPDATE = 3,
  DELETE = 4,
  UNSET = 5,
  NO_TXN = 6,
}

export enum EventRequestType {
  INSERT = 1,
  UPDATE = 2,
  DELETE = 3,
}

export enum SerdeType {
  HIVE = 1,
  SCHEMA_REGISTRY = 2,
}

export enum SchemaType {
  HIVE = 1,
  AVRO = 2,
}

export enum SchemaCompatibility {
  NONE = 1,
  BACKWARD = 2,
  FORWARD = 3,
  BOTH = 4,
}

export enum SchemaValidation {
  LATEST = 1,
  ALL = 2,
}

export enum SchemaVersionState {
  INITIATED = 1,
  START_REVIEW = 2,
  CHANGES_REQUIRED = 3,
  REVIEWED = 4,
  ENABLED = 5,
  DISABLED = 6,
  ARCHIVED = 7,
  DELETED = 8,
}

export enum DatabaseType {
  NATIVE = 1,
  REMOTE = 2,
}

export enum FunctionType {
  JAVA = 1,
}

export enum ResourceType {
  JAR = 1,
  FILE = 2,
  ARCHIVE = 3,
}

export enum TxnType {
  DEFAULT = 0,
  REPL_CREATED = 1,
  READ_ONLY = 2,
  COMPACTION = 3,
  MATER_VIEW_REBUILD = 4,
  SOFT_DELETE = 5,
  REBALANCE_COMPACTION = 6,
}

export enum GetTablesExtRequestFields {
  ACCESS_TYPE = 1,
  PROCESSOR_CAPABILITIES = 2,
  ALL = 2147483647,
}

export enum CompactionMetricsMetricType {
  NUM_OBSOLETE_DELTAS = 0,
  NUM_DELTAS = 1,
  NUM_SMALL_DELTAS = 2,
}

export enum FileMetadataExprType {
  ORC_SARG = 1,
}

export enum ClientCapability {
  TEST_CAPABILITY = 1,
  INSERT_ONLY_TABLES = 2,
}

export enum WMResourcePlanStatus {
  ACTIVE = 1,
  ENABLED = 2,
  DISABLED = 3,
}

export enum WMPoolSchedulingPolicy {
  FAIR = 1,
  FIFO = 2,
}

export enum ScheduledQueryMaintenanceRequestType {
  CREATE = 1,
  ALTER = 2,
  DROP = 3,
}

export enum QueryState {
  INITED = 0,
  EXECUTING = 1,
  FAILED = 2,
  FINISHED = 3,
  TIMED_OUT = 4,
  AUTO_DISABLED = 5,
}

export enum PartitionFilterMode {
  BY_NAMES = 0,
  BY_VALUES = 1,
  BY_EXPR = 2,
}

export enum fb_status {
  DEAD = 0,
  STARTING = 1,
  ALIVE = 2,
  STOPPING = 3,
  STOPPED = 4,
  WARNING = 5,
}

export interface Version {
  version?: string;
  comments?: string;
}

export interface FieldSchema {
  name?: string;
  type?: string;
  comment?: string;
}

export interface EnvironmentContext {
  properties?: Record<string, string>;
}

export interface SQLPrimaryKey {
  table_db?: string;
  table_name?: string;
  column_name?: string;
  key_seq?: number;
  pk_name?: string;
  enable_cstr?: boolean;
  validate_cstr?: boolean;
  rely_cstr?: boolean;
  catName?: string;
}

export interface SQLForeignKey {
  pktable_db?: string;
  pktable_name?: string;
  pkcolumn_name?: string;
  fktable_db?: string;
  fktable_name?: string;
  fkcolumn_name?: string;
  key_seq?: number;
  update_rule?: number;
  delete_rule?: number;
  fk_name?: string;
  pk_name?: string;
  enable_cstr?: boolean;
  validate_cstr?: boolean;
  rely_cstr?: boolean;
  catName?: string;
}

export interface SQLUniqueConstraint {
  catName?: string;
  table_db?: string;
  table_name?: string;
  column_name?: string;
  key_seq?: number;
  uk_name?: string;
  enable_cstr?: boolean;
  validate_cstr?: boolean;
  rely_cstr?: boolean;
}

export interface SQLNotNullConstraint {
  catName?: string;
  table_db?: string;
  table_name?: string;
  column_name?: string;
  nn_name?: string;
  enable_cstr?: boolean;
  validate_cstr?: boolean;
  rely_cstr?: boolean;
}

export interface SQLDefaultConstraint {
  catName?: string;
  table_db?: string;
  table_name?: string;
  column_name?: string;
  default_value?: string;
  dc_name?: string;
  enable_cstr?: boolean;
  validate_cstr?: boolean;
  rely_cstr?: boolean;
}

export interface SQLCheckConstraint {
  catName?: string;
  table_db?: string;
  table_name?: string;
  column_name?: string;
  check_expression?: string;
  dc_name?: string;
  enable_cstr?: boolean;
  validate_cstr?: boolean;
  rely_cstr?: boolean;
}

export interface SQLAllTableConstraints {
  primaryKeys?: Array<SQLPrimaryKey>;
  foreignKeys?: Array<SQLForeignKey>;
  uniqueConstraints?: Array<SQLUniqueConstraint>;
  notNullConstraints?: Array<SQLNotNullConstraint>;
  defaultConstraints?: Array<SQLDefaultConstraint>;
  checkConstraints?: Array<SQLCheckConstraint>;
}

export interface Type {
  name?: string;
  type1?: string;
  type2?: string;
  fields?: Array<FieldSchema>;
}

export interface PropertySetRequest {
  nameSpace: string;
  propertyMap?: Record<string, string>;
}

export interface PropertyGetRequest {
  nameSpace: string;
  mapPrefix?: string;
  mapPredicate?: string;
  mapSelection?: Array<string>;
}

export interface PropertyGetResponse {
  properties?: Record<string, Record<string, string>>;
}

export interface HiveObjectRef {
  objectType?: HiveObjectType;
  dbName?: string;
  objectName?: string;
  partValues?: Array<string>;
  columnName?: string;
  catName?: string;
}

export interface PrivilegeGrantInfo {
  privilege?: string;
  createTime?: number;
  grantor?: string;
  grantorType?: PrincipalType;
  grantOption?: boolean;
}

export interface HiveObjectPrivilege {
  hiveObject?: HiveObjectRef;
  principalName?: string;
  principalType?: PrincipalType;
  grantInfo?: PrivilegeGrantInfo;
  authorizer?: string;
}

export interface PrivilegeBag {
  privileges?: Array<HiveObjectPrivilege>;
}

export interface PrincipalPrivilegeSet {
  userPrivileges?: Record<string, Array<PrivilegeGrantInfo>>;
  groupPrivileges?: Record<string, Array<PrivilegeGrantInfo>>;
  rolePrivileges?: Record<string, Array<PrivilegeGrantInfo>>;
}

export interface GrantRevokePrivilegeRequest {
  requestType?: GrantRevokeType;
  privileges?: PrivilegeBag;
  revokeGrantOption?: boolean;
}

export interface GrantRevokePrivilegeResponse {
  success?: boolean;
}

export interface TruncateTableRequest {
  dbName: string;
  tableName: string;
  partNames?: Array<string>;
  writeId?: bigint;
  validWriteIdList?: string;
  environmentContext?: EnvironmentContext;
}

export interface TruncateTableResponse {
}

export interface Role {
  roleName?: string;
  createTime?: number;
  ownerName?: string;
}

export interface RolePrincipalGrant {
  roleName?: string;
  principalName?: string;
  principalType?: PrincipalType;
  grantOption?: boolean;
  grantTime?: number;
  grantorName?: string;
  grantorPrincipalType?: PrincipalType;
}

export interface GetRoleGrantsForPrincipalRequest {
  principal_name: string;
  principal_type: PrincipalType;
}

export interface GetRoleGrantsForPrincipalResponse {
  principalGrants: Array<RolePrincipalGrant>;
}

export interface GetPrincipalsInRoleRequest {
  roleName: string;
}

export interface GetPrincipalsInRoleResponse {
  principalGrants: Array<RolePrincipalGrant>;
}

export interface GrantRevokeRoleRequest {
  requestType?: GrantRevokeType;
  roleName?: string;
  principalName?: string;
  principalType?: PrincipalType;
  grantor?: string;
  grantorType?: PrincipalType;
  grantOption?: boolean;
}

export interface GrantRevokeRoleResponse {
  success?: boolean;
}

export interface Catalog {
  name?: string;
  description?: string;
  locationUri?: string;
  createTime?: number;
}

export interface CreateCatalogRequest {
  catalog?: Catalog;
}

export interface AlterCatalogRequest {
  name?: string;
  newCat?: Catalog;
}

export interface GetCatalogRequest {
  name?: string;
}

export interface GetCatalogResponse {
  catalog?: Catalog;
}

export interface GetCatalogsResponse {
  names?: Array<string>;
}

export interface DropCatalogRequest {
  name?: string;
  ifExists?: boolean;
}

export interface Database {
  name?: string;
  description?: string;
  locationUri?: string;
  parameters?: Record<string, string>;
  privileges?: PrincipalPrivilegeSet;
  ownerName?: string;
  ownerType?: PrincipalType;
  catalogName?: string;
  createTime?: number;
  managedLocationUri?: string;
  type?: DatabaseType;
  connector_name?: string;
  remote_dbname?: string;
}

export interface GetDatabaseObjectsRequest {
  catalogName?: string;
  pattern?: string;
}

export interface GetDatabaseObjectsResponse {
  databases: Array<Database>;
}

export interface SerDeInfo {
  name?: string;
  serializationLib?: string;
  parameters?: Record<string, string>;
  description?: string;
  serializerClass?: string;
  deserializerClass?: string;
  serdeType?: SerdeType;
}

export interface Order {
  col?: string;
  order?: number;
}

export interface SkewedInfo {
  skewedColNames?: Array<string>;
  skewedColValues?: Array<Array<string>>;
  skewedColValueLocationMaps?: Map<Array<string>, string>;
}

export interface StorageDescriptor {
  cols?: Array<FieldSchema>;
  location?: string;
  inputFormat?: string;
  outputFormat?: string;
  compressed?: boolean;
  numBuckets?: number;
  serdeInfo?: SerDeInfo;
  bucketCols?: Array<string>;
  sortCols?: Array<Order>;
  parameters?: Record<string, string>;
  skewedInfo?: SkewedInfo;
  storedAsSubDirectories?: boolean;
}

export interface CreationMetadata {
  catName: string;
  dbName: string;
  tblName: string;
  tablesUsed: Set<string>;
  validTxnList?: string;
  materializationTime?: bigint;
  sourceTables?: Array<SourceTable>;
}

export interface BooleanColumnStatsData {
  numTrues: bigint;
  numFalses: bigint;
  numNulls: bigint;
  bitVectors?: Uint8Array;
}

export interface DoubleColumnStatsData {
  lowValue?: number;
  highValue?: number;
  numNulls: bigint;
  numDVs: bigint;
  bitVectors?: Uint8Array;
  histogram?: Uint8Array;
}

export interface LongColumnStatsData {
  lowValue?: bigint;
  highValue?: bigint;
  numNulls: bigint;
  numDVs: bigint;
  bitVectors?: Uint8Array;
  histogram?: Uint8Array;
}

export interface StringColumnStatsData {
  maxColLen: bigint;
  avgColLen: number;
  numNulls: bigint;
  numDVs: bigint;
  bitVectors?: Uint8Array;
}

export interface BinaryColumnStatsData {
  maxColLen: bigint;
  avgColLen: number;
  numNulls: bigint;
  bitVectors?: Uint8Array;
}

export interface Decimal {
  scale: number;
  unscaled: Uint8Array;
}

export interface DecimalColumnStatsData {
  lowValue?: Decimal;
  highValue?: Decimal;
  numNulls: bigint;
  numDVs: bigint;
  bitVectors?: Uint8Array;
  histogram?: Uint8Array;
}

export interface Date {
  daysSinceEpoch: bigint;
}

export interface DateColumnStatsData {
  lowValue?: Date;
  highValue?: Date;
  numNulls: bigint;
  numDVs: bigint;
  bitVectors?: Uint8Array;
  histogram?: Uint8Array;
}

export interface Timestamp {
  secondsSinceEpoch: bigint;
}

export interface TimestampColumnStatsData {
  lowValue?: Timestamp;
  highValue?: Timestamp;
  numNulls: bigint;
  numDVs: bigint;
  bitVectors?: Uint8Array;
  histogram?: Uint8Array;
}

export interface ColumnStatisticsData {
  booleanStats?: BooleanColumnStatsData;
  longStats?: LongColumnStatsData;
  doubleStats?: DoubleColumnStatsData;
  stringStats?: StringColumnStatsData;
  binaryStats?: BinaryColumnStatsData;
  decimalStats?: DecimalColumnStatsData;
  dateStats?: DateColumnStatsData;
  timestampStats?: TimestampColumnStatsData;
}

export interface ColumnStatisticsObj {
  colName: string;
  colType: string;
  statsData: ColumnStatisticsData;
}

export interface ColumnStatisticsDesc {
  isTblLevel: boolean;
  dbName: string;
  tableName: string;
  partName?: string;
  lastAnalyzed?: bigint;
  catName?: string;
}

export interface ColumnStatistics {
  statsDesc: ColumnStatisticsDesc;
  statsObj: Array<ColumnStatisticsObj>;
  isStatsCompliant?: boolean;
  engine?: string;
}

export interface FileMetadata {
  type?: number;
  version?: number;
  data?: Array<Uint8Array>;
}

export interface ObjectDictionary {
  values: Record<string, Array<Uint8Array>>;
}

export interface Table {
  tableName?: string;
  dbName?: string;
  owner?: string;
  createTime?: number;
  lastAccessTime?: number;
  retention?: number;
  sd?: StorageDescriptor;
  partitionKeys?: Array<FieldSchema>;
  parameters?: Record<string, string>;
  viewOriginalText?: string;
  viewExpandedText?: string;
  tableType?: string;
  privileges?: PrincipalPrivilegeSet;
  temporary?: boolean;
  rewriteEnabled?: boolean;
  creationMetadata?: CreationMetadata;
  catName?: string;
  ownerType?: PrincipalType;
  writeId?: bigint;
  isStatsCompliant?: boolean;
  colStats?: ColumnStatistics;
  accessType?: number;
  requiredReadCapabilities?: Array<string>;
  requiredWriteCapabilities?: Array<string>;
  id?: bigint;
  fileMetadata?: FileMetadata;
  dictionary?: ObjectDictionary;
  txnId?: bigint;
}

export interface SourceTable {
  table: Table;
  insertedCount: bigint;
  updatedCount: bigint;
  deletedCount: bigint;
}

export interface Partition {
  values?: Array<string>;
  dbName?: string;
  tableName?: string;
  createTime?: number;
  lastAccessTime?: number;
  sd?: StorageDescriptor;
  parameters?: Record<string, string>;
  privileges?: PrincipalPrivilegeSet;
  catName?: string;
  writeId?: bigint;
  isStatsCompliant?: boolean;
  colStats?: ColumnStatistics;
  fileMetadata?: FileMetadata;
}

export interface PartitionWithoutSD {
  values?: Array<string>;
  createTime?: number;
  lastAccessTime?: number;
  relativePath?: string;
  parameters?: Record<string, string>;
  privileges?: PrincipalPrivilegeSet;
}

export interface PartitionSpecWithSharedSD {
  partitions?: Array<PartitionWithoutSD>;
  sd?: StorageDescriptor;
}

export interface PartitionListComposingSpec {
  partitions?: Array<Partition>;
}

export interface PartitionSpec {
  dbName?: string;
  tableName?: string;
  rootPath?: string;
  sharedSDPartitionSpec?: PartitionSpecWithSharedSD;
  partitionList?: PartitionListComposingSpec;
  catName?: string;
  writeId?: bigint;
  isStatsCompliant?: boolean;
}

export interface AggrStats {
  colStats: Array<ColumnStatisticsObj>;
  partsFound: bigint;
  isStatsCompliant?: boolean;
}

export interface SetPartitionsStatsRequest {
  colStats: Array<ColumnStatistics>;
  needMerge?: boolean;
  writeId?: bigint;
  validWriteIdList?: string;
  engine?: string;
}

export interface SetPartitionsStatsResponse {
  result: boolean;
}

export interface Schema {
  fieldSchemas?: Array<FieldSchema>;
  properties?: Record<string, string>;
}

export interface PrimaryKeysRequest {
  db_name: string;
  tbl_name: string;
  catName?: string;
  validWriteIdList?: string;
  tableId?: bigint;
}

export interface PrimaryKeysResponse {
  primaryKeys: Array<SQLPrimaryKey>;
}

export interface ForeignKeysRequest {
  parent_db_name?: string;
  parent_tbl_name?: string;
  foreign_db_name?: string;
  foreign_tbl_name?: string;
  catName?: string;
  validWriteIdList?: string;
  tableId?: bigint;
}

export interface ForeignKeysResponse {
  foreignKeys: Array<SQLForeignKey>;
}

export interface UniqueConstraintsRequest {
  catName: string;
  db_name: string;
  tbl_name: string;
  validWriteIdList?: string;
  tableId?: bigint;
}

export interface UniqueConstraintsResponse {
  uniqueConstraints: Array<SQLUniqueConstraint>;
}

export interface NotNullConstraintsRequest {
  catName: string;
  db_name: string;
  tbl_name: string;
  validWriteIdList?: string;
  tableId?: bigint;
}

export interface NotNullConstraintsResponse {
  notNullConstraints: Array<SQLNotNullConstraint>;
}

export interface DefaultConstraintsRequest {
  catName: string;
  db_name: string;
  tbl_name: string;
  validWriteIdList?: string;
  tableId?: bigint;
}

export interface DefaultConstraintsResponse {
  defaultConstraints: Array<SQLDefaultConstraint>;
}

export interface CheckConstraintsRequest {
  catName: string;
  db_name: string;
  tbl_name: string;
  validWriteIdList?: string;
  tableId?: bigint;
}

export interface CheckConstraintsResponse {
  checkConstraints: Array<SQLCheckConstraint>;
}

export interface AllTableConstraintsRequest {
  dbName: string;
  tblName: string;
  catName: string;
  validWriteIdList?: string;
  tableId?: bigint;
}

export interface AllTableConstraintsResponse {
  allTableConstraints: SQLAllTableConstraints;
}

export interface DropConstraintRequest {
  dbname: string;
  tablename: string;
  constraintname: string;
  catName?: string;
}

export interface AddPrimaryKeyRequest {
  primaryKeyCols: Array<SQLPrimaryKey>;
}

export interface AddForeignKeyRequest {
  foreignKeyCols: Array<SQLForeignKey>;
}

export interface AddUniqueConstraintRequest {
  uniqueConstraintCols: Array<SQLUniqueConstraint>;
}

export interface AddNotNullConstraintRequest {
  notNullConstraintCols: Array<SQLNotNullConstraint>;
}

export interface AddDefaultConstraintRequest {
  defaultConstraintCols: Array<SQLDefaultConstraint>;
}

export interface AddCheckConstraintRequest {
  checkConstraintCols: Array<SQLCheckConstraint>;
}

export interface PartitionsByExprResult {
  partitions: Array<Partition>;
  hasUnknownPartitions: boolean;
}

export interface PartitionsSpecByExprResult {
  partitionsSpec: Array<PartitionSpec>;
  hasUnknownPartitions: boolean;
}

export interface PartitionsByExprRequest {
  dbName: string;
  tblName: string;
  expr: Uint8Array;
  defaultPartitionName?: string;
  maxParts?: number;
  catName?: string;
  order?: string;
  validWriteIdList?: string;
  id?: bigint;
  skipColumnSchemaForPartition?: boolean;
  includeParamKeyPattern?: string;
  excludeParamKeyPattern?: string;
}

export interface TableStatsResult {
  tableStats: Array<ColumnStatisticsObj>;
  isStatsCompliant?: boolean;
}

export interface PartitionsStatsResult {
  partStats: Record<string, Array<ColumnStatisticsObj>>;
  isStatsCompliant?: boolean;
}

export interface TableStatsRequest {
  dbName: string;
  tblName: string;
  colNames: Array<string>;
  catName?: string;
  validWriteIdList?: string;
  engine?: string;
  id?: bigint;
}

export interface PartitionsStatsRequest {
  dbName: string;
  tblName: string;
  colNames: Array<string>;
  partNames: Array<string>;
  catName?: string;
  validWriteIdList?: string;
  engine?: string;
}

export interface AddPartitionsResult {
  partitions?: Array<Partition>;
  isStatsCompliant?: boolean;
  partitionColSchema?: Array<FieldSchema>;
}

export interface AddPartitionsRequest {
  dbName: string;
  tblName: string;
  parts: Array<Partition>;
  ifNotExists: boolean;
  needResult?: boolean;
  catName?: string;
  validWriteIdList?: string;
  skipColumnSchemaForPartition?: boolean;
  partitionColSchema?: Array<FieldSchema>;
  environmentContext?: EnvironmentContext;
}

export interface DropPartitionsResult {
  partitions?: Array<Partition>;
}

export interface DropPartitionsExpr {
  expr: Uint8Array;
  partArchiveLevel?: number;
}

export interface RequestPartsSpec {
  names?: Array<string>;
  exprs?: Array<DropPartitionsExpr>;
}

export interface DropPartitionsRequest {
  dbName: string;
  tblName: string;
  parts: RequestPartsSpec;
  deleteData?: boolean;
  ifExists?: boolean;
  ignoreProtection?: boolean;
  environmentContext?: EnvironmentContext;
  needResult?: boolean;
  catName?: string;
  skipColumnSchemaForPartition?: boolean;
}

export interface DropPartitionRequest {
  catName?: string;
  dbName: string;
  tblName: string;
  partName?: string;
  partVals?: Array<string>;
  deleteData?: boolean;
  environmentContext?: EnvironmentContext;
}

export interface PartitionValuesRequest {
  dbName: string;
  tblName: string;
  partitionKeys: Array<FieldSchema>;
  applyDistinct?: boolean;
  filter?: string;
  partitionOrder?: Array<FieldSchema>;
  ascending?: boolean;
  maxParts?: bigint;
  catName?: string;
  validWriteIdList?: string;
}

export interface PartitionValuesRow {
  row: Array<string>;
}

export interface PartitionValuesResponse {
  partitionValues: Array<PartitionValuesRow>;
}

export interface GetPartitionsByNamesRequest {
  db_name: string;
  tbl_name: string;
  names?: Array<string>;
  get_col_stats?: boolean;
  processorCapabilities?: Array<string>;
  processorIdentifier?: string;
  engine?: string;
  validWriteIdList?: string;
  getFileMetadata?: boolean;
  id?: bigint;
  skipColumnSchemaForPartition?: boolean;
  includeParamKeyPattern?: string;
  excludeParamKeyPattern?: string;
}

export interface GetPartitionsByNamesResult {
  partitions: Array<Partition>;
  dictionary?: ObjectDictionary;
}

export interface DataConnector {
  name?: string;
  type?: string;
  url?: string;
  description?: string;
  parameters?: Record<string, string>;
  ownerName?: string;
  ownerType?: PrincipalType;
  createTime?: number;
}

export interface ResourceUri {
  resourceType?: ResourceType;
  uri?: string;
}

export interface Function {
  functionName?: string;
  dbName?: string;
  className?: string;
  ownerName?: string;
  ownerType?: PrincipalType;
  createTime?: number;
  functionType?: FunctionType;
  resourceUris?: Array<ResourceUri>;
  catName?: string;
}

export interface TxnInfo {
  id: bigint;
  state: TxnState;
  user: string;
  hostname: string;
  agentInfo?: string;
  heartbeatCount?: number;
  metaInfo?: string;
  startedTime?: bigint;
  lastHeartbeatTime?: bigint;
}

export interface GetOpenTxnsInfoResponse {
  txn_high_water_mark: bigint;
  open_txns: Array<TxnInfo>;
}

export interface GetOpenTxnsResponse {
  txn_high_water_mark: bigint;
  open_txns: Array<bigint>;
  min_open_txn?: bigint;
  abortedBits: Uint8Array;
}

export interface OpenTxnRequest {
  num_txns: number;
  user: string;
  hostname: string;
  agentInfo?: string;
  replPolicy?: string;
  replSrcTxnIds?: Array<bigint>;
  txn_type?: TxnType;
}

export interface OpenTxnsResponse {
  txn_ids: Array<bigint>;
}

export interface AbortTxnRequest {
  txnid: bigint;
  replPolicy?: string;
  txn_type?: TxnType;
  errorCode?: bigint;
}

export interface AbortTxnsRequest {
  txn_ids: Array<bigint>;
  errorCode?: bigint;
}

export interface CommitTxnKeyValue {
  tableId: bigint;
  key: string;
  value: string;
}

export interface WriteEventInfo {
  writeId: bigint;
  database: string;
  table: string;
  files: string;
  partition?: string;
  tableObj?: string;
  partitionObj?: string;
}

export interface ReplLastIdInfo {
  database: string;
  lastReplId: bigint;
  table?: string;
  catalog?: string;
  partitionList?: Array<string>;
}

export interface UpdateTransactionalStatsRequest {
  tableId: bigint;
  insertCount: bigint;
  updatedCount: bigint;
  deletedCount: bigint;
}

export interface CommitTxnRequest {
  txnid: bigint;
  replPolicy?: string;
  writeEventInfos?: Array<WriteEventInfo>;
  replLastIdInfo?: ReplLastIdInfo;
  keyValue?: CommitTxnKeyValue;
  exclWriteEnabled?: boolean;
  txn_type?: TxnType;
}

export interface ReplTblWriteIdStateRequest {
  validWriteIdlist: string;
  user: string;
  hostName: string;
  dbName: string;
  tableName: string;
  partNames?: Array<string>;
}

export interface GetValidWriteIdsRequest {
  fullTableNames: Array<string>;
  validTxnList?: string;
  writeId?: bigint;
}

export interface TableValidWriteIds {
  fullTableName: string;
  writeIdHighWaterMark: bigint;
  invalidWriteIds: Array<bigint>;
  minOpenWriteId?: bigint;
  abortedBits: Uint8Array;
}

export interface GetValidWriteIdsResponse {
  tblValidWriteIds: Array<TableValidWriteIds>;
}

export interface TxnToWriteId {
  txnId: bigint;
  writeId: bigint;
}

export interface AllocateTableWriteIdsRequest {
  dbName: string;
  tableName: string;
  txnIds?: Array<bigint>;
  replPolicy?: string;
  srcTxnToWriteIdList?: Array<TxnToWriteId>;
  reallocate?: boolean;
}

export interface AllocateTableWriteIdsResponse {
  txnToWriteIds: Array<TxnToWriteId>;
}

export interface MaxAllocatedTableWriteIdRequest {
  dbName: string;
  tableName: string;
}

export interface MaxAllocatedTableWriteIdResponse {
  maxWriteId: bigint;
}

export interface SeedTableWriteIdsRequest {
  dbName: string;
  tableName: string;
  seedWriteId: bigint;
}

export interface SeedTxnIdRequest {
  seedTxnId: bigint;
}

export interface LockComponent {
  type: LockType;
  level: LockLevel;
  dbname: string;
  tablename?: string;
  partitionname?: string;
  operationType?: DataOperationType;
  isTransactional?: boolean;
  isDynamicPartitionWrite?: boolean;
}

export interface LockRequest {
  component: Array<LockComponent>;
  txnid?: bigint;
  user: string;
  hostname: string;
  agentInfo?: string;
  zeroWaitReadEnabled?: boolean;
  exclusiveCTAS?: boolean;
  locklessReadsEnabled?: boolean;
}

export interface LockResponse {
  lockid: bigint;
  state: LockState;
  errorMessage?: string;
}

export interface CheckLockRequest {
  lockid: bigint;
  txnid?: bigint;
  elapsed_ms?: bigint;
}

export interface UnlockRequest {
  lockid: bigint;
}

export interface ShowLocksRequest {
  dbname?: string;
  tablename?: string;
  partname?: string;
  isExtended?: boolean;
  txnid?: bigint;
}

export interface ShowLocksResponseElement {
  lockid: bigint;
  dbname: string;
  tablename?: string;
  partname?: string;
  state: LockState;
  type: LockType;
  txnid?: bigint;
  lastheartbeat: bigint;
  acquiredat?: bigint;
  user: string;
  hostname: string;
  heartbeatCount?: number;
  agentInfo?: string;
  blockedByExtId?: bigint;
  blockedByIntId?: bigint;
  lockIdInternal?: bigint;
}

export interface ShowLocksResponse {
  locks?: Array<ShowLocksResponseElement>;
}

export interface HeartbeatRequest {
  lockid?: bigint;
  txnid?: bigint;
}

export interface HeartbeatTxnRangeRequest {
  min: bigint;
  max: bigint;
}

export interface HeartbeatTxnRangeResponse {
  aborted: Set<bigint>;
  nosuch: Set<bigint>;
}

export interface CompactionRequest {
  dbname: string;
  tablename: string;
  partitionname?: string;
  type: CompactionType;
  runas?: string;
  properties?: Record<string, string>;
  initiatorId?: string;
  initiatorVersion?: string;
  poolName?: string;
  numberOfBuckets?: number;
  orderByClause?: string;
}

export interface CompactionInfoStruct {
  id: bigint;
  dbname: string;
  tablename: string;
  partitionname?: string;
  type: CompactionType;
  runas?: string;
  properties?: string;
  toomanyaborts?: boolean;
  state?: string;
  workerId?: string;
  start?: bigint;
  highestWriteId?: bigint;
  errorMessage?: string;
  hasoldabort?: boolean;
  enqueueTime?: bigint;
  retryRetention?: bigint;
  poolname?: string;
  numberOfBuckets?: number;
  orderByClause?: string;
}

export interface OptionalCompactionInfoStruct {
  ci?: CompactionInfoStruct;
}

export interface CompactionMetricsDataStruct {
  dbname: string;
  tblname: string;
  partitionname?: string;
  type: CompactionMetricsMetricType;
  metricvalue: number;
  version: number;
  threshold: number;
}

export interface CompactionMetricsDataResponse {
  data?: CompactionMetricsDataStruct;
}

export interface CompactionMetricsDataRequest {
  dbName: string;
  tblName: string;
  partitionName?: string;
  type: CompactionMetricsMetricType;
}

export interface CompactionResponse {
  id: bigint;
  state: string;
  accepted: boolean;
  errormessage?: string;
}

export interface ShowCompactRequest {
  id?: bigint;
  poolName?: string;
  dbName?: string;
  tbName?: string;
  partName?: string;
  type?: CompactionType;
  state?: string;
  limit?: bigint;
  order?: string;
}

export interface ShowCompactResponseElement {
  dbname: string;
  tablename: string;
  partitionname?: string;
  type: CompactionType;
  state: string;
  workerid?: string;
  start?: bigint;
  runAs?: string;
  hightestTxnId?: bigint;
  metaInfo?: string;
  endTime?: bigint;
  hadoopJobId?: string;
  id?: bigint;
  errorMessage?: string;
  enqueueTime?: bigint;
  workerVersion?: string;
  initiatorId?: string;
  initiatorVersion?: string;
  cleanerStart?: bigint;
  poolName?: string;
  nextTxnId?: bigint;
  txnId?: bigint;
  commitTime?: bigint;
  hightestWriteId?: bigint;
}

export interface ShowCompactResponse {
  compacts: Array<ShowCompactResponseElement>;
}

export interface AbortCompactionRequest {
  compactionIds: Array<bigint>;
  type?: string;
  poolName?: string;
}

export interface AbortCompactionResponseElement {
  compactionId: bigint;
  status?: string;
  message?: string;
}

export interface AbortCompactResponse {
  abortedcompacts: Map<bigint, AbortCompactionResponseElement>;
}

export interface GetLatestCommittedCompactionInfoRequest {
  dbname: string;
  tablename: string;
  partitionnames?: Array<string>;
  lastCompactionId?: bigint;
}

export interface GetLatestCommittedCompactionInfoResponse {
  compactions: Array<CompactionInfoStruct>;
}

export interface FindNextCompactRequest {
  workerId?: string;
  workerVersion?: string;
  poolName?: string;
}

export interface AddDynamicPartitions {
  txnid: bigint;
  writeid: bigint;
  dbname: string;
  tablename: string;
  partitionnames: Array<string>;
  operationType?: DataOperationType;
}

export interface BasicTxnInfo {
  isnull: boolean;
  time?: bigint;
  txnid?: bigint;
  dbname?: string;
  tablename?: string;
  partitionname?: string;
}

export interface NotificationEventRequest {
  lastEvent: bigint;
  maxEvents?: number;
  eventTypeSkipList?: Array<string>;
  catName?: string;
  dbName?: string;
  tableNames?: Array<string>;
  eventTypeList?: Array<string>;
}

export interface NotificationEvent {
  eventId: bigint;
  eventTime: number;
  eventType: string;
  dbName?: string;
  tableName?: string;
  message: string;
  messageFormat?: string;
  catName?: string;
}

export interface NotificationEventResponse {
  events: Array<NotificationEvent>;
}

export interface CurrentNotificationEventId {
  eventId: bigint;
}

export interface NotificationEventsCountRequest {
  fromEventId: bigint;
  dbName: string;
  catName?: string;
  toEventId?: bigint;
  limit?: bigint;
  tableNames?: Array<string>;
}

export interface NotificationEventsCountResponse {
  eventsCount: bigint;
}

export interface InsertEventRequestData {
  replace?: boolean;
  filesAdded: Array<string>;
  filesAddedChecksum?: Array<string>;
  subDirectoryList?: Array<string>;
  partitionVal?: Array<string>;
}

export interface FireEventRequestData {
  insertData?: InsertEventRequestData;
  insertDatas?: Array<InsertEventRequestData>;
  refreshEvent?: boolean;
}

export interface FireEventRequest {
  successful: boolean;
  data: FireEventRequestData;
  dbName?: string;
  tableName?: string;
  partitionVals?: Array<string>;
  catName?: string;
  tblParams?: Record<string, string>;
}

export interface FireEventResponse {
  eventIds?: Array<bigint>;
}

export interface WriteNotificationLogRequest {
  txnId: bigint;
  writeId: bigint;
  db: string;
  table: string;
  fileInfo: InsertEventRequestData;
  partitionVals?: Array<string>;
}

export interface WriteNotificationLogResponse {
}

export interface WriteNotificationLogBatchRequest {
  catalog: string;
  db: string;
  table: string;
  requestList: Array<WriteNotificationLogRequest>;
}

export interface WriteNotificationLogBatchResponse {
}

export interface MetadataPpdResult {
  metadata?: Uint8Array;
  includeBitset?: Uint8Array;
}

export interface GetFileMetadataByExprResult {
  metadata: Map<bigint, MetadataPpdResult>;
  isSupported: boolean;
}

export interface GetFileMetadataByExprRequest {
  fileIds: Array<bigint>;
  expr: Uint8Array;
  doGetFooters?: boolean;
  type?: FileMetadataExprType;
}

export interface GetFileMetadataResult {
  metadata: Map<bigint, Uint8Array>;
  isSupported: boolean;
}

export interface GetFileMetadataRequest {
  fileIds: Array<bigint>;
}

export interface PutFileMetadataResult {
}

export interface PutFileMetadataRequest {
  fileIds: Array<bigint>;
  metadata: Array<Uint8Array>;
  type?: FileMetadataExprType;
}

export interface ClearFileMetadataResult {
}

export interface ClearFileMetadataRequest {
  fileIds: Array<bigint>;
}

export interface CacheFileMetadataResult {
  isSupported: boolean;
}

export interface CacheFileMetadataRequest {
  dbName: string;
  tblName: string;
  partName?: string;
  isAllParts?: boolean;
}

export interface GetAllFunctionsResponse {
  functions?: Array<Function>;
}

export interface ClientCapabilities {
  values: Array<ClientCapability>;
}

export interface GetProjectionsSpec {
  fieldList?: Array<string>;
  includeParamKeyPattern?: string;
  excludeParamKeyPattern?: string;
}

export interface GetTableRequest {
  dbName: string;
  tblName: string;
  capabilities?: ClientCapabilities;
  catName?: string;
  validWriteIdList?: string;
  getColumnStats?: boolean;
  processorCapabilities?: Array<string>;
  processorIdentifier?: string;
  engine?: string;
  id?: bigint;
}

export interface GetTableResult {
  table: Table;
  isStatsCompliant?: boolean;
}

export interface GetTablesRequest {
  dbName: string;
  tblNames?: Array<string>;
  capabilities?: ClientCapabilities;
  catName?: string;
  processorCapabilities?: Array<string>;
  processorIdentifier?: string;
  projectionSpec?: GetProjectionsSpec;
  tablesPattern?: string;
}

export interface GetTablesResult {
  tables: Array<Table>;
}

export interface GetTablesExtRequest {
  catalog: string;
  database: string;
  tableNamePattern: string;
  requestedFields: number;
  limit?: number;
  processorCapabilities?: Array<string>;
  processorIdentifier?: string;
}

export interface ExtendedTableInfo {
  tblName: string;
  accessType?: number;
  requiredReadCapabilities?: Array<string>;
  requiredWriteCapabilities?: Array<string>;
}

export interface DropTableRequest {
  catalogName?: string;
  dbName: string;
  tableName: string;
  deleteData?: boolean;
  envContext?: EnvironmentContext;
  dropPartitions?: boolean;
}

export interface GetDatabaseRequest {
  name?: string;
  catalogName?: string;
  processorCapabilities?: Array<string>;
  processorIdentifier?: string;
}

export interface AlterDatabaseRequest {
  oldDbName: string;
  newDb: Database;
}

export interface DropDatabaseRequest {
  name: string;
  catalogName?: string;
  ignoreUnknownDb: boolean;
  deleteData: boolean;
  cascade: boolean;
  softDelete?: boolean;
  txnId?: bigint;
  deleteManagedDir?: boolean;
}

export interface GetFunctionsRequest {
  dbName: string;
  catalogName?: string;
  pattern?: string;
  returnNames?: boolean;
}

export interface GetFunctionsResponse {
  function_names?: Array<string>;
  functions?: Array<Function>;
}

export interface CmRecycleRequest {
  dataPath: string;
  purge: boolean;
}

export interface CmRecycleResponse {
}

export interface TableMeta {
  dbName: string;
  tableName: string;
  tableType: string;
  comments?: string;
  catName?: string;
  ownerName?: string;
  ownerType?: PrincipalType;
}

export interface Materialization {
  sourceTablesUpdateDeleteModified: boolean;
  sourceTablesCompacted: boolean;
}

export interface WMResourcePlan {
  name: string;
  status?: WMResourcePlanStatus;
  queryParallelism?: number;
  defaultPoolPath?: string;
  ns?: string;
}

export interface WMNullableResourcePlan {
  name?: string;
  status?: WMResourcePlanStatus;
  queryParallelism?: number;
  isSetQueryParallelism?: boolean;
  defaultPoolPath?: string;
  isSetDefaultPoolPath?: boolean;
  ns?: string;
}

export interface WMPool {
  resourcePlanName: string;
  poolPath: string;
  allocFraction?: number;
  queryParallelism?: number;
  schedulingPolicy?: string;
  ns?: string;
}

export interface WMNullablePool {
  resourcePlanName: string;
  poolPath: string;
  allocFraction?: number;
  queryParallelism?: number;
  schedulingPolicy?: string;
  isSetSchedulingPolicy?: boolean;
  ns?: string;
}

export interface WMTrigger {
  resourcePlanName: string;
  triggerName: string;
  triggerExpression?: string;
  actionExpression?: string;
  isInUnmanaged?: boolean;
  ns?: string;
}

export interface WMMapping {
  resourcePlanName: string;
  entityType: string;
  entityName: string;
  poolPath?: string;
  ordering?: number;
  ns?: string;
}

export interface WMPoolTrigger {
  pool: string;
  trigger: string;
  ns?: string;
}

export interface WMFullResourcePlan {
  plan: WMResourcePlan;
  pools: Array<WMPool>;
  mappings?: Array<WMMapping>;
  triggers?: Array<WMTrigger>;
  poolTriggers?: Array<WMPoolTrigger>;
}

export interface WMCreateResourcePlanRequest {
  resourcePlan?: WMResourcePlan;
  copyFrom?: string;
}

export interface WMCreateResourcePlanResponse {
}

export interface WMGetActiveResourcePlanRequest {
  ns?: string;
}

export interface WMGetActiveResourcePlanResponse {
  resourcePlan?: WMFullResourcePlan;
}

export interface WMGetResourcePlanRequest {
  resourcePlanName?: string;
  ns?: string;
}

export interface WMGetResourcePlanResponse {
  resourcePlan?: WMFullResourcePlan;
}

export interface WMGetAllResourcePlanRequest {
  ns?: string;
}

export interface WMGetAllResourcePlanResponse {
  resourcePlans?: Array<WMResourcePlan>;
}

export interface WMAlterResourcePlanRequest {
  resourcePlanName?: string;
  resourcePlan?: WMNullableResourcePlan;
  isEnableAndActivate?: boolean;
  isForceDeactivate?: boolean;
  isReplace?: boolean;
  ns?: string;
}

export interface WMAlterResourcePlanResponse {
  fullResourcePlan?: WMFullResourcePlan;
}

export interface WMValidateResourcePlanRequest {
  resourcePlanName?: string;
  ns?: string;
}

export interface WMValidateResourcePlanResponse {
  errors?: Array<string>;
  warnings?: Array<string>;
}

export interface WMDropResourcePlanRequest {
  resourcePlanName?: string;
  ns?: string;
}

export interface WMDropResourcePlanResponse {
}

export interface WMCreateTriggerRequest {
  trigger?: WMTrigger;
}

export interface WMCreateTriggerResponse {
}

export interface WMAlterTriggerRequest {
  trigger?: WMTrigger;
}

export interface WMAlterTriggerResponse {
}

export interface WMDropTriggerRequest {
  resourcePlanName?: string;
  triggerName?: string;
  ns?: string;
}

export interface WMDropTriggerResponse {
}

export interface WMGetTriggersForResourePlanRequest {
  resourcePlanName?: string;
  ns?: string;
}

export interface WMGetTriggersForResourePlanResponse {
  triggers?: Array<WMTrigger>;
}

export interface WMCreatePoolRequest {
  pool?: WMPool;
}

export interface WMCreatePoolResponse {
}

export interface WMAlterPoolRequest {
  pool?: WMNullablePool;
  poolPath?: string;
}

export interface WMAlterPoolResponse {
}

export interface WMDropPoolRequest {
  resourcePlanName?: string;
  poolPath?: string;
  ns?: string;
}

export interface WMDropPoolResponse {
}

export interface WMCreateOrUpdateMappingRequest {
  mapping?: WMMapping;
  update?: boolean;
}

export interface WMCreateOrUpdateMappingResponse {
}

export interface WMDropMappingRequest {
  mapping?: WMMapping;
}

export interface WMDropMappingResponse {
}

export interface WMCreateOrDropTriggerToPoolMappingRequest {
  resourcePlanName?: string;
  triggerName?: string;
  poolPath?: string;
  drop?: boolean;
  ns?: string;
}

export interface WMCreateOrDropTriggerToPoolMappingResponse {
}

export interface ISchema {
  schemaType?: SchemaType;
  name?: string;
  catName?: string;
  dbName?: string;
  compatibility?: SchemaCompatibility;
  validationLevel?: SchemaValidation;
  canEvolve?: boolean;
  schemaGroup?: string;
  description?: string;
}

export interface ISchemaName {
  catName?: string;
  dbName?: string;
  schemaName?: string;
}

export interface AlterISchemaRequest {
  name?: ISchemaName;
  newSchema?: ISchema;
}

export interface SchemaVersion {
  schema?: ISchemaName;
  version?: number;
  createdAt?: bigint;
  cols?: Array<FieldSchema>;
  state?: SchemaVersionState;
  description?: string;
  schemaText?: string;
  fingerprint?: string;
  name?: string;
  serDe?: SerDeInfo;
}

export interface SchemaVersionDescriptor {
  schema?: ISchemaName;
  version?: number;
}

export interface FindSchemasByColsRqst {
  colName?: string;
  colNamespace?: string;
  type?: string;
}

export interface FindSchemasByColsResp {
  schemaVersions?: Array<SchemaVersionDescriptor>;
}

export interface MapSchemaVersionToSerdeRequest {
  schemaVersion?: SchemaVersionDescriptor;
  serdeName?: string;
}

export interface SetSchemaVersionStateRequest {
  schemaVersion?: SchemaVersionDescriptor;
  state?: SchemaVersionState;
}

export interface GetSerdeRequest {
  serdeName?: string;
}

export interface RuntimeStat {
  createTime?: number;
  weight: number;
  payload: Uint8Array;
}

export interface GetRuntimeStatsRequest {
  maxWeight: number;
  maxCreateTime: number;
}

export interface CreateTableRequest {
  table: Table;
  envContext?: EnvironmentContext;
  primaryKeys?: Array<SQLPrimaryKey>;
  foreignKeys?: Array<SQLForeignKey>;
  uniqueConstraints?: Array<SQLUniqueConstraint>;
  notNullConstraints?: Array<SQLNotNullConstraint>;
  defaultConstraints?: Array<SQLDefaultConstraint>;
  checkConstraints?: Array<SQLCheckConstraint>;
  processorCapabilities?: Array<string>;
  processorIdentifier?: string;
}

export interface CreateDatabaseRequest {
  databaseName: string;
  description?: string;
  locationUri?: string;
  parameters?: Record<string, string>;
  privileges?: PrincipalPrivilegeSet;
  ownerName?: string;
  ownerType?: PrincipalType;
  catalogName?: string;
  createTime?: number;
  managedLocationUri?: string;
  type?: DatabaseType;
  dataConnectorName?: string;
  remote_dbname?: string;
}

export interface CreateDataConnectorRequest {
  connector: DataConnector;
}

export interface GetDataConnectorRequest {
  connectorName: string;
}

export interface AlterDataConnectorRequest {
  connectorName: string;
  newConnector: DataConnector;
}

export interface DropDataConnectorRequest {
  connectorName: string;
  ifNotExists?: boolean;
  checkReferences?: boolean;
}

export interface ScheduledQueryPollRequest {
  clusterNamespace: string;
}

export interface ScheduledQueryKey {
  scheduleName: string;
  clusterNamespace: string;
}

export interface ScheduledQueryPollResponse {
  scheduleKey?: ScheduledQueryKey;
  executionId?: bigint;
  query?: string;
  user?: string;
}

export interface ScheduledQuery {
  scheduleKey: ScheduledQueryKey;
  enabled?: boolean;
  schedule?: string;
  user?: string;
  query?: string;
  nextExecution?: number;
}

export interface ScheduledQueryMaintenanceRequest {
  type: ScheduledQueryMaintenanceRequestType;
  scheduledQuery: ScheduledQuery;
}

export interface ScheduledQueryProgressInfo {
  scheduledExecutionId: bigint;
  state: QueryState;
  executorQueryId: string;
  errorMessage?: string;
}

export interface AlterPartitionsRequest {
  catName?: string;
  dbName: string;
  tableName: string;
  partitions: Array<Partition>;
  environmentContext?: EnvironmentContext;
  writeId?: bigint;
  validWriteIdList?: string;
  skipColumnSchemaForPartition?: boolean;
  partitionColSchema?: Array<FieldSchema>;
}

export interface AppendPartitionsRequest {
  catalogName?: string;
  dbName: string;
  tableName: string;
  name?: string;
  partVals?: Array<string>;
  environmentContext?: EnvironmentContext;
}

export interface AlterPartitionsResponse {
}

export interface RenamePartitionRequest {
  catName?: string;
  dbName: string;
  tableName: string;
  partVals: Array<string>;
  newPart: Partition;
  validWriteIdList?: string;
  txnId?: bigint;
  clonePart?: boolean;
}

export interface RenamePartitionResponse {
}

export interface AlterTableRequest {
  catName?: string;
  dbName: string;
  tableName: string;
  table: Table;
  environmentContext?: EnvironmentContext;
  writeId?: bigint;
  validWriteIdList?: string;
  processorCapabilities?: Array<string>;
  processorIdentifier?: string;
  expectedParameterKey?: string;
  expectedParameterValue?: string;
}

export interface AlterTableResponse {
}

export interface GetPartitionsFilterSpec {
  filterMode?: PartitionFilterMode;
  filters?: Array<string>;
}

export interface GetPartitionsResponse {
  partitionSpec?: Array<PartitionSpec>;
}

export interface GetPartitionsRequest {
  catName?: string;
  dbName?: string;
  tblName?: string;
  withAuth?: boolean;
  user?: string;
  groupNames?: Array<string>;
  projectionSpec?: GetProjectionsSpec;
  filterSpec?: GetPartitionsFilterSpec;
  processorCapabilities?: Array<string>;
  processorIdentifier?: string;
  validWriteIdList?: string;
}

export interface GetFieldsRequest {
  catName?: string;
  dbName: string;
  tblName: string;
  envContext?: EnvironmentContext;
  validWriteIdList?: string;
  id?: bigint;
}

export interface GetFieldsResponse {
  fields: Array<FieldSchema>;
}

export interface GetSchemaRequest {
  catName?: string;
  dbName: string;
  tblName: string;
  envContext?: EnvironmentContext;
  validWriteIdList?: string;
  id?: bigint;
}

export interface GetSchemaResponse {
  fields: Array<FieldSchema>;
}

export interface GetPartitionRequest {
  catName?: string;
  dbName: string;
  tblName: string;
  partVals: Array<string>;
  validWriteIdList?: string;
  id?: bigint;
}

export interface GetPartitionResponse {
  partition: Partition;
}

export interface PartitionsRequest {
  catName?: string;
  dbName: string;
  tblName: string;
  maxParts?: number;
  validWriteIdList?: string;
  id?: bigint;
  skipColumnSchemaForPartition?: boolean;
  includeParamKeyPattern?: string;
  excludeParamKeyPattern?: string;
}

export interface PartitionsResponse {
  partitions: Array<Partition>;
}

export interface GetPartitionsByFilterRequest {
  catName?: string;
  dbName?: string;
  tblName?: string;
  filter?: string;
  maxParts?: number;
  skipColumnSchemaForPartition?: boolean;
  includeParamKeyPattern?: string;
  excludeParamKeyPattern?: string;
}

export interface GetPartitionNamesPsRequest {
  catName?: string;
  dbName: string;
  tblName: string;
  partValues?: Array<string>;
  maxParts?: number;
  validWriteIdList?: string;
  id?: bigint;
}

export interface GetPartitionNamesPsResponse {
  names: Array<string>;
}

export interface GetPartitionsPsWithAuthRequest {
  catName?: string;
  dbName: string;
  tblName: string;
  partVals?: Array<string>;
  maxParts?: number;
  userName?: string;
  groupNames?: Array<string>;
  validWriteIdList?: string;
  id?: bigint;
  skipColumnSchemaForPartition?: boolean;
  includeParamKeyPattern?: string;
  excludeParamKeyPattern?: string;
  partNames?: Array<string>;
}

export interface GetPartitionsPsWithAuthResponse {
  partitions: Array<Partition>;
}

export interface ReplicationMetrics {
  scheduledExecutionId: bigint;
  policy: string;
  dumpExecutionId: bigint;
  metadata?: string;
  progress?: string;
  messageFormat?: string;
}

export interface ReplicationMetricList {
  replicationMetricList: Array<ReplicationMetrics>;
}

export interface GetReplicationMetricsRequest {
  scheduledExecutionId?: bigint;
  policy?: string;
  dumpExecutionId?: bigint;
}

export interface GetOpenTxnsRequest {
  excludeTxnTypes?: Array<TxnType>;
}

export interface StoredProcedureRequest {
  catName: string;
  dbName: string;
  procName: string;
}

export interface ListStoredProcedureRequest {
  catName: string;
  dbName?: string;
}

export interface StoredProcedure {
  name?: string;
  dbName?: string;
  catName?: string;
  ownerName?: string;
  source?: string;
}

export interface AddPackageRequest {
  catName?: string;
  dbName?: string;
  packageName?: string;
  ownerName?: string;
  header?: string;
  body?: string;
}

export interface GetPackageRequest {
  catName: string;
  dbName: string;
  packageName: string;
}

export interface DropPackageRequest {
  catName: string;
  dbName: string;
  packageName: string;
}

export interface ListPackageRequest {
  catName: string;
  dbName?: string;
}

export interface Package {
  catName?: string;
  dbName?: string;
  packageName?: string;
  ownerName?: string;
  header?: string;
  body?: string;
}

export interface GetAllWriteEventInfoRequest {
  txnId: bigint;
  dbName?: string;
  tableName?: string;
}

export interface DeleteColumnStatisticsRequest {
  cat_name?: string;
  db_name: string;
  tbl_name: string;
  part_names?: Array<string>;
  col_names?: Array<string>;
  engine?: string;
  tableLevel?: boolean;
}

export interface MetaException {
  message?: string;
}

export interface UnknownTableException {
  message?: string;
}

export interface UnknownDBException {
  message?: string;
}

export interface AlreadyExistsException {
  message?: string;
}

export interface InvalidPartitionException {
  message?: string;
}

export interface UnknownPartitionException {
  message?: string;
}

export interface InvalidObjectException {
  message?: string;
}

export interface NoSuchObjectException {
  message?: string;
}

export interface InvalidOperationException {
  message?: string;
}

export interface ConfigValSecurityException {
  message?: string;
}

export interface InvalidInputException {
  message?: string;
}

export interface NoSuchTxnException {
  message?: string;
}

export interface TxnAbortedException {
  message?: string;
}

export interface TxnOpenException {
  message?: string;
}

export interface NoSuchLockException {
  message?: string;
}

export interface CompactionAbortedException {
  message?: string;
}

export interface NoSuchCompactionException {
  message?: string;
}

export interface MetastoreMethods {
  getName: { args: []; result: string };
  getVersion: { args: []; result: string };
  getStatus: { args: []; result: fb_status };
  getStatusDetails: { args: []; result: string };
  getCounters: { args: []; result: Record<string, bigint> };
  getCounter: { args: [key: string]; result: bigint };
  setOption: { args: [key: string, value: string]; result: void };
  getOption: { args: [key: string]; result: string };
  getOptions: { args: []; result: Record<string, string> };
  getCpuProfile: { args: [profileDurationInSec: number]; result: string };
  aliveSince: { args: []; result: bigint };
  reinitialize: { args: []; result: void };
  shutdown: { args: []; result: void };
  getMetaConf: { args: [key: string]; result: string };
  setMetaConf: { args: [key: string, value: string]; result: void };
  create_catalog: { args: [catalog: CreateCatalogRequest]; result: void };
  alter_catalog: { args: [rqst: AlterCatalogRequest]; result: void };
  get_catalog: { args: [catName: GetCatalogRequest]; result: GetCatalogResponse };
  get_catalogs: { args: []; result: GetCatalogsResponse };
  drop_catalog: { args: [catName: DropCatalogRequest]; result: void };
  create_database: { args: [database: Database]; result: void };
  get_database: { args: [name: string]; result: Database };
  drop_database: { args: [name: string, deleteData: boolean, cascade: boolean]; result: void };
  get_databases: { args: [pattern: string]; result: Array<string> };
  get_all_databases: { args: []; result: Array<string> };
  alter_database: { args: [dbname: string, db: Database]; result: void };
  get_type: { args: [name: string]; result: Type };
  create_type: { args: [type: Type]; result: boolean };
  drop_type: { args: [type: string]; result: boolean };
  get_type_all: { args: [name: string]; result: Record<string, Type> };
  get_fields: { args: [db_name: string, table_name: string]; result: Array<FieldSchema> };
  get_fields_with_environment_context: { args: [db_name: string, table_name: string, environment_context: EnvironmentContext]; result: Array<FieldSchema> };
  get_schema: { args: [db_name: string, table_name: string]; result: Array<FieldSchema> };
  get_schema_with_environment_context: { args: [db_name: string, table_name: string, environment_context: EnvironmentContext]; result: Array<FieldSchema> };
  create_table: { args: [tbl: Table]; result: void };
  create_table_with_environment_context: { args: [tbl: Table, environment_context: EnvironmentContext]; result: void };
  create_table_with_constraints: { args: [tbl: Table, primaryKeys: Array<SQLPrimaryKey>, foreignKeys: Array<SQLForeignKey>, uniqueConstraints: Array<SQLUniqueConstraint>, notNullConstraints: Array<SQLNotNullConstraint>, defaultConstraints: Array<SQLDefaultConstraint>, checkConstraints: Array<SQLCheckConstraint>]; result: void };
  drop_constraint: { args: [req: DropConstraintRequest]; result: void };
  add_primary_key: { args: [req: AddPrimaryKeyRequest]; result: void };
  add_foreign_key: { args: [req: AddForeignKeyRequest]; result: void };
  add_unique_constraint: { args: [req: AddUniqueConstraintRequest]; result: void };
  add_not_null_constraint: { args: [req: AddNotNullConstraintRequest]; result: void };
  add_default_constraint: { args: [req: AddDefaultConstraintRequest]; result: void };
  add_check_constraint: { args: [req: AddCheckConstraintRequest]; result: void };
  drop_table: { args: [dbname: string, name: string, deleteData: boolean]; result: void };
  drop_table_with_environment_context: { args: [dbname: string, name: string, deleteData: boolean, environment_context: EnvironmentContext]; result: void };
  truncate_table: { args: [dbName: string, tableName: string, partNames: Array<string>]; result: void };
  get_tables: { args: [db_name: string, pattern: string]; result: Array<string> };
  get_tables_by_type: { args: [db_name: string, pattern: string, tableType: string]; result: Array<string> };
  get_materialized_views_for_rewriting: { args: [db_name: string]; result: Array<string> };
  get_table_meta: { args: [db_patterns: string, tbl_patterns: string, tbl_types: Array<string>]; result: Array<TableMeta> };
  get_all_tables: { args: [db_name: string]; result: Array<string> };
  get_table: { args: [dbname: string, tbl_name: string]; result: Table };
  get_table_objects_by_name: { args: [dbname: string, tbl_names: Array<string>]; result: Array<Table> };
  get_table_req: { args: [req: GetTableRequest]; result: GetTableResult };
  get_table_objects_by_name_req: { args: [req: GetTablesRequest]; result: GetTablesResult };
  get_materialization_invalidation_info: { args: [creation_metadata: CreationMetadata, validTxnList: string]; result: Materialization };
  update_creation_metadata: { args: [catName: string, dbname: string, tbl_name: string, creation_metadata: CreationMetadata]; result: void };
  get_table_names_by_filter: { args: [dbname: string, filter: string, max_tables: number]; result: Array<string> };
  alter_table: { args: [dbname: string, tbl_name: string, new_tbl: Table]; result: void };
  alter_table_with_environment_context: { args: [dbname: string, tbl_name: string, new_tbl: Table, environment_context: EnvironmentContext]; result: void };
  alter_table_with_cascade: { args: [dbname: string, tbl_name: string, new_tbl: Table, cascade: boolean]; result: void };
  add_partition: { args: [new_part: Partition]; result: Partition };
  add_partition_with_environment_context: { args: [new_part: Partition, environment_context: EnvironmentContext]; result: Partition };
  add_partitions: { args: [new_parts: Array<Partition>]; result: number };
  add_partitions_pspec: { args: [new_parts: Array<PartitionSpec>]; result: number };
  append_partition: { args: [db_name: string, tbl_name: string, part_vals: Array<string>]; result: Partition };
  add_partitions_req: { args: [request: AddPartitionsRequest]; result: AddPartitionsResult };
  append_partition_with_environment_context: { args: [db_name: string, tbl_name: string, part_vals: Array<string>, environment_context: EnvironmentContext]; result: Partition };
  append_partition_by_name: { args: [db_name: string, tbl_name: string, part_name: string]; result: Partition };
  append_partition_by_name_with_environment_context: { args: [db_name: string, tbl_name: string, part_name: string, environment_context: EnvironmentContext]; result: Partition };
  drop_partition: { args: [db_name: string, tbl_name: string, part_vals: Array<string>, deleteData: boolean]; result: boolean };
  drop_partition_with_environment_context: { args: [db_name: string, tbl_name: string, part_vals: Array<string>, deleteData: boolean, environment_context: EnvironmentContext]; result: boolean };
  drop_partition_by_name: { args: [db_name: string, tbl_name: string, part_name: string, deleteData: boolean]; result: boolean };
  drop_partition_by_name_with_environment_context: { args: [db_name: string, tbl_name: string, part_name: string, deleteData: boolean, environment_context: EnvironmentContext]; result: boolean };
  drop_partitions_req: { args: [req: DropPartitionsRequest]; result: DropPartitionsResult };
  get_partition: { args: [db_name: string, tbl_name: string, part_vals: Array<string>]; result: Partition };
  exchange_partition: { args: [partitionSpecs: Record<string, string>, source_db: string, source_table_name: string, dest_db: string, dest_table_name: string]; result: Partition };
  exchange_partitions: { args: [partitionSpecs: Record<string, string>, source_db: string, source_table_name: string, dest_db: string, dest_table_name: string]; result: Array<Partition> };
  get_partition_with_auth: { args: [db_name: string, tbl_name: string, part_vals: Array<string>, user_name: string, group_names: Array<string>]; result: Partition };
  get_partition_by_name: { args: [db_name: string, tbl_name: string, part_name: string]; result: Partition };
  get_partitions: { args: [db_name: string, tbl_name: string, max_parts: number]; result: Array<Partition> };
  get_partitions_with_auth: { args: [db_name: string, tbl_name: string, max_parts: number, user_name: string, group_names: Array<string>]; result: Array<Partition> };
  get_partitions_pspec: { args: [db_name: string, tbl_name: string, max_parts: number]; result: Array<PartitionSpec> };
  get_partition_names: { args: [db_name: string, tbl_name: string, max_parts: number]; result: Array<string> };
  get_partition_values: { args: [request: PartitionValuesRequest]; result: PartitionValuesResponse };
  get_partitions_ps: { args: [db_name: string, tbl_name: string, part_vals: Array<string>, max_parts: number]; result: Array<Partition> };
  get_partitions_ps_with_auth: { args: [db_name: string, tbl_name: string, part_vals: Array<string>, max_parts: number, user_name: string, group_names: Array<string>]; result: Array<Partition> };
  get_partition_names_ps: { args: [db_name: string, tbl_name: string, part_vals: Array<string>, max_parts: number]; result: Array<string> };
  get_partitions_by_filter: { args: [db_name: string, tbl_name: string, filter: string, max_parts: number]; result: Array<Partition> };
  get_part_specs_by_filter: { args: [db_name: string, tbl_name: string, filter: string, max_parts: number]; result: Array<PartitionSpec> };
  get_partitions_by_expr: { args: [req: PartitionsByExprRequest]; result: PartitionsByExprResult };
  get_num_partitions_by_filter: { args: [db_name: string, tbl_name: string, filter: string]; result: number };
  get_partitions_by_names: { args: [db_name: string, tbl_name: string, names: Array<string>]; result: Array<Partition> };
  alter_partition: { args: [db_name: string, tbl_name: string, new_part: Partition]; result: void };
  alter_partitions: { args: [db_name: string, tbl_name: string, new_parts: Array<Partition>]; result: void };
  alter_partitions_with_environment_context: { args: [db_name: string, tbl_name: string, new_parts: Array<Partition>, environment_context: EnvironmentContext]; result: void };
  alter_partition_with_environment_context: { args: [db_name: string, tbl_name: string, new_part: Partition, environment_context: EnvironmentContext]; result: void };
  rename_partition: { args: [db_name: string, tbl_name: string, part_vals: Array<string>, new_part: Partition]; result: void };
  partition_name_has_valid_characters: { args: [part_vals: Array<string>, throw_exception: boolean]; result: boolean };
  get_config_value: { args: [name: string, defaultValue: string]; result: string };
  partition_name_to_vals: { args: [part_name: string]; result: Array<string> };
  partition_name_to_spec: { args: [part_name: string]; result: Record<string, string> };
  markPartitionForEvent: { args: [db_name: string, tbl_name: string, part_vals: Record<string, string>, eventType: PartitionEventType]; result: void };
  isPartitionMarkedForEvent: { args: [db_name: string, tbl_name: string, part_vals: Record<string, string>, eventType: PartitionEventType]; result: boolean };
  get_primary_keys: { args: [request: PrimaryKeysRequest]; result: PrimaryKeysResponse };
  get_foreign_keys: { args: [request: ForeignKeysRequest]; result: ForeignKeysResponse };
  get_unique_constraints: { args: [request: UniqueConstraintsRequest]; result: UniqueConstraintsResponse };
  get_not_null_constraints: { args: [request: NotNullConstraintsRequest]; result: NotNullConstraintsResponse };
  get_default_constraints: { args: [request: DefaultConstraintsRequest]; result: DefaultConstraintsResponse };
  get_check_constraints: { args: [request: CheckConstraintsRequest]; result: CheckConstraintsResponse };
  update_table_column_statistics: { args: [stats_obj: ColumnStatistics]; result: boolean };
  update_partition_column_statistics: { args: [stats_obj: ColumnStatistics]; result: boolean };
  get_table_column_statistics: { args: [db_name: string, tbl_name: string, col_name: string]; result: ColumnStatistics };
  get_partition_column_statistics: { args: [db_name: string, tbl_name: string, part_name: string, col_name: string]; result: ColumnStatistics };
  get_table_statistics_req: { args: [request: TableStatsRequest]; result: TableStatsResult };
  get_partitions_statistics_req: { args: [request: PartitionsStatsRequest]; result: PartitionsStatsResult };
  get_aggr_stats_for: { args: [request: PartitionsStatsRequest]; result: AggrStats };
  set_aggr_stats_for: { args: [request: SetPartitionsStatsRequest]; result: boolean };
  delete_partition_column_statistics: { args: [db_name: string, tbl_name: string, part_name: string, col_name: string, engine: string]; result: boolean };
  delete_table_column_statistics: { args: [db_name: string, tbl_name: string, col_name: string, engine: string]; result: boolean };
  create_function: { args: [func: Function]; result: void };
  drop_function: { args: [dbName: string, funcName: string]; result: void };
  alter_function: { args: [dbName: string, funcName: string, newFunc: Function]; result: void };
  get_functions: { args: [dbName: string, pattern: string]; result: Array<string> };
  get_function: { args: [dbName: string, funcName: string]; result: Function };
  get_all_functions: { args: []; result: GetAllFunctionsResponse };
  create_role: { args: [role: Role]; result: boolean };
  drop_role: { args: [role_name: string]; result: boolean };
  get_role_names: { args: []; result: Array<string> };
  grant_role: { args: [role_name: string, principal_name: string, principal_type: PrincipalType, grantor: string, grantorType: PrincipalType, grant_option: boolean]; result: boolean };
  revoke_role: { args: [role_name: string, principal_name: string, principal_type: PrincipalType]; result: boolean };
  list_roles: { args: [principal_name: string, principal_type: PrincipalType]; result: Array<Role> };
  grant_revoke_role: { args: [request: GrantRevokeRoleRequest]; result: GrantRevokeRoleResponse };
  get_principals_in_role: { args: [request: GetPrincipalsInRoleRequest]; result: GetPrincipalsInRoleResponse };
  get_role_grants_for_principal: { args: [request: GetRoleGrantsForPrincipalRequest]; result: GetRoleGrantsForPrincipalResponse };
  get_privilege_set: { args: [hiveObject: HiveObjectRef, user_name: string, group_names: Array<string>]; result: PrincipalPrivilegeSet };
  list_privileges: { args: [principal_name: string, principal_type: PrincipalType, hiveObject: HiveObjectRef]; result: Array<HiveObjectPrivilege> };
  grant_privileges: { args: [privileges: PrivilegeBag]; result: boolean };
  revoke_privileges: { args: [privileges: PrivilegeBag]; result: boolean };
  grant_revoke_privileges: { args: [request: GrantRevokePrivilegeRequest]; result: GrantRevokePrivilegeResponse };
  refresh_privileges: { args: [objToRefresh: HiveObjectRef, authorizer: string, grantRequest: GrantRevokePrivilegeRequest]; result: GrantRevokePrivilegeResponse };
  set_ugi: { args: [user_name: string, group_names: Array<string>]; result: Array<string> };
  get_delegation_token: { args: [token_owner: string, renewer_kerberos_principal_name: string]; result: string };
  renew_delegation_token: { args: [token_str_form: string]; result: bigint };
  cancel_delegation_token: { args: [token_str_form: string]; result: void };
  add_token: { args: [token_identifier: string, delegation_token: string]; result: boolean };
  remove_token: { args: [token_identifier: string]; result: boolean };
  get_token: { args: [token_identifier: string]; result: string };
  get_all_token_identifiers: { args: []; result: Array<string> };
  add_master_key: { args: [key: string]; result: number };
  update_master_key: { args: [seq_number: number, key: string]; result: void };
  remove_master_key: { args: [key_seq: number]; result: boolean };
  get_master_keys: { args: []; result: Array<string> };
  get_open_txns: { args: []; result: GetOpenTxnsResponse };
  get_open_txns_info: { args: []; result: GetOpenTxnsInfoResponse };
  open_txns: { args: [rqst: OpenTxnRequest]; result: OpenTxnsResponse };
  abort_txn: { args: [rqst: AbortTxnRequest]; result: void };
  abort_txns: { args: [rqst: AbortTxnsRequest]; result: void };
  commit_txn: { args: [rqst: CommitTxnRequest]; result: void };
  repl_tbl_writeid_state: { args: [rqst: ReplTblWriteIdStateRequest]; result: void };
  get_valid_write_ids: { args: [rqst: GetValidWriteIdsRequest]; result: GetValidWriteIdsResponse };
  allocate_table_write_ids: { args: [rqst: AllocateTableWriteIdsRequest]; result: AllocateTableWriteIdsResponse };
  lock: { args: [rqst: LockRequest]; result: LockResponse };
  check_lock: { args: [rqst: CheckLockRequest]; result: LockResponse };
  unlock: { args: [rqst: UnlockRequest]; result: void };
  show_locks: { args: [rqst: ShowLocksRequest]; result: ShowLocksResponse };
  heartbeat: { args: [ids: HeartbeatRequest]; result: void };
  heartbeat_txn_range: { args: [txns: HeartbeatTxnRangeRequest]; result: HeartbeatTxnRangeResponse };
  compact: { args: [rqst: CompactionRequest]; result: void };
  compact2: { args: [rqst: CompactionRequest]; result: CompactionResponse };
  show_compact: { args: [rqst: ShowCompactRequest]; result: ShowCompactResponse };
  add_dynamic_partitions: { args: [rqst: AddDynamicPartitions]; result: void };
  get_next_notification: { args: [rqst: NotificationEventRequest]; result: NotificationEventResponse };
  get_current_notificationEventId: { args: []; result: CurrentNotificationEventId };
  get_notification_events_count: { args: [rqst: NotificationEventsCountRequest]; result: NotificationEventsCountResponse };
  fire_listener_event: { args: [rqst: FireEventRequest]; result: FireEventResponse };
  flushCache: { args: []; result: void };
  cm_recycle: { args: [request: CmRecycleRequest]; result: CmRecycleResponse };
  get_file_metadata_by_expr: { args: [req: GetFileMetadataByExprRequest]; result: GetFileMetadataByExprResult };
  get_file_metadata: { args: [req: GetFileMetadataRequest]; result: GetFileMetadataResult };
  put_file_metadata: { args: [req: PutFileMetadataRequest]; result: PutFileMetadataResult };
  clear_file_metadata: { args: [req: ClearFileMetadataRequest]; result: ClearFileMetadataResult };
  cache_file_metadata: { args: [req: CacheFileMetadataRequest]; result: CacheFileMetadataResult };
  get_metastore_db_uuid: { args: []; result: string };
  create_resource_plan: { args: [request: WMCreateResourcePlanRequest]; result: WMCreateResourcePlanResponse };
  get_resource_plan: { args: [request: WMGetResourcePlanRequest]; result: WMGetResourcePlanResponse };
  get_active_resource_plan: { args: [request: WMGetActiveResourcePlanRequest]; result: WMGetActiveResourcePlanResponse };
  get_all_resource_plans: { args: [request: WMGetAllResourcePlanRequest]; result: WMGetAllResourcePlanResponse };
  alter_resource_plan: { args: [request: WMAlterResourcePlanRequest]; result: WMAlterResourcePlanResponse };
  validate_resource_plan: { args: [request: WMValidateResourcePlanRequest]; result: WMValidateResourcePlanResponse };
  drop_resource_plan: { args: [request: WMDropResourcePlanRequest]; result: WMDropResourcePlanResponse };
  create_wm_trigger: { args: [request: WMCreateTriggerRequest]; result: WMCreateTriggerResponse };
  alter_wm_trigger: { args: [request: WMAlterTriggerRequest]; result: WMAlterTriggerResponse };
  drop_wm_trigger: { args: [request: WMDropTriggerRequest]; result: WMDropTriggerResponse };
  get_triggers_for_resourceplan: { args: [request: WMGetTriggersForResourePlanRequest]; result: WMGetTriggersForResourePlanResponse };
  create_wm_pool: { args: [request: WMCreatePoolRequest]; result: WMCreatePoolResponse };
  alter_wm_pool: { args: [request: WMAlterPoolRequest]; result: WMAlterPoolResponse };
  drop_wm_pool: { args: [request: WMDropPoolRequest]; result: WMDropPoolResponse };
  create_or_update_wm_mapping: { args: [request: WMCreateOrUpdateMappingRequest]; result: WMCreateOrUpdateMappingResponse };
  drop_wm_mapping: { args: [request: WMDropMappingRequest]; result: WMDropMappingResponse };
  create_or_drop_wm_trigger_to_pool_mapping: { args: [request: WMCreateOrDropTriggerToPoolMappingRequest]; result: WMCreateOrDropTriggerToPoolMappingResponse };
  create_ischema: { args: [schema: ISchema]; result: void };
  alter_ischema: { args: [rqst: AlterISchemaRequest]; result: void };
  get_ischema: { args: [name: ISchemaName]; result: ISchema };
  drop_ischema: { args: [name: ISchemaName]; result: void };
  add_schema_version: { args: [schemaVersion: SchemaVersion]; result: void };
  get_schema_version: { args: [schemaVersion: SchemaVersionDescriptor]; result: SchemaVersion };
  get_schema_latest_version: { args: [schemaName: ISchemaName]; result: SchemaVersion };
  get_schema_all_versions: { args: [schemaName: ISchemaName]; result: Array<SchemaVersion> };
  drop_schema_version: { args: [schemaVersion: SchemaVersionDescriptor]; result: void };
  get_schemas_by_cols: { args: [rqst: FindSchemasByColsRqst]; result: FindSchemasByColsResp };
  map_schema_version_to_serde: { args: [rqst: MapSchemaVersionToSerdeRequest]; result: void };
  set_schema_version_state: { args: [rqst: SetSchemaVersionStateRequest]; result: void };
  add_serde: { args: [serde: SerDeInfo]; result: void };
  get_serde: { args: [rqst: GetSerdeRequest]; result: SerDeInfo };
  get_lock_materialization_rebuild: { args: [dbName: string, tableName: string, txnId: bigint]; result: LockResponse };
  heartbeat_lock_materialization_rebuild: { args: [dbName: string, tableName: string, txnId: bigint]; result: boolean };
  add_runtime_stats: { args: [stat: RuntimeStat]; result: void };
  get_runtime_stats: { args: [rqst: GetRuntimeStatsRequest]; result: Array<RuntimeStat> };
  abort_Compactions: { args: [rqst: AbortCompactionRequest]; result: AbortCompactResponse };
  create_database_req: { args: [createDatabaseRequest: CreateDatabaseRequest]; result: void };
  get_database_req: { args: [request: GetDatabaseRequest]; result: Database };
  drop_database_req: { args: [req: DropDatabaseRequest]; result: void };
  get_databases_req: { args: [request: GetDatabaseObjectsRequest]; result: GetDatabaseObjectsResponse };
  alter_database_req: { args: [alterDbReq: AlterDatabaseRequest]; result: void };
  create_dataconnector_req: { args: [connectorReq: CreateDataConnectorRequest]; result: void };
  get_dataconnector_req: { args: [request: GetDataConnectorRequest]; result: DataConnector };
  drop_dataconnector_req: { args: [dropDcReq: DropDataConnectorRequest]; result: void };
  get_dataconnectors: { args: []; result: Array<string> };
  alter_dataconnector_req: { args: [alterReq: AlterDataConnectorRequest]; result: void };
  get_fields_req: { args: [req: GetFieldsRequest]; result: GetFieldsResponse };
  get_schema_req: { args: [req: GetSchemaRequest]; result: GetSchemaResponse };
  create_table_req: { args: [request: CreateTableRequest]; result: void };
  translate_table_dryrun: { args: [request: CreateTableRequest]; result: Table };
  drop_table_req: { args: [dropTableReq: DropTableRequest]; result: void };
  truncate_table_req: { args: [req: TruncateTableRequest]; result: TruncateTableResponse };
  get_all_materialized_view_objects_for_rewriting: { args: []; result: Array<Table> };
  get_tables_ext: { args: [req: GetTablesExtRequest]; result: Array<ExtendedTableInfo> };
  alter_table_req: { args: [req: AlterTableRequest]; result: AlterTableResponse };
  append_partition_req: { args: [appendPartitionsReq: AppendPartitionsRequest]; result: Partition };
  drop_partition_req: { args: [dropPartitionReq: DropPartitionRequest]; result: boolean };
  get_partition_req: { args: [req: GetPartitionRequest]; result: GetPartitionResponse };
  get_partitions_req: { args: [req: PartitionsRequest]; result: PartitionsResponse };
  fetch_partition_names_req: { args: [partitionReq: PartitionsRequest]; result: Array<string> };
  get_partitions_ps_with_auth_req: { args: [req: GetPartitionsPsWithAuthRequest]; result: GetPartitionsPsWithAuthResponse };
  get_partition_names_ps_req: { args: [req: GetPartitionNamesPsRequest]; result: GetPartitionNamesPsResponse };
  get_partition_names_req: { args: [req: PartitionsByExprRequest]; result: Array<string> };
  get_partitions_by_filter_req: { args: [req: GetPartitionsByFilterRequest]; result: Array<Partition> };
  get_partitions_spec_by_expr: { args: [req: PartitionsByExprRequest]; result: PartitionsSpecByExprResult };
  get_partitions_by_names_req: { args: [req: GetPartitionsByNamesRequest]; result: GetPartitionsByNamesResult };
  get_properties: { args: [req: PropertyGetRequest]; result: PropertyGetResponse };
  set_properties: { args: [req: PropertySetRequest]; result: boolean };
  alter_partitions_req: { args: [req: AlterPartitionsRequest]; result: AlterPartitionsResponse };
  rename_partition_req: { args: [req: RenamePartitionRequest]; result: RenamePartitionResponse };
  get_all_table_constraints: { args: [request: AllTableConstraintsRequest]; result: AllTableConstraintsResponse };
  update_table_column_statistics_req: { args: [req: SetPartitionsStatsRequest]; result: SetPartitionsStatsResponse };
  update_partition_column_statistics_req: { args: [req: SetPartitionsStatsRequest]; result: SetPartitionsStatsResponse };
  update_transaction_statistics: { args: [req: UpdateTransactionalStatsRequest]; result: void };
  delete_column_statistics_req: { args: [req: DeleteColumnStatisticsRequest]; result: boolean };
  get_functions_req: { args: [request: GetFunctionsRequest]; result: GetFunctionsResponse };
  get_latest_txnid_in_conflict: { args: [txnId: bigint]; result: bigint };
  add_write_ids_to_min_history: { args: [txnId: bigint, writeIds: Record<string, bigint>]; result: void };
  get_max_allocated_table_write_id: { args: [rqst: MaxAllocatedTableWriteIdRequest]; result: MaxAllocatedTableWriteIdResponse };
  seed_write_id: { args: [rqst: SeedTableWriteIdsRequest]; result: void };
  seed_txn_id: { args: [rqst: SeedTxnIdRequest]; result: void };
  submit_for_cleanup: { args: [o1: CompactionRequest, o2: bigint, o3: bigint]; result: boolean };
  find_next_compact: { args: [workerId: string]; result: OptionalCompactionInfoStruct };
  find_next_compact2: { args: [rqst: FindNextCompactRequest]; result: OptionalCompactionInfoStruct };
  update_compactor_state: { args: [cr: CompactionInfoStruct, txn_id: bigint]; result: void };
  find_columns_with_stats: { args: [cr: CompactionInfoStruct]; result: Array<string> };
  mark_cleaned: { args: [cr: CompactionInfoStruct]; result: void };
  mark_compacted: { args: [cr: CompactionInfoStruct]; result: void };
  mark_failed: { args: [cr: CompactionInfoStruct]; result: void };
  mark_refused: { args: [cr: CompactionInfoStruct]; result: void };
  update_compaction_metrics_data: { args: [data: CompactionMetricsDataStruct]; result: boolean };
  remove_compaction_metrics_data: { args: [request: CompactionMetricsDataRequest]; result: void };
  set_hadoop_jobid: { args: [jobId: string, cq_id: bigint]; result: void };
  get_latest_committed_compaction_info: { args: [rqst: GetLatestCommittedCompactionInfoRequest]; result: GetLatestCommittedCompactionInfoResponse };
  add_write_notification_log: { args: [rqst: WriteNotificationLogRequest]; result: WriteNotificationLogResponse };
  add_write_notification_log_in_batch: { args: [rqst: WriteNotificationLogBatchRequest]; result: WriteNotificationLogBatchResponse };
  get_partitions_with_specs: { args: [request: GetPartitionsRequest]; result: GetPartitionsResponse };
  scheduled_query_poll: { args: [request: ScheduledQueryPollRequest]; result: ScheduledQueryPollResponse };
  scheduled_query_maintenance: { args: [request: ScheduledQueryMaintenanceRequest]; result: void };
  scheduled_query_progress: { args: [info: ScheduledQueryProgressInfo]; result: void };
  get_scheduled_query: { args: [scheduleKey: ScheduledQueryKey]; result: ScheduledQuery };
  add_replication_metrics: { args: [replicationMetricList: ReplicationMetricList]; result: void };
  get_replication_metrics: { args: [rqst: GetReplicationMetricsRequest]; result: ReplicationMetricList };
  get_open_txns_req: { args: [getOpenTxnsRequest: GetOpenTxnsRequest]; result: GetOpenTxnsResponse };
  create_stored_procedure: { args: [proc: StoredProcedure]; result: void };
  get_stored_procedure: { args: [request: StoredProcedureRequest]; result: StoredProcedure };
  drop_stored_procedure: { args: [request: StoredProcedureRequest]; result: void };
  get_all_stored_procedures: { args: [request: ListStoredProcedureRequest]; result: Array<string> };
  find_package: { args: [request: GetPackageRequest]; result: Package };
  add_package: { args: [request: AddPackageRequest]; result: void };
  get_all_packages: { args: [request: ListPackageRequest]; result: Array<string> };
  drop_package: { args: [request: DropPackageRequest]; result: void };
  get_all_write_event_info: { args: [request: GetAllWriteEventInfoRequest]; result: Array<WriteEventInfo> };
}
