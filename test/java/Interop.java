import java.lang.reflect.Method;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.hive.metastore.api.AlreadyExistsException;
import org.apache.hadoop.hive.metastore.api.AllocateTableWriteIdsRequest;
import org.apache.hadoop.hive.metastore.api.ColumnStatistics;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsData;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsDesc;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsObj;
import org.apache.hadoop.hive.metastore.api.CommitTxnRequest;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.LongColumnStatsData;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.OpenTxnRequest;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.api.ThriftHiveMetastore;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.protocol.TCompactProtocol;
import org.apache.thrift.protocol.TProtocol;
import org.apache.thrift.server.TSimpleServer;
import org.apache.thrift.transport.TServerSocket;
import org.apache.thrift.transport.TSocket;
import org.apache.thrift.transport.TTransport;
import org.apache.thrift.transport.layered.TFramedTransport;

public class Interop {
  static TProtocol protocol(TTransport transport, boolean compact) {
    return compact ? new TCompactProtocol(transport) : new TBinaryProtocol(transport);
  }

  static void check(boolean condition, String message) {
    if (!condition) throw new AssertionError(message);
  }

  static Table getTable(ThriftHiveMetastore.Client client, String db, String table) throws Exception {
    try {
      try {
        Method method = client.getClass().getMethod("get_table", String.class, String.class);
        return (Table) method.invoke(client, db, table);
      } catch (NoSuchMethodException e) {
        Class<?> requestClass = Class.forName("org.apache.hadoop.hive.metastore.api.GetTableRequest");
        Object request = requestClass.getConstructor().newInstance();
        requestClass.getMethod("setDbName", String.class).invoke(request, db);
        requestClass.getMethod("setTblName", String.class).invoke(request, table);
        Object result = client.getClass().getMethod("get_table_req", requestClass).invoke(client, request);
        return (Table) result.getClass().getMethod("getTable").invoke(result);
      }
    } catch (InvocationTargetException e) {
      if (e.getCause() instanceof Exception) throw (Exception) e.getCause();
      throw e;
    }
  }

  static ColumnStatistics stats(String db, String table, String partition) {
    ColumnStatisticsDesc desc = new ColumnStatisticsDesc(partition == null, db, table);
    if (partition != null) desc.setPartName(partition);
    LongColumnStatsData data = new LongColumnStatsData(0, 5);
    data.setLowValue(1);
    data.setHighValue(5);
    ColumnStatisticsObj column = new ColumnStatisticsObj("id", "bigint", ColumnStatisticsData.longStats(data));
    return new ColumnStatistics(desc, List.of(column));
  }

  static void client(String[] args) throws Exception {
    String host = args[1], dbName = args[5];
    int port = Integer.parseInt(args[2]);
    boolean compact = Boolean.parseBoolean(args[3]), framed = Boolean.parseBoolean(args[4]);
    TTransport transport = new TSocket(host, port, 10000);
    if (framed) transport = new TFramedTransport(transport);
    transport.open();
    try {
      ThriftHiveMetastore.Client client = new ThriftHiveMetastore.Client(protocol(transport, compact));
      check(client.get_all_databases().contains("default"), "default database missing");
      Database db = new Database();
      db.setName(dbName);
      db.setDescription("Java interoperability");
      db.setParameters(new HashMap<>());
      client.create_database(db);
      try {
        client.create_database(db);
        throw new AssertionError("duplicate database accepted");
      } catch (AlreadyExistsException expected) {}
      Table table = new Table();
      table.setDbName(dbName);
      table.setTableName("events");
      table.setOwner("tester");
      table.setTableType("MANAGED_TABLE");
      table.setParameters(new HashMap<>());
      table.putToParameters("table_type", "Iceberg");
      StorageDescriptor sd = new StorageDescriptor();
      List<FieldSchema> columns = new ArrayList<>();
      columns.add(new FieldSchema("id", "bigint", null));
      for (int i = 0; i < 160; i++) {
        columns.add(new FieldSchema("col_" + i, "string", "Column description " + i));
      }
      sd.setCols(columns);
      table.setSd(sd);
      table.setPartitionKeys(List.of(new FieldSchema("day", "string", null)));
      client.create_table(table);
      check(client.get_table_names_by_filter(dbName, "hive_filter_field_params__table_type like \"ICEBERG\"", (short) -1)
          .equals(List.of("events")), "Iceberg table discovery mismatch");
      Table fetched = getTable(client, dbName, "events");
      check("ICEBERG".equals(fetched.getParameters().get("table_type")), "Iceberg table marker mismatch");
      check("events".equals(fetched.getTableName()), "table name mismatch");
      check(fetched.getSd().getCols().get(0).getType().equals("bigint"), "column type mismatch");
      check(fetched.getSd().getCols().get(160).getName().equals("col_159"), "large table response mismatch");
      Partition partition = client.append_partition(dbName, "events", List.of("2026-12-16"));
      check(partition.getValues().get(0).equals("2026-12-16"), "partition value mismatch");
      check(client.get_partition_names(dbName, "events", (short) -1).equals(List.of("day=2026-12-16")),
          "partition names mismatch");
      check(client.get_partitions_by_filter(dbName, "events", "day = '2026-12-16'", (short) -1).size() == 1,
          "partition filter mismatch");
      check(client.update_table_column_statistics(stats(dbName, "events", null)), "table statistics update failed");
      check(client.update_partition_column_statistics(stats(dbName, "events", "day=2026-12-16")),
          "partition statistics update failed");
      long txn = client.open_txns(new OpenTxnRequest(1, "tester", host)).getTxn_ids().get(0);
      AllocateTableWriteIdsRequest allocate = new AllocateTableWriteIdsRequest(dbName, "events");
      allocate.setTxnIds(List.of(txn));
      check(client.allocate_table_write_ids(allocate).getTxnToWriteIds().get(0).getWriteId() == 1,
          "initial write id mismatch");
      fetched.setTableName("renamed");
      client.alter_table(dbName, "events", fetched);
      check(client.get_table_column_statistics(dbName, "renamed", "id").getStatsDesc().getTableName().equals("renamed"),
          "table statistics rename mismatch");
      check(client.get_partition_column_statistics(dbName, "renamed", "day=2026-12-16", "id")
          .getStatsDesc().getTableName().equals("renamed"), "partition statistics rename mismatch");
      client.commit_txn(new CommitTxnRequest(txn));
      long next = client.open_txns(new OpenTxnRequest(1, "tester", host)).getTxn_ids().get(0);
      allocate = new AllocateTableWriteIdsRequest(dbName, "renamed");
      allocate.setTxnIds(List.of(next));
      check(client.allocate_table_write_ids(allocate).getTxnToWriteIds().get(0).getWriteId() == 2,
          "renamed write id mismatch");
      client.commit_txn(new CommitTxnRequest(next));
      client.drop_table(dbName, "renamed", false);
      try {
        getTable(client, dbName, "renamed");
        throw new AssertionError("missing table accepted");
      } catch (org.apache.thrift.TException expected) {}
      client.drop_database(dbName, false, false);
      System.out.println("Java client passed");
    } finally { transport.close(); }
  }

  static void server(String[] args) throws Exception {
    boolean compact = Boolean.parseBoolean(args[1]), framed = Boolean.parseBoolean(args[2]);
    Map<String, Database> databases = new HashMap<>();
    Database initial = new Database();
    initial.setName("default");
    databases.put("default", initial);
    ThriftHiveMetastore.Iface handler = (ThriftHiveMetastore.Iface) Proxy.newProxyInstance(
        Interop.class.getClassLoader(), new Class<?>[] {ThriftHiveMetastore.Iface.class}, (proxy, method, values) -> {
          switch (method.getName()) {
            case "get_all_databases": return new ArrayList<>(databases.keySet());
            case "create_database":
              Database db = (Database) values[0];
              if (databases.containsKey(db.getName())) throw new AlreadyExistsException("duplicate");
              databases.put(db.getName(), db);
              return null;
            case "get_database":
              Database found = databases.get((String) values[0]);
              if (found == null) throw new NoSuchObjectException("missing");
              return found;
            default: throw new UnsupportedOperationException(method.getName());
          }
        });
    TServerSocket socket = new TServerSocket(0);
    TSimpleServer.Args serverArgs = new TSimpleServer.Args(socket);
    serverArgs.processor(new ThriftHiveMetastore.Processor<>(handler));
    serverArgs.protocolFactory(compact ? new TCompactProtocol.Factory() : new TBinaryProtocol.Factory());
    if (framed) serverArgs.transportFactory(new TFramedTransport.Factory());
    System.out.println(socket.getServerSocket().getLocalPort());
    System.out.flush();
    new TSimpleServer(serverArgs).serve();
  }

  public static void main(String[] args) throws Exception {
    if (args[0].equals("server")) server(args); else client(args);
  }
}
