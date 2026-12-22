import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.io.Serializable;
import org.apache.hadoop.hive.metastore.Warehouse;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.ql.exec.SerializationUtilities;
import org.apache.hadoop.hive.ql.optimizer.ppr.PartitionExpressionForMetastore;
import org.apache.hadoop.hive.ql.plan.ExprNodeColumnDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeConstantDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeDesc;
import org.apache.hadoop.hive.ql.plan.ExprNodeGenericFuncDesc;
import org.apache.hadoop.hive.ql.udf.generic.*;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspectorConverters;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;

/** Generates expressions and their results using Hive's partition evaluator. */
public class ExpressionOracle {
  static ExprNodeDesc column(TypeInfo type, String name) {
    return new ExprNodeColumnDesc(type, name, null, true);
  }
  static ExprNodeDesc constant(TypeInfo type, Object value) {
    return new ExprNodeConstantDesc(type, value);
  }
  static ExprNodeDesc string(String value) { return constant(TypeInfoFactory.stringTypeInfo, value); }
  static ExprNodeDesc typed(String type, String value) {
    PrimitiveTypeInfo info = TypeInfoFactory.getPrimitiveTypeInfo(type);
    Object converted = ObjectInspectorConverters.getConverter(PrimitiveObjectInspectorFactory.javaStringObjectInspector,
        PrimitiveObjectInspectorFactory.getPrimitiveJavaObjectInspector(info)).convert(value);
    return constant(info, converted);
  }
  static ExprNodeDesc typedColumn(String type, String name) {
    return column(TypeInfoFactory.getPrimitiveTypeInfo(type), name);
  }
  static ExprNodeGenericFuncDesc fn(GenericUDF udf, ExprNodeDesc... children) throws Exception {
    return ExprNodeGenericFuncDesc.newInstance(udf, Arrays.asList(children));
  }
  static ExprNodeGenericFuncDesc like(ExprNodeDesc value, ExprNodeDesc pattern) throws Exception {
    return fn(new GenericUDFBridge("like", true, "org.apache.hadoop.hive.ql.udf.UDFLike"), value, pattern);
  }
  static byte[] serialize(ExprNodeGenericFuncDesc expression, boolean typed) throws Exception {
    try {
      String method = typed ? "serializeObjectWithTypeInformation" : "serializeObjectToKryo";
      return (byte[]) SerializationUtilities.class.getMethod(method, Serializable.class).invoke(null, expression);
    } catch (NoSuchMethodException e) {
      if (typed) return null;
      return (byte[]) SerializationUtilities.class.getMethod("serializeExpressionToKryo", ExprNodeGenericFuncDesc.class)
          .invoke(null, expression);
    }
  }
  public static void main(String[] args) throws Exception {
    ExprNodeDesc day = column(TypeInfoFactory.stringTypeInfo, "day");
    ExprNodeDesc number = column(TypeInfoFactory.intTypeInfo, "n");
    ExprNodeDesc flag = column(TypeInfoFactory.booleanTypeInfo, "flag");
    ExprNodeGenericFuncDesc eq = fn(new GenericUDFOPEqual(), day, string("a"));
    ExprNodeGenericFuncDesc gt = fn(new GenericUDFOPGreaterThan(), number, constant(TypeInfoFactory.intTypeInfo, 2));
    Map<String, ExprNodeGenericFuncDesc> expressions = new LinkedHashMap<>();
    expressions.put("eq", eq);
    expressions.put("reverse", fn(new GenericUDFOPEqual(), string("a"), day));
    expressions.put("ne", fn(new GenericUDFOPNotEqual(), day, string("b")));
    expressions.put("lt", fn(new GenericUDFOPLessThan(), day, string("b")));
    expressions.put("le", fn(new GenericUDFOPEqualOrLessThan(), day, string("b")));
    expressions.put("ge", fn(new GenericUDFOPEqualOrGreaterThan(), number, constant(TypeInfoFactory.intTypeInfo, 2)));
    expressions.put("gt", gt);
    expressions.put("and", fn(new GenericUDFOPAnd(), eq, gt));
    expressions.put("or", fn(new GenericUDFOPOr(), eq, gt));
    expressions.put("not", fn(new GenericUDFOPNot(), eq));
    expressions.put("null", fn(new GenericUDFOPNull(), day));
    expressions.put("notnull", fn(new GenericUDFOPNotNull(), day));
    expressions.put("numberNull", fn(new GenericUDFOPNull(), number));
    expressions.put("nullSafe", fn(new GenericUDFOPEqualNS(), day, string("a")));
    expressions.put("notEqualNullSafe", fn(new GenericUDFOPNotEqualNS(), day, string("a")));
    expressions.put("in", fn(new GenericUDFIn(), day, string("a"), string("b")));
    expressions.put("inNull", fn(new GenericUDFIn(), day, string("b"), string(null)));
    expressions.put("inNumbers", fn(new GenericUDFIn(), number, constant(TypeInfoFactory.intTypeInfo, 1),
        constant(TypeInfoFactory.intTypeInfo, 3)));
    expressions.put("between", fn(new GenericUDFBetween(), constant(TypeInfoFactory.booleanTypeInfo, false), number,
        constant(TypeInfoFactory.intTypeInfo, 1), constant(TypeInfoFactory.intTypeInfo, 3)));
    expressions.put("notBetween", fn(new GenericUDFBetween(), constant(TypeInfoFactory.booleanTypeInfo, true), number,
        constant(TypeInfoFactory.intTypeInfo, 1), constant(TypeInfoFactory.intTypeInfo, 3)));
    expressions.put("nestedBetween", fn(new GenericUDFOPAnd(), eq,
        fn(new GenericUDFBetween(), constant(TypeInfoFactory.booleanTypeInfo, false), number,
            constant(TypeInfoFactory.intTypeInfo, 1), constant(TypeInfoFactory.intTypeInfo, 3))));
    expressions.put("betweenNull", fn(new GenericUDFBetween(), constant(TypeInfoFactory.booleanTypeInfo, false), number,
        constant(TypeInfoFactory.intTypeInfo, 2), constant(TypeInfoFactory.intTypeInfo, null)));
    expressions.put("notBetweenNull", fn(new GenericUDFBetween(), constant(TypeInfoFactory.booleanTypeInfo, true), number,
        constant(TypeInfoFactory.intTypeInfo, 2), constant(TypeInfoFactory.intTypeInfo, null)));
    expressions.put("dateBetween", fn(new GenericUDFBetween(), constant(TypeInfoFactory.booleanTypeInfo, false),
        typedColumn("date", "dt"), typed("date", "1970-01-01"), typed("date", "2024-02-29")));
    expressions.put("stringBetween", fn(new GenericUDFBetween(), constant(TypeInfoFactory.booleanTypeInfo, false),
        day, string("a"), string("c")));
    expressions.put("floatBetween", fn(new GenericUDFBetween(), constant(TypeInfoFactory.booleanTypeInfo, false),
        column(TypeInfoFactory.floatTypeInfo, "f"), constant(TypeInfoFactory.floatTypeInfo, -0.0f),
        constant(TypeInfoFactory.floatTypeInfo, 1.5f)));
    expressions.put("doubleBetween", fn(new GenericUDFBetween(), constant(TypeInfoFactory.booleanTypeInfo, true),
        column(TypeInfoFactory.doubleTypeInfo, "d"), constant(TypeInfoFactory.doubleTypeInfo, -0.25d),
        constant(TypeInfoFactory.doubleTypeInfo, 1.0d)));
    expressions.put("longBetween", fn(new GenericUDFBetween(), constant(TypeInfoFactory.booleanTypeInfo, false),
        column(TypeInfoFactory.longTypeInfo, "wide"), constant(TypeInfoFactory.longTypeInfo, -1L),
        constant(TypeInfoFactory.longTypeInfo, 9007199254740993L)));
    expressions.put("tinyBetween", fn(new GenericUDFBetween(), constant(TypeInfoFactory.booleanTypeInfo, false),
        column(TypeInfoFactory.byteTypeInfo, "tiny"), constant(TypeInfoFactory.byteTypeInfo, (byte) -1),
        constant(TypeInfoFactory.byteTypeInfo, (byte) 2)));
    expressions.put("smallBetween", fn(new GenericUDFBetween(), constant(TypeInfoFactory.booleanTypeInfo, false),
        column(TypeInfoFactory.shortTypeInfo, "small"), constant(TypeInfoFactory.shortTypeInfo, (short) 249),
        constant(TypeInfoFactory.shortTypeInfo, (short) 251)));
    expressions.put("boolBetween", fn(new GenericUDFBetween(), constant(TypeInfoFactory.booleanTypeInfo, false),
        flag, constant(TypeInfoFactory.booleanTypeInfo, false), constant(TypeInfoFactory.booleanTypeInfo, true)));
    expressions.put("decimalBetween", fn(new GenericUDFBetween(), constant(TypeInfoFactory.booleanTypeInfo, false),
        typedColumn("decimal(38,8)", "amount"), typed("decimal(38,8)", "0"), typed("decimal(38,8)", "123.4567")));
    expressions.put("charBetween", fn(new GenericUDFBetween(), constant(TypeInfoFactory.booleanTypeInfo, false),
        typedColumn("char(5)", "fixed"), typed("char(5)", "a"), typed("char(5)", "c")));
    expressions.put("varcharBetween", fn(new GenericUDFBetween(), constant(TypeInfoFactory.booleanTypeInfo, false),
        typedColumn("varchar(5)", "vary"), typed("varchar(5)", "a"), typed("varchar(5)", "c")));
    expressions.put("timestampBetween", fn(new GenericUDFBetween(), constant(TypeInfoFactory.booleanTypeInfo, false),
        typedColumn("timestamp", "ts"), typed("timestamp", "1970-01-01 00:00:00"),
        typed("timestamp", "2024-02-29 12:34:56.123456789")));
    expressions.put("bool", fn(new GenericUDFOPEqual(), flag, constant(TypeInfoFactory.booleanTypeInfo, true)));
    expressions.put("default", ExprNodeGenericFuncDesc.newInstance(new GenericUDFOPEqual(),
        new ArrayList<ExprNodeDesc>(Arrays.asList(day, string("__HIVE_DEFAULT_PARTITION__")))));
    expressions.put("unicode", fn(new GenericUDFOPEqual(), day, string("café😀")));
    expressions.put("unicodeOrder", fn(new GenericUDFOPLessThan(), day, string("\uE000")));
    ExprNodeDesc other = column(TypeInfoFactory.stringTypeInfo, "other");
    expressions.put("columnOrder", fn(new GenericUDFOPLessThan(), day, other));
    expressions.put("columnBetween", fn(new GenericUDFBetween(), constant(TypeInfoFactory.booleanTypeInfo, false),
        day, other, string("z")));
    expressions.put("likePrefix", like(day, string("a%")));
    expressions.put("likeSuffix", like(day, string("%a")));
    expressions.put("likeContains", like(day, string("%a%")));
    expressions.put("likeSingle", like(day, string("_")));
    expressions.put("likeEscaped", like(day, string("a\\%")));
    expressions.put("likeSlash", like(other, string("a\\b")));
    expressions.put("likeUnicode", like(day, string("café_")));
    expressions.put("likeUnicodeContains", like(other, string("%\uE000%")));
    expressions.put("likeUnicodeEscaped", like(day, string("café\\_")));
    expressions.put("likeSupplementary", like(day, string("😀%")));
    expressions.put("likeDynamic", like(day, other));
    expressions.put("likeNull", like(day, string(null)));
    expressions.put("notLike", fn(new GenericUDFOPNot(), like(day, string("a%"))));
    expressions.put("empty", fn(new GenericUDFOPEqual(), day, string("")));
    expressions.put("tiny", fn(new GenericUDFOPEqual(), column(TypeInfoFactory.byteTypeInfo, "tiny"),
        constant(TypeInfoFactory.byteTypeInfo, (byte) 1)));
    expressions.put("small", fn(new GenericUDFOPGreaterThan(), column(TypeInfoFactory.shortTypeInfo, "small"),
        constant(TypeInfoFactory.shortTypeInfo, (short) 250)));
    expressions.put("wide", fn(new GenericUDFOPEqual(), column(TypeInfoFactory.longTypeInfo, "wide"),
        constant(TypeInfoFactory.longTypeInfo, 9007199254740993L)));
    expressions.put("float", fn(new GenericUDFOPLessThan(), column(TypeInfoFactory.floatTypeInfo, "f"),
        constant(TypeInfoFactory.floatTypeInfo, 1.5f)));
    expressions.put("inFloat", fn(new GenericUDFIn(), column(TypeInfoFactory.floatTypeInfo, "f"),
        constant(TypeInfoFactory.floatTypeInfo, -0.0f), constant(TypeInfoFactory.floatTypeInfo, 1.5f)));
    expressions.put("double", fn(new GenericUDFOPEqual(), column(TypeInfoFactory.doubleTypeInfo, "d"),
        constant(TypeInfoFactory.doubleTypeInfo, -0.25d)));
    expressions.put("date", fn(new GenericUDFOPEqual(), typedColumn("date", "dt"), typed("date", "2024-02-29")));
    expressions.put("dateOrder", fn(new GenericUDFOPLessThan(), typedColumn("date", "dt"), typed("date", "2024-02-29")));
    expressions.put("timestamp", fn(new GenericUDFOPEqual(), typedColumn("timestamp", "ts"),
        typed("timestamp", "2024-02-29 12:34:56.123456789")));
    expressions.put("timestampOrder", fn(new GenericUDFOPGreaterThan(), typedColumn("timestamp", "ts"),
        typed("timestamp", "2024-02-29 12:34:56.123456789")));
    expressions.put("decimal", fn(new GenericUDFOPEqual(), typedColumn("decimal(38,8)", "amount"),
        typed("decimal(38,8)", "123.4567")));
    expressions.put("decimalOrder", fn(new GenericUDFOPLessThan(), typedColumn("decimal(38,8)", "amount"),
        typed("decimal(38,8)", "0")));
    expressions.put("char", fn(new GenericUDFOPEqual(), typedColumn("char(5)", "fixed"), typed("char(5)", "abc")));
    expressions.put("varchar", fn(new GenericUDFOPLessThan(), typedColumn("varchar(5)", "vary"), typed("varchar(5)", "abc")));
    expressions.put("decimalNull", fn(new GenericUDFOPNull(), typedColumn("decimal(38,8)", "amount")));
    expressions.put("nested", fn(new GenericUDFOPAnd(), fn(new GenericUDFOPOr(), eq, gt), fn(new GenericUDFOPNot(), eq)));
    expressions.put("arrayList", ExprNodeGenericFuncDesc.newInstance(new GenericUDFOPAnd(),
        new ArrayList<ExprNodeDesc>(Arrays.asList(eq, gt))));
    List<FieldSchema> fields = Arrays.asList(new FieldSchema("day", "string", null),
        new FieldSchema("n", "int", null), new FieldSchema("flag", "boolean", null),
        new FieldSchema("tiny", "tinyint", null), new FieldSchema("small", "smallint", null),
        new FieldSchema("wide", "bigint", null), new FieldSchema("f", "float", null),
        new FieldSchema("d", "double", null), new FieldSchema("dt", "date", null),
        new FieldSchema("ts", "timestamp", null), new FieldSchema("amount", "decimal(38,8)", null),
        new FieldSchema("fixed", "char(5)", null), new FieldSchema("vary", "varchar(5)", null),
        new FieldSchema("other", "string", null));
    List<List<String>> rows = Arrays.asList(
        Arrays.asList("a", "1", "true", "1", "251", "9007199254740993", "1.25", "-0.25"),
        Arrays.asList("b", "3", "false", "-1", "250", "9007199254740992", "1.5", "0"),
        Arrays.asList("c", "2", "TRUE", "2", "249", "-1", "2", "1"),
        Arrays.asList("__HIVE_DEFAULT_PARTITION__", "4", "false", "0", "0", "0", "0", "0"),
        Arrays.asList("café😀", "5", "yes", "256", "65536", "1", "NaN", "Infinity"),
        Arrays.asList("a%", "bad", "0", "1", "251", "9007199254740993", "-0.0", "-0.25"),
        Arrays.asList("😀", "0", "off", "0", "0", "0", "-Infinity", "NaN"),
        Arrays.asList("\uE000", "-1", "", "bad", "bad", "bad", "bad", "bad"));
    List<List<String>> extra = Arrays.asList(
        Arrays.asList("2024-02-29", "2024-02-29 12:34:56.123456789", "123.4567", "abc  ", "abc"),
        Arrays.asList("1970-01-01", "1970-01-01 00:00:00", "1.50005", "abcdef", "abcdef"),
        Arrays.asList("2000-01-01", "2024-02-29 12:34:56.123456788", "-1.25", "ab", "ab"),
        Arrays.asList("__HIVE_DEFAULT_PARTITION__", "__HIVE_DEFAULT_PARTITION__", "__HIVE_DEFAULT_PARTITION__", "abc", "abc"),
        Arrays.asList("9999-12-31", "1969-12-31 23:59:59.1", "999999999999999999999999999999.99999999", "😀xy", "😀xy"),
        Arrays.asList("bad", "bad", "bad", "abc", "abc"),
        Arrays.asList("2025-01-01", "2024-02-29 12:34:56.12345679", "-0.000000005", "a ", "a "),
        Arrays.asList("bad", "bad", "bad", "", ""));
    List<String> others = Arrays.asList("b", "a", "café😀", "a", "café\uE000", "a\\b", "\uE000", "😀");
    for (int i = 0; i < rows.size(); i++) {
      List<String> row = new ArrayList<>(rows.get(i));
      row.addAll(extra.get(i));
      row.add(others.get(i));
      rows.set(i, row);
    }
    List<String> names = new ArrayList<>();
    for (FieldSchema field : fields) System.out.println("FIELD\t" + field.getName() + "\t" + field.getType());
    for (List<String> row : rows) {
      String name = Warehouse.makePartName(fields, row);
      names.add(name);
      ArrayList<String> values = new ArrayList<>(Collections.nCopies(fields.size(), ""));
      System.out.println("ROW\t" + name + "\t" + String.join("\t", Warehouse.makeValsFromName(name, values)));
    }
    PartitionExpressionForMetastore evaluator = new PartitionExpressionForMetastore();
    for (Map.Entry<String, ExprNodeGenericFuncDesc> entry : expressions.entrySet()) {
      byte[] legacy = serialize(entry.getValue(), false);
      byte[] typed = serialize(entry.getValue(), true);
      List<String> filtered = new ArrayList<>(names);
      boolean unknown = evaluator.filterPartitionsByExpr(fields, typed == null ? legacy : typed,
          "__HIVE_DEFAULT_PARTITION__", filtered);
      System.out.println("EXPR\t" + entry.getKey() + "\t" + Base64.getEncoder().encodeToString(legacy)
          + "\t" + (typed == null ? "" : Base64.getEncoder().encodeToString(typed))
          + "\t" + unknown + "\t" + String.join(",", filtered));
    }
  }
}
