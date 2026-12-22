import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.Base64;
import org.apache.datasketches.kll.KllFloatsSketch;
import org.apache.datasketches.memory.Memory;
import org.apache.hadoop.hive.common.ndv.NumDistinctValueEstimator;
import org.apache.hadoop.hive.common.ndv.NumDistinctValueEstimatorFactory;
import org.apache.hadoop.hive.common.ndv.fm.FMSketch;
import org.apache.hadoop.hive.common.ndv.hll.HyperLogLog;

/** Reads tab-separated requests on stdin and writes one result per line. */
public class SketchOracle {
  public static void main(String[] args) throws Exception {
    BufferedReader input = new BufferedReader(new InputStreamReader(System.in));
    for (String line; (line = input.readLine()) != null;) {
      try {
        String[] fields = line.split("\\t");
        if (fields[0].equals("hll")) {
          HyperLogLog sketch = HyperLogLog.builder().setNumRegisterIndexBits(Integer.parseInt(fields[1])).build();
          for (int i = 0; i < Integer.parseInt(fields[3]); i++) sketch.addLong(Integer.parseInt(fields[2]) + i);
          System.out.println(Base64.getEncoder().encodeToString(sketch.serialize()));
        } else if (fields[0].equals("fm")) {
          FMSketch sketch = new FMSketch(Integer.parseInt(fields[1]));
          for (int i = 0; i < Integer.parseInt(fields[3]); i++) sketch.addToEstimator((long) Integer.parseInt(fields[2]) + i);
          System.out.println(Base64.getEncoder().encodeToString(sketch.serialize()));
        } else if (fields[0].equals("ndv")) {
          NumDistinctValueEstimator merged = null;
          for (int i = 2; i < fields.length; i++) {
            NumDistinctValueEstimator current = NumDistinctValueEstimatorFactory.getNumDistinctValueEstimator(
                Base64.getDecoder().decode(fields[i]));
            if (merged == null) merged = fields[1].equals("aggregate")
                ? NumDistinctValueEstimatorFactory.getEmptyNumDistinctValueEstimator(current) : current;
            if (i != 2 || fields[1].equals("aggregate")) merged.mergeEstimators(current);
          }
          System.out.println(merged.estimateNumDistinctValues() + "\t" + Base64.getEncoder().encodeToString(merged.serialize()));
        } else if (fields[0].equals("kll")) {
          KllFloatsSketch sketch = KllFloatsSketch.newHeapInstance(Integer.parseInt(fields[1]));
          for (int i = 0; i < Integer.parseInt(fields[3]); i++) sketch.update(Integer.parseInt(fields[2]) + i);
          System.out.println(Base64.getEncoder().encodeToString(sketch.toByteArray()));
        } else if (fields[0].equals("read-kll")) {
          KllFloatsSketch sketch = KllFloatsSketch.heapify(Memory.wrap(Base64.getDecoder().decode(fields[1])));
          System.out.println(sketch.getK() + "\t" + sketch.getN() + (sketch.isEmpty() ? "" :
              "\t" + sketch.getMinItem() + "\t" + sketch.getMaxItem() + "\t" + sketch.getQuantile(0.5)));
        } else if (fields[0].equals("merge-kll")) {
          KllFloatsSketch sketch = KllFloatsSketch.heapify(Memory.wrap(Base64.getDecoder().decode(fields[1])));
          for (int i = 2; i < fields.length; i++) {
            sketch.merge(KllFloatsSketch.heapify(Memory.wrap(Base64.getDecoder().decode(fields[i]))));
          }
          System.out.println(Base64.getEncoder().encodeToString(sketch.toByteArray()));
        }
      } catch (Exception error) {
        System.out.println("ERROR\t" + error.getClass().getSimpleName());
      }
    }
  }
}
