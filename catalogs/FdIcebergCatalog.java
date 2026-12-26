package io.github.ammarchalifah.sparkfd;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.util.*;
import org.apache.iceberg.spark.SparkCatalog;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.connector.catalog.*;
import org.apache.spark.sql.connector.catalog.constraints.Constraint;
import org.apache.spark.sql.connector.expressions.FieldReference;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/** Read-only Iceberg catalog that attaches trusted functional dependencies from a CSV. */
public class FdIcebergCatalog extends SparkCatalog {
  private final Map<String, List<Constraint>> fds = new HashMap<>();

  @Override
  protected org.apache.iceberg.catalog.Catalog buildIcebergCatalog(String name, CaseInsensitiveStringMap options) {
    String path = options.get("fdCsvPath");
    try (BufferedReader br = new BufferedReader(new FileReader(path))) {
      br.readLine();
      String line;
      int i = 0;
      while ((line = br.readLine()) != null) {
        String[] p = line.trim().split(",", -1);
        if (p.length < 3 || p[1].trim().equals(p[2].trim())) continue;
        String t = p[0].trim().toLowerCase();
        fds.computeIfAbsent(t, k -> new ArrayList<>()).add(
            Constraint.functionalDependency(t + "_fd_" + i++, Arrays.stream(p[1].split("\\+")).map(c -> FieldReference.column(c.trim())).toArray(org.apache.spark.sql.connector.expressions.NamedReference[]::new), FieldReference.column(p[2].trim()))
                .direction(p.length > 3 && p[3].trim().equals("ordered_asc") ? org.apache.spark.sql.connector.expressions.SortDirection.ASCENDING : null)
                .rely(true).validationStatus(Constraint.ValidationStatus.VALID).build());
      }
    } catch (IOException e) {
      throw new RuntimeException("Failed to load FD CSV from " + path, e);
    }
    return super.buildIcebergCatalog(name, options);
  }

  @Override
  public Table loadTable(Identifier ident) throws NoSuchTableException {
    return new FdTable(super.loadTable(ident), fds.getOrDefault(ident.name().toLowerCase(), List.of()).toArray(new Constraint[0]));
  }

  public static class FdTable implements Table, SupportsRead {
    private final Table d;
    private final Constraint[] c;
    FdTable(Table d, Constraint[] c) { this.d = d; this.c = c; }
    @Override public String name() { return d.name(); }
    @Override public StructType schema() { return d.schema(); }
    @Override public Column[] columns() { return d.columns(); }
    @Override public Transform[] partitioning() { return d.partitioning(); }
    @Override public Map<String, String> properties() { return d.properties(); }
    @Override public Set<TableCapability> capabilities() { return Set.of(TableCapability.BATCH_READ); }
    @Override public Constraint[] constraints() { return c; }
    @Override public ScanBuilder newScanBuilder(CaseInsensitiveStringMap o) { return ((SupportsRead) d).newScanBuilder(o); }
    @Override public boolean equals(Object o) { return o instanceof FdTable t && t.d.equals(d); }
    @Override public int hashCode() { return d.hashCode(); }
  }
}
