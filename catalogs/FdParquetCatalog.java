package io.github.ammarchalifah.sparkfd;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.spark.sql.connector.catalog.Column;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.SupportsRead;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCapability;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.catalog.constraints.Constraint;
import org.apache.spark.sql.connector.expressions.FieldReference;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.execution.datasources.v2.parquet.ParquetDataSourceV2;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

public class FdParquetCatalog implements TableCatalog {

  private String catalogName;
  private String basePath;
  private final Map<String, Constraint[]> constraintsByTable = new HashMap<>();
  private final Map<String, Table> tableCache = new HashMap<>();

  @Override
  public void initialize(String name, CaseInsensitiveStringMap options) {
    this.catalogName = name;
    this.basePath = options.get("basePath");
    if (this.basePath == null || this.basePath.isEmpty()) {
      throw new IllegalArgumentException("Missing required option: basePath");
    }
    if (this.basePath.endsWith("/")) {
      this.basePath = this.basePath.substring(0, this.basePath.length() - 1);
    }
    String fdCsvPath = options.get("fdCsvPath");
    if (fdCsvPath != null && !fdCsvPath.isEmpty()) {
      loadConstraints(fdCsvPath);
    }
  }

  private void loadConstraints(String fdCsvPath) {
    Map<String, List<Constraint>> grouped = new HashMap<>();
    try (BufferedReader br = new BufferedReader(new FileReader(fdCsvPath))) {
      String header = br.readLine();
      if (header == null) return;
      String line;
      int idx = 0;
      while ((line = br.readLine()) != null) {
        line = line.trim();
        if (line.isEmpty()) continue;
        String[] parts = line.split(",", -1);
        if (parts.length < 3) continue;
        String table = parts[0].trim().toLowerCase();
        String src = parts[1].trim();
        String tgt = parts[2].trim();
        if (src.equals(tgt)) continue;
        Constraint fd = Constraint.functionalDependency(
            table + "_fd_" + idx++,
            java.util.Arrays.stream(src.split("\\+")).map(c -> FieldReference.column(c.trim())).toArray(org.apache.spark.sql.connector.expressions.NamedReference[]::new),
            FieldReference.column(tgt))
            .direction(parts.length > 3 && parts[3].trim().equals("ordered_asc") ? org.apache.spark.sql.connector.expressions.SortDirection.ASCENDING : null)
            .rely(true)
            .validationStatus(Constraint.ValidationStatus.VALID)
            .build();
        grouped.computeIfAbsent(table, k -> new ArrayList<>()).add(fd);
      }
    } catch (IOException e) {
      throw new RuntimeException("Failed to load FD CSV from " + fdCsvPath, e);
    }
    for (Map.Entry<String, List<Constraint>> entry : grouped.entrySet()) {
      constraintsByTable.put(entry.getKey(), entry.getValue().toArray(new Constraint[0]));
    }
  }

  @Override
  public String name() {
    return catalogName;
  }

  @Override
  public Identifier[] listTables(String[] namespace) {
    return new Identifier[0];
  }

  @Override
  public Table loadTable(Identifier ident) {
    String tableName = ident.name().toLowerCase();
    return tableCache.computeIfAbsent(tableName, t -> {
      Map<String, String> opts = new HashMap<>();
      opts.put("path", basePath + "/" + t);
      CaseInsensitiveStringMap map = new CaseInsensitiveStringMap(opts);
      ParquetDataSourceV2 ds = new ParquetDataSourceV2();
      Table delegate = ds.getTable(map);
      Constraint[] fds = constraintsByTable.getOrDefault(t, new Constraint[0]);
      return new FdParquetTable(delegate, fds);
    });
  }

  @Override
  public Table createTable(Identifier ident, StructType schema, Transform[] partitions, Map<String, String> properties) {
    throw new UnsupportedOperationException("Read-only benchmark catalog");
  }

  @Override
  public Table alterTable(Identifier ident, TableChange... changes) {
    throw new UnsupportedOperationException("Read-only benchmark catalog");
  }

  @Override
  public boolean dropTable(Identifier ident) {
    throw new UnsupportedOperationException("Read-only benchmark catalog");
  }

  @Override
  public void renameTable(Identifier oldIdent, Identifier newIdent) {
    throw new UnsupportedOperationException("Read-only benchmark catalog");
  }

  public static class FdParquetTable implements Table, SupportsRead {
    private final Table delegate;
    private final Constraint[] fds;

    public FdParquetTable(Table delegate, Constraint[] fds) {
      this.delegate = delegate;
      this.fds = fds;
    }

    @Override
    public String name() {
      return delegate.name();
    }

    @Override
    public StructType schema() {
      return delegate.schema();
    }

    @Override
    public Column[] columns() {
      return delegate.columns();
    }

    @Override
    public Transform[] partitioning() {
      return delegate.partitioning();
    }

    @Override
    public Map<String, String> properties() {
      return delegate.properties();
    }

    @Override
    public Set<TableCapability> capabilities() {
      return delegate.capabilities();
    }

    @Override
    public Constraint[] constraints() {
      return fds;
    }

    @Override
    public ScanBuilder newScanBuilder(CaseInsensitiveStringMap options) {
      return ((SupportsRead) delegate).newScanBuilder(options);
    }
  }
}
