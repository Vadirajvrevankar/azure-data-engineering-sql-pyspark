# PySpark Notes

> Practical notes based on the supplied PySpark material. Examples use an `employees` dataset.

## 1. DataFrame Creation

A **DataFrame** is a distributed collection of data organized into named columns. In PySpark, DataFrames are commonly created by reading files, connecting to databases, running SQL, or creating data from Python objects.

### 1.1 Create a DataFrame from CSV

CSV (Comma-Separated Values) stores tabular data in a text format.

```python
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("/data/employees.csv")
)
df.show()
```

- `spark.read`: starts reading external data.
- `header=True`: treats the first row as column names.
- `inferSchema=True`: asks Spark to infer column data types.
- `.csv(...)`: reads the CSV file.

**Common uses:** client files, daily sales reports, external-system data, and ETL pipelines.

**Production note:** An explicit schema is often preferred in production because it makes data types predictable and avoids schema-inference work.

### 1.2 Create a DataFrame from JSON

JSON stores data in key-value format. Spark can read JSON records and create columns from their fields.

Example `employees.json` (JSON Lines format):

```json
{"id": 1, "name": "Ravi", "salary": 30000}
{"id": 2, "name": "Abhi", "salary": 40000}
```

```python
df = spark.read.json("/data/employees.json")
df.show()
```

**Common uses:** API response data, application logs, event data, and semi-structured datasets.

For a JSON document where a record spans multiple lines:

```python
df = (
    spark.read
    .option("multiLine", True)
    .json("/data/employees.json")
)
```

Use `multiLine=True` when a JSON record is spread across multiple lines.

### 1.3 Create a DataFrame from Parquet

**Parquet** is a columnar storage format designed for efficient analytical processing.

```python
df = spark.read.parquet("/data/employees.parquet")
df.show()
```

**Why Parquet is important**
- Supports compression.
- Stores data column-wise.
- Supports efficient column selection.
- Stores schema information.
- Works well with large datasets.

Example: if a dataset contains `id`, `name`, `salary`, `department`, and `location`, but only two columns are needed:

```python
df = spark.read.parquet("/data/employees.parquet")
result = df.select("name", "salary")
result.show()
```

**Common uses:** data lakes, large-scale ETL pipelines, analytics, historical data processing, Amazon S3, and Azure Data Lake Storage.

**Interview point:** Parquet is generally preferred over CSV for repeated analytical workloads.

### 1.4 Create a DataFrame from Delta Lake

**Delta Lake** is a table format that adds reliability and transaction management to data lake storage. It commonly uses Parquet data files together with a transaction log.

```python
df = (
    spark.read
    .format("delta")
    .load("/data/delta/employees")
)
df.show()
```

Delta Lake support must be configured in the Spark environment.

**Why use Delta Lake?**
- ACID transactions.
- Schema enforcement.
- Time travel.
- Updates and deletes.
- `MERGE` operations.
- Reliable batch and streaming pipelines.

**Industry example:** A company receives employee data every day. It needs to insert new employees, update existing records, and maintain historical table versions. Delta Lake supports these requirements.

**Common uses:** Databricks pipelines, lakehouse architectures, incremental ETL, and Medallion architecture (Bronze, Silver, Gold).

### 1.5 Create a DataFrame using JDBC

**JDBC (Java Database Connectivity)** allows Spark to connect to relational databases such as PostgreSQL, MySQL, Oracle, and SQL Server.

Example using PostgreSQL:

```python
df = (
    spark.read
    .format("jdbc")
    .option("url", "jdbc:postgresql://localhost:5432/company")
    .option("dbtable", "employees")
    .option("user", "postgres")
    .option("password", "password")
    .option("driver", "org.postgresql.Driver")
    .load()
)
df.show()
```

| Option | Purpose |
|---|---|
| `url` | Database connection URL |
| `dbtable` | Database table or query |
| `user` | Database username |
| `password` | Database password |
| `driver` | JDBC driver class |
| `load()` | Reads the data |

**Industry example:** Employee records are stored in PostgreSQL. A data engineering team reads them into Spark, transforms the data, and stores the result as Parquet for analytics.

**Production notes:** Store credentials securely; do not hardcode passwords in production code. Configure partitioned JDBC reads when appropriate for large tables.

### 1.6 Create a DataFrame using Spark SQL

**Spark SQL** lets developers execute SQL queries and receive the results as DataFrames.

```python
df = spark.sql("""
    SELECT
        employee_id,
        employee_name,
        salary
    FROM employees
    WHERE salary > 30000
""")
df.show()
```

The `employees` table or view must already exist in the Spark catalog.

- `spark.sql()`: executes a SQL query.
- `SELECT`: selects columns.
- `FROM`: specifies the table or view.
- `WHERE`: filters records.

**Common uses:** ETL transformations, filtering, joins, aggregations, data warehouse processing, and business reporting.

To read an existing Spark table:

```python
df = spark.table("employees")
```

### 1.7 Create a DataFrame using an Explicit Schema

An **explicit schema** means manually defining column names and data types.

```python
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType
)

schema = StructType([
    StructField("id", IntegerType(), False),
    StructField("name", StringType(), True),
    StructField("salary", DoubleType(), True)
])

data = [
    (1, "Ravi", 30000.0),
    (2, "Abhi", 40000.0)
]

df = spark.createDataFrame(data, schema)
df.show()
df.printSchema()
```

Expected schema:

```text
root
 |-- id: integer (nullable = false)
 |-- name: string (nullable = true)
 |-- salary: double (nullable = true)
```

- `StructType`: defines the complete schema.
- `StructField`: defines one column.
- `IntegerType()`, `StringType()`, `DoubleType()`: specify data types.
- `False` / `True`: specify whether the column is nullable.

Read a CSV using the schema defined above:

```python
df = (
    spark.read
    .option("header", True)
    .schema(schema)
    .csv("/data/employees.csv")
)
```

**Why explicit schemas matter:** They ensure expected data types, avoid schema-inference overhead, improve pipeline consistency, and help identify incompatible input data.

**Interview point:** An explicit schema is especially useful when the source structure is known.

### 1.8 Create a DataFrame from a List of Tuples

Useful for small sample datasets and testing.

```python
data = [
    (1, "Ravi"),
    (2, "Abhi")
]
df = spark.createDataFrame(data, ["id", "name"])
df.show()
```

### 1.9 Create a DataFrame from a List of Dictionaries

Useful for testing structured Python data.

```python
data = [
    {"id": 1, "name": "Ravi"},
    {"id": 2, "name": "Abhi"}
]
df = spark.createDataFrame(data)
df.show()
```

---

## 2. Writing Data in PySpark

Writing data means saving a PySpark DataFrame into a file, database, or table.

**Typical ETL flow**
1. Read employee data from CSV.
2. Remove invalid records.
3. Apply transformations.
4. Save the processed data as Parquet or another target format.

### 2.1 Write a DataFrame to CSV

```python
(
    df.write
    .mode("overwrite")
    .option("header", True)
    .csv("/data/output/employees_csv")
)
```

| Code | Purpose |
|---|---|
| `df.write` | Starts writing the DataFrame |
| `mode("overwrite")` | Replaces existing output |
| `header=True` | Includes column names |
| `.csv(...)` | Writes CSV files |

**Common uses:** exporting reports, sharing data with external systems, and generating flat-file outputs.

### 2.2 Write a DataFrame to Parquet

```python
(
    df.write
    .mode("overwrite")
    .parquet("/data/output/employees_parquet")
)
```

Parquet supports columnar storage, compression, schema information, and efficient analytical queries.

Read the saved data:

```python
result = spark.read.parquet("/data/output/employees_parquet")
result.show()
```

**Common uses:** ETL pipelines, data lakes, historical datasets, and analytics workloads.

**Interview point:** Parquet is generally preferred over CSV for repeated analytical processing.

### 2.3 Write a DataFrame to JSON

```python
(
    df.write
    .mode("overwrite")
    .json("/data/output/employees_json")
)
```

Spark normally writes one JSON object per line (JSON Lines format), for example:

```json
{"id": 1, "name": "Ravi", "salary": 30000}
{"id": 2, "name": "Abhi", "salary": 40000}
{"id": 3, "name": "Kumar", "salary": 50000}
```

**Common uses:** sharing data with applications, exporting structured records, and producing JSON datasets.

### 2.4 Write a DataFrame to Delta Lake

```python
(
    df.write
    .format("delta")
    .mode("overwrite")
    .save("/data/delta/employees")
)
```

- `format("delta")`: uses the Delta Lake format.
- `mode("overwrite")`: replaces destination data.
- `save()`: writes data to the specified location.

**Common uses:** Databricks ETL pipelines, Bronze/Silver/Gold architecture, incremental data processing, and transactional data lake tables.

**Note:** Delta Lake support must be configured in the Spark environment.

### 2.5 Write Modes in PySpark

| Mode | Meaning | Industry use |
|---|---|---|
| `append` | Adds data to existing output | Incremental loads |
| `overwrite` | Replaces existing output | Full refresh |
| `ignore` | Skips writing if output exists | Avoid replacing existing output |
| `errorifexists` | Throws an error if output exists | Prevent accidental replacement |

Example:

```python
df.write.mode("append").parquet("/data/output/employees")
```

### 2.6 Difference Between `save()` and `saveAsTable()`

**`save()`** writes data to a specified location.

```python
(
    df.write
    .format("parquet")
    .mode("overwrite")
    .save("/data/employees")
)
```

**`saveAsTable()`** writes data as a table registered in the Spark catalog.

```python
df.write.mode("overwrite").saveAsTable("employees")
```

You can then query the table:

```python
result = spark.sql("SELECT * FROM employees")
result.show()
```

| `save()` | `saveAsTable()` |
|---|---|
| Writes to a location | Creates or writes a catalog table |
| Commonly accessed using a path | Accessed using a table name |
| Format can be specified separately | Uses the configured table provider |

### 2.7 `partitionBy()` in Data Writing

Partitioning organizes output files into directories based on column values.

```python
(
    df.write
    .mode("overwrite")
    .partitionBy("department")
    .parquet("/data/employees")
)
```

This example assumes the DataFrame contains a `department` column.

Example output structure:

```text
employees/
    department=IT/
        part-00000.parquet
    department=HR/
        part-00000.parquet
```

**Why use `partitionBy()`?**
- Helps partition pruning.
- Can reduce unnecessary file reads.
- Can improve performance for suitable filtering workloads.

Example: if sales data is frequently queried by date:

```python
(
    df.write
    .mode("append")
    .partitionBy("sale_date")
    .parquet("/data/sales")
)
```

Spark can use partition pruning when queries filter on `sale_date`.

**Important:** Avoid creating too many small partitions. Choose partition columns based on common query patterns and data volume.

---

## 3. Displaying and Inspecting DataFrames

Displaying data helps with debugging and understanding datasets.

### 3.1 `df.show()`

Displays the first 20 rows by default.

```python
df.show()
```

### 3.2 `df.show(n)`

Displays up to `n` rows.

```python
df.show(5)
```

### 3.3 `df.show(truncate=False)`

By default, Spark may shorten long string values. Use `truncate=False` to display complete values.

```python
df.show(truncate=False)
```

Useful for debugging long text columns, JSON strings, addresses, or descriptions.

### 3.4 `df.printSchema()`

Displays column names, data types, and nullability.

```python
df.printSchema()
```

Example:

```text
root
 |-- id: long (nullable = true)
 |-- name: string (nullable = true)
 |-- salary: long (nullable = true)
```

Useful for validating input schemas, debugging data type issues, and checking ETL source structures.

### 3.5 `df.head()`

Returns the first row as a `Row` object by default.

```python
df.head()
```

To get multiple rows:

```python
df.head(2)
```

This returns a list of up to two `Row` objects.

### 3.6 `df.first()`

Returns the first row.

```python
df.first()
```

**Difference between `head()` and `first()`**

| `head()` | `first()` |
|---|---|
| Returns the first row by default | Returns the first row |
| Supports `head(n)` | Does not take a row-count argument |
| Can return multiple rows when `n` is supplied | Returns one row |

Both return `None` when requesting a single row from an empty DataFrame.

### 3.7 `df.take(n)`

Returns the specified number of rows as a Python list.

```python
df.take(2)
```

Useful for inspecting sample records and testing transformations.

**Important:** Avoid collecting very large numbers of rows to the driver.

### 3.8 `display(df)` in Databricks

```python
display(df)
```

Databricks provides `display()` for interactive DataFrame exploration. It supports interactive tables, data exploration, and visualizations.

**Note:** `display()` is a Databricks notebook feature, not a standard PySpark DataFrame method available in every Spark environment.

### 3.9 Other Useful DataFrame Inspection Methods

```python
print(df.columns)
print(df.dtypes)

df.count()
df.limit(5).show()
df.describe().show()
df.explain()
```

| Method | Purpose |
|---|---|
| `df.columns` | Returns column names |
| `df.dtypes` | Returns column names and data types |
| `df.schema` | Returns the schema object |
| `df.count()` | Counts rows |
| `df.describe()` | Calculates basic statistics |
| `df.limit(5)` | Creates a DataFrame limited to five rows |
| `df.explain()` | Shows the query execution plan |

---

## 4. Temporary Views in PySpark

### 4.1 What is a Temporary View?

A **Temporary View** allows SQL queries to be executed on a PySpark DataFrame.

- Converts a DataFrame into a SQL-queryable view.
- Does not permanently store the data.
- A local temporary view exists within a `SparkSession`.
- Commonly used in ETL pipelines.

### 4.2 Create a Temporary View

**Syntax**

```python
df.createOrReplaceTempView("view_name")
```

**Example**

```python
data = [
    (1, "Ravi", 30000),
    (2, "Abhi", 40000),
    (3, "Kumar", 50000)
]

df = spark.createDataFrame(data, ["id", "name", "salary"])
df.createOrReplaceTempView("employees")
```

### 4.3 Query a Temporary View Using SQL

```python
result = spark.sql("""
    SELECT *
    FROM employees
    WHERE salary > 30000
""")
result.show()
```

Expected result:

```text
+---+-----+------+
| id| name|salary|
+---+-----+------+
|  2| Abhi| 40000|
|  3|Kumar| 50000|
+---+-----+------+
```

### 4.4 Types of Temporary Views

| Method | Purpose |
|---|---|
| `createTempView()` | Creates a view; fails if it already exists |
| `createOrReplaceTempView()` | Creates or replaces a view |
| `createGlobalTempView()` | Creates a global temporary view |
| `createOrReplaceGlobalTempView()` | Creates or replaces a global temporary view |

### 4.5 Temporary View vs Global Temporary View

| Temporary View | Global Temporary View |
|---|---|
| SparkSession scope | Spark application scope |
| Accessible within one session | Accessible across sessions in the same application |
| Query using `employees` | Query using `global_temp.employees` |
| Removed when the session ends | Removed when the application ends |

Example of querying a global temporary view:

```python
df.createOrReplaceGlobalTempView("employees")

result = spark.sql("SELECT * FROM global_temp.employees")
result.show()
```

### 4.6 Delete a Temporary View

```python
spark.catalog.dropTempView("employees")
```

### 4.7 When Are Temporary Views Used in Industry?

- Executing SQL queries on DataFrames.
- Performing SQL joins and aggregations.
- Creating intermediate ETL transformations.
- Combining SQL and PySpark operations.

### 4.8 Important Interview Points

- Temporary Views allow SQL queries on DataFrames.
- `createOrReplaceTempView()` is an important method to practice.
- Creating a temporary view does not automatically cache the DataFrame.
- Local temporary views exist within a `SparkSession`.
- Global temporary views are shared across sessions within the same Spark application.
- Temporary views are not permanent tables.

Remember:

```python
df.createOrReplaceTempView("employees")
spark.sql("SELECT * FROM employees").show()
```

---

## 5. Quick Revision Cheat Sheet

### Read data

```python
spark.read.option("header", True).csv("/path/file.csv")
spark.read.json("/path/file.json")
spark.read.parquet("/path/file.parquet")
spark.read.format("delta").load("/path/table")
spark.read.format("jdbc").option("url", "...").load()
```

### Write data

```python
df.write.mode("overwrite").option("header", True).csv("/path/output")
df.write.mode("overwrite").parquet("/path/output")
df.write.mode("overwrite").json("/path/output")
df.write.format("delta").mode("overwrite").save("/path/output")
```

### Inspect data

```python
df.show()
df.show(5)
df.show(truncate=False)
df.printSchema()
df.head()
df.first()
df.take(2)
df.count()
df.columns
df.dtypes
df.describe().show()
df.explain()
```

### SQL view

```python
df.createOrReplaceTempView("employees")
spark.sql("SELECT * FROM employees").show()
```

### Key interview reminders

1. Prefer explicit schemas when the source structure is known.
2. Parquet is columnar and is generally suitable for analytical workloads.
3. Delta Lake adds transaction and table-management capabilities to data lakes.
4. Choose write modes carefully: `append`, `overwrite`, `ignore`, and `errorifexists`.
5. `save()` writes to a path; `saveAsTable()` registers data as a catalog table.
6. `partitionBy()` can improve filtered reads when partition columns match query patterns.
7. Avoid bringing large datasets to the driver with operations that collect rows.
8. A temporary view makes a DataFrame queryable with SQL; it does not itself persist or cache the data.
