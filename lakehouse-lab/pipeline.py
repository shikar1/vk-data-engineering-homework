import argparse
import csv
import hashlib
import json
import os
import shutil
import sys
import traceback
from datetime import datetime, timezone
from pathlib import Path

from logic import checked_skills, normalize, stacks


def dump(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str), encoding="utf-8")


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def export(df, path):
    rows = [r.asDict(recursive=True) for r in df.collect()]
    dump(path, rows)
    return rows


def run(args):
    import pyarrow as pa
    import pyarrow.dataset as ds
    from pyiceberg.catalog import load_catalog
    from pyiceberg.transforms import MonthTransform
    from pyspark.sql import SparkSession, functions as F, types as T

    out = args.output.resolve()
    if out.exists():
        raise ValueError("Output must be a NEW directory; existing runs are never overwritten")
    if not args.csv.is_file():
        raise FileNotFoundError(args.csv)
    out.mkdir(parents=True)
    dump(out / "status.json", {"state": "RUNNING", "synthetic": args.synthetic})
    warehouse = out / "warehouse"
    warehouse.mkdir()
    stage = out / "stage"
    stage.mkdir()
    catalog = load_catalog("local", type="sql", uri=f"sqlite:///{out / 'catalog.db'}", warehouse=warehouse.as_uri())
    for ns in ("bronze", "silver", "gold"):
        catalog.create_namespace(ns)
    builder = (SparkSession.builder.master("local[2]").appName("DevOps Lakehouse")
               .config("spark.driver.memory", "3g").config("spark.sql.shuffle.partitions", "8")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
               .config("spark.sql.ansi.enabled", "false"))
    if os.environ.get("ICEBERG_JAR"):
        builder = builder.config("spark.jars", os.environ["ICEBERG_JAR"])
    else:
        builder = builder.config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.8.1")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    facts = {"synthetic": args.synthetic, "source": str(args.csv), "source_sha256": sha256(args.csv),
             "source_bytes": args.csv.stat().st_size, "as_of": args.as_of,
             "gross_net_factor": args.net_factor, "spark_version": spark.version}
    print('START: source hashed; Spark initialized', flush=True)

    def frame(table):
        tasks = list(table.scan().plan_files())
        if any(t.delete_files for t in tasks):
            raise ValueError("Base reader does not support delete files")
        return spark.read.parquet(*[t.file.file_path for t in tasks])

    def arrow(df, name):
        path = stage / name
        df.write.mode("error").parquet(str(path))
        return ds.dataset(path, format="parquet", exclude_invalid_files=True).to_table()

    def save(df, name, monthly=False):
        data = arrow(df, name.replace(".", "_"))
        table = catalog.create_table(name, schema=data.schema, properties={"format-version": "2"})
        if monthly:
            with table.update_spec() as spec:
                spec.add_field("published_date", MonthTransform(), "published_month_partition")
        table.append(data)
        return table

    try:
        csv.field_size_limit(32 * 1024 * 1024)
        total = 0
        with args.csv.open(encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream)
            required = {"vacancy_id", "role", "published_at", "salary_from", "salary_to", "currency", "gross", "key_skills"}
            if not required <= set(reader.fieldnames or []):
                raise ValueError("Missing columns: " + str(required - set(reader.fieldnames or [])))
            schema = pa.schema([(name, pa.string()) for name in reader.fieldnames])
            bronze = catalog.create_table("bronze.vacancies", schema=schema)
            batch = []
            for row in reader:
                if None in row or any(v is None for v in row.values()):
                    raise ValueError(f"Malformed CSV record {total + 1}")
                batch.append(row)
                total += 1
                if len(batch) == 2000:
                    bronze.append(pa.Table.from_pylist(batch, schema=schema))
                    batch.clear()
            if batch:
                bronze.append(pa.Table.from_pylist(batch, schema=schema))
        if not total:
            raise ValueError("Empty input")
        facts["bronze_rows"] = total
        print(f'BRONZE: {total} rows written', flush=True)
        raw = frame(bronze)
        assert raw.count() == total
        assert all(isinstance(field.dataType, T.StringType) for field in raw.schema.fields)
        norm = F.udf(lambda value: (value or '').strip().casefold(), T.StringType())
        skill_udf = F.udf(checked_skills, T.StructType([
            T.StructField("values", T.ArrayType(T.StringType(), False)), T.StructField("valid", T.BooleanType())]))
        selected = (raw.filter(norm("role") == "devops-инженер")
                    .withColumn("skill_parse", skill_udf("key_skills"))
                    .withColumn("skills", F.col("skill_parse.values"))
                    .withColumn("pay_from", F.col("salary_from").cast("double"))
                    .withColumn("pay_to", F.col("salary_to").cast("double"))
                    .withColumn("gross_bool", F.col("gross").cast("boolean"))
                    .withColumn("published_timestamp", F.to_timestamp("published_at"))
                    .withColumn("published_date", F.to_date("published_timestamp")))
        missing = F.col("pay_from").isNull() & F.col("pay_to").isNull()
        rub = F.upper(F.trim(F.col("currency"))).isin("RUR", "RUB")
        bad_number = ((F.length(F.trim("salary_from")) > 0) & F.col("pay_from").isNull()) | ((F.length(F.trim("salary_to")) > 0) & F.col("pay_to").isNull())
        bad_bound = F.lit(False)
        for field in ("pay_from", "pay_to"):
            bad_bound = bad_bound | F.coalesce((F.col(field) <= 0) | F.isnan(field) | (F.abs(F.col(field)) == float("inf")), F.lit(False))
        status = (F.when(missing, "missing_salary").when(~F.coalesce(rub, F.lit(False)), "other_currency")
                  .when(F.col("gross_bool").isNull(), "unknown_tax_basis").when(bad_number, "invalid_number")
                  .when(bad_bound, "invalid_bound").when(F.col("pay_from") > F.col("pay_to"), "reversed_range")
                  .otherwise("included"))
        midpoint = F.when(F.col("pay_from").isNotNull() & F.col("pay_to").isNotNull(), (F.col("pay_from") + F.col("pay_to")) / 2).otherwise(F.coalesce("pay_from", "pay_to"))
        selected = (selected.withColumn("salary_status", status)
                    .withColumn("salary_hw3", F.when((status == "included") & ~F.col("gross_bool"), midpoint))
                    .withColumn("salary_net", F.when(status == "included", midpoint * F.when(F.col("gross_bool"), args.net_factor).otherwise(1.0)))
                    .cache())
        facts["selected_rows"] = selected.count()
        print(f'SEGMENT: {facts["selected_rows"]} DevOps rows', flush=True)
        if not args.synthetic and (total, facts["selected_rows"]) != (229388, 5158):
            raise ValueError("Source does not match the verified HW3 dataset: expected 229388 total and 5158 DevOps rows")
        # Обязательные поля: отсутствие ID/роли делает запись неидентифицируемой; это флаг, не дедупликация.
        mandatory = (F.length(F.trim("vacancy_id")) > 0) & (F.length(F.trim("role")) > 0)
        # Дата: нераспознанная или будущая дата указывает на ошибку источника; строка остаётся для сверки частот.
        date_valid = F.col("published_date").isNotNull() & (F.col("published_date") <= F.lit(args.as_of).cast("date"))
        # Навыки: неверный список не должен тихо превращаться в корректную пустую запись.
        skills_valid = F.col("skill_parse.valid") & (F.size("skills") == F.size(F.array_distinct("skills")))
        # Границы: отрицательные, бесконечные, нечисловые и перевёрнутые вилки не участвуют в медиане.
        bounds_valid = ~F.col("salary_status").isin("invalid_number", "invalid_bound", "reversed_range")
        # Диапазон: зарплаты вне 10 тыс. - 2 млн. помечаются и исключаются из новой медианы, но не из частот.
        range_valid = F.col("salary_net").isNull() | F.col("salary_net").between(10000, 2000000)
        # Валюта/налог: неизвестное основание нельзя смешивать с рублёвыми зарплатами на руки.
        basis_valid = ~F.col("salary_status").isin("other_currency", "unknown_tax_basis")
        checks = {"mandatory": mandatory, "publication_date": date_valid, "skills": skills_valid,
                  "salary_bounds": bounds_valid, "salary_range": range_valid, "salary_basis": basis_valid}
        silver_df = selected
        quality = {}
        for name, expr in checks.items():
            silver_df = silver_df.withColumn("dq_" + name, F.coalesce(expr, F.lit(False)))
            quality[name] = silver_df.filter(~F.col("dq_" + name)).count()
        silver_df = (silver_df.withColumn("salary_net", F.when(F.col("dq_salary_range"), F.col("salary_net")))
                     .withColumn("publication_month", F.date_format("published_date", "yyyy-MM"))
                     .drop("skill_parse"))
        dump(out / "quality.json", quality)
        facts['salary_overview'] = silver_df.agg(
            F.count('salary_hw3').alias('hw3_salary_count'), F.count('salary_net').alias('new_salary_count'),
            F.expr('percentile(salary_hw3, 0.5)').alias('hw3_median'),
            F.expr('percentile(salary_net, 0.5)').alias('new_median'),
            F.sum(F.when(F.col('gross_bool') & F.col('salary_net').isNotNull(), 1).otherwise(0)).alias('converted_gross_rows')
        ).first().asDict()
        export(selected.groupBy("salary_status").count().orderBy("salary_status"), out / "salary_status.json")
        if quality["skills"]:
            raise ValueError("Invalid skill lists: fix input before comparing to HW3")
        silver = save(silver_df, "silver.vacancies", monthly=True)
        print('SILVER: committed with month partitions', flush=True)
        dump(out / "silver_partitions.json", silver.inspect.partitions().to_pylist())
        silver_read = frame(silver)
        assert silver_read.count() == facts["selected_rows"]
        combo_udf = F.udf(stacks, T.ArrayType(T.ArrayType(T.StringType(), False), False))
        exploded = silver_read.withColumn("stack", F.explode(combo_udf("skills")))
        stats = (exploded.groupBy("stack").agg(F.count("*").alias("vacancies"),
                 F.count("salary_net").alias("salary_count"), F.expr("percentile(salary_net, 0.5)").alias("median_raw"),
                 F.count("salary_hw3").alias("salary_count_hw3"), F.expr("percentile(salary_hw3, 0.5)").alias("median_hw3"))
                 .withColumn("stack_size", F.size("stack")).cache())
        facts["stack_rows"] = stats.count()
        export(stats.groupBy("stack_size").agg(F.count("*").alias("combinations"), F.sum("vacancies").alias("occurrences")).orderBy("stack_size"), out / "stack_totals.json")
        from verify import compare_reference
        compare_reference(stats, args.reference, out, args.synthetic)
        print('HW3 COMPARISON: passed' if not args.synthetic else 'HW3 COMPARISON: skipped synthetic', flush=True)

        def gold_version(threshold):
            return stats.select("stack", "stack_size", "vacancies", "salary_count",
                                F.when(F.col("salary_count") >= threshold, F.col("median_raw")).cast("double").alias("median_salary_rub"),
                                F.lit(threshold).alias("minimum_salary_count"))

        gold = save(gold_version(30), "gold.stacks")
        first = gold.current_snapshot().snapshot_id
        gold.manage_snapshots().create_tag(first, "hw3").commit()
        gold.overwrite(arrow(gold_version(10), "gold_second"))
        gold.refresh()
        second = gold.current_snapshot().snapshot_id
        old = gold.scan(snapshot_id=gold.snapshot_by_name("hw3").snapshot_id).to_arrow()
        new = gold.scan().to_arrow()
        old_map = {tuple(r["stack"]): r for r in old.to_pylist()}
        new_map = {tuple(r["stack"]): r for r in new.to_pylist()}
        assert old_map.keys() == new_map.keys()
        newly_visible = 0
        for key, before in old_map.items():
            after = new_map[key]
            assert before["vacancies"] == after["vacancies"] and before["salary_count"] == after["salary_count"]
            n = after["salary_count"]
            assert (after["median_salary_rub"] is not None) == (n >= 10)
            assert (before["median_salary_rub"] is not None) == (n >= 30)
            if n >= 30:
                assert before["median_salary_rub"] == after["median_salary_rub"]
            newly_visible += 10 <= n < 30
        dump(out / "snapshot_comparison.json", {"hw3": first, "current": second, "newly_visible_medians": newly_visible,
                                               "frequency_changes": 0, "existing_median_changes": 0, "rows": len(new_map)})
        dump(out / "snapshots.json", gold.inspect.snapshots().to_pylist())
        dump(out / "refs.json", gold.inspect.refs().to_pylist())
        print(f'GOLD: hw3={first}, current={second}; newly visible medians={newly_visible}', flush=True)
        for threshold, data in ((30, old), (10, new)):
            for size in (1, 2, 3):
                top = sorted((r for r in data.to_pylist() if r["stack_size"] == size), key=lambda r: (-r["vacancies"], r["stack"]))[:10]
                dump(out / f"top10_{size}_{threshold}.json", top)
        queries = []
        for name, table in (("bronze_sql", bronze), ("silver_sql", silver), ("gold_sql", gold)):
            table.refresh()
            location = table.metadata_location.replace("'", "''")
            sql = f"CREATE OR REPLACE TEMPORARY VIEW {name} USING iceberg OPTIONS (path '{location}')"
            spark.sql(sql)
            queries.append(sql)
            export(spark.sql(f"SELECT count(*) AS rows FROM {name}"), out / f"{name}_count.json")
        sql = "SELECT stack_size, count(*) AS stacks, count(median_salary_rub) AS with_median FROM gold_sql GROUP BY stack_size ORDER BY stack_size"
        queries.append(sql)
        export(spark.sql(sql), out / "spark_sql_current.json")
        location = gold.metadata_location.replace("'", "''")
        sql = f"CREATE OR REPLACE TEMPORARY VIEW gold_hw3_sql USING iceberg OPTIONS (path '{location}', 'snapshot-id' '{first}')"
        queries.append(sql)
        spark.sql(sql)
        export(spark.sql("SELECT stack_size, count(*) AS stacks, count(median_salary_rub) AS with_median FROM gold_hw3_sql GROUP BY stack_size ORDER BY stack_size"), out / "spark_sql_hw3.json")
        actual = spark.sql("SELECT * FROM gold_sql")
        assert actual.count() == len(new_map)
        actual_old = spark.sql("SELECT * FROM gold_hw3_sql")
        def canonical(rows):
            return {tuple(r["stack"]): (r["vacancies"], r["salary_count"], r["median_salary_rub"], r["minimum_salary_count"]) for r in rows}
        assert canonical([r.asDict() for r in actual.collect()]) == canonical(new.to_pylist())
        assert canonical([r.asDict() for r in actual_old.collect()]) == canonical(old.to_pylist())
        (out / "queries.sql").write_text(";\n".join(queries) + ";\n", encoding="utf-8")
        (out / "spark_sql_plan.txt").write_text(actual._jdf.queryExecution().toString(), encoding="utf-8")
        dump(out / "facts.json", facts)
        dump(out / "status.json", {"state": "PASS", "synthetic": args.synthetic, "finished_utc": datetime.now(timezone.utc).isoformat()})
        spark.stop()
        shutil.rmtree(stage)
        files = {str(p.relative_to(out)): sha256(p) for p in out.rglob("*") if p.is_file()}
        dump(out / "manifest.json", files)
        shutil.make_archive(str(out) + "-tables", "zip", out)
        print(json.dumps({"state": "PASS", "output": str(out), "synthetic": args.synthetic}))
    except Exception:
        dump(out / "status.json", {"state": "FAILED", "synthetic": args.synthetic, "traceback": traceback.format_exc()})
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--csv", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--reference", type=Path, default=Path("../devops-lab"))
    parser.add_argument("--as-of", default="2026-12-09")
    parser.add_argument("--net-factor", type=float, default=0.87)
    parser.add_argument("--synthetic", action="store_true")
    args = parser.parse_args()
    if not 0 < args.net_factor <= 1:
        parser.error("--net-factor must be in (0, 1]")
    output_existed = args.output.exists()
    try:
        run(args)
    except Exception:
        if not output_existed and args.output.exists() and (args.output / "status.json").exists():
            status = json.loads((args.output / "status.json").read_text(encoding="utf-8"))
            if status.get("state") == "RUNNING":
                dump(args.output / "status.json", {"state": "FAILED", "synthetic": args.synthetic, "traceback": traceback.format_exc()})
        raise
