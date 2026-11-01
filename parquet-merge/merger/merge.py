import uuid
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window

# F は pyspark.sql.functions の別名（PySpark の慣習）。F.xxx(...) は計算を実行せず、列に対する計算の式（Column）を
# 作って返すだけ。withColumn や select に渡すと、Spark が実際に計算するときに使われる。
from pyspark.sql import functions as F

from staging_schema import CONTRACT_PATH, staging_schema

SOURCE_VIEW = "merge_source"
SOURCE_FILE = "_source_file"


def new_run_id(now: datetime) -> str:
    # 本テーブルの merge_run_id 列に入る。どの実行が挿入した行かを後から辿るための識別子
    return f"{now.astimezone(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:8]}"


MICROS_PER_HOUR = 3_600_000_000


def _hour_start(hour_index: int) -> str:
    # datetime や TIMESTAMP リテラルではなく、エポックからのマイクロ秒で表す。9999-12-31 23:00 の次の時間は
    # 10000 年になり、Python の datetime でも strftime で作ったリテラルでも表せないため。
    return f"timestamp_micros({hour_index * MICROS_PER_HOUR})"


def match_condition(partitions: list[tuple[str, int]]) -> tuple[str, dict[str, str]]:
    """MERGE の ON 句と、そのパラメータを作る。引数は (device_code, UTC のエポックからの時間数) の組。

    ON 句にキーの一致だけでなく (device_code, 1 時間の範囲) を入れるのは、本テーブルのうち照合に必要な
    パーティションだけを読めるようにするため。範囲は今回の入力に含まれる組だけで作る。測定時刻が古い
    データが遅れて届いても、その古いパーティションの中で照合される。

    device_code は端末が送ってくる値なので、SQL 文に直接埋め込まず、パラメータとして渡す。Spark は SQL 文の
    中の ${...} を文字列リテラルの中でも展開するため、"${env:HOME}" のような値が、保存された値とは別の
    ものに一致してしまうのを防ぐ。
    """
    parameters = {f"code{i}": code for i, (code, _) in enumerate(partitions)}
    ranges = " OR ".join(
        f"(t.device_code = :code{i}"
        f" AND t.measured_at >= {_hour_start(hour)}"
        f" AND t.measured_at < {_hour_start(hour + 1)})"
        for i, (_, hour) in enumerate(partitions)
    )
    condition = (
        f"t.device_code = s.device_code AND t.device_id = s.device_id AND t.message_id = s.message_id AND ({ranges})"
    )
    return condition, parameters


def read_deduplicated(spark: SparkSession, paths: list[str], contract_path: Path = CONTRACT_PATH) -> DataFrame:
    """同じ (device_id, message_id) のコピーが複数あるとき、(written_at, ファイル) が最小のコピーの行だけを残す。

    ここまでは遅延評価で、計画を持つ DataFrame を返すだけ。S3 を実際に読むのは、呼び出し側の最初の action。
    """
    # writer の pyarrow は、Spark 3 と同じ先発グレゴリオ暦で、timestamp を INT64 のマイクロ秒として書く。
    # 既定（EXCEPTION）のままだと、writer が 1〜9999 年を受け付けるため、1900 年より前の値が 1 つあるだけで
    # 毎回失敗する。
    staged = (
        spark.read.schema(staging_schema(contract_path))
        .option("datetimeRebaseMode", "CORRECTED")
        .parquet(*paths)
        # input_file_name() は、その行が入っていたファイルのパスを返す。どのコピーがどのファイルから来たかを区別する
        .withColumn(SOURCE_FILE, F.input_file_name())
    )
    # 同じキーの行を同じグループに集める。ファイルが違っても集まる（Spark が内部でデータを再配置する）
    key = Window.partitionBy("device_id", "message_id")
    # F.struct は複数の列を 1 つの値にまとめる。F.min(...).over(key) は、key のグループごとにその最小値を求める式。
    # struct の大小は先頭の項目から順に比べる。written_at が小さい方、同じならファイル名が小さい方が最小になる
    chosen = F.min(F.struct("written_at", SOURCE_FILE)).over(key)
    # 選ばれたコピーのファイルの行だけを残す。1 メッセージは Reading ごとの複数行なので、行ではなくファイル単位で選ぶ。
    # F.col("名前") は、その名前の列を指す式。_chosen は (written_at, ファイル) の struct なので、[SOURCE_FILE] で
    # その中のファイル名を取り出し、各行自身のファイル名と比べる。
    return (
        staged.withColumn("_chosen", chosen).where(F.col(SOURCE_FILE) == F.col("_chosen")[SOURCE_FILE]).drop("_chosen")
    )


def _utc_hours(source: DataFrame) -> list[tuple[str, int]]:
    # 時間の境界を整数計算で出すので、セッションのタイムゾーンに関係なく UTC になる。double で割ると、
    # マイクロ秒が 2^53 を超える 9999 年付近で丸め誤差が出る。pmod を使うのは、エポックより前の時刻でも
    # 切り下げの除算にするため（普通の剰余は負の値になる）。unix_micros は時刻をエポックからのマイクロ秒にする関数、
    # div は整数の割り算、pmod は 0 以上になる剰余。
    micros = "unix_micros(measured_at)"
    # F.expr は、SQL の式の文字列を列の式（Column）に変える。div や pmod は SQL の演算なので、SQL の文字列で書く。
    # alias は、できた列に名前を付ける（下の r["hour_index"] で使う）。
    hour_index = F.expr(f"({micros} - pmod({micros}, {MICROS_PER_HOUR})) div {MICROS_PER_HOUR}").alias("hour_index")
    # collect() は action。この行で初めて S3 を読み、重複排除を計算する（結果は persist でメモリに残る）。
    # Python のコードが動く driver に取り出すのは、distinct した (device_code, 時間) の組だけ。
    rows = source.select("device_code", hour_index).distinct().collect()
    return [(r["device_code"], r["hour_index"]) for r in rows]


def merge_files(
    spark: SparkSession,
    target: str,
    paths: list[str],
    merge_run_id: str,
    merged_at: datetime,
    contract_path: Path = CONTRACT_PATH,
) -> None:
    # persist は「結果をメモリに置く」という指示だけで、まだ置かない（遅延）。この後 _utc_hours と MERGE の
    # 2 回使うので、読み込みと重複排除を 2 回やり直さないために付ける。
    source = read_deduplicated(spark, paths, contract_path).persist()
    try:
        condition, parameters = match_condition(sorted(_utc_hours(source)))
        columns = [f.name for f in staging_schema(contract_path).fields]
        # 入力の列に、この実行の識別子と時刻の列を足す（F.lit は全行に同じ値を入れる）。
        # それにビューの名前を付けて、SQL から使えるようにする。名前の登録だけで、計算はしない
        source.select(
            *columns,
            F.lit(merge_run_id).alias("merge_run_id"),
            F.lit(merged_at).alias("merged_at"),
        ).createOrReplaceTempView(SOURCE_VIEW)
        # MERGE のように本テーブルを変える SQL は、spark.sql を呼んだ時点で実行される（SELECT のようには遅延しない）。
        # この行が戻った時点で、MERGE は完了している。
        # args は、SQL 文の :code0 などの名前付きパラメータに値を渡す。値を SQL の文字列に埋め込まずに済む。
        # INSERT * は、入力の全列を、同じ名前の本テーブルの列に入れる。
        spark.sql(
            f"MERGE INTO {target} t USING {SOURCE_VIEW} s ON {condition} WHEN NOT MATCHED THEN INSERT *",
            args=parameters,
        )
    finally:
        # 失敗しても、メモリに置いた結果は必ず解放する
        source.unpersist()
